package main

import (
	"cmp"
	"context"
	"slices"

	"sync"
	"sync/atomic"
	"time"
)

type runtimeMessage struct {
	event   Event
	session *downloadSession
	lanes   []*wireLane
	link    cachedLink
}

type downloadSession struct {
	stagingUsed                                                                   int64 // protected by schedulerRuntime.staging.mu
	stagingPeak                                                                   atomic.Int64
	b                                                                             *Booster
	id                                                                            uint64
	reqPath                                                                       string
	base, size                                                                    int64 // upstream starting offset and full object size
	spool                                                                         Spool
	link                                                                          cachedLink // only read and replaced by the runtime loop
	linkTokenEpoch                                                                uint64     // runtime loop only
	etag                                                                          atomic.Value
	writeStarted                                                                  atomic.Int64
	perf                                                                          *PerfSession
	ctx                                                                           context.Context
	snapshot                                                                      atomic.Pointer[sessionSnapshot]
	wake, done                                                                    chan struct{}
	sentBytes, upstreamReadBytes, h3v4BodyBytes, h3v6BodyBytes, tcpCommittedBytes atomic.Int64
	speculativeBytes, retryBytes, discardedDupBytes, reusedConnsCnt               atomic.Int64
	firstUpHeaderNs, firstUpBodyNs, responseHeaderNs                              atomic.Int64
}

func (d *downloadSession) view() sessionSnapshot {
	if p := d.snapshot.Load(); p != nil {
		return *p
	}
	return sessionSnapshot{}
}

type activeWire struct {
	lease              Lease
	session            *downloadSession
	lane               *wireLane
	ctx                context.Context
	cancel             context.CancelFunc
	wake               chan struct{}
	until, stop, skip  atomic.Int64
	committed, updated atomic.Int64
	sentAt             atomic.Int64
	waitingBudget      atomic.Bool
	dialed             atomic.Bool
	reported           int64 // runtime loop only
}

type schedulerRuntime struct {
	memoryView             atomic.Pointer[[]nodeMemo]
	wireBudget             *requestBudget
	probeCount, probeBytes atomic.Int64
	probes                 map[uint64]context.CancelFunc
	staging                stagingBudget
	st                     *schedState
	sent                   chan runtimeMessage
	done                   chan struct{}
	progressWake           chan struct{}
	sessions               map[uint64]*downloadSession
	wires                  map[uint64]*activeWire
	lanes                  map[uint64]*wireLane
	statsView              atomic.Pointer[map[string][]endpointView]
	jobs                   sync.WaitGroup
	ctx                    context.Context
	cancel                 context.CancelFunc
	buf                    sync.Pool
	warmJobs               int
}

func startScheduler(t Tunables, l schedLimits) *schedulerRuntime {
	ctx, cancel := context.WithCancel(context.Background())
	d := &schedulerRuntime{wireBudget: &requestBudget{rate: t.ReqRate, burst: t.RequestBurst}, probes: make(map[uint64]context.CancelFunc), st: newSchedState(t, l), sent: make(chan runtimeMessage, 2*l.slots+1), done: make(chan struct{}), progressWake: make(chan struct{}, 1),
		sessions: make(map[uint64]*downloadSession), wires: make(map[uint64]*activeWire), lanes: make(map[uint64]*wireLane), ctx: ctx, cancel: cancel}
	d.buf.New = func() any { p := make([]byte, ReadBuffer); return &p }
	go d.loop()
	return d
}

func signal(ch chan struct{}) {
	select {
	case ch <- struct{}{}:
	default:
	}
}
func updateAtomicMax(dst *atomic.Int64, val int64) {
	for {
		n := dst.Load()
		if n >= val || dst.CompareAndSwap(n, val) {
			return
		}
	}
}

// Only producers may block here. The loop stays alive until every attempt,
// session and warm worker has returned its terminal acknowledgement.
func (d *schedulerRuntime) send(e Event) { d.post(runtimeMessage{event: e}) }
func (d *schedulerRuntime) post(m runtimeMessage) {
	if m.event.At.IsZero() {
		m.event.At = time.Now()
	}
	d.sent <- m
}

func (d *schedulerRuntime) loop() {
	defer close(d.done)
	tick := time.NewTicker(Check)
	defer tick.Stop()
	notify := time.NewTimer(time.Hour)
	defer notify.Stop()
	var notifyC <-chan time.Time
	var progress []progressMark
	var nextMemory time.Time
	for {
		var m runtimeMessage
		select {
		case <-d.progressWake:
			if notifyC == nil {
				notify.Reset(Notify)
				notifyC = notify.C
			}
			continue
		case now := <-notifyC:
			notifyC = nil
			m.event = Event{Kind: evProgress, At: now}
		case now := <-tick.C:
			m.event = Event{Kind: evTick, At: now}
		case m = <-d.sent:
		}
		e := m.event
		if e.Kind == evDemand || e.Kind == evOpen {
			for _, cancel := range d.probes {
				cancel()
			}
		}
		switch e.Kind {
		case evOpen:
			d.sessions[e.Session] = m.session
		case evRoster:
			for _, l := range m.lanes {
				if d.lanes[l.ID] == nil {
					l.budget = d.wireBudget
				}
				d.lanes[l.ID] = l
				spec := l.laneSpec
				e.Lanes = append(e.Lanes, spec)
			}
		case evHeader:
			if a, w := d.st.attempts[e.ID], d.wires[e.ID]; a != nil && w != nil {
				a.awaitingWire = false
				a.dialed = true
				if ns := w.sentAt.Load(); ns != 0 {
					a.started = time.Unix(0, ns)
				}
			}
		case evTerminal:
			delete(d.wires, e.ID)
		case evLink:
			if v := d.sessions[e.Session]; v != nil {
				if e.LinkChanged {
					v.link = m.link
				} else if !m.link.ExpiresAt.IsZero() && m.link.ExpiresAt.After(v.link.ExpiresAt) {
					v.link.ExpiresAt = m.link.ExpiresAt
				}
				if v.b != nil {
					v.linkTokenEpoch = v.b.tokenEpoch.Load()
				}
				if sa := d.st.sessions[e.Session]; sa != nil {
					sa.linkExpiresAt = v.link.ExpiresAt
				}
			}
		case evDisposed:
			close(d.sessions[e.Session].done)
			delete(d.sessions, e.Session)
		case evShutdown:
			d.cancel()
		case evWarmDone:
			if cancel := d.probes[e.ID]; cancel != nil {
				cancel()
				delete(d.probes, e.ID)
			}
			d.warmJobs--
		}
		// Coalesce progress independently of the reliable lifecycle queue. A
		// terminal event carries the final committed offset even if a wake was lost.
		if e.Kind == evProgress || e.Kind == evTick {
			progress = progress[:0]
			for _, a := range d.wires {
				if sa := d.st.attempts[a.lease.ID]; sa != nil {
					sa.awaitingWire = a.waitingBudget.Load()
					sa.dialed = a.dialed.Load()
					if ns := a.sentAt.Load(); ns != 0 {
						sa.started = time.Unix(0, ns)
					}
				}
				if to := a.committed.Load(); to > a.reported {
					progress = append(progress, progressMark{ID: a.lease.ID, To: to, At: time.Unix(0, a.updated.Load())})
					a.reported = to
				}
			}
			slices.SortFunc(progress, func(a, b progressMark) int { return cmp.Compare(a.ID, b.ID) })
			e.Progress = progress
		}
		if e.Kind == evTick {
			for _, s := range d.st.live {
				if v := d.sessions[s.id]; v != nil {
					s.writing = time.Time{}
					if ns := v.writeStarted.Load(); ns > 0 {
						s.writing = time.Unix(0, ns)
					}
					s.linkExpiresAt = v.link.ExpiresAt
					if v.b != nil {
						if ep := v.b.tokenEpoch.Load(); ep != v.linkTokenEpoch {
							if v.b.hasNewerLink(v.reqPath, v.link) {
								s.linkStale = true
							} else {
								v.linkTokenEpoch = ep
							}
						}
					}
				}
			}
		}
		d.st.specClosed, d.st.coolUntil = d.wireBudget.pressure(time.Now(), d.st.coolUntil)
		effects := Step(d.st, e)
		if e.Kind == evTick {
			d.traceTick()
		}
		for _, effect := range effects {
			d.apply(effect)
		}
		if d.st.dirtyStats && (e.Kind == evTick || e.Kind == evRoster || e.Kind == evShutdown) {
			stats := d.st.stats()
			d.statsView.Store(&stats)
			d.st.dirtyStats = false
		}
		if e.Kind == evShutdown || e.Kind == evTick && !e.At.Before(nextMemory) {
			nodes := d.st.memory()
			d.memoryView.Store(&nodes)
			nextMemory = e.At.Add(Reload)
		}
		if d.st.shutdown && len(d.sessions) == 0 && d.warmJobs == 0 {
			for _, l := range d.lanes {
				d.closeLane(l)
			}
			return
		}
	}
}

func (d *schedulerRuntime) apply(e Effect) {
	switch e.Kind {
	case efStart:
		lease := e.Lease
		s := d.sessions[lease.Session]
		ctx, cancel := context.WithCancel(s.ctx)
		a := &activeWire{lease: lease, session: s, lane: d.lanes[lease.Lane], ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1)}
		a.until.Store(lease.Span.Lo)
		a.stop.Store(lease.Span.Hi)
		a.skip.Store(lease.Span.Lo)
		d.wires[lease.ID] = a
		link := s.link
		d.jobs.Go(func() { d.attempt(a, link) })
	case efPermit:
		if a := d.wires[e.ID]; a != nil {
			updateAtomicMax(&a.skip, e.Skip)
			a.until.Store(e.To)
			signal(a.wake)
		}
	case efStopAt:
		if a := d.wires[e.ID]; a != nil {
			a.stop.Store(e.To)
			signal(a.wake)
		}
	case efCancel:
		if a := d.wires[e.ID]; a != nil {
			a.cancel()
			signal(a.wake)
		}
	case efPublish:
		s := d.sessions[e.Session]
		prev := s.view()
		s.snapshot.Store(&e.Snapshot)
		if prev.Ready != e.Snapshot.Ready {
			d.wireBudget.frontierAdvanced()
		}
		if prev.SendLimit != e.Snapshot.SendLimit || prev.Ready != e.Snapshot.Ready || prev.Header != e.Snapshot.Header || prev.Closed != e.Snapshot.Closed {
			signal(s.wake)
		}
	case efDispose:
		s := d.sessions[e.Session]
		d.jobs.Go(func() {
			if err := s.spool.Close(); err != nil {
				s.perf.RecordEvent("spool_close", err.Error())
			}
			d.send(Event{Kind: evDisposed, Session: s.id})
		})
	case efRefresh:
		s := d.sessions[e.Session]
		old := s.link
		d.jobs.Go(func() {
			s.perf.RecordAuthRefresh()
			link, err := s.b.refreshCredential(s.ctx, s.reqPath, old)
			d.post(runtimeMessage{event: Event{Kind: evLink, Session: s.id, LinkChanged: err == nil && !sameLink(old, link)}, link: link})
		})
	case efWarm:
		l := d.lanes[e.ID]
		reset := e.Reset
		d.warmJobs++
		ctx := d.ctx
		if e.WarmBytes > 0 {
			var cancel context.CancelFunc
			ctx, cancel = context.WithCancel(d.ctx)
			d.probes[e.ID] = cancel
		}
		d.jobs.Go(func() {
			if reset {
				l.close()
			}
			start := time.Now()
			h1, err := l.keepalive(ctx, e.Rate)
			r := attemptResult{Kind: resultOK}
			if err != nil {
				r.Kind = resultTransport
			}
			warmRTT := time.Since(start)
			if err == nil && e.WarmBytes > 0 {
				repeats := 2
				if e.SingleProbe {
					repeats = 1
				}
				for range repeats {
					if ctx.Err() != nil {
						break
					}
					d.probeCount.Add(1)
					n, t, err := l.primeWindow(ctx, e.WarmBytes, e.Rate)
					d.probeBytes.Add(n)
					if err != nil {
						break
					}
					r.Read, r.BodyTime = n, t
				}
			}
			d.send(Event{Kind: evWarmDone, ID: l.ID, TTFB: warmRTT, H1: h1, Result: r})
		})
	case efDropLane:
		if l := d.lanes[e.ID]; l != nil {
			d.closeLane(l)
			delete(d.lanes, e.ID)
		}
	}
}

func (d *schedulerRuntime) closeLane(l *wireLane) { d.jobs.Go(l.close) }
func (d *schedulerRuntime) close() {
	d.send(Event{Kind: evShutdown})
	<-d.done
	d.jobs.Wait()
}

func (a *activeWire) mark(now time.Time, to int64) {
	a.committed.Store(to)
	a.updated.Store(now.UnixNano())
}
