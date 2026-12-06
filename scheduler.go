package main

import (
	"net/http"
	"slices"
	"time"
)

type schedLimits struct {
	slots, specs            int
	softTCP, softH4, softH6 int
}

type interval struct {
	span                   Span
	committed              int64
	owner, shadow, shadow2 uint64
	retries                int
	retryAt                time.Time
	lastIP                 string
	business               attemptResult
	lastFailedTrack        TrackKind
	businessTrack          TrackKind
	businessIP             string
	hedged, rescued        bool
}

func (p *interval) hasShadow() bool { return p.shadow != 0 || p.shadow2 != 0 }
func (p *interval) addShadow(id uint64) {
	if p.shadow == 0 {
		p.shadow = id
	} else {
		p.shadow2 = id
	}
}
func (p *interval) clearShadow(id uint64) {
	if p.shadow == id {
		p.shadow, p.shadow2 = p.shadow2, 0
	} else if p.shadow2 == id {
		p.shadow2 = 0
	}
}

type schedAttempt struct {
	awaitingWire, dialed, reused  bool
	paused                        time.Duration
	lease                         Lease
	part                          *interval
	lane                          *schedLane
	started, header, lastProgress time.Time
	grant, commit, stop           int64
	measuredAt                    time.Time
	measuredAtPos                 int64
	rate                          float64
	canceled, slow, preflight     bool
	phaseTimeout, headerTimeout   bool
	pauseStarted                  time.Time
	skipBudget, skipUntil         int64
}

type schedLane struct {
	probing      bool
	warmLongIdle bool
	openingRate  float64
	warmRate     float64 // measured primeWindow body rate (public Discovery; never sets trainedPrefix)
	laneSpec
	node                                  *nodeScore
	active                                [2]*schedAttempt
	warmBusy, ready, h1, retired, invalid bool
	served, reserved, reopen              bool
	rate                                  float64   // per-connection body rate (includes slow and canceled bodies) and its recent best
	lastBody, lastRedial                  time.Time // last time this connection carried a real body (hot cwnd)
	nextWarm, reservedUntil, warmPrimedAt time.Time
}

func (l *schedLane) busy() bool { return l.active[0] != nil || l.active[1] != nil }

type schedSession struct {
	slowPrefix                                                       map[string]bool
	openingRepairBytes                                               int64
	rescue                                                           [rescueReasonCount]int64
	coldTCP                                                          int
	trainedPrefix                                                    bool
	prefixBytes                                                      int64
	sendLimit                                                        int64
	sendClock                                                        time.Time
	preemptAt                                                        time.Time
	activeH4                                                         int
	startupDone                                                      bool
	authSince, timeRateAt                                            time.Time
	timeRateBytes                                                    int64
	egressRate                                                       float64
	id                                                               uint64
	size, sent, ready, next, reclaimed, unique                       int64
	opened, lastReady, writing, lastSlowWrite                        time.Time
	borrowAt                                                         time.Time
	borrowCount                                                      int
	window                                                           int64
	openRange, waiting, backpressure, validated, detached, disposing bool
	errStatus                                                        int
	errMessage                                                       string
	balance
	parts                                         []*interval
	active, activeTCP, activeH3, chunks, finished int
	attempts, hedges, splits, takeovers, drained  int64
	dupBytes, dupReserved                         int64
	peakResident, peakAhead                       int64
	generation                                    uint64
	authBlocked, refreshing, linkStale            bool
	authAt, linkExpiresAt, proactiveRefreshAt     time.Time
	authRetries                                   int
	consumerRate                                  float64
	target                                        int
	lastSnapshot                                  sessionSnapshot
}

type schedState struct {
	freightFloor                          float64
	readerTarget                          int
	specClosed                            bool
	idleSince, nextLifeline               time.Time
	probeScale, probeUpstream             float64
	probeStarted                          time.Time
	probeMembers                          int
	started                               time.Time
	nextReadProbe, lastRedial             time.Time
	quotaEpoch                            time.Time
	tun                                   Tunables
	lim                                   schedLimits
	now, coolUntil, recoverAt, lastDemand time.Time
	reqRate, tokens                       float64
	live                                  []*schedSession
	sessions                              map[uint64]*schedSession
	attempts                              map[uint64]*schedAttempt
	lanes                                 []*schedLane
	laneByID                              map[uint64]*schedLane
	nodes                                 map[nodeKey]*nodeScore
	active, specs, cursor                 int
	seq                                   uint64
	backed, resident, permits             int64
	shutdown                              bool
	dirtyStats                            bool
	rateAt                                time.Time
	rateBytes                             int64
	learnedRate, capRate                  float64
	readScale                             float64
	admitBlocked                          bool
	capRing                               [10]float64
	capN, capFill                         int
	capBytes                              float64
	capSpan                               time.Duration
	readers                               int
	learnedSlots, slotTrial               int
	pipeSaturated, trialArmed             bool
	headers                               [3]time.Duration
	learnAt                               time.Time
	probePeak, probeBase                  float64
}

func newSchedState(t Tunables, l schedLimits) *schedState {
	return &schedState{tun: t, lim: l, reqRate: t.ReqRate, tokens: float64(t.RequestBurst), sessions: make(map[uint64]*schedSession), attempts: make(map[uint64]*schedAttempt), laneByID: make(map[uint64]*schedLane), nodes: make(map[nodeKey]*nodeScore)}
}

// Step is deterministic. Effects describe I/O or publication to other
// goroutines; none of it is performed while mutating scheduler state.
func Step(st *schedState, e Event) []Effect {
	now := e.At
	if now.Before(st.now) {
		now = st.now
	}
	if !st.now.IsZero() {
		cap := max(1, st.reqRate/st.tun.ReqRate*float64(st.tun.RequestBurst))
		st.tokens = min(cap, st.tokens+max(0, now.Sub(maxTime(st.now, st.coolUntil)).Seconds())*st.reqRate)
	}
	st.now = now
	if st.started.IsZero() {
		st.started = now
		st.idleSince = now
	}
	var out []Effect
	for _, p := range e.Progress {
		if a := st.attempts[p.ID]; a != nil {
			st.commit(a, p.To, p.At, &out)
		}
	}
	s := st.sessions[e.Session]
	a := st.attempts[e.ID]
	switch e.Kind {
	case evOpen:
		if st.capFill > 0 && st.readerTarget > 0 && st.freightFloor == 0 && !st.pipeSaturated && st.hasPrimedOrHotH3() {
			base := st.laneLimit()
			if base < st.tun.StartupSlots+st.tun.StartupH3 {
				st.slotTrial = base
				st.trialArmed = false
				st.probeBase = st.capRate
				st.learnedSlots = min(st.normalLimit(), st.tun.StartupSlots+st.tun.StartupH3)
			}
		}
		s = &schedSession{id: e.Session, size: e.Size, openRange: e.OpenRange, opened: now, lastReady: now, generation: 1, window: st.tun.Window}
		s.charged = make(map[int64]struct{})
		st.sessions[s.id] = s
		st.live = append(st.live, s)
		s.borrowAt = now.Add(RetryBase)
		st.lastDemand = now
		if st.shutdown {
			st.fail(s, 503, "service shutting down", &out)
		}
	case evDemand:
		st.lastDemand = now
	case evRoster:
		st.roster(e.Lanes)
		st.reserveRescueLanes()
	case evWarmDone:
		if l := st.laneByID[e.ID]; l != nil {
			l.warmBusy = false
			l.ready = e.Result.Kind == resultOK
			l.h1 = e.H1
			if l.ready {
				if e.Result.Read > 0 {
					l.warmPrimedAt = now
					l.warmLongIdle = st.longIdle()
					if e.Result.BodyTime > 0 {
						l.warmRate = float64(e.Result.Read) / e.Result.BodyTime.Seconds()
					}
				}
				l.nextWarm = now.Add(Keepalive)
				if l.Track != TrackTCPv4 && !l.probing && st.warmBytes(l) > 0 {
					l.nextWarm = now.Add(Check)
				} else if l.Track != TrackTCPv4 && st.longIdle() && st.tun.H3WarmBytes > 0 && !l.warmPrimedAt.IsZero() && st.isLongIdleTopH3(l) {
					if due := l.warmPrimedAt.Add(LongIdleWarmPeriod); due.After(now) && due.Before(l.nextWarm) {
						l.nextWarm = due
					}
				}
			} else {
				l.nextWarm = now.Add(RetryMax)
			}
			st.dirtyStats = true
		}
	case evHeader:
		if a != nil && !a.canceled {
			st.header(a, e, &out)
		}
	case evTerminal:
		if a != nil {
			st.finishAttempt(a, e, &out)
		}
	case evConsumer:
		if s != nil {
			st.consume(s, e, &out)
		}
	case evDetach:
		if s != nil && !s.detached {
			st.consume(s, e, &out)
			s.detached = true
			st.lastDemand = now
			st.stopSession(s, &out)
		}
	case evDisposed:
		if s != nil && s.disposing {
			st.backed -= s.backed
			st.resident -= s.resident
			delete(st.sessions, s.id)
			i := slices.Index(st.live, s)
			st.live = slices.Delete(st.live, i, i+1)
			if len(st.live) == 0 {
				st.idleSince = now
			}
			if st.cursor > i {
				st.cursor--
			}
		}
	case evLink:
		if s != nil {
			s.refreshing = false
			if e.LinkChanged {
				s.authBlocked = false
				s.authRetries = 0
				s.linkStale = false
				s.proactiveRefreshAt = time.Time{}
				s.generation++
				for _, p := range s.parts {
					p.retryAt = now
				}
			} else if s.authBlocked {
				s.authRetries++
				s.authAt = now.Add(retryDelay(s.authRetries, s.id))
			} else {
				s.linkStale = false
				s.proactiveRefreshAt = now.Add(ProactiveRefreshCooldown)
			}
		}
	case evShutdown:
		st.shutdown = true
		for _, s := range st.live {
			st.fail(s, 503, "service shutting down", &out)
		}
	}
	if e.Kind == evTick {
		st.onTick(&out)
	}
	for _, s := range st.live {
		st.advanceReady(s)
		st.advanceDelivery(s)
		st.pruneParts(s)
		if s.detached && !s.disposing && s.active == 0 && !s.refreshing {
			s.disposing = true
			out = append(out, Effect{Kind: efDispose, Session: s.id})
		}
	}
	if !st.shutdown {
		st.dispatch(&out)
		st.grant(&out)
		if e.Kind == evRoster || e.Kind == evTick || e.Kind == evDemand || e.Kind == evTerminal {
			st.warm(&out)
		}
	}
	for _, s := range st.live {
		snapshot := st.snapshot(s)
		if snapshot != s.lastSnapshot {
			s.lastSnapshot = snapshot
			out = append(out, Effect{Kind: efPublish, Session: s.id, Snapshot: snapshot})
		}
	}
	return out
}

func (st *schedState) snapshot(s *schedSession) sessionSnapshot {
	return sessionSnapshot{SendLimit: s.sendLimit, Ready: s.ready, Sent: s.sent, Logical: s.next - s.sent, Permit: s.permit, Resident: s.resident, GlobalResident: st.resident,
		Window: s.window, Unique: s.unique, OutOfOrder: max(0, s.unique-s.ready), Backed: s.backed, GlobalBacked: st.backed,
		PeakAhead: s.peakAhead, PeakResident: s.peakResident, Attempts: s.attempts, Hedges: s.hedges, Splits: s.splits, Takeovers: s.takeovers, Drained: s.drained,
		Active: s.active, ActiveTCP: s.activeTCP, ActiveH3: s.activeH3, Slots: st.active, Specs: st.specs, Chunks: s.chunks, Finished: s.finished, Target: s.target,
		Waiting: s.waiting, Backpressured: s.backpressure, Header: s.validated, Closed: s.errStatus != 0 || s.detached, Status: s.errStatus, Message: s.errMessage}
}

func (st *schedState) consume(s *schedSession, e Event, out *[]Effect) {
	// Ready is monotonic and cannot be consumed before being published.
	if e.To < s.sent || e.To > s.ready || e.Reclaimed < s.reclaimed || e.Reclaimed > blockStart(e.To) || e.Reclaimed%spoolBlock != 0 {
		st.fail(s, 500, "invalid consumer accounting", out)
		return
	}
	if e.Reclaimed > s.reclaimed {
		n := e.Reclaimed - s.reclaimed
		st.backed -= s.reclaim(s.reclaimed, e.Reclaimed)
		s.resident -= n
		st.resident -= n
		s.reclaimed = e.Reclaimed
	}
	if delta := e.To - s.sent; delta > 0 {
		// Measure consumer throughput only over actual downstream writes.
		// Use the producer's timestamp, so an event waiting in the mailbox
		// cannot look like a blocked downstream socket.
		fastWrite := false
		if dt := e.At.Sub(e.WritingSince); !e.WritingSince.IsZero() && dt > 0 {
			fastWrite = dt < WriterSlow/2
			rate := float64(delta) / dt.Seconds()
			buffered := float64(s.ready - s.sent)
			if dt >= WriterSlow && (s.backpressure || buffered >= float64(FirstReserve) || buffered >= rate*.25 || (s.egressRate > 0 && buffered >= s.egressRate*.25)) {
				s.backpressure = true
				s.lastSlowWrite = st.now
				est := rate
				if s.egressRate > 0 && s.egressRate < 2*rate {
					est = max(rate, s.egressRate)
				}
				s.consumerRate = blend(s.consumerRate, est, SampleWeight)
			}
			if s.backpressure && dt < WriterSlow && st.now.Sub(s.lastSlowWrite) > 2*ClientHorizon {
				s.backpressure = false
			}
		}
		if s.timeRateAt.IsZero() {
			s.timeRateAt = e.WritingSince
			if s.timeRateAt.IsZero() {
				s.timeRateAt = st.now
			}
		}
		s.timeRateBytes += delta
		if elapsed := st.now.Sub(s.timeRateAt); elapsed >= RateSample {
			s.egressRate = blend(s.egressRate, float64(s.timeRateBytes)/elapsed.Seconds(), SampleWeight)
			s.timeRateAt, s.timeRateBytes = st.now, 0
		}
		if s.sent < s.ready && e.To == s.ready {
			s.lastReady = st.now
		}
		s.sent = e.To
		if s.egressRate > 0 && !e.Waiting && !fastWrite {
			backlog := s.sendLimit - s.sent
			lagThresh := max(FirstReserve, int64(s.egressRate*ReadyHorizon.Seconds()))
			if backlog >= lagThresh && (st.capRate <= 0 && backlog >= 2*FirstReserve || st.capRate > 0 && s.egressRate < st.capRate*0.6) {
				s.backpressure = true
				s.lastSlowWrite = st.now
				s.consumerRate = blend(s.consumerRate, s.egressRate, SampleWeight)
			}
		}
	}
	if e.Waiting && s.backpressure && !st.readyFor(s) && st.now.Sub(s.lastSlowWrite) > 2*ClientHorizon {
		s.backpressure = false
	}
	s.waiting = e.Waiting
	if e.ID == 1 {
		s.writing = e.WritingSince
	} else {
		s.writing = time.Time{}
	}
}

func (st *schedState) pruneParts(s *schedSession) {
	for len(s.parts) > 0 && s.parts[0].span.Hi <= s.sent && s.parts[0].owner == 0 && !s.parts[0].hasShadow() {
		s.parts[0] = nil
		s.parts = s.parts[1:]
		s.finished++
	}
}

func (st *schedState) commit(a *schedAttempt, to int64, at time.Time, out *[]Effect) {
	if to <= a.commit {
		return
	}
	s := st.sessions[a.lease.Session]
	if a.part.owner != a.lease.ID || to > a.grant || to > a.stop {
		st.fail(s, 500, "attempt committed outside its write lease", out)
		return
	}
	n := to - a.commit
	a.commit = to
	a.part.committed = to
	if at.IsZero() {
		at = st.now
	}
	a.lastProgress = maxTime(a.lastProgress, at)
	s.permit -= n
	st.permits -= n
	s.resident += n
	st.resident += n
	s.unique += n
	st.rateBytes += n
	s.peakResident = max(s.peakResident, s.resident)
	s.peakAhead = max(s.peakAhead, s.unique-s.sent)
	if !a.measuredAt.IsZero() && at.Sub(a.measuredAt) >= RateSample {
		a.rate = blend(a.rate, float64(to-a.measuredAtPos)/at.Sub(a.measuredAt).Seconds(), SampleWeight)
		a.measuredAt, a.measuredAtPos = at, to
	}
	if a.commit == a.grant {
		a.pauseStarted = st.now
	}
}

func (st *schedState) advanceReady(s *schedSession) {
	old := s.ready
	for _, p := range s.parts {
		if p.span.Hi <= s.ready {
			continue
		}
		if p.span.Lo > s.ready || p.committed <= s.ready {
			break
		}
		s.ready = p.committed
		if s.ready < p.span.Hi {
			break
		}
	}
	if s.ready > old {
		s.lastReady = st.now
	}
}

// Accumulate a small contiguous reserve while a large response is in flight.
// Spend it at the observed line rate through range boundaries. No tokens
// accrue during a hole or a blocked write. The completed tail drains freely.
func (st *schedState) advanceDelivery(s *schedSession) {
	users := st.participantCount()
	header := st.trackHeader(TrackTCPv4)
	if s.activeTCP == 0 {
		header = st.trackHeader(TrackH3v4)
	}
	unpaced := s.sent < 256*MiB || s.ready == s.size || s.backpressure || s.size <= SmallFile
	if unpaced || st.capRate <= 0 {
		s.sendLimit, s.sendClock = s.ready, st.now
		return
	}
	dt := st.now.Sub(s.sendClock)
	if dt < Notify*2 {
		return
	}
	s.sendClock = st.now
	rate := st.capRate / float64(users)
	h := max(RateSample, header).Seconds()
	fill := float64(s.ready-s.sent) / (rate * h)
	// Recover backlog faster when there is more than one header's worth of
	// contiguous data. Leave a reserve when only a short prefix is ready.
	// Keep time, not bytes, in the contiguous reserve. The target is the
	// estimated time to recover a missing header plus a body sample. Catch
	// up immediately when large ready runs arrive. At a genuine thin
	// prefix the moving reserve funds the next gap.
	span := max(RateSample.Seconds(), h*.55)
	if s.unique-s.ready > int64(rate*h) && fill < 1 {
		span = max(span, h)
	}
	// Keep enough free backing for another header wave on memory-limited
	// sessions; a contiguous reserve only helps while the upstream can refill it.
	if room := min(st.tun.Resident, st.tun.GlobalResident/int64(users)); room > 0 {
		span = min(span, max(Check.Seconds(), float64(room)*HeadReserve/rate))
	}
	rate = min(3*rate, float64(s.ready-s.sent)/span)

	credit := max(1, int64(rate*min(dt, RateSample).Seconds()))
	s.sendLimit = min(s.ready, max(s.sendLimit, s.sent)+credit)
}

func (st *schedState) stop(a *schedAttempt, out *[]Effect) {
	if a == nil || a.canceled {
		return
	}
	a.canceled = true
	*out = append(*out, Effect{Kind: efCancel, ID: a.lease.ID})
}

func (st *schedState) stopSession(s *schedSession, out *[]Effect) {
	for _, p := range s.parts {
		st.stop(st.attempts[p.owner], out)
		st.stop(st.attempts[p.shadow], out)
		st.stop(st.attempts[p.shadow2], out)
	}
}

func (st *schedState) stopUnvalidated(s *schedSession, out *[]Effect) {
	for _, p := range s.parts {
		for _, id := range []uint64{p.owner, p.shadow, p.shadow2} {
			if a := st.attempts[id]; a != nil && a.header.IsZero() {
				st.stop(a, out)
			}
		}
	}
}

func (st *schedState) fail(s *schedSession, status int, message string, out *[]Effect) {
	if s.errStatus != 0 || s.detached {
		return
	}
	s.errStatus = status
	s.errMessage = message
	st.stopSession(s, out)
}

func (st *schedState) header(a *schedAttempt, e Event, out *[]Effect) {
	s := st.sessions[a.lease.Session]
	a.header = st.now
	a.reused = e.Reused
	a.pauseStarted = st.now // no body credit until the first grant
	a.lastProgress = st.now
	a.lane.h1 = e.H1
	a.lane.ready = true
	a.lane.node.observeHeader(st.now, e.TTFB, e.Reused)
	st.dirtyStats = true
	p := a.part
	if s.errStatus != 0 || s.detached {
		st.stop(a, out)
		return
	}
	if p.owner == 0 {
		st.promote(s, a, out)
		for _, sid := range []uint64{p.shadow, p.shadow2} {
			if other := st.attempts[sid]; other != nil && !other.canceled && (!other.preflight || p.span.Lo == 0) {
				st.stop(other, out)
			}
		}
	} else if p.owner != a.lease.ID {
		old := st.attempts[p.owner]
		if old != nil && old.header.IsZero() {
			// If a partial-probe H3 racer crawled during its 64 KiB probe while
			// TCP is still in flight, do not revoke TCP; stop the slow H3 instead.
			if a.lease.BodyProbe > 0 && a.lease.BodyProbe < a.lease.Span.Len() && a.lane.Track != TrackTCPv4 && old.lane.Track == TrackTCPv4 {
				if probeTime := st.now.Sub(a.started) - e.TTFB; probeTime > 0 && float64(a.lease.BodyProbe)/probeTime.Seconds() < H3Rate/3 {
					st.stop(a, out)
					return
				}
			}
			// The current owner cannot have written without validated headers.
			if !old.awaitingWire && old.lease.BodyProbe == 0 && !old.dialed && old.lane.node.successes == 0 && st.now.Sub(old.started) >= max(st.trackP90(old.lane.Track), old.lane.node.delay(st.tun, old.lane.ready, 90)) {
				old.headerTimeout = true
			}
			p.owner = 0
			st.stop(old, out)
			st.promote(s, a, out)
			for _, sid := range []uint64{p.shadow, p.shadow2} {
				if other := st.attempts[sid]; other != nil && !other.canceled && (!other.preflight || p.span.Lo == 0) {
					st.stop(other, out)
				}
			}
		} else if old != nil && a.preflight && a.lease.Span.Lo <= p.committed {
			// If the original has already passed our private prefix, preserve
			// it while it is progressing. Switching would replay its lead.
			probeTime := st.now.Sub(a.started) - e.TTFB
			probeEnd := a.lease.Span.Lo + a.lease.BodyProbe
			// During a prefix body race either reader can be ahead by the
			// time the copy qualifies. Compare both remaining transfers,
			// including bytes the new reader still has to skip on takeover.
			compare := p.committed >= probeEnd || openingProtected(s, p)
			oldRate := old.rate
			if !old.measuredAt.IsZero() && st.now.Sub(old.measuredAt) >= RateSample {
				inst := float64(old.commit-old.measuredAtPos) / st.now.Sub(old.measuredAt).Seconds()
				if oldRate <= 0 || inst < oldRate {
					oldRate = inst
				}
			}
			if a.lease.BodyProbe > 0 && probeTime > 0 && compare &&
				oldRate > 0 && st.now.Sub(old.lastProgress) < RateSample &&
				float64(p.span.Hi-p.committed)/oldRate < float64(p.span.Hi-probeEnd)*probeTime.Seconds()/float64(a.lease.BodyProbe) {
				st.stop(a, out)
				return
			}
			st.stop(old, out)
			peerSlow := st.peerTCPRate() * SlowRatio
			oldWeak := old.lane.node.state == StateHalfOpen || old.lane.node.state == StateDegraded
			poisonSlow := oldRate > 0 && oldRate < peerSlow/2 && st.now.Sub(old.header)-old.paused >= RateSample
			old.slow = old.lane.Track == TrackTCPv4 &&
				((a.lane.Track == TrackTCPv4 || oldWeak) &&
					(oldRate > 0 && (oldRate < old.lane.node.rate(st.tun)*SlowRatio || (oldWeak && oldRate < peerSlow)) || st.now.Sub(old.lastProgress) > RateSample*2) ||
					poisonSlow)
		}
	} else {
		for _, sid := range []uint64{p.shadow, p.shadow2} {
			if other := st.attempts[sid]; other != nil && !other.canceled && !other.preflight {
				st.stop(other, out)
			}
		}
	}
	s.validated = true
}

func (st *schedState) promote(s *schedSession, a *schedAttempt, out *[]Effect) {
	p := a.part
	p.owner = a.lease.ID
	p.clearShadow(a.lease.ID)
	skip := p.committed - a.lease.Span.Lo
	if a.preflight {
		s.takeovers++
	}
	s.dupReserved -= a.skipBudget
	a.skipBudget = 0
	a.skipUntil = p.committed
	a.commit = p.committed
	a.grant = p.committed
	a.lastProgress = st.now
	if skip > 0 {
		*out = append(*out, Effect{Kind: efPermit, ID: a.lease.ID, To: p.committed, Skip: p.committed})
	}
}

func (st *schedState) finishAttempt(a *schedAttempt, e Event, out *[]Effect) {
	s := st.sessions[a.lease.Session]
	p, l, r := a.part, a.lane, e.Result
	st.commit(a, e.To, e.At, out)
	unused := a.grant - a.commit
	s.permit -= unused
	st.permits -= unused
	if a.lease.Hedge {
		st.specs--
	}
	s.dupReserved -= a.skipBudget
	s.dupBytes += max(0, r.Read-r.Drain-max(0, a.commit-max(a.lease.Span.Lo, a.measuredStart())))
	if r.Drain > 0 && !r.Connection {
		s.drained++
	}
	delete(st.attempts, a.lease.ID)
	st.active--
	s.active--
	l.node.inflight--
	if l.Track == TrackTCPv4 {
		s.activeTCP--
	} else {
		s.activeH3--
		if l.Track == TrackH3v4 {
			s.activeH4--
		}
	}
	for i, slot := range l.active {
		if slot == a {
			l.active[i] = nil
		}
	}
	if l.active[0] == nil {
		l.active[0], l.active[1] = l.active[1], nil
	}
	if r.Kind == resultOK && a.commit > a.lease.Span.Lo {
		l.served = true
	}
	l.nextWarm = st.now.Add(Keepalive)
	if r.Connection {
		l.ready = false
		l.invalid = true
		l.nextWarm = st.now.Add(RetryBase)
	}
	st.dirtyStats = true
	wasOwner := p.owner == a.lease.ID
	if wasOwner {
		p.owner = 0
	}
	p.clearShadow(a.lease.ID)
	if r.Kind == resultIntegrity || r.Kind == resultLocal {
		status := 502
		if r.Kind == resultLocal {
			status = 500
		}
		st.fail(s, status, r.Message, out)
	}
	st.observeLane(a, r)
	if r.Connection {
		l.openingRate = 0
		l.warmRate = 0
		l.warmLongIdle = false
		l.lastBody = time.Time{}
		l.warmPrimedAt = time.Time{}
	}
	redialed := st.maybeRedial(a, r)
	hdrDeadline := max(st.trackP90(l.Track), l.node.delay(st.tun, l.ready, 90))
	hungHandshake := a.header.IsZero() && a.lease.BodyProbe == 0 && (a.headerTimeout || l.node.successes == 0 && (a.phaseTimeout || !a.canceled && r.Dial && st.now.Sub(a.started) >= hdrDeadline))
	if hungHandshake {
		if r.Dial {
			l.node.connectionFailures++
		}
		l.node.penalizeHeader(st.now)
	} else if a.phaseTimeout || a.slow && !redialed && l.Track == TrackTCPv4 && p.span.Lo >= st.prefixFor(s) {
		st.strikeNode(l.node)
	} else if r.Kind == resultOK && a.commit > a.lease.Span.Lo {
		if !s.trainedPrefix || l.Track == TrackTCPv4 || p.span.Lo >= s.prefixBytes {
			st.recordBody(a, r, redialed)
		}
	} else if (r.Kind == resultTransport || r.Kind == resultServer) && !a.canceled {
		l.node.failures++
		if r.Dial {
			l.node.connectionFailures++
		}
		if r.Dial && (l.node.connectionFailures >= 2 || l.node.state == StateHalfOpen) {
			if l.node.successes == 0 {
				l.node.penalizeHeader(st.now)
			} else {
				st.strikeNode(l.node)
			}
		}
	}
	if p.span.Lo < openingFront && l.Track == TrackTCPv4 && !redialed && (hungHandshake || a.phaseTimeout || a.slow || l.node.state == StateDegraded || l.node.state == StateQuarantined) {
		s.markSlowPrefix(l.IP)
	}
	if l.reopen && !l.busy() && !l.warmBusy {
		l.ready = false
		l.invalid = true
		l.nextWarm = st.now
	}
	if s.detached || s.errStatus != 0 {
		return
	}
	if (r.Kind == resultAuth || r.Kind == resultBusiness || r.Kind == resultRate) && a.lease.Generation == s.generation && !a.canceled {
		st.handleResult(s, a, r, out)
	}
	if p.committed >= p.span.Hi {
		st.stop(st.attempts[p.shadow], out)
		st.stop(st.attempts[p.shadow2], out)
		return
	}
	if wasOwner {
		for _, sid := range []uint64{p.shadow, p.shadow2} {
			if other := st.attempts[sid]; other != nil && !other.canceled && !other.header.IsZero() {
				st.promote(s, other, out)
				if p.span.Lo == 0 {
					for _, rem := range []uint64{p.shadow, p.shadow2} {
						st.stop(st.attempts[rem], out)
					}
				}
				return
			}
		}
	}
	if a.lease.Hedge && p.owner != 0 && !p.hasShadow() {
		p.hedged = false
	}
	if p.owner == 0 && !p.hasShadow() {
		p.lastIP = l.IP
		if r.Kind == resultTransport || a.phaseTimeout {
			p.lastFailedTrack = l.Track
		}
		p.rescued = false
		p.hedged = false
		if !a.canceled || a.slow || a.phaseTimeout {
			p.retries++
			p.retryAt = st.now.Add(retryDelay(p.retries, a.lease.ID))
			if r.Kind == resultPath || (r.Kind == resultAuth && a.lease.Generation != s.generation) || ((a.phaseTimeout || hungHandshake || r.Dial) && p.retries == 1 && p.committed <= s.ready && st.hasAlternate(a)) {
				p.retryAt = st.now
			}
		}
	}
}

func (st *schedState) hasAlternate(a *schedAttempt) bool {
	for _, l := range st.lanes {
		if l.IP != a.lane.IP && !l.retired && !l.invalid && l.node.state != StateQuarantined {
			return true
		}
	}
	return false
}

// Evict a reused TCP 5-tuple whose sustained body rate stays below a third of
// its contemporary peers when connections are not in surplus. Cooldowns prevent
// mass reconnects under uniform congestion.
func (st *schedState) maybeRedial(a *schedAttempt, r attemptResult) bool {
	l := a.lane
	if st.freightFloor > 0 || l.Track != TrackTCPv4 || !a.reused || r.Connection || a.header.IsZero() || l.reopen {
		return false
	}
	if l.node.state == StateQuarantined || l.node.state == StateHalfOpen ||
		!l.lastRedial.IsZero() && st.now.Sub(l.lastRedial) < Keepalive ||
		!st.lastRedial.IsZero() && st.now.Sub(st.lastRedial) < RateSample {
		return false
	}
	warming := 0
	var rates []float64
	for _, other := range st.lanes {
		if other.retired || other.Track != TrackTCPv4 {
			continue
		}
		if other.warmBusy || other.reopen {
			warming++
		}
		if !other.invalid && other.rate > 0 && other.node.state != StateQuarantined {
			rates = append(rates, other.rate)
		}
	}
	if warming >= RescueLanes || len(rates) < st.tun.AdmitMin {
		return false
	}
	got := a.commit - max(a.lease.Span.Lo, a.skipUntil)
	elapsed := st.now.Sub(a.header) - a.paused
	if !a.pauseStarted.IsZero() {
		elapsed -= st.now.Sub(a.pauseStarted)
	}
	if r.BodyTime > 0 {
		got, elapsed = r.Read-r.Drain, r.BodyTime
	}
	if elapsed < 2*RateSample || got < NearSize && elapsed < 2*TCPColdRamp && !a.slow {
		return false
	}
	slices.Sort(rates)
	peer := rates[len(rates)/2]
	obs := float64(max(0, got)) / elapsed.Seconds()
	if peer <= 0 || 3*obs >= peer || l.rate <= 0 || 3*l.rate >= peer {
		return false
	}
	if l.node.speed > 0 && 3*l.node.speed < peer {
		return false
	}
	l.lastRedial = st.now
	st.lastRedial = st.now
	l.reopen = true
	l.rate = 0
	l.openingRate = 0
	l.lastBody = time.Time{}
	return true
}

func (a *schedAttempt) measuredStart() int64 {
	// A takeover can re-read a freshly committed prefix before writing. The
	// runtime reports such bytes explicitly through the reserved skip below.
	if !a.preflight {
		return a.lease.Span.Lo
	}
	return a.skipUntil
}

func (st *schedState) handleResult(s *schedSession, a *schedAttempt, r attemptResult, out *[]Effect) {
	p := a.part
	switch r.Kind {
	case resultAuth:
		if !s.authBlocked {
			s.authBlocked = true
			s.authAt = st.now
			s.authSince = st.now
			st.stopUnvalidated(s, out)
		}
	case resultRate:
		if !a.started.Before(st.quotaEpoch) && !st.now.Before(st.coolUntil) && (st.quotaEpoch.IsZero() || st.now.Sub(st.quotaEpoch) >= Recover) {
			st.quotaEpoch = st.now
			st.reqRate = max(st.tun.MinReqRate, st.reqRate/2)
			st.tokens = 0
		}
		st.coolUntil = maxTime(st.coolUntil, st.now.Add(max(RetryBase, r.RetryAfter)))
		if st.nextLifeline.IsZero() || st.quotaEpoch.Equal(st.now) {
			st.nextLifeline = st.now.Add(lifelineInterval)
		}
		st.recoverAt = st.coolUntil.Add(Recover)
	case resultBusiness:
		if p.business.Kind == resultBusiness && p.business.Status == r.Status && p.business.Reason == r.Reason && (differentFamily(p.businessTrack, a.lane.Track) || (!st.otherTrack(a.lane.Track) && p.businessIP != a.lane.IP) || st.onlyNode(a.lane.node)) {
			st.fail(s, r.Status, r.Message, out)
		} else {
			p.business = r
			p.businessTrack = a.lane.Track
			p.businessIP = a.lane.IP
		}
	}
}

func (st *schedState) onTick(out *[]Effect) {
	if st.reqRate < st.tun.ReqRate && !st.now.Before(st.recoverAt) {
		st.reqRate = min(st.tun.ReqRate, st.reqRate+1)
		st.recoverAt = st.now.Add(Recover)
	}
	for _, n := range st.nodes {
		n.advance(st.now)
	}
	for _, s := range st.live {
		if s.detached || s.errStatus != 0 {
			continue
		}
		st.advanceReady(s)
		if s.authBlocked && st.now.Sub(s.authSince) >= AuthLimit {
			st.fail(s, http.StatusBadGateway, "OpenList did not refresh rejected Drive credentials", out)
			continue
		}
		if s.authBlocked && !s.refreshing && !st.now.Before(s.authAt) {
			s.refreshing = true
			*out = append(*out, Effect{Kind: efRefresh, Session: s.id})
		} else if !s.authBlocked && !s.refreshing && s.sent < s.size && (s.linkStale || (!s.linkExpiresAt.IsZero() && s.linkExpiresAt.Sub(st.now) < ProactiveRefreshLead)) && !st.now.Before(s.proactiveRefreshAt) {
			s.refreshing = true
			*out = append(*out, Effect{Kind: efRefresh, Session: s.id})
		}
		if s.sent >= s.size || st.now.Before(st.coolUntil) || (!s.writing.IsZero() && st.now.Sub(s.writing) >= WriterPause) {
			s.lastReady = st.now
		} else if s.ready == s.sent && st.now.Sub(s.lastReady) >= st.tun.StallAbort {
			st.fail(s, http.StatusGatewayTimeout, "upstream made no progress while client needed data", out)
		}
	}
	st.reserveRescueLanes()
	st.watchAttempts(out)
	st.learnCapacity()
	for _, l := range st.lanes {
		if l.retired && !l.busy() && !l.warmBusy {
			*out = append(*out, Effect{Kind: efDropLane, ID: l.ID})
			delete(st.laneByID, l.ID)
		}
	}
	st.lanes = slices.DeleteFunc(st.lanes, func(l *schedLane) bool { return st.laneByID[l.ID] == nil })
}

func maxTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return b
	}
	return a
}
func blend(old, new, w float64) float64 {
	if old <= 0 {
		return new
	}
	return (1-w)*old + w*new
}
