package main

import (
	"fmt"
	"slices"
	"testing"
	"time"
)

type fakeAttempt struct {
	lease                         Lease
	track                         TrackKind
	start, header                 time.Time
	at, wireAt, grant, stop, skip int64
	opened, canceled              bool
	deliveredRate                 float64
	staged, wireBytes             int64
	bodyTime                      time.Duration
}

func (a *fakeAttempt) needsNetwork() bool {
	if a.canceled || a.header.IsZero() {
		return false
	}
	if !a.opened {
		return a.staged < a.lease.BodyProbe
	}
	return a.grant > a.wireAt && a.wireAt >= a.lease.Span.Lo+a.lease.BodyProbe
}

type fakeSession struct {
	want             int64
	sent, reclaimed  int64
	snapshot         sessionSnapshot
	writes           []Span
	seq              int64
	closed, disposed bool
	consumerAt       time.Time
}

type sim struct {
	t          *testing.T
	state      *schedState
	now, epoch time.Time
	lanes      map[uint64]laneSpec
	attempts   map[uint64]*fakeAttempt
	sessions   map[uint64]*fakeSession
	startLog   []struct {
		lease Lease
		at    time.Time
	}
	refreshes, overlaps int
	warmUntil           map[uint64]time.Time
	warmBytes           map[uint64]int64
	freshConn           map[uint64]bool
	onRedial            func(uint64)
	header              func(*sim, *fakeAttempt) (time.Duration, resultKind, time.Duration)
	speed               func(*sim, *fakeAttempt) float64
	capacity            float64
	exact               bool // speed() already accounts for the shared bottleneck
	read                func(*sim, uint64, *fakeSession) int64
}

func newSim(t *testing.T, tun Tunables, roster []laneSpec) *sim {
	epoch := time.Unix(1, 0)
	s := &sim{t: t, state: newSchedState(tun, schedLimits{slots: 40, specs: 8, softTCP: 32, softH4: 16, softH6: 16}), now: epoch, epoch: epoch,
		lanes: make(map[uint64]laneSpec), attempts: make(map[uint64]*fakeAttempt), sessions: make(map[uint64]*fakeSession),
		warmUntil: make(map[uint64]time.Time), warmBytes: make(map[uint64]int64), freshConn: make(map[uint64]bool), capacity: 80 * MiB}
	for _, l := range roster {
		s.lanes[l.ID] = l
	}
	s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		if a.track == TrackTCPv4 {
			return 150 * time.Millisecond, resultOK, 0
		}
		return 75 * time.Millisecond, resultOK, 0
	}
	s.speed = func(_ *sim, _ *fakeAttempt) float64 { return 6 * MiB }
	s.read = func(_ *sim, _ uint64, d *fakeSession) int64 { return d.snapshot.Ready - d.sent }
	s.event(Event{Kind: evRoster, Lanes: roster})
	return s
}

func simLanes(tcp, h3 int) []laneSpec {
	var lanes []laneSpec
	for i := range tcp + h3 {
		track := TrackTCPv4
		if i >= tcp {
			track = TrackH3v4
			if i%2 == 1 {
				track = TrackH3v6
			}
		}
		lanes = append(lanes, laneSpec{ID: uint64(i + 1), IP: fmt.Sprintf("test-%02d", i), Track: track, InitiallyUp: true})
	}
	return lanes
}

func (s *sim) event(e Event) {
	e.At = s.now
	for _, x := range Step(s.state, e) {
		switch x.Kind {
		case efStart:
			a := &fakeAttempt{lease: x.Lease, track: s.lanes[x.Lease.Lane].Track, start: s.now, at: x.Lease.Span.Lo, wireAt: x.Lease.Span.Lo, grant: x.Lease.Span.Lo, stop: x.Lease.Span.Hi}
			for _, other := range s.attempts {
				if a.lease.Lane == other.lease.Lane && other.at < other.stop {
					s.overlaps++
				}
			}
			s.attempts[a.lease.ID] = a
			s.startLog = append(s.startLog, struct {
				lease Lease
				at    time.Time
			}{x.Lease, s.now})
		case efPermit:
			a := s.attempts[x.ID]
			if a == nil || x.To < a.grant || x.To > a.stop || !a.opened {
				s.t.Fatalf("invalid permit: %+v", x)
			}
			a.grant = x.To
			a.skip = x.Skip
			a.at = max(a.at, a.skip)
		case efStopAt:
			a := s.attempts[x.ID]
			if x.To < a.grant || x.To > a.stop {
				s.t.Fatalf("split of already permitted bytes: %+v", x)
			}
			a.stop = x.To
		case efCancel:
			s.attempts[x.ID].canceled = true
		case efPublish:
			d := s.sessions[x.Session]
			if x.Snapshot.Ready < d.snapshot.Ready {
				s.t.Fatal("published offset went backward")
			}
			d.snapshot = x.Snapshot
		case efDispose:
			d := s.sessions[x.Session]
			if d.disposed {
				s.t.Fatal("double disposal")
			}
			d.disposed = true
		case efRefresh:
			s.refreshes++
		case efWarm:
			s.warmUntil[x.ID] = s.now.Add(150 * time.Millisecond)
			s.warmBytes[x.ID] = x.WarmBytes
			if x.Reset {
				s.freshConn[x.ID] = true
				if s.onRedial != nil {
					s.onRedial(x.ID)
				}
			}
		}
	}
	s.check()
}

func (s *sim) open(id uint64, size int64, seek bool) {
	s.sessions[id] = &fakeSession{want: size}
	s.event(Event{Kind: evOpen, Session: id, Size: size, OpenRange: seek})
}

func (s *sim) close(id uint64) {
	d := s.sessions[id]
	if d.closed {
		return
	}
	d.closed = true
	s.event(Event{Kind: evDetach, Session: id, To: d.sent, Reclaimed: d.reclaimed})
}

func (s *sim) check() {
	st := s.state
	if st.permits < 0 || st.resident < 0 || st.backed > st.tun.GlobalResident || st.resident+st.permits > st.backed || st.active > st.lim.slots || st.specs < 0 || st.specs > st.lim.specs {
		s.t.Fatalf("global invariant: q=%d m=%d backing=%d slots=%d spec=%d", st.permits, st.resident, st.backed, st.active, st.specs)
	}
	var resident, permit, backed int64
	var active int
	for _, d := range st.live {
		if d.permit < 0 || d.resident < 0 || d.resident+d.permit > d.backed || d.backed > st.tun.Resident || d.next-d.sent > st.tun.Window || d.sent > d.ready || d.ready > d.next {
			s.t.Fatalf("session invariant: %+v", st.snapshot(d))
		}
		for i, p := range d.parts {
			if p.span.Lo > p.committed || p.committed > p.span.Hi || i > 0 && d.parts[i-1].span.Hi != p.span.Lo {
				s.t.Fatalf("invalid partition %+v", p)
			}
			for _, sid := range []uint64{p.shadow, p.shadow2} {
				if a := st.attempts[sid]; a != nil && a.grant != a.commit {
					s.t.Fatal("multiple writers for one interval")
				}
			}
		}
		if d.openRange && d.next > SeekInitial+SeekFactor*d.sent {
			s.t.Fatal("seek dispatch budget exceeded")
		}
		resident += d.resident
		permit += d.permit
		backed += d.backed
		active += d.active
	}
	if resident != st.resident || permit != st.permits || backed != st.backed || active != st.active || active != len(s.attempts) {
		s.t.Fatal("global and session ledgers disagree")
	}
}

func (s *sim) tick() {
	s.now = s.now.Add(Check)
	if len(s.warmUntil) > 0 {
		wids := make([]uint64, 0, len(s.warmUntil))
		for id := range s.warmUntil {
			wids = append(wids, id)
		}
		slices.Sort(wids)
		for _, id := range wids {
			due := s.warmUntil[id]
			l := s.state.laneByID[id]
			if l == nil || !l.warmBusy {
				delete(s.warmUntil, id)
				delete(s.warmBytes, id)
				continue
			}
			if !s.now.Before(due) {
				wb := s.warmBytes[id]
				delete(s.warmUntil, id)
				delete(s.warmBytes, id)
				s.event(Event{Kind: evWarmDone, ID: id, TTFB: 150 * time.Millisecond, Result: attemptResult{Kind: resultOK, Read: wb}})
			}
		}
	}
	ids := make([]uint64, 0, len(s.attempts))
	for id := range s.attempts {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	var readers int
	for _, a := range s.attempts {
		if a.needsNetwork() {
			readers++
		}
	}
	var progress []progressMark
	for _, id := range ids {
		a := s.attempts[id]
		d := s.sessions[a.lease.Session]
		terminal := func(kind resultKind, after time.Duration) {
			// A terminal event replaces any pending progress publication for it.
			delete(s.attempts, id)
			s.event(Event{Kind: evTerminal, ID: id, Session: a.lease.Session, To: a.at, Result: attemptResult{Kind: kind, RetryAfter: after, Read: a.wireBytes, BodyTime: a.bodyTime}})
		}
		if a.canceled {
			terminal(resultCanceled, 0)
			continue
		}
		if !a.opened && a.header.IsZero() {
			delay, kind, after := s.header(s, a)
			if s.now.Sub(a.start) < delay {
				continue
			}
			if kind != resultOK {
				terminal(kind, after)
				continue
			}
			a.header = s.now
			if a.lease.BodyProbe == 0 {
				a.opened = true
				reused := !s.freshConn[a.lease.Lane]
				delete(s.freshConn, a.lease.Lane)
				s.event(Event{Kind: evHeader, ID: id, TTFB: delay, Reused: reused})
			}
			continue
		}
		if a.needsNetwork() {
			a.bodyTime += Check
		}
		// Model credit-gated reads and a shared bottleneck. Every committed byte
		// is represented by its source offset and checked before delivery.
		rate := min(s.speed(s, a), s.capacity/float64(max(1, readers)))
		if s.exact {
			rate = s.speed(s, a)
		}
		quota := int64(rate * Check.Seconds())
		if !a.opened {
			need := a.lease.BodyProbe
			n := min(need-a.staged, quota)
			a.staged += n
			a.wireBytes += n
			if a.staged >= need {
				a.opened = true
				reused := !s.freshConn[a.lease.Lane]
				delete(s.freshConn, a.lease.Lane)
				s.event(Event{Kind: evHeader, ID: id, TTFB: a.header.Sub(a.start), Reused: reused})
			}
			continue
		}
		available := max(0, a.grant-a.wireAt)
		var n int64
		if end := a.lease.Span.Lo + a.lease.BodyProbe; a.wireAt < end {
			n = min(available, end-a.wireAt)
		} else {
			n = min(available, quota)
			a.wireBytes += n
		}
		a.wireAt += n
		to := min(a.stop, a.wireAt)
		if to > a.at {
			for _, written := range d.writes {
				if a.at < written.Hi && written.Lo < to {
					s.t.Fatalf("duplicate publish %d-%d overlaps %v", a.at, to, written)
				}
			}
			d.writes = append(d.writes, Span{a.at, to})
			a.at = to
			progress = append(progress, progressMark{ID: id, To: to, At: s.now})
		}
		if a.at >= a.stop && a.wireAt >= a.stop {
			terminal(resultOK, 0)
		}
	}
	s.event(Event{Kind: evTick, Progress: progress})
	for id := uint64(1); id <= uint64(len(s.sessions)); id++ {
		d := s.sessions[id]
		if d.closed {
			continue
		}
		if d.snapshot.Closed {
			s.t.Fatalf("session %d failed at %v: %s delivered=%d", id, s.now.Sub(s.epoch), d.snapshot.Message, d.sent)
		}
		n := min(d.snapshot.SendLimit-d.sent, s.read(s, id, d))
		if n > 0 {
			d.seq += n
			d.sent += n
			d.reclaimed = blockStart(d.sent)
			s.event(Event{Kind: evConsumer, Session: id, To: d.sent, Reclaimed: d.reclaimed, WritingSince: d.consumerAt})
			d.consumerAt = time.Time{}
		}
		if d.sent == d.want {
			s.close(id)
		}
	}
	for id := uint64(1); id <= uint64(len(s.sessions)); id++ {
		if s.sessions[id].disposed && s.state.sessions[id] != nil {
			s.event(Event{Kind: evDisposed, Session: id})
		}
	}
}

func (s *sim) run(limit time.Duration) {
	for until := s.now.Add(limit); s.now.Before(until) && len(s.state.sessions) > 0; {
		s.tick()
	}
	if len(s.state.sessions) > 0 {
		s.t.Fatalf("did not finish in %s; %+v", limit, s.state.snapshot(s.state.live[0]))
	}
	if len(s.attempts) > 0 || s.state.backed != 0 || s.state.permits != 0 || s.state.resident != 0 {
		s.t.Fatal("resources leaked on shutdown")
	}
	for _, d := range s.sessions {
		if d.seq != d.sent || !d.disposed {
			s.t.Fatal("delivery skipped or close failed")
		}
		spans := slices.Clone(d.writes)
		slices.SortFunc(spans, func(a, b Span) int {
			if a.Lo < b.Lo {
				return -1
			}
			if a.Lo > b.Lo {
				return 1
			}
			return 0
		})
		cursor := int64(0)
		for _, p := range spans {
			if p.Lo != cursor {
				break
			}
			cursor = p.Hi
		}
		if cursor < d.sent {
			s.t.Fatal("delivered bytes without verified source offsets")
		}
	}
	// Bounds attempts even in failure scenarios. A tick never spins until a
	// lane or request token becomes available.
	if len(s.startLog) > s.state.tun.RequestBurst+int(s.now.Sub(s.epoch).Seconds()*s.state.tun.ReqRate)+1 {
		s.t.Fatal("request limiter exceeded")
	}
}

func TestSchedulerSimulation(t *testing.T) {
	const size = 64 * MiB
	tt := []struct {
		name string
		run  func(*testing.T, *sim)
	}{
		{"healthy_fast_start_and_steady", func(t *testing.T, s *sim) {
			// astra prototype: ranges are larger, so one wave covers 64 MiB and
			// no connection needs a successor. Use a size that reaches steady state.
			const size = 320 * MiB
			s.open(1, size, false)
			if len(s.startLog) < 8 {
				t.Fatal("initial wave too small")
			}
			s.run(8 * time.Second)
			if s.overlaps == 0 || s.sessions[1].sent != size {
				t.Fatal("healthy fast download failed to overlap on the same lane")
			}
		}},
		{"all_h3_down", func(t *testing.T, s *sim) {
			base := s.header
			s.header = func(s *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
				if a.track != TrackTCPv4 {
					return 3 * time.Second, resultTransport, 0
				}
				return base(s, a)
			}
			s.open(1, size, false)
			s.run(20 * time.Second)
			if s.sessions[1].sent != size {
				t.Fatal("TCP did not close prefix gaps")
			}
		}},
		{"low_latency_poison_ip", func(t *testing.T, s *sim) {
			var poison uint64
			base := s.header
			s.header = func(s *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
				if a.lease.Lane == poison {
					return 25 * time.Millisecond, resultOK, 0
				}
				return base(s, a)
			}
			s.speed = func(_ *sim, a *fakeAttempt) float64 {
				if a.lease.Lane == poison {
					return .05 * MiB
				}
				return 7 * MiB
			}
			s.open(1, size, false)
			// Poison the connection actually assigned a substantial primary range;
			// the ordering of lanes chosen for the first wave is policy-dependent.
			for _, attempt := range s.startLog {
				if !attempt.lease.Hedge && attempt.lease.Span.Len() >= MiB {
					poison = attempt.lease.Lane
					break
				}
			}
			if poison == 0 {
				t.Fatal("no body lane available for failure injection")
			}
			s.run(20 * time.Second)
			if s.sessions[1].snapshot.Takeovers+s.sessions[1].snapshot.Splits == 0 {
				t.Fatal("poison IP never rescued")
			}
		}},
		{"stalled_frontier", func(t *testing.T, s *sim) {
			s.speed = func(_ *sim, a *fakeAttempt) float64 {
				if a.lease.Span.Lo == 0 && !a.lease.Hedge && a.at > 0 {
					return 0
				}
				return 6 * MiB
			}
			s.open(1, size, false)
			s.run(15 * time.Second)
			if s.sessions[1].sent != size || s.sessions[1].snapshot.Takeovers == 0 {
				t.Fatal("stalled download did not take over")
			}
		}},
		{"all_isolated_recover", func(t *testing.T, s *sim) {
			for _, node := range s.state.nodes {
				node.state = StateQuarantined
				node.until = s.now.Add(time.Second)
			}
			s.open(1, size, false)
			if len(s.attempts) != 0 {
				t.Fatal("made an immediate attempt while isolated")
			}
			s.run(12 * time.Second)
		}},
		{"401_stale_generation", func(t *testing.T, s *sim) {
			base := s.header
			s.header = func(s *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
				if a.lease.Generation == 1 {
					return 75 * time.Millisecond, resultAuth, 0
				}
				return base(s, a)
			}
			s.open(1, size, false)
			sentRefreshes := 0
			for sentRefreshes < 3 && s.now.Sub(s.epoch) < 4*time.Second {
				s.tick()
				if s.refreshes > sentRefreshes {
					sentRefreshes++
					s.event(Event{Kind: evLink, Session: 1, LinkChanged: sentRefreshes == 3})
				}
			}
			if sentRefreshes != 3 {
				t.Fatal("401 not requeried")
			}
			for _, start := range s.startLog {
				if start.lease.Generation == 1 && start.at.Sub(s.epoch) > 75*time.Millisecond {
					t.Fatal("reused stale link")
				}
			}
			s.run(10 * time.Second)
		}},
		{"429_retry_after", func(t *testing.T, s *sim) {
			base := s.header
			s.header = func(s *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
				if a.lease.ID == 1 {
					return 75 * time.Millisecond, resultRate, time.Second
				}
				return base(s, a)
			}
			s.open(1, size, false)
			for range 20 {
				s.tick()
			}
			if s.state.reqRate != s.state.tun.ReqRate/2 || s.state.coolUntil.Before(s.epoch.Add(time.Second)) {
				t.Fatal("AIMD or Retry-After failed")
			}
			for _, start := range s.startLog {
				if start.at.After(s.epoch.Add(75 * time.Millisecond)) {
					t.Fatal("dispatched during Retry-After")
				}
			}
			s.run(12 * time.Second)
		}},
		{"slow_line", func(t *testing.T, s *sim) {
			s.capacity = 5 * MiB
			s.speed = func(_ *sim, a *fakeAttempt) float64 { return float64(1+a.lease.Lane%3) * MiB }
			s.open(1, size, false)
			s.run(35 * time.Second)
		}},
		{"client_limited_paused_resumed", func(t *testing.T, s *sim) {
			s.read = func(s *sim, id uint64, d *fakeSession) int64 {
				elapsed := s.now.Sub(s.epoch)
				if elapsed > time.Second && elapsed < 2*time.Second {
					if d.consumerAt.IsZero() && d.snapshot.Ready > d.sent {
						d.consumerAt = s.now
						s.event(Event{Kind: evConsumer, Session: id, ID: 1, To: d.sent, Reclaimed: d.reclaimed, WritingSince: s.now})
					}
					return 0
				}
				if elapsed < 3*time.Second {
					return 128 << 10
				}
				return d.snapshot.Ready - d.sent
			}
			s.open(1, size, false)
			s.run(16 * time.Second)
		}},
		{"open_range_seek_and_probe_cancel", func(t *testing.T, s *sim) {
			s.read = func(_ *sim, _ uint64, _ *fakeSession) int64 { return 0 }
			s.open(1, size, true)
			for range 20 {
				s.tick()
			}
			if s.state.sessions[1].unique > 16*MiB {
				t.Fatal("probe read beyond risk budget")
			}
			s.close(1)
			s.run(time.Second)
			s.read = func(_ *sim, _ uint64, d *fakeSession) int64 { return d.snapshot.Ready - d.sent }
			s.open(2, size, true)
			s.run(12 * time.Second)
		}},
		{"two_session_fairness", func(t *testing.T, s *sim) {
			s.open(1, size, false)
			s.open(2, size, false)
			for range 40 {
				s.tick()
			}
			if s.sessions[1].sent == 0 || s.sessions[2].sent == 0 {
				t.Fatal("one session starved")
			}
			s.run(16 * time.Second)
		}},
	}
	for _, tc := range tt {
		t.Run(tc.name, func(t *testing.T) {
			tun := defaults()
			tun.StartupSlots = 16
			tun.Resident = 32 * MiB
			tun.GlobalResident = 48 * MiB
			tun.TCPHeader = 150 * time.Millisecond
			tun.H3Header = 75 * time.Millisecond
			tc.run(t, newSim(t, tun, simLanes(18, 8)))
		})
	}
}
