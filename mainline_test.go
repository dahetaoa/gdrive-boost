package main

import (
	"testing"
	"time"
)

// Helpers that drive Step directly, without the simulator's attempt model.
type stateRig struct {
	t   *testing.T
	st  *schedState
	now time.Time
}

func newRig(t *testing.T, tun Tunables, roster []laneSpec) *stateRig {
	r := &stateRig{t: t, st: newSchedState(tun, schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}), now: time.Unix(1, 0)}
	r.step(Event{Kind: evRoster, Lanes: roster})
	return r
}

func (r *stateRig) step(e Event) []Effect {
	e.At = r.now
	return Step(r.st, e)
}

func (r *stateRig) advance(d time.Duration) { r.now = r.now.Add(d) }

func starts(effects []Effect) (out []Lease) {
	for _, e := range effects {
		if e.Kind == efStart {
			out = append(out, e.Lease)
		}
	}
	return
}

func (r *stateRig) owner(p *interval) *schedAttempt { return r.st.attempts[p.owner] }

// A stream queued behind another body on the same connection must not starve
// when that body is farther from the client or is itself paused: this used to
// freeze a download with the client-facing range waiting on a paused far body.
func TestHeadNeverWaitsBehindFartherBody(t *testing.T) {
	tun := defaults()
	r := newRig(t, tun, simLanes(4, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})
	st := r.st
	s := st.sessions[1]
	if len(s.parts) < 2 {
		t.Fatalf("expected an initial wave, got %d parts", len(s.parts))
	}
	head, far := s.parts[0], s.parts[len(s.parts)-1]
	old, farOwner := r.owner(head), r.owner(far)
	if old == nil || farOwner == nil || old.lane == farOwner.lane {
		t.Fatal("expected distinct owners for the first and last range")
	}
	// The far body has headers; the first owner fails and the range is retried
	// as a lagged stream on the far body's connection.
	r.step(Event{Kind: evHeader, ID: farOwner.lease.ID, TTFB: time.Second, Reused: true})
	r.step(Event{Kind: evTerminal, ID: old.lease.ID, To: head.span.Lo, Result: attemptResult{Kind: resultTransport}})
	if head.owner != 0 {
		// A hedge may have been promoted; release it too so the retry is ours.
		for id := range map[uint64]bool{head.owner: true, head.shadow: true} {
			if a := st.attempts[id]; a != nil {
				r.step(Event{Kind: evTerminal, ID: id, To: head.span.Lo, Result: attemptResult{Kind: resultTransport}})
			}
		}
	}
	var out []Effect
	lagged := st.start(s, head, farOwner.lane, false, false, &out)
	if farOwner.lane.active[1] != lagged {
		t.Fatal("retry was not queued behind the far body")
	}
	r.step(Event{Kind: evHeader, ID: lagged.lease.ID, TTFB: time.Second, Reused: true})
	if lagged.grant <= lagged.commit {
		t.Fatalf("client-facing range got no read credit behind a farther body: grant=%d commit=%d", lagged.grant, lagged.commit)
	}
}

// The range the client is waiting on is replaced even when the allowance for
// duplicate reads is spent; and its current writer keeps its credit meanwhile.
func TestFrontierTakeoverIgnoresDuplicateBudget(t *testing.T) {
	tun := defaults()
	r := newRig(t, tun, simLanes(48, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})
	st := r.st
	s := st.sessions[1]
	head := s.parts[0]
	if sh := st.attempts[head.shadow]; sh != nil {
		r.step(Event{Kind: evTerminal, ID: sh.lease.ID, To: head.span.Lo, Result: attemptResult{Kind: resultCanceled}})
	}
	a := r.owner(head)
	r.step(Event{Kind: evHeader, ID: a.lease.ID, TTFB: 100 * time.Millisecond, Reused: true})
	if a.grant <= a.commit {
		t.Fatal("frontier writer has no credit")
	}
	// One other connection is free and has recently carried a body.
	var spare *schedLane
	for _, l := range st.lanes {
		if !l.busy() && l.IP != a.lane.IP {
			spare = l
			break
		}
	}
	if spare == nil {
		for _, l := range st.lanes {
			if l != a.lane && l.IP != a.lane.IP {
				for _, x := range l.active {
					if x != nil {
						r.step(Event{Kind: evTerminal, ID: x.lease.ID, To: x.commit, Result: attemptResult{Kind: resultCanceled}})
					}
				}
				spare = l
				break
			}
		}
	}
	spare.rate, spare.lastBody, spare.ready = 8*MiB, r.now, true
	s.dupBytes = 1 << 40 // allowance exhausted
	r.advance(time.Second)
	a.lastProgress = r.now.Add(-time.Second)
	granted := a.grant
	effects := r.step(Event{Kind: evTick})
	if head.shadow == 0 {
		t.Fatalf("silent frontier was not given a replacement; starts=%v rescue=%v tokens=%.1f active=%d specs=%d", starts(effects), s.rescue, st.tokens, st.active, st.specs)
	}
	if sh := st.attempts[head.shadow]; sh == nil || !sh.preflight {
		t.Fatal("replacement is not an armed takeover")
	}
	if a.grant < granted || a.canceled {
		t.Fatal("writer lost its credit while the replacement header is in flight")
	}
}

// A slow body is handed to another connection only if that one has recently
// carried a body itself; node priors are not evidence.
func TestRescueRequiresProvenReplacement(t *testing.T) {
	tun := defaults()
	r := newRig(t, tun, simLanes(40, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 1024 * MiB})
	st := r.st
	s := st.sessions[1]
	st.capRate = 100 * MiB
	// Pick a range well away from the client and make its body slow.
	var p *interval
	for _, x := range s.parts {
		if x.span.Lo >= 32*MiB && x.span.Len() >= 4*MiB && st.attempts[x.owner] != nil {
			p = x
			break
		}
	}
	if p == nil {
		t.Skip("initial wave has no large far range")
	}
	a := r.owner(p)
	r.step(Event{Kind: evHeader, ID: a.lease.ID, TTFB: time.Second, Reused: true})
	a.lane.lastBody = r.now // not cold: judged on its rate
	// Deliver a trickle for two seconds.
	for i := 0; i < 8; i++ {
		r.advance(250 * time.Millisecond)
		to := a.commit + 16<<10
		r.step(Event{Kind: evProgress, Progress: []progressMark{{ID: a.lease.ID, To: to, At: r.now}}})
	}
	s.sent = 1 // not the simultaneous first wave
	before := s.splits + s.takeovers
	shadow := p.shadow
	r.step(Event{Kind: evTick})
	if s.splits+s.takeovers != before || p.shadow != shadow {
		t.Fatal("slow body was moved to a connection that has never carried one")
	}
	// Now one idle connection on another IP is proven and hot.
	var proven *schedLane
	for _, l := range st.lanes {
		if !l.busy() && l.IP != a.lane.IP && !l.reserved {
			proven = l
			break
		}
	}
	if proven == nil {
		t.Skip("no idle lane left in this layout")
	}
	proven.rate, proven.lastBody, proven.ready = 12*MiB, r.now, true
	st.tokens = 10
	r.step(Event{Kind: evTick})
	if s.splits == 0 && p.shadow == shadow {
		t.Fatal("slow far body was not repaired although a proven connection is idle")
	}
}

// The steady-state range size keeps the planned rate inside the request
// budget, and a slow connection gets proportionally less.
func TestRangeSizeFollowsRequestBudgetAndLaneRate(t *testing.T) {
	tun := defaults()
	r := newRig(t, tun, simLanes(120, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 4096 * MiB})
	st := r.st
	s := st.sessions[1]
	st.capRate = 150 * MiB
	st.learnedSlots = 80
	s.opened = r.now.Add(-time.Minute) // past the ramp
	s.sent = 64 * MiB
	s.ready = s.sent
	st.readers = 40
	for _, rate := range []float64{4 * MiB, 2 * MiB} {
		l := st.lanes[0]
		l.rate = rate
		s.chunks = 100
		s.attempts = 125
		want := int64(rate * 2.5)
		if size := st.cruiseSize(l, s); size != want {
			t.Fatalf("rate %.0f: got %d want %d", rate, size, want)
		}
	}
}

// A window edge that advances by a sliver must not cost a request.
func TestNoRequestForWindowSliver(t *testing.T) {
	tun := defaults()
	r := newRig(t, tun, simLanes(120, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 4096 * MiB})
	st := r.st
	s := st.sessions[1]
	st.capRate = 150 * MiB
	st.learnedSlots = 80
	s.opened = r.now.Add(-time.Minute)
	for _, l := range st.lanes {
		l.rate, l.lastBody = 30*MiB, r.now
	}
	s.sent = 64 * MiB
	s.ready = s.sent
	st.tokens = 40
	var out []Effect
	for st.dispatchOne(s, 1, &out) && st.tokens > 2 {
	}
	// The window is now full up to less than one range. Let the client take 300 KiB.
	edge := s.next
	s.sent += 300 << 10
	s.ready = s.sent
	st.tokens = 40
	n := len(s.parts)
	for st.dispatchOne(s, 1, &out) && len(s.parts) < n+4 {
	}
	for _, p := range s.parts[n:] {
		if p.span.Lo >= edge && p.span.Len() < MinChunk {
			t.Fatalf("a %d KiB sliver was requested at the window edge", p.span.Len()>>10)
		}
	}
}

// Cold QUIC connections are kept out of steady ranges while a TCP track
// exists, and carry everything when it does not.
func TestColdQUICStaysOutOfSteadyRanges(t *testing.T) {
	tun := defaults()
	pick := func(tcp, h3 int) TrackKind {
		r := newRig(t, tun, simLanes(tcp, h3))
		r.step(Event{Kind: evOpen, Session: 1, Size: 4096 * MiB})
		st := r.st
		s := st.sessions[1]
		// Free every connection (with dispatch held), then occupy all TCP ones
		// so only QUIC is idle.
		st.coolUntil = r.now.Add(time.Hour)
		for id, a := range st.attempts {
			r.step(Event{Kind: evTerminal, ID: id, To: a.commit, Result: attemptResult{Kind: resultCanceled}})
		}
		s.sent, s.ready = 64*MiB, 64*MiB
		s.startupDone = true
		for _, l := range st.lanes {
			if l.Track == TrackTCPv4 {
				l.warmBusy = true
			}
		}
		l := st.choose(s, nil, 512*MiB, false, false, "")
		if l == nil {
			return ""
		}
		return l.Track
	}
	if tr := pick(8, 8); tr != "" {
		t.Fatalf("a cold %s connection was chosen for a steady range although TCP exists", tr)
	}
	if tr := pick(0, 8); tr == "" || tr == TrackTCPv4 {
		t.Fatalf("QUIC-only roster must still be used, got %q", tr)
	}
}

// The TCP copy of a start-up range stays armed after the QUIC header wins and
// takes the range over when its own header lands; the slow QUIC node is not
// punished for it.
func TestTCPPrefixSurvivesCrawlingQUIC(t *testing.T) {
	tun := defaults()
	s := newSim(t, tun, simLanes(18, 8))
	s.speed = func(_ *sim, a *fakeAttempt) float64 {
		if a.track != TrackTCPv4 {
			return 64 << 10 // cold QUIC body
		}
		return 6 * MiB
	}
	s.open(1, 64*MiB, false)
	head := s.state.sessions[1].parts[0]
	if owner := s.state.attempts[head.owner]; owner.lane.Track != TrackTCPv4 || head.shadow == 0 {
		t.Fatal("cold head lacks TCP reader or QUIC race")
	}
	for s.now.Sub(s.epoch) < 3*time.Second && !s.sessions[1].closed {
		s.tick()
	}
	if s.sessions[1].sent <= head.span.Hi {
		t.Fatal("crawling QUIC stalled TCP prefix")
	}
	for _, n := range s.state.nodes {
		if n.key.Track != TrackTCPv4 && n.state == StateQuarantined {
			t.Fatalf("QUIC node %s was quarantined by a start-up takeover", n.key.IP)
		}
	}
	s.run(30 * time.Second)
}
