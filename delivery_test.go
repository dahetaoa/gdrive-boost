package main

import (
	"testing"
	"time"
)

func TestDeliveryReservesContiguousBytesAcrossAGap(t *testing.T) {
	st := newSchedState(defaults(), schedLimits{})
	st.now = time.Unix(1, 0)
	st.capRate = 20 * MiB
	s := &schedSession{size: 1024 * MiB, target: 4, opened: st.now.Add(-time.Minute), activeTCP: 4}
	st.live = []*schedSession{s}

	s.ready = MiB
	st.advanceDelivery(s)
	if s.sendLimit != s.ready {
		t.Fatal("first bytes delayed")
	}

	s.sent = 32 * MiB
	s.opened = st.now
	s.ready = s.sent + 2*MiB
	st.advanceDelivery(s)
	if s.sendLimit != s.ready {
		t.Fatal("paced an unstalled stream")
	}
	s.sent = 300 * MiB
	s.opened = st.now.Add(-time.Minute)
	s.sendLimit = s.sent
	s.ready = s.sent + 16*MiB
	for range 10 {
		st.now = st.now.Add(25 * time.Millisecond)
		st.advanceDelivery(s)
		if s.sendLimit <= s.sent || s.sendLimit >= s.ready {
			t.Fatalf("reserve failed to bridge a stationary frontier: limit %d, sent %d, ready %d", s.sendLimit, s.sent, s.ready)
		}
		s.sent = s.sendLimit
	}

	s.ready = s.sent
	st.now = st.now.Add(time.Second)
	st.advanceDelivery(s)
	if s.sendLimit != s.sent {
		t.Fatal("delivery crossed a hole")
	}
	s.ready += 8 * MiB
	st.now = st.now.Add(Check)
	st.advanceDelivery(s)
	if s.sendLimit >= s.ready {
		t.Fatal("stalled time accumulated as send credit")
	}
	s.backpressure = true
	st.advanceDelivery(s)
	if s.sendLimit != s.ready {
		t.Fatal("slow client was paced a second time")
	}
	s.backpressure = false
	s.ready = s.size
	st.advanceDelivery(s)
	if s.sendLimit != s.size {
		t.Fatal("completed tail was throttled")
	}
}

func TestReadHorizonCountsMissingBytes(t *testing.T) {
	tun := defaults()
	tun.AdmitMin = 1
	r := newRig(t, tun, simLanes(8, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})
	st := r.st
	s := st.sessions[1]
	// Populate a small gap, a fully buffered island and a fresh reader. Each
	// test owns a fresh state, so no worker can observe the synthetic layout.
	head, island, tail := s.parts[0], s.parts[1], s.parts[2]
	head.span, head.committed = Span{0, MiB}, 0
	island.span, island.committed = Span{MiB, 41 * MiB}, 41*MiB
	tail.span, tail.committed = Span{41 * MiB, 45 * MiB}, 41*MiB
	s.parts = s.parts[:3]
	for _, p := range s.parts {
		a := r.owner(p)
		a.header, a.commit, a.grant, a.stop = st.now, p.committed, p.committed, p.span.Hi
	}
	s.opened = st.now.Add(-time.Minute)
	st.capRate = 10 * MiB
	var out []Effect
	st.grant(&out)
	a := r.owner(tail)
	if a.grant <= a.commit {
		t.Fatal("a completed island consumed the read horizon")
	}
}

func TestBackpressureCapsContiguousFrontierCredit(t *testing.T) {
	r := newRig(t, defaults(), simLanes(8, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})
	st := r.st
	s := st.sessions[1]
	s.backpressure, s.consumerRate = true, 2*MiB
	// Downstream is still consuming the contiguous prefix. The next writer
	// at Ready must obey the same client horizon as any distant writer.
	p := s.parts[0]
	p.span, p.committed = Span{0, 32 * MiB}, 8*MiB
	s.ready = p.committed
	a := r.owner(p)
	a.header, a.commit, a.grant, a.stop = st.now, p.committed, p.committed, p.span.Hi
	s.parts = s.parts[:1]
	var out []Effect
	st.grant(&out)
	if a.grant != a.commit {
		t.Fatal("frontier bypassed a slow consumer's credit limit")
	}
	s.sent = s.ready
	st.grant(&out)
	if a.grant <= a.commit {
		t.Fatal("credit failed to resume after consumer drained")
	}
}

func TestRescueCanBorrowParkedMultiplexedConnection(t *testing.T) {
	r := newRig(t, defaults(), simLanes(4, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})
	st := r.st
	s := st.sessions[1]
	head := r.owner(s.parts[0])
	far := r.owner(s.parts[len(s.parts)-1])
	if far == head || far.lane == head.lane {
		t.Fatal("expected distinct initial streams")
	}
	for _, l := range st.lanes {
		if l != far.lane && l != head.lane {
			l.retired = true
		}
	}
	far.header = st.now
	far.lane.rate = 8 * MiB
	far.lane.lastBody = st.now
	if got := st.rescueLane(s, head, true, true, MiB); got != far.lane {
		t.Fatal("parked far stream prevented an urgent takeover on the idle body channel")
	}
	far.lane.h1 = true
	if got := st.rescueLane(s, head, true, true, MiB); got != nil {
		t.Fatal("assigned a second concurrent request to HTTP/1")
	}
	far.lane.h1 = false
	far.grant = far.commit + MiB
	if got := st.rescueLane(s, head, true, true, MiB); got != nil {
		t.Fatal("borrowed a connection that was actively reading")
	}
}

func TestConfiguredTCPUnavailableH3Finishes(t *testing.T) {
	s := newSim(t, defaults(), simLanes(18, 8))
	header := s.header
	s.header = func(s *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		if a.track == TrackTCPv4 {
			return 2 * time.Second, resultTransport, 0
		}
		return header(s, a)
	}
	s.open(1, 128*MiB, false)
	s.run(30 * time.Second)
}
