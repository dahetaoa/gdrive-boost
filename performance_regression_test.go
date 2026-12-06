package main

import (
	"testing"
	"time"
)

func TestFrontierRescueAtFullNormalConcurrency(t *testing.T) {
	tun := defaults()
	tun.ReqRate = 64
	tun.TCPHeader = 1200 * time.Millisecond
	tun.H3Header = 450 * time.Millisecond
	s := newSim(t, tun, simLanes(34, 4))
	s.state.lim = schedLimits{slots: 40, specs: 8, softTCP: 32, softH4: 8, softH6: 8}
	s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		if a.track == TrackTCPv4 {
			return tun.TCPHeader, resultOK, 0
		}
		return tun.H3Header, resultOK, 0
	}
	s.speed = func(_ *sim, a *fakeAttempt) float64 {
		if a.lease.Span.Lo == 0 && !a.canceled && a.at > 0 && a.lease.ID <= 2 {
			return 0
		}
		return 8 * MiB
	}
	s.open(1, 256*MiB, false)
	saturated := false
	for until := s.now.Add(3 * time.Second); s.now.Before(until) && s.sessions[1].sent < MiB; {
		s.tick()
		if s.state.active-s.state.specs >= 30 {
			saturated = true
		}
	}
	d := s.sessions[1]
	if !saturated || d.snapshot.Takeovers == 0 || d.sent < MiB {
		t.Fatalf("frontier did not recover under a full normal wave: active=%d sent=%d takeovers=%d", s.state.active, d.sent, d.snapshot.Takeovers)
	}
	s.run(35 * time.Second)
}

func TestRollingCreditRefillsBeforeExhaustion(t *testing.T) {
	tun := defaults()
	tun.PrefixMax = 2 * MiB
	tun.StartupSlots = 62
	s := newSim(t, tun, simLanes(64, 0))
	s.state.lim.slots, s.state.lim.softTCP = 80, 64
	s.open(1, 128*MiB, false)
	var a *fakeAttempt
	for _, x := range s.attempts {
		if x.lease.Span.Len() > 3*MiB && (a == nil || x.lease.ID < a.lease.ID) {
			a = x
		}
	}
	if a == nil || a.lease.Span.Len() < 2*MiB {
		t.Fatalf("expected a concurrently assigned non-frontier body: %+v", a)
	}
	a.opened = true
	s.event(Event{Kind: evHeader, ID: a.lease.ID, TTFB: time.Second})
	orig := a.grant
	to := orig - MinSize/4
	if to <= a.at || orig >= a.stop {
		t.Fatalf("expected a partial rolling grant: %d to %d, stop %d", a.at, orig, a.stop)
	}
	s.now = s.now.Add(RateSample)
	s.event(Event{Kind: evTick, Progress: []progressMark{{ID: a.lease.ID, To: to, At: s.now}}})
	if a.grant <= orig {
		t.Fatalf("permit not replenished before exhaustion: %d <= %d", a.grant, orig)
	}
	s.close(1)
	s.run(time.Second)
}

func TestDispatchCapacityAccountsForIndependentDemand(t *testing.T) {
	tun := defaults()
	// Exercise spare capacity rather than a pool already at its hard ceiling.
	tun.StartupSlots = 32
	s := newSim(t, tun, simLanes(50, 0))
	s.state.lim.slots = 64
	s.open(1, 512*MiB, false)
	a := s.state.sessions[1]
	single := s.state.sessionSlots(a, 1)
	s.open(2, 512*MiB, false)
	b := s.state.sessions[2]
	two := s.state.sessionSlots(a, 2) + s.state.sessionSlots(b, 2)
	if two <= single {
		t.Fatalf("two demanders received %d lanes versus %d for one", two, single)
	}
	b.backpressure = true
	b.consumerRate = 2 * MiB
	b.ready = b.sent + 2*MiB
	if st := s.state.sessionSlots(a, 2); st < single {
		t.Fatalf("slow session retained idle capacity: fast session target %d < %d", st, single)
	}
}

func TestCapacityProbeRequiresUsableCredit(t *testing.T) {
	tun := defaults()
	tun.StartupSlots = 32 // the test roster has room for a larger probe
	s := newSim(t, tun, simLanes(48, 0))
	s.state.lim = schedLimits{slots: 64, specs: 8, softTCP: 48}
	s.open(1, 512*MiB, false)
	st := s.state
	initial := st.laneLimit()
	st.rateAt = s.now
	st.learnAt = s.now
	st.now = st.now.Add(LearnPeriod)
	st.rateBytes = 120 * MiB
	st.resident = 64 * MiB
	st.learnCapacity()
	if n := st.laneLimit(); n != initial {
		t.Fatalf("expanded target while all body credit was exhausted: %d", n)
	}
	st.now = st.now.Add(LearnPeriod)
	st.rateBytes = 160 * MiB
	st.permits = 32 * MiB
	st.learnCapacity()
	if n := st.laneLimit(); n <= initial {
		t.Fatalf("available body credit produced no exploration: %d", n)
	}
}

func TestConsumerDoesNotThrottleAnEmptyPrefix(t *testing.T) {
	s := newSim(t, defaults(), simLanes(8, 0))
	s.open(1, 128*MiB, true)
	d := s.state.sessions[1]
	d.backpressure = true
	d.consumerRate = 10 * MiB
	d.ready = d.sent
	s.state.consume(d, Event{Kind: evConsumer, At: s.now, To: d.sent, Waiting: true}, new([]Effect))
	if d.backpressure || s.state.readyFor(d) {
		t.Fatal("an empty prefix was incorrectly classified as client-limited")
	}
	d.ready = d.sent + 10*MiB
	if !s.state.readyFor(d) {
		t.Fatal("a full second of downstream demand was not recognized")
	}
}

func TestHTTP2WindowAdaptsToBandwidthDelayProduct(t *testing.T) {
	tun := defaults()
	for _, tc := range []struct {
		rate float64
		rtt  time.Duration
		want int
	}{
		{5 * MiB, 0, tun.H2Floor},
		{6 * MiB, 125 * time.Millisecond, 1536 << 10},
		{25 * MiB, 200 * time.Millisecond, tun.H2Stream},
	} {
		if got := receiveWindow(tun, tc.rate, tc.rtt); got != tc.want {
			t.Fatalf("rate %v RTT %v: window %d, want %d", tc.rate, tc.rtt, got, tc.want)
		}
	}
	limited := float64(512<<10) / (.2 * MiB)
	measured := float64(receiveWindow(tun, 6*MiB, 200*time.Millisecond)) / (.2 * MiB)
	if limited >= 6 || measured < 6 {
		t.Fatalf("incorrect BDP behaviour: narrow=%g adaptive=%g MiB/s", limited, measured)
	}
}
