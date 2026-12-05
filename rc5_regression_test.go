package main

import (
	"fmt"
	"testing"
	"time"
)

// Problem 1 reproduction:
// Across 12 consecutive downloads separated by 60s idle intervals, 11 normal
// TCP nodes carry fast bodies (6 MiB/s) while ~12% of their requests have
// response headers above p90 (1.65s vs 0.95s), and 1 TCP node hangs in
// handshake for 4s without ever carrying a body. Normal nodes must not be
// degraded or have their NodeRate decayed, while the hung node must be
// penalized and remembered.
func TestColdRoundsWithP90HeaderTailKeepHealthyNodesAndRememberHungNode(t *testing.T) {
	tun := defaults()
	roster := simLanes(48, 0)
	for i := range roster {
		roster[i].IP = fmt.Sprintf("10.0.0.%d", i%12+1)
	}
	hungIP := "10.0.0.12"
	for i := range roster {
		if roster[i].IP == hungIP {
			roster[i].InitiallyUp = false
		}
	}
	s := newSim(t, tun, roster)
	s.state.lim = schedLimits{slots: 96, specs: 24, softTCP: 48}
	s.capacity = 120 * MiB
	s.exact = true
	s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		ip := s.lanes[a.lease.Lane].IP
		if ip == hungIP {
			return DialTimeout, resultTransport, 0
		}
		if a.lease.ID%8 == 3 {
			return 1650 * time.Millisecond, resultOK, 0
		}
		return 950 * time.Millisecond, resultOK, 0
	}
	s.speed = func(_ *sim, _ *fakeAttempt) float64 {
		return 6 * MiB
	}

	for round := 1; round <= 12; round++ {
		id := uint64(round)
		s.open(id, 64*MiB, false)
		start := s.now
		for !s.sessions[id].closed && s.now.Sub(start) < 15*time.Second {
			s.tick()
		}
		if !s.sessions[id].closed {
			t.Fatalf("round %d did not finish", round)
		}
		// Advance 60s idle between downloads (connections go cold).
		s.tick()
		s.now = s.now.Add(60 * time.Second)
		s.event(Event{Kind: evTick})
		for _, l := range s.state.lanes {
			if l.warmBusy {
				res := attemptResult{Kind: resultOK}
				if l.IP == hungIP {
					res = attemptResult{Kind: resultTransport}
				}
				s.event(Event{Kind: evWarmDone, ID: l.ID, Result: res})
			}
		}
	}

	for k, n := range s.state.nodes {
		if k.Track != TrackTCPv4 {
			continue
		}
		if k.IP == hungIP {
			if n.state == StateHealthy || n.rate(tun) >= TCPRate {
				t.Fatalf("hung node %s was not penalized: state=%s rate=%.2f MiB/s", k.IP, n.state, n.rate(tun)/MiB)
			}
			continue
		}
		if n.state == StateDegraded || n.state == StateQuarantined {
			t.Fatalf("healthy node %s degraded after p90 header jitter: state=%s strikes=%d", k.IP, n.state, n.strikes)
		}
		if got := n.rate(tun); got < 4.5*MiB {
			t.Fatalf("healthy node %s NodeRate decayed to %.2f MiB/s", k.IP, got/MiB)
		}
	}
	mem := s.state.memory()
	var sawHung bool
	for _, m := range mem {
		if m.IP == hungIP && m.Rate > 0 && m.Rate < TCPRate {
			sawHung = true
		}
	}
	if !sawHung {
		t.Fatalf("hung node %s missing from node memory: %+v", hungIP, mem)
	}
}
