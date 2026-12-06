package main

import (
	"cmp"
	"fmt"
	"slices"
	"testing"
	"time"
)

func maxRollingMinuteStarts(log []struct {
	lease Lease
	at    time.Time
}) int {
	best, left := 0, 0
	for right := range log {
		for log[right].at.Sub(log[left].at) >= time.Minute {
			left++
		}
		best = max(best, right-left+1)
	}
	return best
}

// Item 1 regression:
// (a) hasAvailableTCP aligns with choose() TCP eligibility (degraded inflight>0,
// tooSlow, and slowPrefix/slowPrefixMemo do not report phantom tcpFree=true).
// (b) Idle-primed H3 connections race the first 4 MiB (5 full-span BodyProbe copies
// without faking trainedPrefix), advance first byte below 550ms, and deploy all 27
// non-reserved H3 connections into steady-state once TCP is full (initial H3 steady
// piece capped at NearSize=2 MiB), lifting conn_limited throughput well past rc7's
// 75.5 MiB/s while keeping rolling 60s requests <= 1,350.
// (c) On a fast 150 MiB/s line, even with 32 primed H3 connections, H3 steady-state
// byte share stays low (<5%) without throughput regression.
func TestRC8PrimedH3OpeningAndElasticSteadyState(t *testing.T) {
	t.Run("has_available_tcp_no_false_positive", func(t *testing.T) {
		tun := defaults()
		r := newRig(t, tun, simLanes(8, 4))
		st := r.st
		for _, l := range st.lanes {
			l.reserved = false
			if l.Track != TrackTCPv4 {
				l.warmPrimedAt = r.now
			}
		}
		s := &schedSession{id: 1, size: 256 * MiB, opened: r.now, generation: 1, slowPrefix: map[string]bool{}}
		st.sessions[1] = s
		st.live = []*schedSession{s}

		// Occupy 4 healthy TCP lanes, make 2 degraded with inflight>0, 2 tooSlow at >=64 MiB,
		// while readerTarget (6) still exceeds current readers (4).
		st.freightFloor = 2 * MiB
		st.readerTarget = 6
		st.readers = 4
		for i, l := range st.lanes {
			if l.Track != TrackTCPv4 {
				continue
			}
			switch {
			case i < 4:
				l.active[0] = &schedAttempt{lease: Lease{ID: uint64(i + 1), Session: 1}, part: &interval{span: Span{0, NearSize}}, lane: l}
			case i < 6:
				l.node.state = StateDegraded
				l.node.inflight = 1
			default:
				l.rate = 0.8 * MiB
				l.lastBody = r.now
			}
		}
		if st.hasAvailableTCP(s, openingFront) {
			t.Fatal("hasAvailableTCP returned true when remaining idle TCP lanes are degraded-busy or tooSlow")
		}
		picked := st.choose(s, nil, openingFront, false, false, "")
		if picked == nil || picked.Track == TrackTCPv4 {
			t.Fatalf("expected primed H3 lane when all usable TCP lanes are unavailable, got %+v", picked)
		}
	})

	t.Run("conn_limited_with_primed_h3", func(t *testing.T) {
		rate, fb, idleH3AtT0, h3OpeningCopies, maxUnmeasuredH3Len, peak60s := runPrimedH3ConnLimitedSim(t)
		t.Logf("conn_limited(primed H3): steady=%.2f MiB/s fb=%v idleH3@t0=%d openingCopies=%d maxFirstH3Steady=%.2fMiB peak60s=%d",
			rate, fb, idleH3AtT0, h3OpeningCopies, float64(maxUnmeasuredH3Len)/MiB, peak60s)
		if fb >= 550*time.Millisecond {
			t.Fatalf("expected first byte < 550ms via primed H3, got %v", fb)
		}
		if h3OpeningCopies < 4 {
			t.Fatalf("expected >=4 primed H3 full-span opening copies covering 0.25..4 MiB, got %d", h3OpeningCopies)
		}
		if idleH3AtT0 != 0 {
			t.Fatalf("expected all 27 non-reserved H3 lanes dispatched once TCP is full, got idleH3@t0=%d", idleH3AtT0)
		}
		if maxUnmeasuredH3Len > NearSize {
			t.Fatalf("unmeasured H3 steady chunk exceeded NearSize (2 MiB): %.2f MiB", float64(maxUnmeasuredH3Len)/MiB)
		}
		if rate < 95.0 {
			t.Fatalf("expected steady throughput well above rc7's 75.5 MiB/s, got %.2f MiB/s", rate)
		}
		if peak60s > minuteLimit {
			t.Fatalf("rolling 60s request count %d exceeded hard limit %d", peak60s, minuteLimit)
		}
	})

	t.Run("fast_line150_keeps_h3_steady_share_low", func(t *testing.T) {
		tun := defaults()
		tun.H3WarmBytes = 512 << 10
		var steadyBytes, h3SteadyBytes int64
		rate, _, _, _, _ := astraSim(t, tun, 60, 32, 150*MiB, 2048*MiB, func(s *sim) {
			for _, l := range s.state.lanes {
				if l.Track != TrackTCPv4 {
					l.warmPrimedAt = s.now
				}
			}
		})
		roster := simLanes(60, 32)
		for i := range 60 {
			roster[i].IP = roster[i%15].IP
		}
		fastSim := newSim(t, tun, roster)
		fastSim.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
		fastSim.capacity = 150 * MiB
		fastSim.exact = false
		fastSim.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			if a.track == TrackTCPv4 {
				return 950*time.Millisecond + time.Duration(a.lease.ID*23%150)*time.Millisecond, resultOK, 0
			}
			return 400 * time.Millisecond, resultOK, 0
		}
		fastSim.speed = func(_ *sim, a *fakeAttempt) float64 {
			if a.track != TrackTCPv4 {
				return 4 * MiB
			}
			return 14 * MiB
		}
		for _, l := range fastSim.state.lanes {
			if l.Track != TrackTCPv4 {
				l.warmPrimedAt = fastSim.now
			}
		}
		fastSim.open(1, 2048*MiB, false)
		fastSim.run(30 * time.Second)
		for _, w := range fastSim.startLog {
			if w.lease.Span.Lo >= openingFront && !w.lease.Hedge {
				steadyBytes += w.lease.Span.Len()
				if fastSim.lanes[w.lease.Lane].Track != TrackTCPv4 {
					h3SteadyBytes += w.lease.Span.Len()
				}
			}
		}
		h3Pct := 100 * float64(h3SteadyBytes) / float64(max(1, steadyBytes))
		t.Logf("line150(primed H3): astraRate=%.1f MiB/s steadyMiB=%d h3SteadyMiB=%d (%.2f%%)",
			rate, steadyBytes/MiB, h3SteadyBytes/MiB, h3Pct)
		if rate < 140.0 || h3Pct >= 5.0 {
			t.Fatalf("fast line regressed or overused H3 in steady state: rate=%.1f MiB/s h3SteadyPct=%.2f%%", rate, h3Pct)
		}
	})
}

func runPrimedH3ConnLimitedSim(t *testing.T) (steadyRate float64, firstByte time.Duration, idleH3AtT0, h3OpeningCopies int, maxUnmeasuredH3Len int64, peak60s int) {
	tun := defaults()
	tun.TCPHeader = 950 * time.Millisecond
	tun.H3Header = 380 * time.Millisecond
	tun.H3WarmBytes = 512 << 10
	roster := simLanes(60, 32)
	for i := range 60 {
		roster[i].IP = roster[i%12].IP
	}
	s := newSim(t, tun, roster)
	s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
	s.capacity = 150 * MiB
	s.exact = true

	poisonIP := roster[2].IP
	badTuple := make(map[uint64]bool)
	for i := 1; i <= 60; i++ {
		if roster[i-1].IP != poisonIP && i%9 == 0 {
			badTuple[uint64(i)] = true
		}
	}
	// Reproduce rc7_4way where the first H3 slot crawled in Round 1.
	crawlingH3 := uint64(61)

	laneActiveAt := make(map[uint64]time.Time)
	attemptCold := make(map[uint64]bool)
	s.header = func(sim *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		prev, ok := laneActiveAt[a.lease.Lane]
		if !ok || a.start.Sub(prev) >= Keepalive {
			attemptCold[a.lease.ID] = true
		}
		if a.track == TrackTCPv4 {
			return 950*time.Millisecond + time.Duration(a.lease.ID*29%200)*time.Millisecond, resultOK, 0
		}
		return 380 * time.Millisecond, resultOK, 0
	}
	s.speed = func(sim *sim, a *fakeAttempt) float64 {
		lid := a.lease.Lane
		laneActiveAt[lid] = sim.now
		if a.track != TrackTCPv4 {
			if lid == crawlingH3 {
				return 0.15 * MiB
			}
			l := sim.state.laneByID[lid]
			// A QUIC connection primed via primeWindow already opened its cwnd >=512 KiB,
			// so the initial 512 KiB burst arrives without slow-start stall before settling
			// to the per-connection 1.4 MiB/s ceiling.
			if l != nil && a.wireBytes < 512<<10 && (!l.warmPrimedAt.IsZero() && sim.now.Sub(l.warmPrimedAt) < 2*Keepalive || !l.lastBody.IsZero() && sim.now.Sub(l.lastBody) < Keepalive) {
				return 6 * MiB
			}
			return 1.4 * MiB
		}
		if sim.lanes[lid].IP == poisonIP {
			return 0.08 * MiB
		}
		if badTuple[lid] {
			return 0.25 * MiB
		}
		ceil := []float64{1.50, 1.65, 1.75, 1.85, 2.00}[lid%5] * MiB
		if attemptCold[a.lease.ID] && !a.header.IsZero() && sim.now.Sub(a.header) < 1200*time.Millisecond {
			return ceil * 0.40
		}
		return ceil
	}
	s.onRedial = func(lid uint64) {
		delete(badTuple, lid)
	}

	// Round 1: 256 MiB warmup download.
	s.open(1, 256*MiB, false)
	for !s.sessions[1].closed && s.now.Sub(s.epoch) < 30*time.Second {
		s.tick()
	}
	if !s.sessions[1].closed {
		t.Fatal("warmup round did not finish")
	}

	// 60s idle interval: step idle ticks so background warm() runs primeWindow on all H3 lanes.
	idleEnd := s.now.Add(60 * time.Second)
	for s.now.Before(idleEnd) {
		if len(s.warmUntil) == 0 {
			s.now = minTime(idleEnd, s.now.Add(5*time.Second))
			s.event(Event{Kind: evTick})
		} else {
			s.tick()
		}
	}

	// Round 2: 2048 MiB measured download after 60s idle.
	r2Start := s.now
	r2LogStart := len(s.startLog)
	h3MeasuredBefore := make(map[uint64]bool)
	for _, l := range s.state.lanes {
		if l.Track != TrackTCPv4 && l.rate > 0 && s.state.hot(l) {
			h3MeasuredBefore[l.ID] = true
		}
	}

	s.open(2, 2048*MiB, false)
	sess0 := s.state.sessions[2]
	if sess0 != nil && sess0.trainedPrefix {
		t.Fatal("public discovery primeWindow falsely marked session trainedPrefix=true")
	}
	for _, l := range s.state.lanes {
		if l.Track != TrackTCPv4 && !l.retired && !l.invalid && !l.reserved && !l.warmBusy && !l.busy() && l.node.state != StateQuarantined {
			idleH3AtT0++
		}
	}
	for _, w := range s.startLog[r2LogStart:] {
		l := s.state.laneByID[w.lease.Lane]
		if l.Track != TrackTCPv4 && w.lease.Hedge && w.lease.Span.Lo < 4*MiB && w.lease.BodyProbe == w.lease.Span.Len() {
			h3OpeningCopies++
		}
		if l.Track != TrackTCPv4 && !w.lease.Hedge && w.lease.Span.Lo >= openingFront && !h3MeasuredBefore[l.ID] {
			maxUnmeasuredH3Len = max(maxUnmeasuredH3Len, w.lease.Span.Len())
			h3MeasuredBefore[l.ID] = true
		}
	}

	var measureStart, measureEnd time.Time
	for !s.sessions[2].closed && s.now.Sub(r2Start) < 90*time.Second {
		s.tick()
		if firstByte == 0 && s.sessions[2].sent > 0 {
			firstByte = s.now.Sub(r2Start)
		}
		if measureStart.IsZero() && s.sessions[2].sent >= 128*MiB {
			measureStart = s.now
		}
		if measureEnd.IsZero() && s.sessions[2].sent >= 1920*MiB {
			measureEnd = s.now
		}
	}
	if !s.sessions[2].closed {
		t.Fatalf("measured round did not finish in 90s: sent=%d MiB", s.sessions[2].sent/MiB)
	}
	steadyRate = float64(1920-128) / measureEnd.Sub(measureStart).Seconds()
	peak60s = maxRollingMinuteStarts(s.startLog)
	return
}

func minTime(a, b time.Time) time.Time {
	if a.Before(b) {
		return a
	}
	return b
}

// Item 2 regression:
// (a) Node memory rate passthrough: nodeScore.rate() returns unexpired n.hint when
// n.speed == 0 (expiring after nodeMemoryAge in advance()), keeping poison nodes out
// of >=64 MiB steady state while keeping all 11 normal evening nodes (1.57~2.84 MiB/s)
// active in the opening wave (no rc5 < 5 MiB/s trap).
// (b) Prefix sub-slow connections (< 0.6 * peerTCPRate) cap chunk size to 1 MiB instead
// of 2 MiB, and half-slow frontier writers (< 0.5 * peerRef) trigger BodyProbe rescue,
// eliminating t64 > 4s tails after 60s idle.
func TestRC8PrefixSubSlowCapHalfSlowRescueAndNodeHint(t *testing.T) {
	t.Run("node_hint_passthrough_expiry_and_evening_wide_open", func(t *testing.T) {
		now := time.Unix(1_700_000_000, 0)
		rates := map[string]float64{"35.220.194.245": 7.50, "34.96.225.130": 5.58, "35.241.91.240": 0.072}
		for i, r := range []float64{1.57, 1.71, 1.85, 2.02, 2.23, 2.46, 2.61, 2.74, 2.84} {
			rates[fmt.Sprintf("10.2.0.%d", i+1)] = r
		}
		var roster []laneSpec
		var seq uint64
		for layer := 0; layer < 5; layer++ {
			for ip, r := range rates {
				seq++
				roster = append(roster, laneSpec{ID: seq, IP: ip, Track: TrackTCPv4, InitiallyUp: true, Hint: r * MiB, HintAt: now})
			}
		}
		slices.SortFunc(roster, func(a, b laneSpec) int { return cmp.Compare(a.ID, b.ID) })
		tun := defaults()
		s := newSim(t, tun, roster)
		s.now = now.Add(time.Minute)
		s.epoch = s.now
		s.state.now = s.now
		s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 60}
		s.capacity = 100 * MiB
		s.exact = true

		poisonNode := s.state.nodes[nodeKey{TrackTCPv4, "35.241.91.240"}]
		if got := poisonNode.rate(tun); got != 0.072*MiB {
			t.Fatalf("expected nodeScore.rate() to return unexpired hint 0.072 MiB/s, got %.3f MiB/s", got/MiB)
		}

		s.speed = func(_ *sim, a *fakeAttempt) float64 { return rates[s.lanes[a.lease.Lane].IP] * MiB }
		s.header = func(_ *sim, _ *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			return 900 * time.Millisecond, resultOK, 0
		}
		s.open(1, 256*MiB, false)
		firstWaveIPs := map[string]bool{}
		for _, w := range s.startLog {
			if w.lease.Span.Lo < openingFront {
				firstWaveIPs[s.lanes[w.lease.Lane].IP] = true
			}
		}
		if firstWaveIPs["35.241.91.240"] {
			t.Fatal("poison remembered node was dispatched in <64 MiB prefix")
		}
		if len(firstWaveIPs) < 11 {
			t.Fatalf("evening 1.57~2.84 MiB/s remembered nodes were excluded: used %d of 11 normal IPs", len(firstWaveIPs))
		}
		s.run(20 * time.Second)
		for _, w := range s.startLog {
			if s.lanes[w.lease.Lane].IP == "35.241.91.240" {
				t.Fatalf("poison remembered node was dispatched at span %+v despite ample healthy pool", w.lease.Span)
			}
		}

		// Verify hint expires cleanly in advance() after nodeMemoryAge (12h).
		expNode := &nodeScore{key: nodeKey{TrackTCPv4, "10.9.9.9"}, hint: 1.8 * MiB, hintAt: now}
		expNode.advance(now.Add(nodeMemoryAge))
		if expNode.hint != 0 || expNode.rate(tun) != TCPRate {
			t.Fatalf("expired hint was not cleared: hint=%.2f rate=%.2f", expNode.hint/MiB, expNode.rate(tun)/MiB)
		}
	})

	t.Run("subslow_prefix_chunk_shrunk_and_halfslow_frontier_rescued", func(t *testing.T) {
		tun := defaults()
		tun.TCPHeader = 900 * time.Millisecond
		roster := simLanes(52, 0)
		for i := range roster {
			roster[i].IP = fmt.Sprintf("10.3.0.%d", i%13+1)
		}
		s := newSim(t, tun, roster)
		s.state.lim = schedLimits{slots: 96, specs: 24, softTCP: 52}
		s.capacity = 120 * MiB
		s.exact = true

		// Simulate state after 60s idle following an evening download:
		// 9 normal IPs at 2.4 MiB/s (36 lanes, 2 reserved -> 34 usable), and 4 sub-slow
		// IPs at 1.30 MiB/s (~0.54 * peerRef: > 0.25 * peerRef so eligible for tail of
		// <64 MiB prefix, but < 0.6 * peerRef so their prefix chunks must shrink to 1 MiB).
		subSlowIPs := map[string]bool{"10.3.0.10": true, "10.3.0.11": true, "10.3.0.12": true, "10.3.0.13": true}
		s.state.reserveRescueLanes()
		for _, l := range s.state.lanes {
			l.lastBody = s.now.Add(-60 * time.Second)
			l.node.state = StateHealthy
			l.node.successes = 3
			if subSlowIPs[l.IP] {
				l.rate = 1.30 * MiB
				l.node.speed = 1.30 * MiB
			} else {
				l.rate = 2.40 * MiB
				l.node.speed = 2.40 * MiB
			}
		}
		s.state.capRate = 90 * MiB
		s.state.capFill = 4
		s.state.measureFreight()

		s.header = func(_ *sim, _ *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			return 900 * time.Millisecond, resultOK, 0
		}
		// One normal piece at 16 MiB dips to 0.72 MiB/s (~0.30 * peerRef: > 0.25 * peerRef
		// so rc7 never called openingRescueLane(proven=false) when proven lanes were busy,
		// yet < 0.5 * peerRef so rc8 rescues it promptly). Sub-slow IPs run at 0.62 MiB/s.
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			ip := s.lanes[a.lease.Lane].IP
			if subSlowIPs[ip] {
				return 0.62 * MiB
			}
			if !a.lease.Hedge && a.lease.Span.Lo >= 15*MiB && a.lease.Span.Lo < 17*MiB {
				return 0.72 * MiB
			}
			return 2.40 * MiB
		}

		s.open(1, 256*MiB, false)
		var subSlowPrefixCount int
		var maxSubSlowPrefixLen int64
		for _, w := range s.startLog {
			ip := s.lanes[w.lease.Lane].IP
			if !w.lease.Hedge && w.lease.Span.Lo < openingFront && subSlowIPs[ip] {
				subSlowPrefixCount++
				maxSubSlowPrefixLen = max(maxSubSlowPrefixLen, w.lease.Span.Len())
			}
		}
		if subSlowPrefixCount == 0 {
			t.Fatal("test setup did not assign any sub-slow lane in <64 MiB prefix")
		}
		if maxSubSlowPrefixLen > MinChunk {
			t.Fatalf("sub-slow (<0.6*median) connection got %.2f MiB prefix chunk, want <= 1 MiB", float64(maxSubSlowPrefixLen)/MiB)
		}

		var u64, t64 time.Duration
		for !s.sessions[1].closed && s.now.Sub(s.epoch) < 20*time.Second {
			s.tick()
			ss := s.sessions[1].snapshot
			if u64 == 0 && ss.Unique >= openingFront {
				u64 = s.now.Sub(s.epoch)
			}
			if t64 == 0 && ss.Ready >= openingFront {
				t64 = s.now.Sub(s.epoch)
			}
		}
		t.Logf("subSlowPrefixCount=%d maxSubSlowLen=%.2fMiB u64=%v t64=%v gap=%v rescues=%d",
			subSlowPrefixCount, float64(maxSubSlowPrefixLen)/MiB, u64, t64, t64-u64, s.sessions[1].snapshot.Takeovers)
		if t64 == 0 || t64 > 3800*time.Millisecond {
			t.Fatalf("half-slow prefix dragged t64 to %v (want <= 3.8s)", t64)
		}
		s.run(10 * time.Second)
	})
}
