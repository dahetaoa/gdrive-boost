package main

import (
	"fmt"
	"testing"
	"time"
)

func TestIdleOverWarmForStopsProbesAndKeepsHeadMicroProbe(t *testing.T) {
	t.Run("long_idle_10m_stops_discovery_probes_strictly_and_keeps_fast_head", func(t *testing.T) {
		tun := defaults()
		tun.TCPHeader = 850 * time.Millisecond
		tun.H3Header = 350 * time.Millisecond
		tun.H3WarmBytes = 512 << 10
		roster := simLanes(60, 32)
		for i := range 60 {
			roster[i].IP = roster[i%12].IP
		}
		s := newSim(t, tun, roster)
		s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
		s.capacity = 140 * MiB

		s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			if a.track == TrackTCPv4 {
				return 850 * time.Millisecond, resultOK, 0
			}
			return 350 * time.Millisecond, resultOK, 0
		}
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			if a.track != TrackTCPv4 {
				return 4 * MiB
			}
			return 6 * MiB
		}

		// Simulate 10 minutes (> WarmFor=5m) of idle time, tracking any probes after WarmFor.
		warmCutoff := s.epoch.Add(tun.WarmFor)
		idleEnd := s.epoch.Add(10 * time.Minute)
		var longIdleProbeCount int
		var longIdleProbeBytes int64
		prevWarm := map[uint64]bool{}

		for s.now.Before(idleEnd) {
			if len(s.warmUntil) == 0 {
				s.now = minTime(idleEnd, s.now.Add(5*time.Second))
				s.event(Event{Kind: evTick})
			} else {
				s.tick()
			}
			for id, wb := range s.warmBytes {
				if wb > 0 && !prevWarm[id] {
					prevWarm[id] = true
					if !s.now.Before(warmCutoff) {
						longIdleProbeCount++
						longIdleProbeBytes += wb
					}
				}
			}
			for id := range prevWarm {
				if _, ok := s.warmBytes[id]; !ok {
					delete(prevWarm, id)
				}
			}
		}

		if longIdleProbeCount != 0 || longIdleProbeBytes != 0 {
			t.Fatalf("expected strictly 0 Discovery probes past WarmFor=5m, got count=%d bytes=%d", longIdleProbeCount, longIdleProbeBytes)
		}

		// Launch a 256 MiB download right after 10 minutes idle: online H3 head racers
		// on Lo==0 must still use 64 KiB micro-probe and deliver fb <= 425ms.
		dlStart := s.now
		s.open(1, 256*MiB, false)
		headProbes := 0
		for _, w := range s.startLog {
			if w.lease.Span.Lo == 0 && w.lease.Hedge {
				headProbes++
				if w.lease.BodyProbe != int64(ReadBuffer) {
					t.Fatalf("post-10m-idle H3 head probe = %d, want %d", w.lease.BodyProbe, ReadBuffer)
				}
			}
		}
		if headProbes == 0 {
			t.Fatal("expected ready H3 head racer on Lo==0 after 10m idle")
		}
		var fb time.Duration
		for !s.sessions[1].closed && s.now.Sub(dlStart) < 15*time.Second {
			s.tick()
			el := s.now.Sub(dlStart)
			if fb == 0 && s.sessions[1].sent > 0 {
				fb = el
			}
		}
		t.Logf("post-10m-idle download: headProbes=%d fb=%v", headProbes, fb)
		if fb == 0 || fb > 425*time.Millisecond {
			t.Fatalf("post-10m-idle fb=%v exceeded 425ms", fb)
		}
		s.run(2 * time.Second)
	})

	t.Run("warm_seconds_zero_strictly_zero_probes_and_head_64k_microprobe", func(t *testing.T) {
		tun := defaults()
		tun.WarmFor = 0
		tun.H3WarmBytes = 512 << 10
		tun.TCPHeader = 850 * time.Millisecond
		tun.H3Header = 350 * time.Millisecond
		s := newSim(t, tun, simLanes(32, 16))
		s.state.lim = schedLimits{slots: 80, specs: 16, softTCP: 32, softH4: 8, softH6: 8}

		probes := 0
		idleEnd := s.epoch.Add(10 * time.Minute)
		for s.now.Before(idleEnd) {
			if len(s.warmUntil) == 0 {
				s.now = minTime(idleEnd, s.now.Add(10*time.Second))
				s.event(Event{Kind: evTick})
			} else {
				s.tick()
			}
			for _, wb := range s.warmBytes {
				if wb > 0 {
					probes++
				}
			}
		}
		for len(s.warmUntil) > 0 {
			s.tick()
		}
		if probes != 0 {
			t.Fatalf("-h3-warm-seconds 0 emitted %d probes (want strictly 0)", probes)
		}

		// Even with WarmFor=0 (unprimed), ready H3 head racers on Lo==0 must keep 64 KiB BodyProbe.
		s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			if a.track == TrackTCPv4 {
				return 850 * time.Millisecond, resultOK, 0
			}
			return 350 * time.Millisecond, resultOK, 0
		}
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			if a.track != TrackTCPv4 {
				return 4 * MiB
			}
			return 6 * MiB
		}
		dlStart := s.now
		s.open(1, 64*MiB, false)
		headProbes := 0
		for _, w := range s.startLog {
			if w.lease.Span.Lo == 0 && w.lease.Hedge {
				headProbes++
				if w.lease.BodyProbe != int64(ReadBuffer) {
					t.Fatalf("ready unprimed H3 on Lo==0 degraded BodyProbe to %d (want %d)", w.lease.BodyProbe, ReadBuffer)
				}
			}
		}
		if headProbes == 0 {
			t.Fatal("expected ready H3 head racer on Lo==0")
		}
		var fb time.Duration
		for !s.sessions[1].closed && s.now.Sub(dlStart) < 10*time.Second {
			s.tick()
			if fb == 0 && s.sessions[1].sent > 0 {
				fb = s.now.Sub(dlStart)
			}
		}
		if fb == 0 || fb > 425*time.Millisecond {
			t.Fatalf("ready unprimed H3 head fb=%v exceeded 425ms", fb)
		}
		s.run(2 * time.Second)
	})
}

func TestSeam64To112MiBAndHalfOpenPoisonNodeZeroStall(t *testing.T) {
	t.Run("poison_isolation_backoff_and_halfopen_near_ban_zero_seam_stall", func(t *testing.T) {
		tun := defaults()
		tun.TCPHeader = 850 * time.Millisecond
		tun.H3Header = 350 * time.Millisecond
		roster := simLanes(60, 16)
		const poisonIP = "35.241.91.240"
		for i := range 60 {
			if i%12 == 0 {
				roster[i].IP = poisonIP
			} else {
				roster[i].IP = fmt.Sprintf("10.10.0.%d", i%12)
			}
		}
		s := newSim(t, tun, roster)
		s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 8, softH6: 8}
		s.capacity = 140 * MiB
		s.exact = true

		for _, l := range s.state.lanes {
			if l.Track != TrackTCPv4 {
				l.warmPrimedAt = s.now
				l.warmRate = 5 * MiB
			} else if l.IP != poisonIP {
				l.node.state = StateHealthy
				l.node.speed = 6 * MiB
				l.node.successes = 4
				l.rate = 6 * MiB
				l.lastBody = s.now.Add(-5 * time.Second)
			}
		}

		// Poison node 35.241.91.240 was previously quarantined and is about to turn StateHalfOpen
		// right when the download crosses the 64..112 MiB seam.
		poisonNode := s.state.nodes[nodeKey{TrackTCPv4, poisonIP}]
		poisonNode.speed = 0.10 * MiB
		poisonNode.successes = 1
		poisonNode.isolations = 1
		poisonNode.state = StateQuarantined
		poisonNode.until = s.epoch.Add(1100 * time.Millisecond)

		// Verify restored isolation constants (15s base / 3m cap).
		if Isolation != 15*time.Second || MaxIsolation != 3*time.Minute {
			t.Fatalf("unexpected isolation policy: Isolation=%v MaxIsolation=%v", Isolation, MaxIsolation)
		}

		s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			if a.track == TrackTCPv4 {
				return 850 * time.Millisecond, resultOK, 0
			}
			return 350 * time.Millisecond, resultOK, 0
		}
		// Inject a stall on a normal piece right inside the 80..92 MiB seam (mirroring v10.1's 82 MiB 767-1253ms spike)
		// while poisonIP remains 0.10 MiB/s.
		var seamStalledID uint64
		s.speed = func(sim *sim, a *fakeAttempt) float64 {
			ip := sim.lanes[a.lease.Lane].IP
			if ip == poisonIP {
				return 0.10 * MiB
			}
			if a.track == TrackTCPv4 && !a.lease.Hedge && a.lease.Span.Lo >= 80*MiB && a.lease.Span.Lo < 88*MiB {
				if seamStalledID == 0 {
					seamStalledID = a.lease.ID
				}
				if a.lease.ID == seamStalledID && !a.header.IsZero() && sim.now.Sub(a.header) < 2*time.Second {
					return 0.05 * MiB
				}
			}
			if a.track != TrackTCPv4 {
				return 5 * MiB
			}
			return 6 * MiB
		}

		s.open(1, 256*MiB, false)
		sess := s.state.sessions[1]
		var poisonDispatches, poisonNearViolations int
		var maxGap time.Duration
		var lastDeliver time.Time
		lastLog := 0

		for !s.sessions[1].closed && s.now.Sub(s.epoch) < 30*time.Second {
			prevSent := s.sessions[1].sent
			s.tick()
			for _, w := range s.startLog[lastLog:] {
				l := s.state.laneByID[w.lease.Lane]
				if l.IP == poisonIP {
					poisonDispatches++
					if w.lease.Span.Lo-sess.ready < openingFront {
						poisonNearViolations++
						t.Errorf("poison half_open/degraded node %s assigned near-head span %+v (ready=%.2f MiB, dist=%.2f MiB)",
							poisonIP, w.lease.Span, float64(sess.ready)/MiB, float64(w.lease.Span.Lo-sess.ready)/MiB)
					}
					if w.lease.Span.Len() > NearSize {
						t.Errorf("half_open probe chunk exceeded NearSize (2 MiB): %+v", w.lease.Span)
					}
				}
				if !w.lease.Hedge && w.lease.Span.Lo >= openingFront && w.lease.Span.Lo < seamEnd && sess.sent < openingFront && w.lease.Span.Len() > 4*MiB {
					t.Errorf("64..80 MiB seam chunk exceeded 4 MiB: %+v (len=%.2f MiB)", w.lease.Span, float64(w.lease.Span.Len())/MiB)
				}
			}
			lastLog = len(s.startLog)

			if s.sessions[1].sent > prevSent {
				if !lastDeliver.IsZero() {
					if g := s.now.Sub(lastDeliver); g > maxGap {
						maxGap = g
					}
				}
				lastDeliver = s.now
			}
		}
		t.Logf("seam+poison: maxGap=%v poisonDispatches=%d poisonNearViolations=%d poisonFinalState=%s takeovers=%d splits=%d",
			maxGap, poisonDispatches, poisonNearViolations, poisonNode.state, s.sessions[1].snapshot.Takeovers, s.sessions[1].snapshot.Splits)
		if poisonNearViolations > 0 {
			t.Fatalf("poison node touched near-head %d times", poisonNearViolations)
		}
		if maxGap > 350*time.Millisecond {
			t.Fatalf("seam max delivery gap=%v exceeded 350ms", maxGap)
		}
		s.run(2 * time.Second)
	})

	t.Run("halfopen_poison_only_probes_far_1MiB_and_requarantines_with_escalated_backoff", func(t *testing.T) {
		tun := defaults()
		r := newRig(t, tun, simLanes(10, 0))
		st := r.st
		for _, l := range st.lanes {
			l.reserved = false
			l.node.state = StateHealthy
			l.node.speed = 8 * MiB
			l.node.successes = 4
			l.rate = 8 * MiB
			l.lastBody = r.now
		}
		poison := st.lanes[0]
		poison.node.state = StateHalfOpen
		poison.node.speed = 0.10 * MiB
		poison.node.successes = 1
		poison.node.isolations = 1
		poison.rate = 0.10 * MiB

		s := &schedSession{id: 1, size: 512 * MiB, opened: r.now, ready: 32 * MiB, sent: 32 * MiB, generation: 1, slowPrefix: map[string]bool{}}
		st.sessions[1] = s
		st.live = []*schedSession{s}

		// Occupy all 9 healthy TCP lanes so only poison (half_open) is idle.
		for i := 1; i < len(st.lanes); i++ {
			l := st.lanes[i]
			l.active[0] = &schedAttempt{lease: Lease{ID: uint64(i), Session: 1}, part: &interval{span: Span{0, NearSize}}, lane: l}
		}

		// Near-head (pos - ready = 48 MiB < 64 MiB): poison MUST be rejected.
		if got := st.choose(s, nil, 80*MiB, false, false, ""); got == poison {
			t.Fatalf("half_open poison node was allowed on near-head offset 80 MiB (ready=32 MiB)")
		}
		// Far offset (pos - ready = 64 MiB >= 64 MiB): poison may probe safely.
		// Clear slowPrefixMemo rate=0 check by verifying choose allows far probe when only half_open is idle.
		poison.rate = 0.10 * MiB
		got := st.choose(s, nil, 96*MiB, false, false, "")
		if got != poison {
			t.Fatalf("expected half_open poison node to be allowed only at distant offset >= ready+64 MiB, got %v", got)
		}

		// Verify single-shift quarantine backoff on repeat half_open strike (no double-shift bug):
		// isolations=1 -> strike sets until = now + Isolation<<1 (30s) and bumps isolations to 2.
		poison.node.strike(st.now)
		if poison.node.state != StateQuarantined {
			t.Fatalf("expected half_open poison node to re-quarantine on strike, got %s", poison.node.state)
		}
		if cooldown := poison.node.until.Sub(st.now); cooldown != 30*time.Second || poison.node.isolations != 2 {
			t.Fatalf("expected 30s quarantine (isolations=2), got %v (isolations=%d)", cooldown, poison.node.isolations)
		}
	})
}

func TestClientThrottle10MiBsOverreadUnder1_35x(t *testing.T) {
	runThrottled := func(t *testing.T, totalSize, stopAt int64, withWriteTiming bool) (ratio float64, delivered, upRead int64) {
		tun := defaults()
		tun.TCPHeader = 850 * time.Millisecond
		tun.H3Header = 350 * time.Millisecond
		roster := simLanes(60, 16)
		for i := range 60 {
			roster[i].IP = roster[i%12].IP
		}
		s := newSim(t, tun, roster)
		s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 8, softH6: 8}
		s.capacity = 150 * MiB
		for _, l := range s.state.lanes {
			if l.Track != TrackTCPv4 {
				l.warmPrimedAt = s.now
				l.warmRate = 4 * MiB
			}
		}
		s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			if a.track == TrackTCPv4 {
				return 850*time.Millisecond + time.Duration(a.lease.ID*17%120)*time.Millisecond, resultOK, 0
			}
			return 350 * time.Millisecond, resultOK, 0
		}
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			if a.track != TrackTCPv4 {
				return 4 * MiB
			}
			return 12 * MiB
		}

		const clientRate = 10 * MiB
		var firstDeliver time.Time
		var completedWire int64
		tracked := map[uint64]*fakeAttempt{}

		s.read = func(sim *sim, _ uint64, d *fakeSession) int64 {
			avail := d.snapshot.SendLimit - d.sent
			if avail <= 0 {
				return 0
			}
			if firstDeliver.IsZero() {
				firstDeliver = sim.now
			}
			elapsed := sim.now.Sub(firstDeliver).Seconds()
			allowed := int64(elapsed*clientRate) + WriteBatch - d.sent
			if withWriteTiming {
				// Emit 512 KiB writes taking 50ms each, matching download_http.go's WriteBatch pacing.
				if allowed < WriteBatch && d.sent+avail < stopAt {
					return 0
				}
				n := min(avail, min(WriteBatch, max(int64(0), stopAt-d.sent)))
				if n > 0 {
					d.consumerAt = sim.now.Add(-time.Duration(float64(n) / clientRate * float64(time.Second)))
				}
				return n
			}
			return min(avail, min(max(int64(0), allowed), max(int64(0), stopAt-d.sent)))
		}

		s.open(1, totalSize, false)
		for !s.sessions[1].closed && s.now.Sub(s.epoch) < 30*time.Second {
			for id, a := range s.attempts {
				tracked[id] = a
			}
			s.tick()
			for id, a := range tracked {
				if _, alive := s.attempts[id]; !alive {
					completedWire += a.wireBytes
					delete(tracked, id)
				}
			}
			if s.sessions[1].sent >= stopAt {
				if !s.sessions[1].closed {
					s.close(1)
				}
				break
			}
		}
		var inflightWire int64
		for _, a := range s.attempts {
			inflightWire += a.wireBytes
		}
		delivered = s.sessions[1].sent
		upRead = completedWire + inflightWire
		ratio = float64(upRead) / float64(max(1, delivered))
		s.run(5 * time.Second)
		return
	}

	t.Run("disconnect_at_64MiB_of_256MiB", func(t *testing.T) {
		ratio, deliv, up := runThrottled(t, 256*MiB, 64*MiB, true)
		t.Logf("limit10 64MiB disconnect (WriteBatch timing): delivered=%.2fMiB upRead=%.2fMiB ratio=%.2fx",
			float64(deliv)/MiB, float64(up)/MiB, ratio)
		if deliv < 64*MiB || ratio > 1.45 {
			t.Fatalf("limit10 64MiB overread %.2fx > 1.45x (upRead=%.2fMiB delivered=%.2fMiB)", ratio, float64(up)/MiB, float64(deliv)/MiB)
		}
	})

	t.Run("wifi_single_jitter_immunity_and_clean_recovery", func(t *testing.T) {
		r := newRig(t, defaults(), simLanes(8, 0))
		s := &schedSession{id: 1, size: 256 * MiB, opened: r.now, ready: 32 * MiB, sent: 0}
		// Single 70ms Wi-Fi jitter must NOT trigger backpressure.
		r.st.consume(s, Event{Kind: evConsumer, At: r.now, To: WriteBatch, WritingSince: r.now.Add(-70 * time.Millisecond)}, new([]Effect))
		if s.backpressure || s.slowWrites != 1 {
			t.Fatalf("single 70ms jitter falsely triggered backpressure: bp=%v slowWrites=%d", s.backpressure, s.slowWrites)
		}
		// Next fast write (5ms < WriterSlow/2) resets slowWrites.
		r.st.now = r.now.Add(10 * time.Millisecond)
		r.st.consume(s, Event{Kind: evConsumer, At: r.st.now, To: 2 * WriteBatch, WritingSince: r.st.now.Add(-5 * time.Millisecond)}, new([]Effect))
		if s.backpressure || s.slowWrites != 0 {
			t.Fatalf("fast write failed to reset slowWrites: bp=%v slowWrites=%d", s.backpressure, s.slowWrites)
		}
		// Sustained slow writes (>=3 writes totaling >=250ms with buffered >= max(4M, 0.5*rate)) trigger backpressure.
		for i := range 3 {
			r.st.now = r.st.now.Add(90 * time.Millisecond)
			r.st.consume(s, Event{Kind: evConsumer, At: r.st.now, To: int64(3+i) * WriteBatch, WritingSince: r.st.now.Add(-90 * time.Millisecond)}, new([]Effect))
		}
		if !s.backpressure || s.lastSlowWrite.IsZero() {
			t.Fatalf("sustained 3x90ms slow writes did not trigger backpressure")
		}
		// Sustained fast writes for >= ClientHorizon (2s) cleanly clear backpressure AND zero lastSlowWrite.
		r.st.now = r.st.now.Add(ClientHorizon + 100*time.Millisecond)
		r.st.consume(s, Event{Kind: evConsumer, At: r.st.now, To: 6 * WriteBatch, WritingSince: r.st.now.Add(-5 * time.Millisecond)}, new([]Effect))
		if s.backpressure || !s.lastSlowWrite.IsZero() {
			t.Fatalf("fast writes past ClientHorizon failed to clear backpressure/lastSlowWrite: bp=%v lastSlow=%v", s.backpressure, s.lastSlowWrite)
		}
	})

	t.Run("disconnect_at_128MiB_of_256MiB", func(t *testing.T) {
		ratio, deliv, up := runThrottled(t, 256*MiB, 128*MiB, true)
		t.Logf("limit10 128MiB disconnect: delivered=%.2fMiB upRead=%.2fMiB ratio=%.2fx",
			float64(deliv)/MiB, float64(up)/MiB, ratio)
		if deliv < 128*MiB || ratio > 1.35 {
			t.Fatalf("limit10 128MiB overread %.2fx > 1.35x (upRead=%.2fMiB delivered=%.2fMiB)", ratio, float64(up)/MiB, float64(deliv)/MiB)
		}
	})

	t.Run("complete_64MiB_file", func(t *testing.T) {
		ratio, deliv, up := runThrottled(t, 64*MiB, 64*MiB, true)
		t.Logf("limit10 64MiB complete: delivered=%.2fMiB upRead=%.2fMiB ratio=%.2fx",
			float64(deliv)/MiB, float64(up)/MiB, ratio)
		if deliv != 64*MiB || ratio > 1.35 {
			t.Fatalf("limit10 64MiB complete overread %.2fx > 1.35x", ratio)
		}
	})

	t.Run("high_speed_zero_regression_and_h3_only_windows", func(t *testing.T) {
		tun := defaults()
		line150, zero150, _, _, _ := astraSim(t, tun, 60, 12, 150*MiB, 2048*MiB, nil)
		h3OnlyRate, _, _, _, _ := astraSim(t, tun, 0, 32, 150*MiB, 1024*MiB, nil)
		connRate, fb, _, _, _, _, _ := runConnectionLimitedSim(t)
		t.Logf("high-speed guard: line150=%.1fMiB/s (zero=%.1f%%) h3_only=%.1fMiB/s conn_limited=%.1fMiB/s fb=%v",
			line150, zero150, h3OnlyRate, connRate, fb)
		if line150 < 140.0 {
			t.Fatalf("line150 regressed below 140 MiB/s: %.1f", line150)
		}
		if h3OnlyRate < line150*0.60 {
			t.Fatalf("h3_only=%.1f MiB/s fell below 60%% of line150=%.1f MiB/s", h3OnlyRate, line150)
		}
		if connRate < 95.0 {
			t.Fatalf("conn_limited regressed below 95 MiB/s: %.1f", connRate)
		}

		// Verify both mixed and pure-H3 modes share immutable QUICStream=3MiB / QUICConn=6MiB.
		var seq uint64
		buses := map[TrackKind]*sharedUDPBus{TrackH3v4: {}, TrackH3v6: {}}
		mixedCfg := Config{MaxSlots: 112, TCPWorkers: 64, TCPWarmConns: 5, H3v4Workers: 16, H3v6Workers: 16, H3Lanes: 2}
		mixedFiles := map[TrackKind][]string{TrackTCPv4: {"1.1.1.1"}, TrackH3v4: {"2.2.2.2"}}
		mixedLanes := laneRoster(mixedCfg, tun, mixedFiles, buses, nil, &seq)
		for _, l := range mixedLanes {
			if l.Track == TrackH3v4 && (l.tun.QUICStream != 3*MiB || l.tun.QUICConn != 6*MiB) {
				t.Fatalf("mixed mode unexpected QUIC windows: stream=%d conn=%d", l.tun.QUICStream, l.tun.QUICConn)
			}
		}
		h3Cfg := Config{MaxSlots: 112, TCPWorkers: 0, H3v4Workers: 16, H3v6Workers: 16, H3Lanes: 2}
		h3Files := map[TrackKind][]string{TrackH3v4: {"2.2.2.2"}}
		h3Lanes := laneRoster(h3Cfg, tun, h3Files, buses, nil, &seq)
		if len(h3Lanes) == 0 || h3Lanes[0].tun.QUICStream != 3*MiB || h3Lanes[0].tun.QUICConn != 6*MiB {
			t.Fatalf("pure H3 mode unexpected QUIC windows: %+v", h3Lanes[0].tun)
		}
	})

	t.Run("warm_capfill_with_prefix_waiting_gap_64MiB_and_20s", func(t *testing.T) {
		runWarmGap := func(t *testing.T, stopAt int64, maxDur time.Duration) (float64, int64, int64, int) {
			tun := defaults()
			tun.TCPHeader = 850 * time.Millisecond
			tun.H3Header = 350 * time.Millisecond
			roster := simLanes(60, 16)
			for i := range 60 {
				roster[i].IP = roster[i%12].IP
			}
			s := newSim(t, tun, roster)
			s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 8, softH6: 8}
			s.capacity = 150 * MiB
			// Simulate a warm instance with capFill > 0 and known high capacity.
			s.state.capFill = 128 * MiB
			s.state.capRate = 120 * MiB
			for _, l := range s.state.lanes {
				if l.Track != TrackTCPv4 {
					l.warmPrimedAt = s.now
					l.warmRate = 4 * MiB
				} else {
					l.node.state = StateHealthy
					l.node.speed = 10 * MiB
					l.node.successes = 4
					l.rate = 10 * MiB
					l.lastBody = s.now.Add(-2 * time.Second)
				}
			}
			s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
				if a.track == TrackTCPv4 {
					return 850*time.Millisecond + time.Duration(a.lease.ID*17%120)*time.Millisecond, resultOK, 0
				}
				return 350 * time.Millisecond, resultOK, 0
			}
			// Inject a brief prefix stall around 44..48 MiB so the client catches up
			// and emits Waiting=true right after entering backpressure.
			var stallID uint64
			s.speed = func(sim *sim, a *fakeAttempt) float64 {
				if !a.lease.Hedge && a.lease.Span.Lo >= 44*MiB && a.lease.Span.Lo < 48*MiB {
					if stallID == 0 {
						stallID = a.lease.ID
					}
					if a.lease.ID == stallID && !a.header.IsZero() && sim.now.Sub(a.header) < 1200*time.Millisecond {
						return 0.05 * MiB
					}
				}
				if a.track != TrackTCPv4 {
					return 4 * MiB
				}
				return 12 * MiB
			}

			const clientRate = 10 * MiB
			var firstDeliver time.Time
			var completedWire int64
			tracked := map[uint64]*fakeAttempt{}

			s.read = func(sim *sim, _ uint64, d *fakeSession) int64 {
				avail := d.snapshot.SendLimit - d.sent
				if avail <= 0 {
					return 0
				}
				if firstDeliver.IsZero() {
					firstDeliver = sim.now
				}
				elapsed := sim.now.Sub(firstDeliver).Seconds()
				allowed := int64(elapsed*clientRate) + WriteBatch - d.sent
				if allowed < WriteBatch && d.sent+avail < stopAt {
					return 0
				}
				n := min(avail, min(WriteBatch, max(int64(0), stopAt-d.sent)))
				if n > 0 {
					d.consumerAt = sim.now.Add(-time.Duration(float64(n) / clientRate * float64(time.Second)))
				}
				return n
			}

			s.open(1, 2048*MiB, false)
			sess := s.state.sessions[1]
			waitingUnderBP := 0
			for !s.sessions[1].closed && s.now.Sub(s.epoch) < maxDur {
				for id, a := range s.attempts {
					tracked[id] = a
				}
				s.tick()
				if sess.backpressure && sess.waiting {
					waitingUnderBP++
				}
				for id, a := range tracked {
					if _, alive := s.attempts[id]; !alive {
						completedWire += a.wireBytes
						delete(tracked, id)
					}
				}
				if s.sessions[1].sent >= stopAt {
					s.close(1)
					break
				}
			}
			var inflightWire int64
			for _, a := range s.attempts {
				inflightWire += a.wireBytes
			}
			deliv := s.sessions[1].sent
			up := completedWire + inflightWire
			ratio := float64(up) / float64(max(1, deliv))
			s.run(3 * time.Second)
			return ratio, deliv, up, waitingUnderBP
		}

		// Verify unit behavior: transient Waiting=true within ClientHorizon does not clear backpressure.
		r := newRig(t, defaults(), simLanes(8, 0))
		r.st.sessions[1] = &schedSession{
			id: 1, size: 256 * MiB, opened: r.now, ready: 40 * MiB, sent: 40 * MiB,
			backpressure: true, consumerRate: 10 * MiB, lastSlowWrite: r.now.Add(-time.Second),
		}
		ds := r.st.sessions[1]
		r.st.consume(ds, Event{Kind: evConsumer, At: r.now, To: ds.sent, Waiting: true}, new([]Effect))
		if !ds.backpressure {
			t.Fatal("transient Waiting=true within ClientHorizon cleared backpressure prematurely")
		}
		r.st.now = r.now.Add(ClientHorizon + 100*time.Millisecond)
		r.st.consume(ds, Event{Kind: evConsumer, At: r.st.now, To: ds.sent, Waiting: true}, new([]Effect))
		if ds.backpressure || !ds.lastSlowWrite.IsZero() {
			t.Fatal("Waiting=true after ClientHorizon cooldown should clear backpressure and lastSlowWrite")
		}

		// Verify slow writes refresh lastSlowWrite even when buffered < FirstReserve (sustained 10 MiB/s).
		ds.backpressure = true
		ds.ready = ds.sent + MiB
		ds.lastSlowWrite = r.st.now.Add(-2 * ClientHorizon)
		r.st.consume(ds, Event{
			Kind: evConsumer, At: r.st.now, To: ds.sent + WriteBatch,
			WritingSince: r.st.now.Add(-50 * time.Millisecond), Waiting: false,
		}, new([]Effect))
		if !ds.lastSlowWrite.Equal(r.st.now) {
			t.Fatal("slow write under active backpressure failed to refresh lastSlowWrite when buffered < FirstReserve")
		}

		// Verify fast WriteBatch island drain (dt < WriterSlow/2) does NOT false-trigger backpressure.
		fast := &schedSession{
			id: 2, size: 512 * MiB, opened: r.st.now, sent: MiB, ready: 32 * MiB, sendLimit: 32 * MiB,
			egressRate: 2 * MiB,
		}
		r.st.capRate = 100 * MiB
		r.st.consume(fast, Event{
			Kind: evConsumer, At: r.st.now, To: fast.sent + WriteBatch,
			WritingSince: r.st.now.Add(-time.Millisecond), Waiting: false,
		}, new([]Effect))
		if fast.backpressure {
			t.Fatal("fast 1ms WriteBatch drain falsely triggered backpressure on high-speed session")
		}

		r64, d64, u64, w64 := runWarmGap(t, 64*MiB, 15*time.Second)
		t.Logf("warm+gap limit10 64MiB: delivered=%.2fMiB upRead=%.2fMiB ratio=%.2fx waitingUnderBP=%d",
			float64(d64)/MiB, float64(u64)/MiB, r64, w64)
		if d64 < 64*MiB || r64 > 1.45 {
			t.Fatalf("warm+gap limit10 64MiB overread %.2fx > 1.45x (up=%.2fMiB deliv=%.2fMiB)",
				r64, float64(u64)/MiB, float64(d64)/MiB)
		}

		r200, d200, u200, w200 := runWarmGap(t, 200*MiB, 28*time.Second)
		t.Logf("warm+gap limit10 20s(200MiB): delivered=%.2fMiB upRead=%.2fMiB ratio=%.2fx waitingUnderBP=%d",
			float64(d200)/MiB, float64(u200)/MiB, r200, w200)
		if d200 < 180*MiB || r200 > 1.25 {
			t.Fatalf("warm+gap limit10 20s overread %.2fx > 1.25x (up=%.2fMiB deliv=%.2fMiB)",
				r200, float64(u200)/MiB, float64(d200)/MiB)
		}
	})
}
