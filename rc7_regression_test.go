package main

import (
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func countPausedStreams(st *schedState, s *schedSession) int {
	n := 0
	for _, p := range s.parts {
		if p.span.Hi <= s.ready {
			continue
		}
		a := st.attempts[p.owner]
		if a != nil && a.lane.active[0] == a && !a.canceled && !a.header.IsZero() && a.commit < a.stop && a.grant == a.commit {
			n++
		}
	}
	return n
}

func countIdleTCP(st *schedState) int {
	n := 0
	for _, l := range st.lanes {
		if l.Track == TrackTCPv4 && !l.retired && !l.invalid && !l.warmBusy && !l.busy() && !l.reserved && l.node.state != StateQuarantined {
			n++
		}
	}
	return n
}

// Item 1 regression: when a couple of prefix pieces crawl past the ramping
// window (~3.2s) while >100 MiB of out-of-order islands have already completed
// beyond 64 MiB, grant() must still fund st.readerTarget readers and measure
// read-ahead by missing gaps rather than collapsing into St="P" with single-digit
// MiB permits.
func TestOpeningPermitCliffUnderSlowPrefix(t *testing.T) {
	tun := defaults()
	tun.TCPHeader = 950 * time.Millisecond
	roster := simLanes(60, 16)
	for i := range 60 {
		roster[i].IP = roster[i%12].IP
	}
	s := newSim(t, tun, roster)
	s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
	s.capacity = 150 * MiB
	s.exact = true

	// Seed measured per-connection rates from an earlier round (~1.7 MiB/s per lane).
	for _, l := range s.state.lanes {
		if l.Track == TrackTCPv4 {
			l.rate = 1.7 * MiB
			l.node.speed = 1.7 * MiB
			l.node.state = StateHealthy
			l.node.successes = 4
			l.lastBody = s.now.Add(-60 * time.Second)
		}
	}
	s.state.capRate = 90 * MiB
	s.state.capFill = 4
	s.state.measureFreight()

	s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		if a.track == TrackTCPv4 {
			return 950 * time.Millisecond, resultOK, 0
		}
		return 450 * time.Millisecond, resultOK, 0
	}
	// Two prefix ranges crawl at 0.48 MiB/s (above 0.25*peerRef so they keep
	// reading past ramping() expiration at ~3.2s), while all other TCP lanes can
	// deliver 1.7 MiB/s independently.
	s.speed = func(_ *sim, a *fakeAttempt) float64 {
		if a.track != TrackTCPv4 {
			return 1.2 * MiB
		}
		if !a.lease.Hedge && (a.lease.Span.Lo == 20*MiB || a.lease.Span.Lo == 44*MiB) {
			return 0.48 * MiB
		}
		return 1.7 * MiB
	}

	s.open(1, 256*MiB, false)
	maxPaused := 0
	minPermitAfterRamp := int64(1 << 60)
	minReadersAfterRamp := 1000
	sampledAfterRamp := 0

	for !s.sessions[1].closed && s.now.Sub(s.epoch) < 25*time.Second {
		s.tick()
		sess := s.state.sessions[1]
		if sess == nil || sess.sent >= openingFront {
			continue
		}
		el := s.now.Sub(s.epoch)
		paused := countPausedStreams(s.state, sess)
		maxPaused = max(maxPaused, paused)
		if el >= 3500*time.Millisecond && sess.unique < 220*MiB {
			sampledAfterRamp++
			minPermitAfterRamp = min(minPermitAfterRamp, s.state.permits)
			minReadersAfterRamp = min(minReadersAfterRamp, s.state.readers)
		}
	}
	t.Logf("maxPaused(<64M)=%d sampledAfterRamp=%d minPermitAfterRamp=%.2fMiB minReadersAfterRamp=%d dur=%v",
		maxPaused, sampledAfterRamp, float64(minPermitAfterRamp)/MiB, minReadersAfterRamp, s.now.Sub(s.epoch))
	if maxPaused > 3 {
		t.Fatalf("opening permit cliff froze %d streams in St=P while Sent < 64 MiB", maxPaused)
	}
	if sampledAfterRamp > 0 && (minPermitAfterRamp < 15*MiB || minReadersAfterRamp < 25) {
		t.Fatalf("permits/readers collapsed before 64 MiB: minPermit=%.2f MiB minReaders=%d", float64(minPermitAfterRamp)/MiB, minReadersAfterRamp)
	}
	s.run(10 * time.Second)
}

// Item 2a regression: self-fulfilling freightFloor exclusion when per-connection
// speeds limit throughput, plus expiry of stale low-rate samples after idle.
func TestSlowConnectionNotExcludedWithoutSurplusAndExpiresAfterIdle(t *testing.T) {
	tun := defaults()
	roster := simLanes(60, 16)
	for i := range 60 {
		roster[i].IP = roster[i%12].IP
	}
	s := newSim(t, tun, roster)
	s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
	s.state.learnedSlots = 64

	// 12 TCP IPs (5 lanes each): 1 poison IP quarantined, leaving 53 usable
	// non-reserved TCP lanes across 11 healthy IPs. 15 of those lanes measured a
	// cold-short-piece 0.70 MiB/s (< median/2 = 0.85 MiB/s), leaving 38 fast
	// non-reserved lanes (sum 64.6 MiB/s >= capRate 64 MiB/s, readerTarget=38..39).
	// Previously capacity >= capRate enabled freightFloor and locked out all 15
	// healthy lanes even though readerTarget leaves no connection surplus.
	poison := roster[0].IP
	for _, l := range s.state.lanes {
		if l.Track == TrackTCPv4 && l.IP == poison {
			l.node.state = StateQuarantined
			l.node.until = s.now.Add(time.Minute)
		}
	}
	s.state.reserveRescueLanes()
	slowAssigned := 0
	for _, l := range s.state.lanes {
		if l.Track != TrackTCPv4 || l.IP == poison {
			continue
		}
		l.lastBody = s.now
		l.node.state = StateHealthy
		l.node.speed = 1.7 * MiB
		if !l.reserved && slowAssigned < 15 {
			l.rate = 0.70 * MiB
			slowAssigned++
		} else {
			l.rate = 1.70 * MiB
		}
	}
	s.state.capRate = 66 * MiB
	s.state.capFill = 5
	s.state.measureFreight()
	if s.state.freightFloor != 0 {
		t.Fatalf("freightFloor=%.2f MiB/s enabled without connection surplus (readerTarget=%d)", s.state.freightFloor/MiB, s.state.readerTarget)
	}

	s.open(1, 256*MiB, false)
	idle0 := countIdleTCP(s.state)
	act0 := s.state.active
	t.Logf("t0 active=%d idleTCP=%d", act0, idle0)
	if idle0 > 4 {
		t.Fatalf("expected single-digit idle TCP at t0 when connections are not in surplus, got idleTCP=%d (active=%d)", idle0, act0)
	}
	s.close(1)
	s.run(2 * time.Second)

	// Now verify that even on a fast saturated line where freightFloor IS enabled,
	// a single old low sample expires after a 60s idle interval instead of locking
	// the lane out forever.
	for idx, l := range s.state.lanes {
		if l.Track != TrackTCPv4 {
			continue
		}
		l.lastBody = s.now
		l.node.speed = 12 * MiB
		if idx == 5 {
			l.rate = 2 * MiB
		} else {
			l.rate = 12 * MiB
		}
	}
	s.state.capRate = 120 * MiB
	s.state.measureFreight()
	victim := s.state.lanes[5]
	if !s.state.tooSlow(victim) {
		t.Fatal("expected victim lane to be filtered while sample is fresh and pool has large surplus")
	}
	s.now = s.now.Add(60 * time.Second)
	s.state.now = s.now
	if s.state.tooSlow(victim) {
		t.Fatal("old low-rate sample kept lane permanently excluded after 60s idle")
	}
}

// Item 2b regression: real HTTPS/H2 loop verifying that a persistently slow
// reused TCP 5-tuple is closed and redialed onto a fresh ephemeral port without
// issuing extra Drive HTTP requests, while uniform congestion triggers 0 redials.
func TestRealTCPPersistentlySlowTupleRedialedWithCooldown(t *testing.T) {
	data := testPayload(24 * MiB)
	want := sha256.Sum256(data)

	var mu sync.Mutex
	var firstSlowPort string
	seenPorts := make(map[string]int)
	var nonMediaReqs atomic.Int32
	var uniformSlow atomic.Bool

	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !strings.Contains(r.URL.Path, "/drive/v3/files/") {
			nonMediaReqs.Add(1)
			w.WriteHeader(204)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/download/") {
			http.Error(w, "disabled", http.StatusNotFound)
			return
		}
		span, ok := testServeRange(w, r, data)
		if !ok {
			return
		}
		mu.Lock()
		if firstSlowPort == "" {
			firstSlowPort = r.RemoteAddr
		}
		seenPorts[r.RemoteAddr]++
		isBadTuple := !uniformSlow.Load() && r.RemoteAddr == firstSlowPort
		mu.Unlock()

		if uniformSlow.Load() || isBadTuple {
			// Slow tuple: ~0.6 MiB/s (vs ~12 MiB/s on healthy sibling tuples).
			step := int64(64 << 10)
			for off := span.Lo; off < span.Hi; off += step {
				end := min(span.Hi, off+step)
				if _, err := w.Write(data[off:end]); err != nil {
					return
				}
				w.(http.Flusher).Flush()
				select {
				case <-time.After(100 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
			return
		}
		// Healthy tuple: ~4.5 MiB/s (takes >200ms per 1-2 MiB chunk so observeLane records rate)
		step := int64(128 << 10)
		for off := span.Lo; off < span.Hi; off += step {
			end := min(span.Hi, off+step)
			if _, err := w.Write(data[off:end]); err != nil {
				return
			}
			w.(http.Flusher).Flush()
			select {
			case <-time.After(28 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
		}
	})

	server, tc, closeTCP := localUpstreams(t, handler, "h2")
	defer closeTCP()
	ol := testOpenList(t, len(data), server.URL+"/drive/v3/files/fixture?alt=media")
	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 6, StallAbort: 10 * time.Second})
	b.oldDrivePath.Store(true)
	localhostTestLanes(b, tc, false, 6)
	boost := httptest.NewServer(b)
	defer boost.Close()

	downloadOnce := func() {
		resp, err := (&http.Client{Timeout: 20 * time.Second}).Get(boost.URL + "/fixture.bin")
		if err != nil {
			t.Fatal(err)
		}
		got, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		if err != nil || len(got) != len(data) || sha256.Sum256(got) != want {
			t.Fatalf("download failed: len=%d err=%v", len(got), err)
		}
	}

	// Round 1 establishes reuse + measures rates; Round 2 reuses the bad tuple
	// and must evict/redial it; Round 3 must use the newly dialed replacement port.
	downloadOnce()
	downloadOnce()
	time.Sleep(150 * time.Millisecond)
	downloadOnce()

	mu.Lock()
	distinctPorts := len(seenPorts)
	mu.Unlock()
	t.Logf("distinct client TCP ports across 6 lanes = %d (nonMediaReqs=%d)", distinctPorts, nonMediaReqs.Load())
	if distinctPorts <= 6 {
		t.Fatalf("persistently slow reused TCP connection was never closed/redialed: distinctPorts=%d (want > 6)", distinctPorts)
	}
	if nonMediaReqs.Load() != 0 {
		t.Fatalf("redial issued %d unexpected non-media HTTP requests", nonMediaReqs.Load())
	}

	// Uniform congestion check: all lanes equally slow -> 0 extra redials.
	mu.Lock()
	portsBeforeUniform := len(seenPorts)
	mu.Unlock()
	uniformSlow.Store(true)
	resp, err := (&http.Client{Timeout: 20 * time.Second}).Get(boost.URL + "/fixture.bin")
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 4*MiB))
	resp.Body.Close()
	time.Sleep(150 * time.Millisecond)
	mu.Lock()
	portsAfterUniform := len(seenPorts)
	mu.Unlock()
	if portsAfterUniform != portsBeforeUniform {
		t.Fatalf("uniform slow line triggered mass redials: ports %d -> %d", portsBeforeUniform, portsAfterUniform)
	}
	boost.Close()
	assertRuntimeReleased(t, b)
}

// Per-connection bottleneck simulation (brief_rc7 / brief_rc8):
// Ample 150 MiB/s shared line, 60 TCP lanes (12 IPs x 5) + 32 idle-primed H3
// lanes, normal per-connection ceiling 1.5~2.0 MiB/s (TCP) / 1.4 MiB/s (H3)
// with cold-start cwnd ramp after idle, 1 poison IP (0.08 MiB/s), 1 crawling H3
// path, and 6 bad 5-tuples (0.25 MiB/s until redialed).
func runConnectionLimitedSim(t *testing.T) (steadyRate float64, firstByte time.Duration, idleTCP0, idleH30, peakReaders, maxPausedLt64 int, reqPerSec float64) {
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
			badTuple[uint64(i)] = true // 6 slow 5-tuples on otherwise healthy IPs
		}
	}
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

	// Round 1: 256 MiB warmup download, followed by 60s idle with H3 background priming.
	s.open(1, 256*MiB, false)
	for !s.sessions[1].closed && s.now.Sub(s.epoch) < 30*time.Second {
		s.tick()
	}
	if !s.sessions[1].closed {
		t.Fatal("warmup round did not finish")
	}
	idleEnd := s.now.Add(60 * time.Second)
	for s.now.Before(idleEnd) {
		if len(s.warmUntil) == 0 {
			next := s.now.Add(5 * time.Second)
			if next.After(idleEnd) {
				next = idleEnd
			}
			s.now = next
			s.event(Event{Kind: evTick})
		} else {
			s.tick()
		}
	}

	// Round 2: 2048 MiB measured download after 60s idle (same size as live single benchmark).
	s.onRedial = func(lid uint64) {
		delete(badTuple, lid)
	}
	r2Start := s.now
	startReqs := len(s.startLog)
	s.open(2, 2048*MiB, false)
	idleTCP0 = countIdleTCP(s.state)
	for _, l := range s.state.lanes {
		if l.Track != TrackTCPv4 && !l.retired && !l.invalid && !l.reserved && !l.warmBusy && !l.busy() && l.node.state != StateQuarantined {
			idleH30++
		}
	}

	var measureStart, measureEnd time.Time
	for !s.sessions[2].closed && s.now.Sub(r2Start) < 90*time.Second {
		s.tick()
		if firstByte == 0 && s.sessions[2].sent > 0 {
			firstByte = s.now.Sub(r2Start)
		}
		sess := s.state.sessions[2]
		if sess != nil {
			peakReaders = max(peakReaders, s.state.readers)
			if sess.sent < openingFront {
				maxPausedLt64 = max(maxPausedLt64, countPausedStreams(s.state, sess))
			}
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
	reqPerSec = float64(len(s.startLog)-startReqs) / s.now.Sub(r2Start).Seconds()
	return
}
