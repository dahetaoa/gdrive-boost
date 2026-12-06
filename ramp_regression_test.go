package main

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"
)

func TestRampHeadDualH3RaceAndMicroProbe(t *testing.T) {
	tun := defaults()
	tun.TCPHeader = 850 * time.Millisecond
	tun.H3Header = 350 * time.Millisecond
	roster := simLanes(60, 16)
	for i := range 60 {
		roster[i].IP = roster[i%12].IP
	}
	s := newSim(t, tun, roster)
	s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
	s.capacity = 150 * MiB
	for _, l := range s.state.lanes {
		if l.Track != TrackTCPv4 {
			l.warmPrimedAt = s.now
			l.warmRate = 4 * MiB
		}
	}

	// Track which H3 lane gets the first shadow on Lo==0 and make it crawl;
	// the second H3 shadow (different IP + other H3 track) must win fb_ms <= 425ms.
	var slowH3Lane uint64
	s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		if a.track == TrackTCPv4 {
			return 850 * time.Millisecond, resultOK, 0
		}
		return 350 * time.Millisecond, resultOK, 0
	}
	s.speed = func(_ *sim, a *fakeAttempt) float64 {
		if a.lease.Lane == slowH3Lane {
			return 0.10 * MiB
		}
		if a.track != TrackTCPv4 {
			return 4 * MiB
		}
		return 8 * MiB
	}

	s.open(1, 256*MiB, false)
	var headH3 []Lease
	for _, w := range s.startLog {
		if w.lease.Span.Lo == 0 && w.lease.Hedge {
			headH3 = append(headH3, w.lease)
		}
	}
	if len(headH3) != 2 {
		t.Fatalf("expected 2 dual-track H3 racers on 0..256 KiB head piece, got %d", len(headH3))
	}
	l0 := s.state.laneByID[headH3[0].Lane]
	l1 := s.state.laneByID[headH3[1].Lane]
	if headH3[0].Span.Hi != HeadSeed || headH3[0].BodyProbe != int64(ReadBuffer) || headH3[1].BodyProbe != int64(ReadBuffer) {
		t.Fatalf("head piece/probe mismatch: %+v %+v", headH3[0], headH3[1])
	}
	if l0.IP == l1.IP || l0.Track == l1.Track {
		t.Fatalf("head H3 racers must use distinct IP and dual tracks: %v/%s vs %v/%s", l0.Track, l0.IP, l1.Track, l1.IP)
	}
	slowH3Lane = headH3[0].Lane

	var fb time.Duration
	for !s.sessions[1].closed && s.now.Sub(s.epoch) < 10*time.Second {
		s.tick()
		if fb == 0 && s.sessions[1].sent > 0 {
			fb = s.now.Sub(s.epoch)
		}
	}
	t.Logf("dual-H3 head race (1st H3 crawling): fb=%v", fb)
	if fb == 0 || fb > 450*time.Millisecond {
		t.Fatalf("expected fb <= 450ms despite 1st H3 crawling, got %v", fb)
	}
	s.run(2 * time.Second)
}

func TestRampWarmRateFilterAnd16MiBCoverageShrink(t *testing.T) {
	r := newRig(t, defaults(), simLanes(60, 32))
	st := r.st
	// Prime half the H3 lanes fast (5 MiB/s) and half slow (0.3 MiB/s).
	slowIPs := map[string]bool{}
	h3Idx := 0
	for _, l := range st.lanes {
		if l.Track == TrackTCPv4 {
			continue
		}
		bt := 100 * time.Millisecond // 512 KiB / 0.1s = 5 MiB/s
		if h3Idx%2 == 1 {
			bt = 1700 * time.Millisecond // 512 KiB / 1.7s = 0.3 MiB/s
			slowIPs[l.IP] = true
		}
		h3Idx++
		r.step(Event{Kind: evWarmDone, ID: l.ID, Result: attemptResult{Kind: resultOK, Read: 512 << 10, BodyTime: bt}})
	}
	leases := starts(r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB}))
	s := st.sessions[1]
	if s.trainedPrefix {
		t.Fatal("public warmRate must not set trainedPrefix")
	}
	var maxH3Hi int64
	h3Copies := 0
	for _, q := range leases {
		l := st.laneByID[q.Lane]
		if l.Track != TrackTCPv4 && q.Hedge && q.Span.Lo < openingFront {
			h3Copies++
			maxH3Hi = max(maxH3Hi, q.Span.Hi)
			if q.Span.Lo > 0 && slowIPs[l.IP] {
				t.Fatalf("slow-primed H3 (%s, warmRate=%.2f) selected for %+v", l.IP, l.warmRate/MiB, q.Span)
			}
		}
	}
	t.Logf("fast-primed H3 copies=%d maxH3Hi=%.2fMiB next@t0=%.2fMiB", h3Copies, float64(maxH3Hi)/MiB, float64(s.next)/MiB)
	if maxH3Hi != openingH3Cap || h3Copies < 11 {
		t.Fatalf("expected fast-primed H3 to cover 0..12 MiB when quota ample, got copies=%d maxHi=%.2f MiB", h3Copies, float64(maxH3Hi)/MiB)
	}

	// Quota-tight shrink check: when tokens <= 80, H3 opening copies shrink to <= 4 MiB.
	r2 := newRig(t, defaults(), simLanes(60, 32))
	r2.st.tokens = 70
	for _, l := range r2.st.lanes {
		if l.Track != TrackTCPv4 {
			l.warmPrimedAt = r2.now
			l.warmRate = 5 * MiB
		}
	}
	leases2 := starts(r2.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB}))
	var maxHiTight int64
	for _, q := range leases2 {
		if r2.st.laneByID[q.Lane].Track != TrackTCPv4 && q.Hedge {
			maxHiTight = max(maxHiTight, q.Span.Hi)
		}
	}
	if maxHiTight > 4*MiB {
		t.Fatalf("expected H3 opening coverage to shrink <= 4 MiB when tokens<=80, got %.2f MiB", float64(maxHiTight)/MiB)
	}
}

func TestRampTimeline0To64MiBWithSlowTCPPieces(t *testing.T) {
	runRamp := func(t *testing.T, slowPieces bool) (nextAtT0 int64, fb, t12, u64, t64 time.Duration, h3Rescues, totalReqs int) {
		tun := defaults()
		tun.TCPHeader = 850 * time.Millisecond
		tun.H3Header = 350 * time.Millisecond
		roster := simLanes(60, 32)
		for i := range 60 {
			roster[i].IP = roster[i%12].IP
		}
		s := newSim(t, tun, roster)
		s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
		s.capacity = 140 * MiB
		for _, l := range s.state.lanes {
			if l.Track != TrackTCPv4 {
				l.warmPrimedAt = s.now
				l.warmRate = 4 * MiB
			}
		}

		s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			if a.track == TrackTCPv4 {
				return 820*time.Millisecond + time.Duration(a.lease.ID*19%120)*time.Millisecond, resultOK, 0
			}
			return 345*time.Millisecond + time.Duration(a.lease.ID*11%40)*time.Millisecond, resultOK, 0
		}
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			if slowPieces && a.track == TrackTCPv4 && !a.lease.Hedge {
				if a.lease.Span.Lo == 22*MiB || a.lease.Span.Lo == 34*MiB || a.lease.Span.Lo == 52*MiB {
					return 0.25 * MiB
				}
			}
			if a.track != TrackTCPv4 {
				return 4 * MiB
			}
			return 6 * MiB
		}

		s.open(1, 256*MiB, false)
		nextAtT0 = s.state.sessions[1].next
		for !s.sessions[1].closed && s.now.Sub(s.epoch) < 15*time.Second {
			s.tick()
			el := s.now.Sub(s.epoch)
			ss := s.sessions[1].snapshot
			if fb == 0 && s.sessions[1].sent > 0 {
				fb = el
			}
			if t12 == 0 && ss.Ready >= openingH3Cap {
				t12 = el
			}
			if u64 == 0 && ss.Unique >= openingFront {
				u64 = el
			}
			if t64 == 0 && ss.Ready >= openingFront {
				t64 = el
			}
		}
		for _, w := range s.startLog {
			if w.lease.Hedge && w.lease.Span.Lo >= openingH3Cap && w.lease.Span.Lo < openingFront && s.lanes[w.lease.Lane].Track != TrackTCPv4 {
				h3Rescues++
			}
		}
		totalReqs = len(s.startLog)
		s.run(2 * time.Second)
		return
	}

	t.Run("warm_clean_ramp", func(t *testing.T) {
		nextAtT0, fb, t12, u64, t64, h3Rescues, totalReqs := runRamp(t, false)
		t.Logf("warm_clean: next@t0=%.2fMiB fb=%v t12=%v u64=%v t64=%v R64-U64=%v h3Rescues=%d totalReqs=%d",
			float64(nextAtT0)/MiB, fb, t12, u64, t64, t64-u64, h3Rescues, totalReqs)
		if fb > 425*time.Millisecond || t12 > 950*time.Millisecond || t64 > 1700*time.Millisecond {
			t.Fatalf("warm clean ramp missed target: next@t0=%.2f fb=%v t12=%v t64=%v gap=%v", float64(nextAtT0)/MiB, fb, t12, t64, t64-u64)
		}
		if h3Rescues != 0 {
			t.Fatalf("expected 0 spurious H3 rescues on clean TCP ramp, got %d", h3Rescues)
		}
	})

	t.Run("three_crawling_tcp_pieces_rescued_by_hot_h3", func(t *testing.T) {
		nextAtT0, fb, t12, u64, t64, h3Rescues, totalReqs := runRamp(t, true)
		t.Logf("slow_tcp_rescue: next@t0=%.2fMiB fb=%v t12=%v u64=%v t64=%v R64-U64=%v h3Rescues=%d totalReqs=%d",
			float64(nextAtT0)/MiB, fb, t12, u64, t64, t64-u64, h3Rescues, totalReqs)
		if fb > 425*time.Millisecond || t12 > 950*time.Millisecond || t64 > 2150*time.Millisecond {
			t.Fatalf("slow TCP rescue ramp regressed: next@t0=%.2f fb=%v t12=%v t64=%v gap=%v", float64(nextAtT0)/MiB, fb, t12, t64, t64-u64)
		}
		if h3Rescues != 3 {
			t.Fatalf("expected exactly 3 targeted hot-H3 rescues for the 3 crawling pieces, got %d", h3Rescues)
		}
	})
}

func TestRampFourWayConcurrentBudgetSafe(t *testing.T) {
	tun := defaults()
	tun.TCPHeader = 850 * time.Millisecond
	tun.H3Header = 350 * time.Millisecond
	roster := simLanes(60, 32)
	for i := range 60 {
		roster[i].IP = roster[i%12].IP
	}
	s := newSim(t, tun, roster)
	s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
	s.capacity = 140 * MiB
	for _, l := range s.state.lanes {
		if l.Track != TrackTCPv4 {
			l.warmPrimedAt = s.now
			l.warmRate = 4 * MiB
		}
	}
	for id := uint64(1); id <= 4; id++ {
		s.open(id, 512*MiB, false)
	}
	for s.now.Sub(s.epoch) < 40*time.Second {
		done := true
		for id := uint64(1); id <= 4; id++ {
			if !s.sessions[id].closed {
				done = false
			}
		}
		if done {
			break
		}
		s.tick()
	}
	peak60s := maxRollingMinuteStarts(s.startLog)
	t.Logf("4-way 512MiB: peak60s=%d totalStarts=%d dur=%v", peak60s, len(s.startLog), s.now.Sub(s.epoch))
	if peak60s > minuteLimit {
		t.Fatalf("4-way rolling 60s starts %d exceeded %d", peak60s, minuteLimit)
	}
	s.run(2 * time.Second)
}

func TestOpenListDirSiblingPrefetchAndCooldown(t *testing.T) {
	data := testPayload(1024)
	up, _, closeUp := localUpstreams(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if span, ok := testServeRange(w, r, data); ok {
			_, _ = w.Write(data[span.Lo:span.Hi])
		}
	}), "h2")
	defer closeUp()
	var listCalls, getCalls, linkCalls atomic.Int32
	ol := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var body map[string]any
		_ = json.NewDecoder(r.Body).Decode(&body)
		p, _ := body["path"].(string)
		switch r.URL.Path {
		case "/api/fs/list":
			listCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{
					"content": []map[string]any{
						{"name": "ep01.bin", "size": 1024, "is_dir": false, "modified": "2026-01-01T00:00:00Z"},
						{"name": "ep02.bin", "size": 2048, "is_dir": false, "modified": "2026-01-01T00:00:00Z"},
						{"name": "ep03.bin", "size": 4096, "is_dir": false, "modified": "2026-01-01T00:00:00Z"},
						{"name": "ep04.bin", "size": 8192, "is_dir": false, "modified": "2026-01-01T00:00:00Z"},
					},
				},
			})
		case "/api/fs/get":
			getCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{"name": p, "size": 1024, "is_dir": false},
			})
		case "/api/fs/link":
			linkCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{"url": up.URL + p},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer ol.Close()

	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 2})
	testLanes(b, up.Client().Transport, 2)

	// HEAD must only prefetch its own link, NEVER list the directory, and enforce 250ms global throttle.
	w := httptest.NewRecorder()
	b.ServeHTTP(w, httptest.NewRequest(http.MethodHead, "/show/ep01.bin", nil))
	wThrottle := httptest.NewRecorder()
	b.ServeHTTP(wThrottle, httptest.NewRequest(http.MethodHead, "/show/ep02.bin", nil))
	b.background.Wait()
	if w.Code != 200 || wThrottle.Code != 200 {
		t.Fatalf("HEAD failed: %d %d", w.Code, wThrottle.Code)
	}
	if listCalls.Load() != 0 {
		t.Fatalf("HEAD must not call /api/fs/list, got %d", listCalls.Load())
	}
	if linkCalls.Load() != 1 {
		t.Fatalf("HEAD global 250ms throttle expected 1 link call (ep01 only), got %d", linkCalls.Load())
	}

	// Range GET with RangeStart > 0 must NOT trigger directory sibling prefetch.
	reqMid := httptest.NewRequest(http.MethodGet, "/show/ep01.bin", nil)
	reqMid.Header.Set("Range", "bytes=512-1023")
	wMid := httptest.NewRecorder()
	b.ServeHTTP(wMid, reqMid)
	b.background.Wait()
	if wMid.Code != 206 {
		t.Fatalf("mid-file GET failed: %d", wMid.Code)
	}
	if listCalls.Load() != 0 {
		t.Fatalf("RangeStart>0 GET must not list directory, got %d", listCalls.Load())
	}

	// Real GET with RangeStart == 0 triggers single-page directory prefetch for at most 2 forward siblings.
	wGet := httptest.NewRecorder()
	b.ServeHTTP(wGet, httptest.NewRequest(http.MethodGet, "/show/ep01.bin", nil))
	b.background.Wait()
	if wGet.Code != 200 {
		t.Fatalf("GET failed: %d", wGet.Code)
	}
	if listCalls.Load() != 1 {
		t.Fatalf("expected 1 /api/fs/list call on RangeStart==0 GET, got %d", listCalls.Load())
	}
	for _, sib := range []string{"/show/ep02.bin", "/show/ep03.bin"} {
		_, mHit, err := b.getMetaOptHit(context.Background(), sib, false)
		if err != nil || !mHit {
			t.Fatalf("expected metaCache hit for %s: hit=%v err=%v", sib, mHit, err)
		}
		_, lHit, err := b.getLinkHit(context.Background(), sib, false)
		if err != nil || !lHit {
			t.Fatalf("expected linkCache hit for %s: hit=%v err=%v", sib, lHit, err)
		}
	}
	b.linkCache.mu.Lock()
	_, ep04Cached := b.linkCache.entries["/show/ep04.bin"]
	b.linkCache.mu.Unlock()
	if ep04Cached {
		t.Fatal("prefetchDirSiblings exceeded 2 forward sibling links (cached ep04)")
	}
	// Repeated GET in the same directory must NOT re-list within 10m cooldown.
	w2 := httptest.NewRecorder()
	b.ServeHTTP(w2, httptest.NewRequest(http.MethodGet, "/show/ep02.bin", nil))
	b.background.Wait()
	if listCalls.Load() != 1 {
		t.Fatalf("dir prefetch ignored 10m cooldown: listCalls=%d", listCalls.Load())
	}
	if linkCalls.Load() > 3 {
		t.Fatalf("expected <=3 /api/fs/link calls (ep01 + 2 siblings), got %d", linkCalls.Load())
	}
}
