package main

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestAuth401KeepsActive206StreamsFlowingZeroGap(t *testing.T) {
	const totalSz = 12 * MiB
	payload := make([]byte, totalSz)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	wantSum := sha256.Sum256(payload)

	const (
		tokV1 = "Bearer v102-test-cred-alpha"
		tokV2 = "Bearer v102-test-cred-beta"
	)

	var (
		srvURL               string
		linkCalls            atomic.Int32
		auth401Count         atomic.Int32
		v1Validated206       atomic.Int32
		v1Completed206       atomic.Int32
		v1CanceledAfter206   atomic.Int32
		v2Requests           atomic.Int32
		refreshStartNs       atomic.Int64
		refreshEndNs         atomic.Int64
		refreshStartedSignal = make(chan struct{})
		refreshOnce          sync.Once
	)

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/get":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{"name": "episode.mkv", "size": totalSz, "is_dir": false},
			})
		case "/api/fs/link":
			n := linkCalls.Add(1)
			tok := tokV1
			if n >= 2 {
				refreshStartNs.CompareAndSwap(0, time.Now().UnixNano())
				refreshOnce.Do(func() { close(refreshStartedSignal) })
				// Simulate a slow 3-second OpenList token refresh.
				timer := time.NewTimer(3 * time.Second)
				select {
				case <-timer.C:
				case <-r.Context().Done():
					timer.Stop()
					return
				}
				refreshEndNs.CompareAndSwap(0, time.Now().UnixNano())
				tok = tokV2
			}
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{
					"url":    srvURL + "/drive/v3/files/fileA?alt=media",
					"header": map[string][]string{"Authorization": {tok}},
				},
			})
		case "/api/fs/list":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"content": []any{}}})
		case "/drive/v3/files/fileA", "/download/drive/v3/files/fileA":
			s, e, _, err := parseRange(r.Header.Get("Range"), totalSz)
			if err != nil {
				http.Error(w, err.Error(), http.StatusRequestedRangeNotSatisfiable)
				return
			}
			auth := r.Header.Get("Authorization")
			if auth == tokV1 {
				// Let prefix ranges (< 6 MiB) pass 206 validation and stream steadily;
				// expire tokV1 for later ranges (>= 6 MiB) so 401 fires while 206 streams are in flight.
				if s >= 6*MiB {
					auth401Count.Add(1)
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				v1Validated206.Add(1)
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, totalSz))
				w.Header().Set("Content-Length", strconv.FormatInt(e-s+1, 10))
				w.WriteHeader(http.StatusPartialContent)
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				// Drip ranges >= 256 KiB steadily (> SlowRatio*TCPRate so no spurious rescue)
				// while keeping 4..6 MiB actively streaming inside the 3s refresh window.
				const step = 64 << 10
				for pos := s; pos <= e; pos += step {
					if r.Context().Err() != nil {
						v1CanceledAfter206.Add(1)
						return
					}
					end := min(pos+step, e+1)
					if _, werr := w.Write(payload[pos:end]); werr != nil {
						v1CanceledAfter206.Add(1)
						return
					}
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
					if s >= HeadSeed && end <= e {
						delay := 30 * time.Millisecond
						if s >= 4*MiB {
							delay = 60 * time.Millisecond
						}
						timer := time.NewTimer(delay)
						select {
						case <-timer.C:
						case <-r.Context().Done():
							timer.Stop()
							v1CanceledAfter206.Add(1)
							return
						}
					}
				}
				v1Completed206.Add(1)
				return
			}
			if auth != tokV2 {
				auth401Count.Add(1)
				http.Error(w, "unauthorized", http.StatusUnauthorized)
				return
			}
			v2Requests.Add(1)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, totalSz))
			w.Header().Set("Content-Length", strconv.FormatInt(e-s+1, 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[s : e+1])
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	b := makeTestBooster(t, Config{
		OpenListAPI:   srv.URL,
		WindowBytes:   32 * MiB,
		ResidentBytes: 16 * MiB,
		GlobalResCap:  24 * MiB,
		MaxSlots:      16,
		SpecSlots:     4,
		TCPWorkers:    4,
		H3v4Workers:   0,
		H3v6Workers:   0,
	})
	b.apiClient = srv.Client()
	testLanes(b, srv.Client().Transport, 4)

	boostSrv := httptest.NewServer(b)
	defer boostSrv.Close()

	resp, err := http.Get(boostSrv.URL + "/GoogleDrive/episode.mkv")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		t.Fatalf("unexpected download status %d", resp.StatusCode)
	}

	type readSample struct {
		at    time.Time
		total int64
	}
	var samples []readSample
	buf := make([]byte, 32<<10)
	got := make([]byte, 0, totalSz)
	for {
		n, rerr := resp.Body.Read(buf)
		if n > 0 {
			got = append(got, buf[:n]...)
			samples = append(samples, readSample{at: time.Now(), total: int64(len(got))})
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatalf("client read failed at %d/%d: %v", len(got), totalSz, rerr)
		}
	}

	if len(got) != totalSz {
		t.Fatalf("short download: got %d want %d", len(got), totalSz)
	}
	if sha256.Sum256(got) != wantSum {
		t.Fatalf("SHA-256 mismatch after 401 hot link refresh")
	}
	if auth401Count.Load() == 0 {
		t.Fatalf("expected at least one upstream 401 to exercise hot refresh")
	}
	if v1Validated206.Load() == 0 {
		t.Fatalf("expected active 206 streams before 401")
	}
	if canceled := v1CanceledAfter206.Load(); canceled != 0 {
		t.Fatalf("active 206 streams were canceled on 401: canceled=%d validated=%d completed=%d", canceled, v1Validated206.Load(), v1Completed206.Load())
	}
	if v2Requests.Load() == 0 {
		t.Fatalf("expected post-refresh requests to use refreshed credentials")
	}

	rStart := time.Unix(0, refreshStartNs.Load())
	rEnd := time.Unix(0, refreshEndNs.Load())
	if rStart.IsZero() || rEnd.IsZero() || rEnd.Sub(rStart) < 2500*time.Millisecond {
		t.Fatalf("expected ~3s refresh window, got %v", rEnd.Sub(rStart))
	}

	// Verify Ready/Sent continuously advanced during the 3-second OpenList refresh window.
	winStart := rStart.Add(250 * time.Millisecond)
	winEnd := rEnd.Add(-250 * time.Millisecond)
	var beforeWin, endWin int64
	var inWinSamples int
	for _, sm := range samples {
		if sm.at.Before(winStart) {
			beforeWin = sm.total
		} else if !sm.at.After(winEnd) {
			inWinSamples++
			endWin = sm.total
		}
	}
	bytesDuringRefresh := endWin - beforeWin
	if inWinSamples == 0 || bytesDuringRefresh < 1*MiB {
		t.Fatalf("stream stalled during 3s auth refresh: samples=%d bytes_during_refresh=%d (before=%d end=%d)", inWinSamples, bytesDuringRefresh, beforeWin, endWin)
	}

	boostSrv.Close()
	assertRuntimeReleased(t, b)
}

func TestOpenListKeepaliveIdleSleepAndProactiveRefresh(t *testing.T) {
	t.Run("KeepaliveActiveAnd20mIdleSleepWithBackoff", func(t *testing.T) {
		var (
			srvURL       string
			mu           sync.Mutex
			failLinks    bool
			linkCallPath []string
		)

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.URL.Path != "/api/fs/link" {
				http.NotFound(w, r)
				return
			}
			var body struct {
				Path string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			linkCallPath = append(linkCallPath, body.Path)
			fail := failLinks
			mu.Unlock()
			if fail {
				http.Error(w, "upstream down", http.StatusBadGateway)
				return
			}
			fileID := strings.TrimPrefix(body.Path, "/")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{
					"url":    srvURL + "/drive/v3/files/" + fileID + "?alt=media",
					"header": map[string][]string{"Authorization": {"Bearer single-path-tok"}},
				},
			})
		}))
		defer srv.Close()
		srvURL = srv.URL

		b := makeTestBooster(t, Config{OpenListAPI: srv.URL})
		b.apiClient = srv.Client()

		now := time.Now()
		// Without any real client access, keepalive and refreshRecentLinks must emit 0 OpenList calls.
		linkA, err := b.getLink(context.Background(), "/GoogleDrive/show/ep01.mkv", false)
		if err != nil {
			t.Fatal(err)
		}
		if linkA.ExpiresAt.Before(now.Add(DefaultLinkTTL-5*time.Second)) || linkA.ExpiresAt.After(now.Add(DefaultLinkTTL+5*time.Second)) {
			t.Fatalf("expected DefaultLinkTTL (~40m), got %v", time.Until(linkA.ExpiresAt))
		}
		mu.Lock()
		callsInit := len(linkCallPath)
		mu.Unlock()
		b.keepaliveOpenList(now.Add(OpenListKeepaliveInterval + time.Second))
		b.background.Wait()
		mu.Lock()
		if len(linkCallPath) != callsInit {
			mu.Unlock()
			t.Fatalf("keepalive fired with no real client access")
		}
		mu.Unlock()

		// Record real client access at now: early keepalive (<90s) is a no-op, >=90s fires once.
		b.noteClientAccess(now)
		b.keepaliveOpenList(now.Add(30 * time.Second))
		b.background.Wait()
		mu.Lock()
		if len(linkCallPath) != callsInit {
			mu.Unlock()
			t.Fatalf("keepalive fired before 90s interval")
		}
		mu.Unlock()

		b.keepaliveOpenList(now.Add(OpenListKeepaliveInterval + time.Second))
		b.background.Wait()
		mu.Lock()
		if len(linkCallPath) != callsInit+1 || linkCallPath[callsInit] != "/GoogleDrive/show/ep01.mkv" {
			got := append([]string(nil), linkCallPath[callsInit:]...)
			mu.Unlock()
			t.Fatalf("expected single keepalive call, got %v", got)
		}
		callsAfterKeepalive := len(linkCallPath)
		// Verify RefreshAfter was retained on forced refresh (>= 15s) to prevent immediate repeat refresh.
		b.linkCache.mu.Lock()
		refreshed := b.linkCache.entries["/GoogleDrive/show/ep01.mkv"]
		b.linkCache.mu.Unlock()
		if refreshed.RefreshAfter.IsZero() || time.Until(refreshed.RefreshAfter) < 10*time.Second {
			mu.Unlock()
			t.Fatalf("expected RefreshAfter >= 15s after refresh, got %v", refreshed.RefreshAfter)
		}
		// Failure triggers exponential backoff (180s), suppressing another call at +91s.
		failLinks = true
		mu.Unlock()

		b.keepaliveOpenList(now.Add(2*OpenListKeepaliveInterval + 2*time.Second))
		b.background.Wait()
		mu.Lock()
		if len(linkCallPath) != callsAfterKeepalive+1 {
			mu.Unlock()
			t.Fatalf("expected failing keepalive attempt")
		}
		callsAfterFail := len(linkCallPath)
		mu.Unlock()

		b.keepaliveOpenList(now.Add(3*OpenListKeepaliveInterval + 3*time.Second))
		b.background.Wait()
		mu.Lock()
		if len(linkCallPath) != callsAfterFail {
			mu.Unlock()
			t.Fatalf("keepalive ignored exponential backoff after failure")
		}
		failLinks = false
		mu.Unlock()

		// Once >= 20 minutes pass without real client access, BOTH keepaliveOpenList and
		// refreshRecentLinks must make strictly 0 OpenList requests.
		idleNow := now.Add(OpenListKeepaliveIdle + time.Second)
		b.linkCache.mu.Lock()
		entry := b.linkCache.entries["/GoogleDrive/show/ep01.mkv"]
		entry.ExpiresAt = idleNow.Add(time.Minute)
		entry.RefreshAfter = time.Time{}
		b.linkCache.entries["/GoogleDrive/show/ep01.mkv"] = entry
		b.linkCache.mu.Unlock()

		b.keepaliveOpenList(idleNow)
		b.refreshRecentLinks(idleNow)
		b.background.Wait()
		mu.Lock()
		afterIdle := len(linkCallPath)
		mu.Unlock()
		if afterIdle != callsAfterFail {
			t.Fatalf("expected strictly 0 OpenList calls after 20m idle, got %d", afterIdle-callsAfterFail)
		}
	})

	t.Run("ActiveSessionProactiveRefreshZero401", func(t *testing.T) {
		const totalSz = 10 * MiB
		payload := make([]byte, totalSz)
		for i := range payload {
			payload[i] = byte((i*13 + 5) & 0xff)
		}
		wantSum := sha256.Sum256(payload)

		const (
			tokOld = "Bearer proactive-old-cred"
			tokNew = "Bearer proactive-new-cred"
		)

		var (
			srvURL       string
			auth401s     atomic.Int32
			v2Reqs       atomic.Int32
			linkRefresh  atomic.Int32
			openlistNext atomic.Bool
		)

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/fs/get":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 200,
					"data": map[string]any{"name": "movie.mkv", "size": totalSz, "is_dir": false},
				})
			case "/api/fs/link":
				tok := tokOld
				if openlistNext.Load() {
					linkRefresh.Add(1)
					tok = tokNew
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 200,
					"data": map[string]any{
						"url":    srvURL + "/drive/v3/files/movie?alt=media",
						"header": map[string][]string{"Authorization": {tok}},
					},
				})
			case "/api/fs/list":
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"content": []any{}}})
			case "/drive/v3/files/movie", "/download/drive/v3/files/movie":
				s, e, _, err := parseRange(r.Header.Get("Range"), totalSz)
				if err != nil {
					http.Error(w, err.Error(), http.StatusRequestedRangeNotSatisfiable)
					return
				}
				auth := r.Header.Get("Authorization")
				if auth != tokOld && auth != tokNew {
					auth401s.Add(1)
					http.Error(w, "unauthorized", http.StatusUnauthorized)
					return
				}
				if auth == tokNew {
					v2Reqs.Add(1)
				}
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, totalSz))
				w.Header().Set("Content-Length", strconv.FormatInt(e-s+1, 10))
				w.WriteHeader(http.StatusPartialContent)
				// Pace slightly so multiple waves are dispatched during the download.
				const step = 128 << 10
				for pos := s; pos <= e; pos += step {
					end := min(pos+step, e+1)
					if _, werr := w.Write(payload[pos:end]); werr != nil {
						return
					}
					if fl, ok := w.(http.Flusher); ok {
						fl.Flush()
					}
					time.Sleep(15 * time.Millisecond)
				}
			default:
				http.NotFound(w, r)
			}
		}))
		defer srv.Close()
		srvURL = srv.URL

		b := makeTestBooster(t, Config{
			OpenListAPI:   srv.URL,
			WindowBytes:   24 * MiB,
			ResidentBytes: 12 * MiB,
			GlobalResCap:  16 * MiB,
			MaxSlots:      16,
			SpecSlots:     4,
			TCPWorkers:    2,
			H3v4Workers:   0,
			H3v6Workers:   0,
		})
		b.apiClient = srv.Client()
		testLanes(b, srv.Client().Transport, 2)

		// Seed linkCache with tokOld expiring in 5 minutes (< ProactiveRefreshLead = 8m),
		// and mark RefreshAfter in the future so cache hit itself doesn't refresh before GET starts.
		if _, err := b.getLink(context.Background(), "/GoogleDrive/movie.mkv", false); err != nil {
			t.Fatal(err)
		}
		b.linkCache.mu.Lock()
		entry := b.linkCache.entries["/GoogleDrive/movie.mkv"]
		entry.ExpiresAt = time.Now().Add(5 * time.Minute)
		entry.RefreshAfter = time.Now().Add(5 * time.Minute)
		b.linkCache.entries["/GoogleDrive/movie.mkv"] = entry
		b.linkCache.mu.Unlock()

		// OpenList now serves the rotated token.
		openlistNext.Store(true)

		boostSrv := httptest.NewServer(b)
		defer boostSrv.Close()

		resp, err := http.Get(boostSrv.URL + "/GoogleDrive/movie.mkv")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || len(body) != totalSz {
			t.Fatalf("download failed: len=%d err=%v", len(body), err)
		}
		if sha256.Sum256(body) != wantSum {
			t.Fatalf("SHA-256 mismatch during proactive refresh")
		}
		if auth401s.Load() != 0 {
			t.Fatalf("expected 0 upstream 401s with proactive refresh, got %d", auth401s.Load())
		}
		if linkRefresh.Load() == 0 {
			t.Fatalf("expected active session to trigger proactive refresh before expiry")
		}
		if v2Reqs.Load() == 0 {
			t.Fatalf("expected subsequent range requests in active download to use rotated token")
		}

		boostSrv.Close()
		assertRuntimeReleased(t, b)
	})
}

func TestOpenListPrefetchDirSiblingsSinglePageAndNoMetaOverwrite(t *testing.T) {
	var (
		srvURL     string
		mu         sync.Mutex
		gotPerPage int
		gotPages   []int
		linkTimes  []time.Time
		linkPaths  []string
	)
	items := make([]listItem, 60)
	for i := range items {
		items[i] = listItem{
			Name:     fmt.Sprintf("ep%02d.mkv", i+1),
			Size:     100 * MiB,
			IsDir:    false,
			Modified: "2026-12-01T00:00:00Z",
		}
	}

	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/list":
			var body struct {
				Path    string `json:"path"`
				Page    int    `json:"page"`
				PerPage int    `json:"per_page"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			gotPerPage = body.PerPage
			gotPages = append(gotPages, body.Page)
			mu.Unlock()
			end := min(len(items), body.PerPage)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{"content": items[:end], "total": len(items)},
			})
		case "/api/fs/link":
			var body struct {
				Path string `json:"path"`
			}
			_ = json.NewDecoder(r.Body).Decode(&body)
			mu.Lock()
			linkPaths = append(linkPaths, body.Path)
			linkTimes = append(linkTimes, time.Now())
			mu.Unlock()
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{
					"url":    srvURL + "/drive/v3/files/x?alt=media",
					"header": map[string][]string{},
				},
			})
		default:
			http.NotFound(w, r)
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	b := makeTestBooster(t, Config{OpenListAPI: srv.URL})
	b.apiClient = srv.Client()

	// Seed an existing unexpired metaCache entry (even past FreshUntil) to verify /api/fs/list never overwrites it.
	b.metaCache.mu.Lock()
	b.metaCache.entries["/GoogleDrive/Series/ep41.mkv"] = cachedMeta{
		Name:       "ep41.mkv",
		Size:       100 * MiB,
		ETag:       `"authoritative-etag"`,
		FreshUntil: time.Now().Add(-time.Minute),
		ExpiresAt:  time.Now().Add(30 * time.Minute),
	}
	b.metaCache.mu.Unlock()

	b.prefetchDirSiblings("/GoogleDrive/Series/ep40.mkv")
	b.background.Wait()

	mu.Lock()
	defer mu.Unlock()
	if gotPerPage != 64 || len(gotPages) != 1 || gotPages[0] != 1 {
		t.Fatalf("expected single page 1 with per_page=64, got per_page=%d pages=%v", gotPerPage, gotPages)
	}
	want := []string{
		"/GoogleDrive/Series/ep41.mkv",
		"/GoogleDrive/Series/ep42.mkv",
	}
	if len(linkPaths) != len(want) {
		t.Fatalf("expected %d forward sibling prefetches, got %d: %v", len(want), len(linkPaths), linkPaths)
	}
	for i, w := range want {
		if linkPaths[i] != w {
			t.Fatalf("sibling[%d] = %q, want %q", i, linkPaths[i], w)
		}
	}
	if span := linkTimes[len(linkTimes)-1].Sub(linkTimes[0]); span < 80*time.Millisecond {
		t.Fatalf("expected gentle ~100ms spacing across sibling prefetches, total span was %v", span)
	}
	b.metaCache.mu.Lock()
	gotMeta := b.metaCache.entries["/GoogleDrive/Series/ep41.mkv"]
	b.metaCache.mu.Unlock()
	if gotMeta.ETag != `"authoritative-etag"` {
		t.Fatalf("/api/fs/list overwrote unexpired metaCache entry: got ETag=%q", gotMeta.ETag)
	}
}

func TestAuthSchedulerHeaderAcceptedAndStopUnvalidated(t *testing.T) {
	if AuthLimit != 25*time.Second {
		t.Fatalf("expected AuthLimit=25s, got %v", AuthLimit)
	}
	s := newSim(t, defaults(), simLanes(4, 0))
	const size = 16 * MiB
	// Moderate speed so validated attempt 2 (1 MiB) stays actively streaming across the 401 tick.
	s.speed = func(_ *sim, _ *fakeAttempt) float64 { return 512 << 10 }
	s.header = func(s *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		switch a.lease.ID {
		case 1, 2:
			return 50 * time.Millisecond, resultOK, 0
		case 3:
			return 100 * time.Millisecond, resultAuth, 0
		default:
			if a.lease.Generation == 1 {
				return 300 * time.Millisecond, resultOK, 0
			}
			return 50 * time.Millisecond, resultOK, 0
		}
	}
	s.open(1, size, false)

	var sawAuthBlocked bool
	for range 20 {
		s.tick()
		sess := s.state.sessions[1]
		if sess != nil && sess.authBlocked {
			sawAuthBlocked = true
			// Attempt 2 already received 206 header and MUST remain alive & uncanceled.
			a2 := s.state.attempts[2]
			if a2 == nil || a2.canceled {
				t.Fatalf("validated attempt 2 was killed on 401")
			}
			// Any unvalidated attempt still present must be marked canceled.
			for id, a := range s.state.attempts {
				if a.header.IsZero() && !a.canceled {
					t.Fatalf("unvalidated attempt %d was not canceled on 401", id)
				}
			}
			break
		}
	}
	if !sawAuthBlocked {
		t.Fatalf("session never entered authBlocked")
	}

	// Verify validated attempt 2 continues receiving grants and advancing Ready while authBlocked is true.
	readyAtBlock := s.state.sessions[1].ready
	for range 15 {
		s.tick()
	}
	if s.state.sessions[1].ready <= readyAtBlock {
		t.Fatalf("validated stream failed to advance Ready while authBlocked: before=%d after=%d", readyAtBlock, s.state.sessions[1].ready)
	}

	// Also verify header() accepts a valid 206 evHeader even if generation bumped (proactive refresh).
	s.event(Event{Kind: evLink, Session: 1, LinkChanged: true})
	s.speed = func(_ *sim, _ *fakeAttempt) float64 { return 8 * MiB }
	s.run(10 * time.Second)
	if s.sessions[1].sent != size {
		t.Fatalf("download did not finish cleanly after hot auth refresh: sent=%d want=%d", s.sessions[1].sent, size)
	}

	// Direct check: header() must not kill an uncanceled attempt whose Generation != s.generation or while s.authBlocked.
	st := newSchedState(defaults(), schedLimits{slots: 8, specs: 2, softTCP: 8})
	now := time.Unix(100, 0)
	Step(st, Event{Kind: evRoster, At: now, Lanes: simLanes(2, 0)})
	Step(st, Event{Kind: evOpen, At: now, Session: 7, Size: 4 * MiB})
	sess := st.sessions[7]
	if len(st.attempts) == 0 {
		t.Fatalf("expected initial attempt")
	}
	var targetID uint64
	for id := range st.attempts {
		targetID = id
		break
	}
	// Simulate generation bump + authBlocked before evHeader arrives.
	sess.generation++
	sess.authBlocked = true
	effects := Step(st, Event{Kind: evHeader, At: now.Add(50 * time.Millisecond), ID: targetID, TTFB: 50 * time.Millisecond})
	for _, ef := range effects {
		if ef.Kind == efCancel && ef.ID == targetID {
			t.Fatalf("header() canceled valid 206 attempt %d due to generation mismatch or authBlocked", targetID)
		}
	}
	if a := st.attempts[targetID]; a == nil || a.canceled || a.header.IsZero() {
		t.Fatalf("expected attempt %d to stay alive and validated after evHeader", targetID)
	}
}
