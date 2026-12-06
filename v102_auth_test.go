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
				// Let prefix ranges (< 4 MiB) pass 206 validation and stream steadily;
				// expire tokV1 for later ranges (>= 4 MiB) so 401 fires while 206 streams are in flight.
				if s >= 4*MiB {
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
				// Drip ranges >= 256 KiB steadily so they remain actively streaming across the 3s refresh window.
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
						timer := time.NewTimer(55 * time.Millisecond)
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

func TestMountBearerTokenSyncAndProactiveRefresh(t *testing.T) {
	t.Run("MountKeepaliveSyncAndLifetimeCap", func(t *testing.T) {
		var (
			srvURL       string
			mu           sync.Mutex
			gdriveTok    = "Bearer mount-tok-gen1"
			otherTok     = "Bearer other-mount-tok1"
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
			tok := gdriveTok
			if strings.HasPrefix(body.Path, "/OtherMount/") {
				tok = otherTok
			}
			mu.Unlock()
			fileID := strings.TrimPrefix(body.Path, "/")
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{
					"url":    srvURL + "/drive/v3/files/" + fileID + "?alt=media",
					"header": map[string][]string{"Authorization": {tok}},
				},
			})
		}))
		defer srv.Close()
		srvURL = srv.URL

		b := makeTestBooster(t, Config{OpenListAPI: srv.URL})
		b.apiClient = srv.Client()

		now := time.Now()
		linkA, err := b.getLink(context.Background(), "/GoogleDrive/show/ep01.mkv", false)
		if err != nil {
			t.Fatal(err)
		}
		// Unknown-age first token must be conservatively capped at ~15m, never blindly +40m.
		if linkA.ExpiresAt.After(now.Add(BearerUnknownAgeTTL + 5*time.Second)) {
			t.Fatalf("unknown-age token TTL too long: %v", time.Until(linkA.ExpiresAt))
		}
		linkB, err := b.getLink(context.Background(), "/GoogleDrive/show/ep02.mkv", false)
		if err != nil {
			t.Fatal(err)
		}
		if !linkB.ExpiresAt.Equal(linkA.ExpiresAt) {
			t.Fatalf("same-mount unchanged token should share conservative expiry: A=%v B=%v", linkA.ExpiresAt, linkB.ExpiresAt)
		}
		if _, err := b.getLink(context.Background(), "/OtherMount/other.mkv", false); err != nil {
			t.Fatal(err)
		}

		// Force refresh while token is unchanged: must not blindly extend +40m.
		linkA2, err := b.getLink(context.Background(), "/GoogleDrive/show/ep01.mkv", true)
		if err != nil {
			t.Fatal(err)
		}
		if linkA2.ExpiresAt.After(now.Add(BearerUnknownAgeTTL + 5*time.Second)) {
			t.Fatalf("unchanged token refresh blindly extended TTL: %v", time.Until(linkA2.ExpiresAt))
		}

		// Keepalive before 90s must be a no-op.
		mu.Lock()
		callsBeforeEarly := len(linkCallPath)
		mu.Unlock()
		b.keepaliveOpenList(time.Now().Add(30 * time.Second))
		b.background.Wait()
		mu.Lock()
		if len(linkCallPath) != callsBeforeEarly {
			mu.Unlock()
			t.Fatalf("keepalive fired before 90s interval")
		}
		// Rotate OpenList token for /GoogleDrive and keep /OtherMount unchanged.
		gdriveTok = "Bearer mount-tok-gen2"
		callsBeforeKeepalive := len(linkCallPath)
		mu.Unlock()

		// Trigger 90s keepalive heartbeat: must call OpenList once on representative path
		// and automatically sync the rotated Bearer token to both ep01 and ep02 in linkCache.
		// First set ep01 as the most recently accessed /GoogleDrive path.
		if _, err := b.getLink(context.Background(), "/GoogleDrive/show/ep01.mkv", false); err != nil {
			t.Fatal(err)
		}
		keepaliveNow := time.Now().Add(OpenListKeepaliveInterval + time.Second)
		b.keepaliveOpenList(keepaliveNow)
		b.background.Wait()

		mu.Lock()
		deltaCalls := append([]string(nil), linkCallPath[callsBeforeKeepalive:]...)
		mu.Unlock()
		if len(deltaCalls) != 1 || deltaCalls[0] != "/GoogleDrive/show/ep01.mkv" {
			t.Fatalf("expected single keepalive call on representative path, got %d calls: %v", len(deltaCalls), deltaCalls)
		}

		b.linkCache.mu.Lock()
		gotA := b.linkCache.entries["/GoogleDrive/show/ep01.mkv"]
		gotB := b.linkCache.entries["/GoogleDrive/show/ep02.mkv"]
		gotOther := b.linkCache.entries["/OtherMount/other.mkv"]
		b.linkCache.mu.Unlock()

		_, tokA := extractBearerToken(gotA.Header)
		_, tokB := extractBearerToken(gotB.Header)
		_, tokOther := extractBearerToken(gotOther.Header)
		if tokA != "mount-tok-gen2" || tokB != "mount-tok-gen2" {
			t.Fatalf("mount Bearer token did not sync across cached entries on same mount")
		}
		if tokOther != "other-mount-tok1" {
			t.Fatalf("different mount entry was unexpectedly modified")
		}
		if gotB.ExpiresAt.Before(time.Now().Add(BearerFreshTTL - time.Minute)) {
			t.Fatalf("synced entry ExpiresAt not reset to fresh token window: %v", time.Until(gotB.ExpiresAt))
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

		// Seed linkCache with tokOld expiring in 5 minutes (< ProactiveRefreshLead = 10m),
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

	t.Run("ActiveSessionMountRotationSyncZero401", func(t *testing.T) {
		const totalSz = 10 * MiB
		payload := make([]byte, totalSz)
		for i := range payload {
			payload[i] = byte((i*23 + 9) & 0xff)
		}
		wantSum := sha256.Sum256(payload)

		const (
			tokOld = "Bearer mount-sync-old"
			tokNew = "Bearer mount-sync-new"
		)

		var (
			srvURL       string
			auth401s     atomic.Int32
			v2Reqs       atomic.Int32
			ep2LinkCalls atomic.Int32
			rotated      atomic.Bool
			startedBody  = make(chan struct{})
			startedOnce  sync.Once
		)

		srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			switch r.URL.Path {
			case "/api/fs/get":
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 200,
					"data": map[string]any{"name": "ep02.mkv", "size": totalSz, "is_dir": false},
				})
			case "/api/fs/link":
				var body struct {
					Path string `json:"path"`
				}
				_ = json.NewDecoder(r.Body).Decode(&body)
				if body.Path == "/GoogleDrive/ep02.mkv" {
					ep2LinkCalls.Add(1)
				}
				tok := tokOld
				if rotated.Load() {
					tok = tokNew
				}
				_ = json.NewEncoder(w).Encode(map[string]any{
					"code": 200,
					"data": map[string]any{
						"url":    srvURL + "/drive/v3/files/" + strings.TrimPrefix(body.Path, "/GoogleDrive/") + "?alt=media",
						"header": map[string][]string{"Authorization": {tok}},
					},
				})
			case "/api/fs/list":
				_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"content": []any{}}})
			case "/drive/v3/files/ep02.mkv", "/download/drive/v3/files/ep02.mkv":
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
				startedOnce.Do(func() { close(startedBody) })
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, totalSz))
				w.Header().Set("Content-Length", strconv.FormatInt(e-s+1, 10))
				w.WriteHeader(http.StatusPartialContent)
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

		// Pre-warm ep02 with tokOld and long expiry (40m) so expiry-based refresh will NOT trigger.
		if _, err := b.getLink(context.Background(), "/GoogleDrive/ep02.mkv", false); err != nil {
			t.Fatal(err)
		}
		b.linkCache.mu.Lock()
		entry := b.linkCache.entries["/GoogleDrive/ep02.mkv"]
		entry.ExpiresAt = time.Now().Add(40 * time.Minute)
		b.linkCache.entries["/GoogleDrive/ep02.mkv"] = entry
		b.linkCache.mu.Unlock()

		boostSrv := httptest.NewServer(b)
		defer boostSrv.Close()

		// Once ep02 begins streaming, rotate the mount token via sibling ep01.
		go func() {
			<-startedBody
			rotated.Store(true)
			_, _ = b.getLink(context.Background(), "/GoogleDrive/ep01.mkv", true)
		}()

		resp, err := http.Get(boostSrv.URL + "/GoogleDrive/ep02.mkv")
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil || len(body) != totalSz {
			t.Fatalf("download failed: len=%d err=%v", len(body), err)
		}
		if sha256.Sum256(body) != wantSum {
			t.Fatalf("SHA-256 mismatch during mount-sync proactive refresh")
		}
		if auth401s.Load() != 0 {
			t.Fatalf("expected 0 401s, got %d", auth401s.Load())
		}
		if v2Reqs.Load() == 0 {
			t.Fatalf("expected active ep02 download to pick up mount-rotated token seamlessly")
		}
		if calls := ep2LinkCalls.Load(); calls != 1 {
			t.Fatalf("expected ep02 to reuse synced mount token without extra /api/fs/link calls, got %d calls", calls)
		}

		boostSrv.Close()
		assertRuntimeReleased(t, b)
	})
}

func TestOpenListPrefetchDirSiblingsLargeDirAndSpacing(t *testing.T) {
	var (
		srvURL     string
		mu         sync.Mutex
		gotPerPage int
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

	b.prefetchDirSiblings("/GoogleDrive/Series/ep40.mkv")
	b.background.Wait()

	mu.Lock()
	defer mu.Unlock()
	if gotPerPage != 100 {
		t.Fatalf("expected per_page=100, got %d", gotPerPage)
	}
	want := []string{
		"/GoogleDrive/Series/ep41.mkv",
		"/GoogleDrive/Series/ep42.mkv",
		"/GoogleDrive/Series/ep43.mkv",
		"/GoogleDrive/Series/ep44.mkv",
	}
	if len(linkPaths) != len(want) {
		t.Fatalf("expected %d sibling prefetches, got %d: %v", len(want), len(linkPaths), linkPaths)
	}
	for i, w := range want {
		if linkPaths[i] != w {
			t.Fatalf("sibling[%d] = %q, want %q", i, linkPaths[i], w)
		}
	}
	if span := linkTimes[len(linkTimes)-1].Sub(linkTimes[0]); span < 250*time.Millisecond {
		t.Fatalf("expected gentle ~100ms spacing across 4 sibling prefetches, total span was %v", span)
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
