package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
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

func makeTestBooster(t *testing.T, cfg Config) *Booster {
	t.Helper()
	b := makeBooster(cfg, false)
	t.Cleanup(b.Close)
	return b
}

func testLanes(b *Booster, rt http.RoundTripper, count int) {
	var lanes []*wireLane
	for i := range count {
		lanes = append(lanes, &wireLane{laneSpec: laneSpec{ID: uint64(i + 1), IP: fmt.Sprintf("127.0.0.%d", i+1), Track: TrackTCPv4, InitiallyUp: true}, tun: b.tun, testTransport: rt})
	}
	b.setLanes(lanes)
}

func assertRuntimeReleased(t *testing.T, b *Booster) {
	t.Helper()
	b.Close()
	st := b.sched.st
	if len(st.sessions) != 0 || len(st.attempts) != 0 || st.active != 0 || st.permits != 0 || st.backed != 0 || st.resident != 0 || st.specs != 0 {
		t.Fatalf("scheduler quota leaked: sessions=%d attempts=%d slots=%d spec=%d permit=%d resident=%d backing=%d", len(st.sessions), len(st.attempts), st.active, st.specs, st.permits, st.resident, st.backed)
	}
}

func TestValidateUpstreamRange(t *testing.T) {
	var etag atomic.Value
	h1 := make(http.Header)
	h1.Set("Content-Range", "bytes 1024-2047/4096")
	h1.Set("ETag", `"v1"`)
	if err := validateUpstreamRange(&http.Response{StatusCode: 206, ContentLength: 1024, Header: h1}, 1024, 2047, 4096, &etag); err != nil {
		t.Fatalf("expected valid 206, got %v", err)
	}
	if err := validateUpstreamRange(&http.Response{StatusCode: 200, ContentLength: 4096, Header: http.Header{}}, 1024, 2047, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for 200 on partial range, got %v", err)
	}
	h3 := make(http.Header)
	h3.Set("Content-Range", "bytes 0-1023/4096")
	if err := validateUpstreamRange(&http.Response{StatusCode: 206, ContentLength: 1024, Header: h3}, 1024, 2047, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for wrong Content-Range, got %v", err)
	}
	h4 := make(http.Header)
	h4.Set("Content-Range", "bytes 2048-3071/4096")
	h4.Set("ETag", `"v2"`)
	if err := validateUpstreamRange(&http.Response{StatusCode: 206, ContentLength: 1024, Header: h4}, 2048, 3071, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for changed ETag, got %v", err)
	}
	h5 := make(http.Header)
	h5.Set("Content-Range", "bytes 2048-3071/4096")
	h5.Set("Content-Encoding", "gzip")
	if err := validateUpstreamRange(&http.Response{StatusCode: 206, ContentLength: 1024, Header: h5}, 2048, 3071, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for gzip encoding, got %v", err)
	}
	var apiErr *upstreamAPIError
	if err := validateUpstreamRange(&http.Response{StatusCode: 401, Status: "401", Header: http.Header{}}, 0, 1023, 4096, nil); !errors.As(err, &apiErr) || apiErr.Status != 401 {
		t.Fatalf("expected upstreamAPIError 401, got %v", err)
	}
}

func TestConcurrentETagRaceRejected(t *testing.T) {
	for iter := range 100 {
		var etag atomic.Value
		var wg sync.WaitGroup
		var errs [2]error
		startCh := make(chan struct{})
		for g := range 2 {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				h := make(http.Header)
				h.Set("Content-Range", "bytes 0-1023/4096")
				h.Set("ETag", fmt.Sprintf(`"v%d"`, idx+1))
				r := &http.Response{StatusCode: 206, ContentLength: 1024, Header: h}
				<-startCh
				errs[idx] = validateUpstreamRange(r, 0, 1023, 4096, &etag)
			}(g)
		}
		close(startCh)
		wg.Wait()
		if errs[0] == nil && errs[1] == nil {
			t.Fatalf("iter %d: conflicting ETags both passed CAS", iter)
		}
	}
}

func TestParseRangeEdgeCases(t *testing.T) {
	if s, e, partial, err := parseRange("", 0); err != nil || partial || s != 0 || e != -1 {
		t.Fatalf("empty file no range: %d %d %v %v", s, e, partial, err)
	}
	if _, _, _, err := parseRange("bytes=-10", 0); err == nil {
		t.Fatalf("expected error for suffix range on 0-byte file")
	}
	if s, e, partial, err := parseRange("bytes=-500", 1000); err != nil || !partial || s != 500 || e != 999 {
		t.Fatalf("suffix range unexpected: %d %d %v %v", s, e, partial, err)
	}
	if _, _, _, err := parseRange("bytes=1000-1005", 1000); err == nil {
		t.Fatalf("expected error for start >= size")
	}
}

func TestReadCoalescingAndResidentCapEndToEnd(t *testing.T) {
	// Full end-to-end download of 20 MiB with 64 KiB non-HoL read-coalescing under tight 8 MiB ResidentBytes cap.
	const totalSz = 20 * 1048576
	payload := make([]byte, totalSz)
	for i := range payload {
		payload[i] = byte((i*19 + 7) & 0xff)
	}
	wantSum := sha256.Sum256(payload)

	var srvURL string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/get":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200, "data": map[string]any{"name": "test.bin", "size": totalSz, "is_dir": false},
			})
		case "/api/fs/link":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200, "data": map[string]any{"url": srvURL + "/raw", "header": map[string][]string{}},
			})
		case "/raw":
			s, e, _, err := parseRange(r.Header.Get("Range"), totalSz)
			if err != nil {
				http.Error(w, err.Error(), 416)
				return
			}
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, totalSz))
			w.Header().Set("Content-Length", strconv.FormatInt(e-s+1, 10))
			w.WriteHeader(http.StatusPartialContent)
			// Drip in 13 KiB slices to exercise 64 KiB read-coalescing across odd read boundaries!
			for pos := s; pos <= e; pos += 13 * 1024 {
				_, _ = w.Write(payload[pos:min(pos+13*1024, e+1)])
			}
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	b := makeTestBooster(t, Config{
		OpenListAPI: srv.URL, WindowBytes: 32 * 1048576, ResidentBytes: 8 * 1048576, GlobalResCap: 12 * 1048576,
		TCPWorkers: 4, H3v4Workers: 2, H3v6Workers: 2,
	})
	b.apiClient = srv.Client()
	testLanes(b, srv.Client().Transport, 8)

	// Serve via real httptest server so net/http.(*response).ReadFrom -> sendfile fast-path is also exercised!
	boostSrv := httptest.NewServer(b)
	defer boostSrv.Close()
	resp, err := http.Get(boostSrv.URL + "/GoogleDrive/test.bin")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil || len(body) != totalSz {
		t.Fatalf("read failed: len=%d err=%v", len(body), err)
	}
	if sha256.Sum256(body) != wantSum {
		t.Fatalf("end-to-end SHA-256 mismatch")
	}
	boostSrv.Close()
	assertRuntimeReleased(t, b)
}

func TestHeadDoesNotWaitForLinkAndPrefetchesOnce(t *testing.T) {
	var linkCalls atomic.Int32
	entered1, entered2, release := make(chan struct{}), make(chan struct{}), make(chan struct{})
	fakeOL := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/get" {
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"name": `bad"quote.bin`, "size": 123456, "hash_info": map[string]string{"sha256": "deadbeef"}}})
			return
		}
		switch linkCalls.Add(1) {
		case 1:
			close(entered1)
		case 2:
			close(entered2)
		}
		<-release
		http.Error(w, "injected link failure", 500)
	}))
	defer fakeOL.Close()
	defer close(release)
	b := makeTestBooster(t, Config{OpenListAPI: fakeOL.URL})
	b.apiClient = fakeOL.Client()
	done := make(chan *httptest.ResponseRecorder, 1)
	go func() {
		rec := httptest.NewRecorder()
		b.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/GoogleDrive/test.bin", nil))
		done <- rec
	}()
	select {
	case rec := <-done:
		if rec.Code != 200 || rec.Header().Get("ETag") != `"deadbeef"` || bytes.Contains([]byte(rec.Header().Get("Content-Disposition")), []byte(`bad"quote`)) {
			t.Fatalf("HEAD returned %+v", rec)
		}
	case <-time.After(time.Second):
		t.Fatal("HEAD blocked on link lookup")
	}
	select {
	case <-entered1:
	case <-time.After(time.Second):
		t.Fatal("HEAD failed to prefetch link")
	}
	// Repeated HEADs for the same path are deduplicated.
	for range 3 {
		b.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodHead, "/GoogleDrive/test.bin", nil))
	}
	if got := linkCalls.Load(); got != 1 {
		t.Fatalf("same-path HEAD prefetch not deduplicated: %d", got)
	}
	// Immediate different-path HEAD within HeadPrefetchInterval (250ms) is globally throttled.
	b.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodHead, "/different.bin", nil))
	if got := linkCalls.Load(); got != 1 {
		t.Fatalf("HEAD global 250ms throttle failed: linkCalls=%d", got)
	}
	// After HeadPrefetchInterval, a different path is prefetched and deduplicated per path.
	time.Sleep(HeadPrefetchInterval + 20*time.Millisecond)
	for range 3 {
		b.ServeHTTP(httptest.NewRecorder(), httptest.NewRequest(http.MethodHead, "/different.bin", nil))
	}
	select {
	case <-entered2:
	case <-time.After(time.Second):
		t.Fatal("different-path HEAD was not prefetched after throttle window")
	}
	if got := linkCalls.Load(); got != 2 {
		t.Fatalf("different-path HEAD prefetch not deduplicated: %d", got)
	}
}

func Test403RateLimitClassifiedRetryable(t *testing.T) {
	rRate := &http.Response{StatusCode: 403, Status: "403", Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"errors":[{"reason":"userRateLimitExceeded"}]}}`))}
	var apiErr *upstreamAPIError
	if err := validateUpstreamRange(rRate, 0, 1023, 4096, nil); !errors.As(err, &apiErr) || !apiErr.Retryable {
		t.Fatalf("expected retryable 403, got %v", err)
	}
	rQuota := &http.Response{StatusCode: 403, Status: "403", Header: http.Header{}, Body: io.NopCloser(strings.NewReader(`{"error":{"errors":[{"reason":"downloadQuotaExceeded"}]}}`))}
	var apiErr2 *upstreamAPIError
	if err := validateUpstreamRange(rQuota, 0, 1023, 4096, nil); !errors.As(err, &apiErr2) || apiErr2.Retryable {
		t.Fatalf("expected non-retryable 403, got %v", err)
	}
}

func TestETagFallbackAndIfRange(t *testing.T) {
	const totalSz = 4096
	payload := bytes.Repeat([]byte("abcd"), totalSz/4)
	const modRFC3339 = "2026-12-02T15:14:51.86Z"
	wantLastMod := "Wed, 02 Dec 2026 15:14:51 GMT"

	var srvURL string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/get":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200, "data": map[string]any{
					"name": "md5only.bin", "size": totalSz, "modified": modRFC3339,
					"hash_info": map[string]string{"md5": "0123456789abcdef"},
				},
			})
		case "/api/fs/link":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200, "data": map[string]any{"url": srvURL + "/raw", "header": map[string][]string{}},
			})
		case "/raw":
			s, e, _, _ := parseRange(r.Header.Get("Range"), totalSz)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, totalSz))
			w.Header().Set("Content-Length", strconv.FormatInt(e-s+1, 10))
			w.WriteHeader(http.StatusPartialContent)
			_, _ = w.Write(payload[s : e+1])
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	b := makeTestBooster(t, Config{OpenListAPI: srv.URL, WindowBytes: 16 * 1048576, TCPWorkers: 2, H3v4Workers: 1, H3v6Workers: 1})
	b.apiClient = srv.Client()
	testLanes(b, srv.Client().Transport, 8)

	boostSrv := httptest.NewServer(b)
	defer boostSrv.Close()

	// 1. Matching strong MD5 ETag -> 206 Partial Content
	req1, _ := http.NewRequest("GET", boostSrv.URL+"/GoogleDrive/md5only.bin", nil)
	req1.Header.Set("Range", "bytes=100-199")
	req1.Header.Set("If-Range", `"0123456789abcdef"`)
	resp1, err := http.DefaultClient.Do(req1)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp1.Body)
	resp1.Body.Close()
	if resp1.StatusCode != http.StatusPartialContent || resp1.Header.Get("ETag") != `"0123456789abcdef"` || resp1.Header.Get("Last-Modified") != wantLastMod {
		t.Fatalf("strong ETag If-Range failed: status=%d etag=%q lm=%q", resp1.StatusCode, resp1.Header.Get("ETag"), resp1.Header.Get("Last-Modified"))
	}

	// 2. Matching Last-Modified HTTP-date -> 206 Partial Content
	req2, _ := http.NewRequest("GET", boostSrv.URL+"/GoogleDrive/md5only.bin", nil)
	req2.Header.Set("Range", "bytes=100-199")
	req2.Header.Set("If-Range", wantLastMod)
	resp2, err := http.DefaultClient.Do(req2)
	if err != nil {
		t.Fatal(err)
	}
	_, _ = io.ReadAll(resp2.Body)
	resp2.Body.Close()
	if resp2.StatusCode != http.StatusPartialContent {
		t.Fatalf("Last-Modified If-Range failed: status=%d", resp2.StatusCode)
	}

	// 3. Mismatched or weak If-Range -> 200 OK full file
	req3, _ := http.NewRequest("GET", boostSrv.URL+"/GoogleDrive/md5only.bin", nil)
	req3.Header.Set("Range", "bytes=100-199")
	req3.Header.Set("If-Range", `W/"0123456789abcdef"`)
	resp3, err := http.DefaultClient.Do(req3)
	if err != nil {
		t.Fatal(err)
	}
	body3, _ := io.ReadAll(resp3.Body)
	resp3.Body.Close()
	if resp3.StatusCode != http.StatusOK || len(body3) != totalSz {
		t.Fatalf("weak If-Range should fall back to 200 full: status=%d len=%d", resp3.StatusCode, len(body3))
	}
}

func TestMetaCacheStaleWhileRevalidate(t *testing.T) {
	var calls atomic.Int32
	fakeOL := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		c := calls.Add(1)
		_ = json.NewEncoder(w).Encode(map[string]any{
			"code": 200,
			"data": map[string]any{"name": fmt.Sprintf("f-%d.bin", c), "size": int64(1024 * c)},
		})
	}))
	defer fakeOL.Close()

	b := makeTestBooster(t, Config{OpenListAPI: fakeOL.URL})
	b.apiClient = fakeOL.Client()

	m1, err := b.getMeta(context.Background(), "/a.bin")
	if err != nil || m1.Size != 1024 {
		t.Fatalf("initial getMeta failed: %+v %v", m1, err)
	}
	// Expire FreshUntil while keeping ExpiresAt valid -> should serve stale immediately and refresh async
	b.metaCache.mu.Lock()
	ent := b.metaCache.entries["/a.bin"]
	ent.FreshUntil = time.Now().Add(-time.Second)
	b.metaCache.entries["/a.bin"] = ent
	b.metaCache.mu.Unlock()

	m2, err := b.getMeta(context.Background(), "/a.bin")
	if err != nil || m2.Size != 1024 {
		t.Fatalf("stale hit should return cached value immediately, got %+v %v", m2, err)
	}
	// Wait briefly for async background refresh
	deadline := time.Now().Add(2 * time.Second)
	for time.Now().Before(deadline) && calls.Load() < 2 {
		time.Sleep(15 * time.Millisecond)
	}
	if calls.Load() < 2 {
		t.Fatalf("expected async SWR background refresh, calls=%d", calls.Load())
	}
	m3, err := b.getMeta(context.Background(), "/a.bin")
	if err != nil || m3.Size != 2048 {
		t.Fatalf("expected refreshed meta size 2048, got %+v %v", m3, err)
	}
}
