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
	if cfg.SpoolDir == "" {
		cfg.SpoolDir = t.TempDir()
	}
	if cfg.MaxSlots <= 0 {
		cfg.MaxSlots = 32
	}
	if cfg.SpecSlots <= 0 {
		cfg.SpecSlots = 8
	}
	if cfg.ResidentBytes <= 0 {
		cfg.ResidentBytes = 64 * 1048576
	}
	if cfg.GlobalResCap <= 0 {
		cfg.GlobalResCap = 128 * 1048576
	}
	return &Booster{
		cfg:         cfg,
		tracks:      map[TrackKind]*trackPool{TrackTCPv4: {kind: TrackTCPv4}, TrackH3v4: {kind: TrackH3v4}, TrackH3v6: {kind: TrackH3v6}},
		globalSlots: make(chan struct{}, cfg.MaxSlots),
		specSlots:   make(chan struct{}, cfg.SpecSlots),
		resPool:     newResBudget(cfg.GlobalResCap),
		metaCache:   newSFCache(func(m cachedMeta) time.Time { return m.ExpiresAt }),
		linkCache:   newSFCache(func(l cachedLink) time.Time { return l.ExpiresAt }),
		ioBufPool:     sync.Pool{New: func() any { return alignedBuf(64 * 1024) }},
		directBufPool: sync.Pool{New: func() any { return alignedBuf(512 * 1024) }},
	}
}

func makeTestSession(b *Booster, start, totalSize int64, tasks []chunkTask, prefixStartIdx int) (*downloadSession, context.CancelFunc) {
	ctx, cancel := context.WithCancel(context.Background())
	ds := &downloadSession{
		b: b, meta: cachedMeta{Size: start + totalSize}, start: start, end: start + totalSize - 1,
		totalReqBytes: totalSize, prefixStartIdx: prefixStartIdx, slots: make([]chunkSlot, len(tasks)),
		dlCtx: ctx, dlCancel: cancel, unassignedCount: len(tasks), unfinishedCount: len(tasks),
		nextTCPIdx: prefixStartIdx, specHeadCredit: 2 * 1048576,
		tcpWakeCh: make(chan struct{}, 64), h3WakeCh: make(chan struct{}, 32),
		superWakeCh: make(chan struct{}, 1), errCh: make(chan error, 1),
	}
	ds.curWindowBytes.Store(b.cfg.WindowBytes)
	for i, ct := range tasks {
		ds.slots[i].task = ct
		ds.slots[i].recentRateBps.Store(-1)
	}
	return ds, cancel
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

func TestUniqueOwnerConcurrentCommitAndCancel(t *testing.T) {
	const chunkSize = 2 * 1048576
	payload := make([]byte, chunkSize)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	wantSum := sha256.Sum256(payload)

	b := makeTestBooster(t, Config{WindowBytes: 16 * 1048576})
	tasks := []chunkTask{{idx: 0, start: 0, end: chunkSize - 1, relStart: 0, zone: zoneHead}}
	ds, cancel := makeTestSession(b, 0, chunkSize, tasks, 1)
	defer cancel()

	// Register a competing rescue context; markReady must cancel it immediately when chunk 0 finishes!
	rescueCtx, rescueCancel := ds.registerSlotCancel(0)
	defer rescueCancel()

	var wg sync.WaitGroup
	for _, step := range []int{4096, 16384, 32768, 65536} {
		wg.Add(1)
		go func(st int) {
			defer wg.Done()
			f, rel, _, done, err := ds.acquireSlotSpool(ds.dlCtx, 0, nil)
			if err != nil || done {
				return
			}
			defer rel()
			for pos := 0; pos < chunkSize; pos += st {
				if _, _, err := ds.commitBytes(0, int64(pos), payload[pos:min(pos+st, chunkSize)], f); err != nil {
					t.Errorf("commitBytes error: %v", err)
					return
				}
			}
		}(step)
	}
	wg.Wait()

	if ds.uniqueCommitted.Load() != chunkSize {
		t.Fatalf("uniqueCommitted=%d, want %d", ds.uniqueCommitted.Load(), chunkSize)
	}
	if rescueCtx.Err() == nil {
		t.Fatalf("expected markReady to cancel in-flight rescue context immediately")
	}
	buf := make([]byte, chunkSize)
	if _, err := ds.slots[0].spool.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(buf) != wantSum {
		t.Fatalf("spool SHA256 mismatch")
	}
	ds.dropSlotRef(0, true)
	if ds.resUsed.Load() != 0 {
		t.Fatalf("resident quota leaked: %d", ds.resUsed.Load())
	}
}

func TestHardWindowAndAdaptiveH3Cap(t *testing.T) {
	const rangeStart, totalSize, windowBytes, prefixBytes = 10 * 1048576, 512 * 1048576, 160 * 1048576, 24 * 1048576
	tasks, prefixStartIdx := buildChunkTasks(rangeStart, rangeStart+totalSize-1, prefixBytes, 4*1048576)

	b := makeTestBooster(t, Config{WindowBytes: windowBytes, PrefixBytes: prefixBytes, CruiseBytes: 4 * 1048576, RaceHead: 1})
	epH3 := newEndpoint("142.251.2.100", TrackH3v4, 0, 1)
	epH3.state = StateHealthy
	b.tracks[TrackH3v4].eps = []*endpoint{epH3}
	b.tracks[TrackH3v4].refreshHealthyCount()
	for i := range 8 {
		ep := newEndpoint(fmt.Sprintf("34.87.40.%d", 200+i), TrackTCPv4, 0, 1)
		ep.state = StateHealthy
		b.tracks[TrackTCPv4].eps = append(b.tracks[TrackTCPv4].eps, ep)
	}
	b.tracks[TrackTCPv4].refreshHealthyCount()

	ds, cancel := makeTestSession(b, rangeStart, totalSize, tasks, prefixStartIdx)
	defer cancel()

	var maxAssignedEnd int64
	for step := range 160 {
		tr := TrackTCPv4
		if step%3 == 0 {
			tr = TrackH3v4
		}
		plan, ok := ds.pickTask(tr)
		if !ok {
			t.Fatalf("unexpected !ok at step %d", step)
		}
		if plan.waitCh != nil {
			continue
		}
		maxAssignedEnd = max(maxAssignedEnd, tasks[plan.ci].end)
	}
	wantCeiling := int64(rangeStart + windowBytes - 1)
	if maxAssignedEnd > wantCeiling {
		t.Fatalf("hard window violated: maxAssignedEnd=%d > ceiling=%d", maxAssignedEnd, wantCeiling)
	}
	for i := range prefixStartIdx {
		if ds.slots[i].primaryTr == TrackTCPv4 {
			t.Fatalf("TCPv4 wrongly claimed prefix chunk %d", i)
		}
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
		PrefixBytes: 4 * 1048576, CruiseBytes: 4 * 1048576, TCPWorkers: 4, H3v4Workers: 2, H3v6Workers: 2, TCPCoalesceMax: 3,
	})
	b.apiClient = srv.Client()
	for _, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		ep := &endpoint{ip: "127.0.0.1", track: k, state: StateHealthy, rts: []http.RoundTripper{srv.Client().Transport}}
		b.tracks[k].eps = []*endpoint{ep}
		b.tracks[k].refreshHealthyCount()
	}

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
	b.resPool.mu.Lock()
	leaked := b.resPool.used
	b.resPool.mu.Unlock()
	if leaked != 0 {
		t.Fatalf("global resident quota leaked: %d", leaked)
	}
}

func TestHeadSkipsOpenListLink(t *testing.T) {
	var linkCalls atomic.Int32
	fakeOL := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/api/fs/get" {
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200, "data": map[string]any{"name": `bad"quote.bin`, "size": 123456, "hash_info": map[string]string{"sha256": "deadbeef"}},
			})
			return
		}
		linkCalls.Add(1)
		http.Error(w, "unexpected link call", 500)
	}))
	defer fakeOL.Close()

	b := makeTestBooster(t, Config{OpenListAPI: fakeOL.URL})
	b.apiClient = fakeOL.Client()
	rec := httptest.NewRecorder()
	b.ServeHTTP(rec, httptest.NewRequest(http.MethodHead, "/GoogleDrive/test.bin", nil))
	if rec.Code != http.StatusOK || linkCalls.Load() != 0 || rec.Header().Get("ETag") != `"deadbeef"` {
		t.Fatalf("HEAD failed: code=%d linkCalls=%d etag=%q", rec.Code, linkCalls.Load(), rec.Header().Get("ETag"))
	}
	if bytes.Contains([]byte(rec.Header().Get("Content-Disposition")), []byte(`bad"quote`)) {
		t.Fatalf("unsanitized quote in Content-Disposition")
	}
}

func TestZombieSlowDripAndCrossTrackFallback(t *testing.T) {
	b := makeTestBooster(t, Config{WindowBytes: 160 * 1048576, PrefixBytes: 24 * 1048576, CruiseBytes: 4 * 1048576})
	epTCP := newEndpoint("34.81.145.41", TrackTCPv4, 0, 1)
	epTCP.state, epTCP.quarantineUntil = StateQuarantined, time.Now().Add(time.Minute)
	b.tracks[TrackTCPv4].eps = []*endpoint{epTCP}
	epH3 := newEndpoint("2607:f8b0:400e:c02::200e", TrackH3v6, 0, 1)
	epH3.state = StateHealthy
	b.tracks[TrackH3v6].eps = []*endpoint{epH3}
	b.tracks[TrackH3v6].refreshHealthyCount()

	picked, rel, _ := b.pickAcquireOnTrack(TrackTCPv4, []string{"34.81.145.41"}, false)
	if picked == nil || picked.track != TrackH3v6 {
		t.Fatalf("expected fallback to healthy H3v6, got %+v", picked)
	}
	rel()

	const chunkLen, already = 4 * 1048576, 512 * 1024
	tasks := []chunkTask{{idx: 0, start: 100 * 1048576, end: 100*1048576 + chunkLen - 1, zone: zoneCruise}}
	ds, cancel := makeTestSession(b, 0, chunkLen, tasks, 0)
	defer cancel()
	s := &ds.slots[0]
	s.avail.Store(already)
	s.firstHeaderNs.Store(time.Now().Add(-2 * time.Second).UnixNano())
	s.lastProgressNs.Store(time.Now().Add(-50 * time.Millisecond).UnixNano())
	s.recentRateBps.Store(200 * 1024)
	s.startedAt = time.Now().Add(-2500 * time.Millisecond)
	s.dispatchedAt, s.active, s.primaryIP, s.primaryTr = s.startedAt, 1, "34.81.145.41", TrackTCPv4
	ds.unassignedCount = 0

	plan, ok := ds.pickRescueOnly(TrackH3v6)
	if !ok || !plan.isSpec || plan.specStart != 100*1048576+already || len(plan.excludeIPs) == 0 || plan.excludeIPs[0] != "34.81.145.41" {
		t.Fatalf("unexpected rescue plan: ok=%v plan=%+v", ok, plan)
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

	b := makeTestBooster(t, Config{OpenListAPI: srv.URL, WindowBytes: 16 * 1048576, PrefixBytes: 4 * 1048576, CruiseBytes: 4 * 1048576, TCPWorkers: 2, H3v4Workers: 1, H3v6Workers: 1})
	b.apiClient = srv.Client()
	for _, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		b.tracks[k].eps = []*endpoint{{ip: "127.0.0.1", track: k, state: StateHealthy, rts: []http.RoundTripper{srv.Client().Transport}}}
		b.tracks[k].refreshHealthyCount()
	}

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

func TestFairMultiSessionResidentQuota(t *testing.T) {
	b := makeTestBooster(t, Config{ResidentBytes: 160 * 1048576, GlobalResCap: 208 * 1048576})
	ds, cancel := makeTestSession(b, 0, 16*1048576, []chunkTask{{idx: 0, start: 0, end: 4*1048576 - 1}}, 0)
	defer cancel()
	b.activeDLs.Store(1)
	if got := ds.perSessionResCap(); got != 160*1048576 {
		t.Fatalf("1 DL cap=%d, want 160MiB", got)
	}
	b.activeDLs.Store(2)
	if got := ds.perSessionResCap(); got != 104*1048576 {
		t.Fatalf("2 DL fair cap=%d, want 104MiB", got)
	}
}

func TestSplitSuffixWorkStealingAndStitch(t *testing.T) {
	const chunkSize = 4 * 1048576
	const splitAt = 2 * 1048576
	payload := make([]byte, chunkSize)
	for i := range payload {
		payload[i] = byte((i*37 + 13) & 0xff)
	}
	wantSum := sha256.Sum256(payload)

	b := makeTestBooster(t, Config{WindowBytes: 16 * 1048576})
	tasks := []chunkTask{{idx: 0, start: 0, end: chunkSize - 1, relStart: 0, zone: zoneCruise}}
	ds, cancel := makeTestSession(b, 0, chunkSize, tasks, 0)
	defer cancel()

	f, rel, _, done, err := ds.acquireSlotSpool(ds.dlCtx, 0, nil)
	if err != nil || done || f == nil {
		t.Fatalf("acquireSlotSpool failed: done=%v err=%v", done, err)
	}

	// Arm disjoint split-suffix at 2 MiB
	ds.slots[0].commitMu.Lock()
	ds.slots[0].tailStart = splitAt
	ds.slots[0].commitMu.Unlock()

	// Concurrently write front [0..2M) and back [2M..4M) in 64 KiB blocks
	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for pos := 0; pos < splitAt; pos += 65536 {
			if _, _, cerr := ds.commitBytes(0, int64(pos), payload[pos:pos+65536], f); cerr != nil {
				t.Errorf("front commit error: %v", cerr)
				return
			}
		}
	}()
	go func() {
		defer wg.Done()
		for pos := splitAt; pos < chunkSize; pos += 65536 {
			if _, _, cerr := ds.commitBytes(0, int64(pos), payload[pos:pos+65536], f); cerr != nil {
				t.Errorf("tail commit error: %v", cerr)
				return
			}
		}
	}()
	wg.Wait()

	if !ds.isSlotReady(0) {
		t.Fatalf("expected stitched slot to be ready, avail=%d", ds.slots[0].avail.Load())
	}
	if ds.uniqueCommitted.Load() != chunkSize {
		t.Fatalf("uniqueCommitted=%d, want %d", ds.uniqueCommitted.Load(), chunkSize)
	}
	if ds.discardedDupBytes.Load() != 0 {
		t.Fatalf("expected 0 duplicate bytes on disjoint split, got %d", ds.discardedDupBytes.Load())
	}
	buf := make([]byte, chunkSize)
	if _, err := ds.slots[0].spool.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if sha256.Sum256(buf) != wantSum {
		t.Fatalf("stitched chunk SHA-256 mismatch")
	}
	rel()
	ds.dropSlotRef(0, true)
	if ds.resUsed.Load() != 0 {
		t.Fatalf("resident quota leaked: %d", ds.resUsed.Load())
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

func TestFrontlineIsolationAndMultiIPExclude(t *testing.T) {
	b := makeTestBooster(t, Config{})
	fastIPs := []string{"34.92.203.29", "34.92.38.158", "34.150.39.53", "34.150.9.172"}
	for _, ip := range fastIPs {
		ep := newEndpoint(ip, TrackTCPv4, 0, 1)
		ep.state, ep.totalOK, ep.ewmaBodyMBps, ep.ewmaEffMBps = StateHealthy, 5, 6.0, 3.0
		b.tracks[TrackTCPv4].eps = append(b.tracks[TrackTCPv4].eps, ep)
	}
	slowEP := newEndpoint("35.241.91.240", TrackTCPv4, 0, 1)
	slowEP.state, slowEP.totalOK, slowEP.ewmaBodyMBps, slowEP.ewmaEffMBps = StateHealthy, 2, 0.3, 0.2
	b.tracks[TrackTCPv4].eps = append(b.tracks[TrackTCPv4].eps, slowEP)
	b.tracks[TrackTCPv4].refreshHealthyCount()

	// Frontline sprint must never pick the slow 0.3 MiB/s IP when >=4 proven-fast IPs exist
	for range 20 {
		ep, rel, _ := b.tracks[TrackTCPv4].pickAcquire([]string{"34.92.203.29", "34.92.38.158"}, true, false)
		if ep == nil {
			t.Fatal("expected fast endpoint")
		}
		if ep.ip == "35.241.91.240" || ep.ip == "34.92.203.29" || ep.ip == "34.92.38.158" {
			t.Fatalf("frontline picked excluded or slow IP: %s", ep.ip)
		}
		rel()
	}
}

func TestHeadBackstopDoesNotLockOutPrefix(t *testing.T) {
	const totalSz = 64 * 1048576
	tasks, prefixStartIdx := buildChunkTasks(0, totalSz-1, 2*1048576, 4*1048576)
	b := makeTestBooster(t, Config{WindowBytes: 128 * 1048576, PrefixBytes: 2 * 1048576, CruiseBytes: 4 * 1048576, RaceHead: 5})
	for _, k := range []TrackKind{TrackH3v6, TrackH3v4} {
		ep := newEndpoint("142.251.2.100", k, 0, 1)
		ep.state = StateHealthy
		b.tracks[k].eps = []*endpoint{ep}
		b.tracks[k].refreshHealthyCount()
	}
	for i := range 4 {
		ep := newEndpoint(fmt.Sprintf("34.92.203.%d", 10+i), TrackTCPv4, 0, 1)
		ep.state = StateHealthy
		b.tracks[TrackTCPv4].eps = append(b.tracks[TrackTCPv4].eps, ep)
	}
	b.tracks[TrackTCPv4].refreshHealthyCount()

	ds, cancel := makeTestSession(b, 0, totalSz, tasks, prefixStartIdx)
	defer cancel()

	// Trigger TCPv4 head-backstop BEFORE H3 workers call pickTask
	plan, ok := ds.pickRescueOnly(TrackH3v6)
	if !ok || plan.track != TrackTCPv4 || plan.ci != 0 || plan.endCi != prefixStartIdx-1 {
		t.Fatalf("expected TCPv4 head-backstop covering 0..%d, got ok=%v plan=%+v", prefixStartIdx-1, ok, plan)
	}
	// H3 workers MUST still be able to claim every prefix slot [0 .. prefixStartIdx-1]!
	for wantIdx := range prefixStartIdx {
		p, ok := ds.pickTask(TrackH3v6)
		if !ok || p.waitCh != nil || p.ci != wantIdx {
			t.Fatalf("H3 worker locked out of prefix slot %d: ok=%v plan=%+v", wantIdx, ok, p)
		}
	}
}

func TestAdaptiveH3ToTCPGovernor(t *testing.T) {
	b := makeTestBooster(t, Config{TCPWorkers: 64, H3v4Workers: 16, H3v6Workers: 16, H3CruiseCap: 32, WindowBytes: 256 * 1048576})
	for _, k := range []TrackKind{TrackH3v4, TrackH3v6} {
		ep := newEndpoint("142.251.2.100", k, 0, 1)
		ep.state = StateHealthy
		b.tracks[k].eps = []*endpoint{ep}
		b.tracks[k].refreshHealthyCount()
	}
	for i := range 6 {
		ep := newEndpoint(fmt.Sprintf("34.92.203.%d", 10+i), TrackTCPv4, 0, 1)
		ep.state = StateHealthy
		b.tracks[TrackTCPv4].eps = append(b.tracks[TrackTCPv4].eps, ep)
	}
	b.tracks[TrackTCPv4].refreshHealthyCount()

	tasks, pIdx := buildChunkTasks(0, 256*1048576-1, 0, 4*1048576)
	ds, cancel := makeTestSession(b, 0, 256*1048576, tasks, pIdx)
	defer cancel()
	ds.sessionStart = time.Now().Add(-5 * time.Second)
	ds.h3Target = 32

	// Step down smoothly as TCP ramps: 550 Mbps -> 16, 800 Mbps -> 8, 1020 Mbps -> 0
	ds.updateGovernor(560, 400)
	if ds.h3Target != 16 {
		t.Fatalf("expected h3Target=16 at tcp=560Mbps, got %d", ds.h3Target)
	}
	ds.updateGovernor(820, 200)
	if ds.h3Target != 8 {
		t.Fatalf("expected h3Target=8 at tcp=820Mbps, got %d", ds.h3Target)
	}
	ds.updateGovernor(1050, 50)
	if ds.h3Target != 0 {
		t.Fatalf("expected h3Target=0 at tcp=1050Mbps, got %d", ds.h3Target)
	}
	// Must NOT falsely reopen when window is full (ahead >= 128 MiB)
	ds.uniqueCommitted.Store(200 * 1048576)
	ds.sentBytes.Store(10 * 1048576)
	ds.updateGovernor(200, 0)
	if ds.h3Target != 0 {
		t.Fatalf("falsely reopened H3 when ahead=190MiB: h3Target=%d", ds.h3Target)
	}
	// MUST reopen when TCP genuinely degrades (<400 Mbps) AND ahead is low (<96 MiB)
	ds.sentBytes.Store(180 * 1048576)
	ds.updateGovernor(250, 0)
	if ds.h3Target == 0 {
		t.Fatalf("expected H3 assist to reopen when TCP degraded with low ahead")
	}
}

func TestZeroHostageTrailingWorkSteal(t *testing.T) {
	const totalSz = 256 * 1048576
	tasks, pIdx := buildChunkTasks(0, totalSz-1, 4*1048576, 4*1048576)
	b := makeTestBooster(t, Config{WindowBytes: 256 * 1048576, PrefixBytes: 4 * 1048576, CruiseBytes: 4 * 1048576, TCPWorkers: 8, TCPCoalesceMax: 4})
	for i := range 4 {
		ep := newEndpoint(fmt.Sprintf("34.92.203.%d", 20+i), TrackTCPv4, 0, 1)
		ep.state = StateHealthy
		b.tracks[TrackTCPv4].eps = append(b.tracks[TrackTCPv4].eps, ep)
	}
	b.tracks[TrackTCPv4].refreshHealthyCount()
	epH3 := newEndpoint("142.251.2.100", TrackH3v4, 0, 1)
	epH3.state = StateHealthy
	b.tracks[TrackH3v4].eps = []*endpoint{epH3}
	b.tracks[TrackH3v4].refreshHealthyCount()

	ds, cancel := makeTestSession(b, 0, totalSz, tasks, pIdx)
	defer cancel()
	ds.tcpTarget = 8

	// Simulate a slow multi-slot TCP stream owning slots [pIdx .. pIdx+3] whose lead slot stalled >2.5s with no header
	const oldLease uint64 = 99
	staleTime := time.Now().Add(-3 * time.Second)
	for k := range 4 {
		sl := &ds.slots[pIdx+k]
		sl.assigned = true
		sl.active = 1
		sl.streamLease = oldLease
		sl.streamLead = pIdx
		sl.startedAt = staleTime
		sl.triedIPs = []string{"34.92.203.20"}
	}
	ds.nextTCPIdx = pIdx + 4
	ds.readerIdx.Store(int64(pIdx))

	// Idle TCP worker MUST steal trailing slot pIdx+1 with a brand-new leaseID and exclude lead's slow IP!
	plan, ok := ds.pickTask(TrackTCPv4)
	if !ok || plan.waitCh != nil || plan.ci != pIdx+1 || plan.leaseID == 0 || plan.leaseID == oldLease {
		t.Fatalf("expected trailing work-steal of slot %d, got ok=%v plan=%+v", pIdx+1, ok, plan)
	}
	if len(plan.excludeIPs) == 0 || plan.excludeIPs[0] != "34.92.203.20" {
		t.Fatalf("expected stolen slot to exclude slow lead IP, got %+v", plan.excludeIPs)
	}
	if ds.slots[pIdx+1].streamLease != plan.leaseID {
		t.Fatalf("slot streamLease not updated to new thief lease")
	}
}

func TestShadowBeforeKillProtectsFrontier(t *testing.T) {
	b := makeTestBooster(t, Config{WindowBytes: 64 * 1048576})
	tasks := []chunkTask{{idx: 0, start: 0, end: 4*1048576 - 1, relStart: 0, zone: zoneCruise}}
	ds, cancel := makeTestSession(b, 0, 4*1048576, tasks, 0)
	defer cancel()

	// Sole active attempt on frontier slot 0: checkAttempts MUST NOT kill it on slowTicks, must wake supervisor instead!
	ds.slots[0].active = 1
	ep := newEndpoint("34.92.203.20", TrackTCPv4, 0, 1)
	attCtx, attCancel := context.WithCancel(context.Background())
	defer attCancel()
	att := ds.registerAttempt(0, ep, false, 4*1048576, attCancel)
	att.stage.Store(uint32(stageReadBody))
	att.lastRecvNs.Store(time.Now().UnixNano())
	att.slowTicks = 15

	ds.checkAttempts(time.Now().UnixNano())
	if attCtx.Err() != nil || att.slowKilled.Load() {
		t.Fatalf("sole frontier attempt was killed before a shadow was launched!")
	}
	if len(ds.superWakeCh) == 0 {
		t.Fatalf("expected checkAttempts to wake supervisor for shadow launch")
	}
	// Once a shadow is also active (active == 2), slowTicks MAY safely cull the slow attempt!
	ds.slots[0].active = 2
	ds.checkAttempts(time.Now().UnixNano())
	if attCtx.Err() == nil || !att.slowKilled.Load() {
		t.Fatalf("expected slow attempt to be culled once shadow is active")
	}
}

func TestSmallFileDoesNotStarveTCPWorkers(t *testing.T) {
	// Regression test: 16 MiB file with 2 MiB prefix (9 tasks) and 24 H3 workers + H3CruiseCap=0
	// must still spawn TCP workers for the 4 cruise chunks and complete cleanly!
	const totalSz = 16 * 1048576
	payload := bytes.Repeat([]byte("0123456789abcdef"), totalSz/16)
	wantSum := sha256.Sum256(payload)

	var srvURL string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/get":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"name": "16m.bin", "size": totalSz}})
		case "/api/fs/link":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"url": srvURL + "/raw", "header": map[string][]string{}}})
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

	b := makeTestBooster(t, Config{
		OpenListAPI: srv.URL, WindowBytes: 64 * 1048576, ResidentBytes: 32 * 1048576, GlobalResCap: 64 * 1048576,
		PrefixBytes: 2 * 1048576, CruiseBytes: 4 * 1048576, TCPWorkers: 16, H3v4Workers: 12, H3v6Workers: 12, H3CruiseCap: 0,
	})
	b.apiClient = srv.Client()
	for _, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		b.tracks[k].eps = []*endpoint{{ip: "127.0.0.1", track: k, state: StateHealthy, rts: []http.RoundTripper{srv.Client().Transport}}}
		b.tracks[k].refreshHealthyCount()
	}
	boostSrv := httptest.NewServer(b)
	defer boostSrv.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", boostSrv.URL+"/16m.bin", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	body, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || len(body) != totalSz || sha256.Sum256(body) != wantSum {
		t.Fatalf("16 MiB download failed: len=%d err=%v", len(body), err)
	}
}
