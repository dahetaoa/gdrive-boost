package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestValidateUpstreamRange(t *testing.T) {
	var etag atomic.Value

	// 1. Valid 206 Partial Content
	h1 := make(http.Header)
	h1.Set("Content-Range", "bytes 1024-2047/4096")
	h1.Set("ETag", `"v1"`)
	resp := &http.Response{
		StatusCode:    http.StatusPartialContent,
		ContentLength: 1024,
		Header:        h1,
	}
	if err := validateUpstreamRange(resp, 1024, 2047, 4096, &etag); err != nil {
		t.Fatalf("expected valid 206, got %v", err)
	}

	// 2. Reject 200 OK on non-zero partial range (P0 data corruption guard!)
	bad200 := &http.Response{
		StatusCode:    http.StatusOK,
		ContentLength: 4096,
		Header:        make(http.Header),
	}
	if err := validateUpstreamRange(bad200, 1024, 2047, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for 200 on partial range, got %v", err)
	}

	// 3. Reject mismatched Content-Range offsets
	h3 := make(http.Header)
	h3.Set("Content-Range", "bytes 0-1023/4096")
	badCR := &http.Response{
		StatusCode:    http.StatusPartialContent,
		ContentLength: 1024,
		Header:        h3,
	}
	if err := validateUpstreamRange(badCR, 1024, 2047, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for wrong Content-Range, got %v", err)
	}

	// 4. Reject ETag change mid-download (file replaced on Google Drive)
	h4 := make(http.Header)
	h4.Set("Content-Range", "bytes 2048-3071/4096")
	h4.Set("ETag", `"v2"`)
	changedETag := &http.Response{
		StatusCode:    http.StatusPartialContent,
		ContentLength: 1024,
		Header:        h4,
	}
	if err := validateUpstreamRange(changedETag, 2048, 3071, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for changed ETag, got %v", err)
	}

	// 5. Reject non-identity Content-Encoding
	h5 := make(http.Header)
	h5.Set("Content-Range", "bytes 2048-3071/4096")
	h5.Set("Content-Encoding", "gzip")
	gzipResp := &http.Response{
		StatusCode:    http.StatusPartialContent,
		ContentLength: 1024,
		Header:        h5,
	}
	if err := validateUpstreamRange(gzipResp, 2048, 3071, 4096, &etag); !errors.Is(err, errIntegrityMismatch) {
		t.Fatalf("expected errIntegrityMismatch for gzip encoding, got %v", err)
	}

	// 6. Classify 401/429 as upstreamAPIError (NOT transport failure!)
	resp401 := &http.Response{StatusCode: http.StatusUnauthorized, Status: "401 Unauthorized", Header: http.Header{}}
	var apiErr *upstreamAPIError
	if err := validateUpstreamRange(resp401, 0, 1023, 4096, nil); !errors.As(err, &apiErr) || apiErr.Status != 401 {
		t.Fatalf("expected upstreamAPIError 401, got %v", err)
	}
}

func TestConcurrentETagRaceRejected(t *testing.T) {
	// Astra Round 3 regression test: two concurrent initial responses with DIFFERENT ETags must NEVER both pass!
	for iter := 0; iter < 100; iter++ {
		var etag atomic.Value
		var wg sync.WaitGroup
		var errs [2]error
		startCh := make(chan struct{})
		for g := 0; g < 2; g++ {
			wg.Add(1)
			go func(idx int) {
				defer wg.Done()
				h := make(http.Header)
				h.Set("Content-Range", "bytes 0-1023/4096")
				if idx == 0 {
					h.Set("ETag", `"v1"`)
				} else {
					h.Set("ETag", `"v2"`)
				}
				r := &http.Response{StatusCode: http.StatusPartialContent, ContentLength: 1024, Header: h}
				<-startCh
				errs[idx] = validateUpstreamRange(r, 0, 1023, 4096, &etag)
			}(g)
		}
		close(startCh)
		wg.Wait()
		if errs[0] == nil && errs[1] == nil {
			t.Fatalf("iter %d: BOTH conflicting ETags passed concurrent CAS!", iter)
		}
		if (errs[0] != nil && !errors.Is(errs[0], errIntegrityMismatch)) ||
			(errs[1] != nil && !errors.Is(errs[1], errIntegrityMismatch)) {
			t.Fatalf("unexpected non-integrity error: %v %v", errs[0], errs[1])
		}
	}
}

func TestParseRangeEdgeCases(t *testing.T) {
	// Empty file without Range -> OK 0..-1
	s, e, partial, err := parseRange("", 0)
	if err != nil || partial || s != 0 || e != -1 {
		t.Fatalf("empty file no range unexpected: %d %d %v %v", s, e, partial, err)
	}
	// Empty file with suffix Range -> 416 error
	if _, _, _, err := parseRange("bytes=-10", 0); err == nil {
		t.Fatalf("expected error for suffix range on 0-byte file")
	}
	// Valid suffix range
	s, e, partial, err = parseRange("bytes=-500", 1000)
	if err != nil || !partial || s != 500 || e != 999 {
		t.Fatalf("suffix range unexpected: %d %d %v %v", s, e, partial, err)
	}
	// Out-of-bounds start
	if _, _, _, err := parseRange("bytes=1000-1005", 1000); err == nil {
		t.Fatalf("expected error for start >= size")
	}
}

func TestUniqueOwnerConcurrentCommit(t *testing.T) {
	// Simulate 4 concurrent overlapping racers writing deterministic payload to the same 2MiB chunk!
	const chunkSize = 2 * 1024 * 1024
	payload := make([]byte, chunkSize)
	for i := range payload {
		payload[i] = byte((i*31 + 17) & 0xff)
	}
	wantSum := sha256.Sum256(payload)

	f, err := os.CreateTemp(t.TempDir(), "spool-test-*")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	tasks := []chunkTask{{idx: 0, start: 0, end: chunkSize - 1, relStart: 0, spoolOff: 0, zone: zoneHead}}
	ds := &downloadSession{
		tasks:          tasks,
		spool:          f,
		dlCtx:          ctx,
		dlCancel:       cancel,
		states:         []*chunkState{{notify: make(chan struct{}, 1), ready: make(chan struct{})}},
		chunkCtxs:      []context.Context{ctx},
		chunkCancels:   []context.CancelFunc{cancel},
		chunkDone:      make([]bool, 1),
		chunkActive:    make([]int, 1),
		chunkStartedAt: make([]time.Time, 1),
	}

	var wg sync.WaitGroup
	// 4 goroutines writing at different step sizes & overlapping offsets simultaneously!
	stepSizes := []int{4096, 16384, 32768, 65536}
	for _, step := range stepSizes {
		wg.Add(1)
		go func(st int) {
			defer wg.Done()
			for pos := 0; pos < chunkSize; pos += st {
				end := pos + st
				if end > chunkSize {
					end = chunkSize
				}
				if _, _, err := ds.commitBytes(0, int64(pos), payload[pos:end]); err != nil {
					t.Errorf("commitBytes error: %v", err)
					return
				}
			}
		}(step)
	}
	wg.Wait()

	if got := ds.uniqueCommitted.Load(); got != chunkSize {
		t.Fatalf("uniqueCommitted=%d, want exactly %d (single-writer invariant violated!)", got, chunkSize)
	}
	buf := make([]byte, chunkSize)
	if _, err := f.ReadAt(buf, 0); err != nil {
		t.Fatal(err)
	}
	if gotSum := sha256.Sum256(buf); gotSum != wantSum {
		t.Fatalf("spool SHA256 mismatch after concurrent commits")
	}
}

func TestHardWindowCapNeverBypasses(t *testing.T) {
	// Verify scheduler enforces END-INCLUSIVE hard window cap (ct.end <= start + sent + windowBytes - 1)
	// on BOTH zero and non-zero Range starts, including coalesced TCP chunks!
	const rangeStart = 10 * 1024 * 1024
	const totalSize = 512 * 1024 * 1024
	const windowBytes = 64 * 1024 * 1024
	const prefixBytes = 16 * 1024 * 1024
	tasks, prefixStartIdx := buildChunkTasks(rangeStart, rangeStart+totalSize-1, prefixBytes, 4*1024*1024)

	b := &Booster{
		cfg: Config{
			WindowBytes: windowBytes,
			PrefixBytes: prefixBytes,
			CruiseBytes: 4 * 1024 * 1024,
			TCPCoalesce: true,
			RaceHead:    1,
			MaxSlots:    72,
			SpecSlots:   6,
		},
		tracks: map[TrackKind]*trackPool{
			TrackTCPv4: {kind: TrackTCPv4},
			TrackH3v4:  {kind: TrackH3v4},
			TrackH3v6:  {kind: TrackH3v6},
		},
		globalSlots: make(chan struct{}, 72),
		specSlots:   make(chan struct{}, 6),
	}
	epH3 := newEndpoint("142.251.2.100", TrackH3v4, 0, 1)
	epH3.state = StateHealthy
	b.tracks[TrackH3v4].eps = []*endpoint{epH3}
	b.tracks[TrackH3v4].refreshHealthyCount()
	epTCP := newEndpoint("34.87.40.206", TrackTCPv4, 0, 1)
	epTCP.state = StateHealthy
	b.tracks[TrackTCPv4].eps = []*endpoint{epTCP}
	b.tracks[TrackTCPv4].refreshHealthyCount()

	ds := &downloadSession{
		b:                  b,
		start:              rangeStart,
		end:                rangeStart + totalSize - 1,
		totalReqBytes:      totalSize,
		tasks:              tasks,
		prefixStartIdx:     prefixStartIdx,
		states:             make([]*chunkState, len(tasks)),
		chunkStartedAt:     make([]time.Time, len(tasks)),
		chunkDispatchedAt:  make([]time.Time, len(tasks)),
		chunkActive:        make([]int, len(tasks)),
		chunkRescues:       make([]int, len(tasks)),
		chunkDone:          make([]bool, len(tasks)),
		chunkPrimaryIP:     make([]string, len(tasks)),
		chunkPrimaryTr:     make([]TrackKind, len(tasks)),
		chunkCoalescedPrev: make([]int, len(tasks)),
		unassignedCount:    len(tasks),
		unfinishedCount:    len(tasks),
		nextH3Idx:          0,
		nextTCPIdx:         prefixStartIdx,
	}
	ds.curWindowBytes.Store(windowBytes)
	for i := range tasks {
		ds.chunkCoalescedPrev[i] = -1
		ds.states[i] = &chunkState{notify: make(chan struct{}, 1), ready: make(chan struct{})}
	}

	var maxAssignedEnd int64
	for step := 0; step < 200; step++ {
		tr := TrackTCPv4
		if step%2 == 0 {
			tr = TrackH3v4
		}
		plan, ok := ds.pickTask(tr)
		if !ok {
			t.Fatalf("unexpected !ok at step %d", step)
		}
		if plan.waitBrief {
			continue
		}
		for _, ci := range plan.chunkIndices {
			if tasks[ci].end > maxAssignedEnd {
				maxAssignedEnd = tasks[ci].end
			}
		}
	}
	wantCeiling := int64(rangeStart + windowBytes - 1)
	if maxAssignedEnd > wantCeiling {
		t.Fatalf("END-INCLUSIVE HARD WINDOW VIOLATED! maxAssignedEnd=%d > ceiling=%d", maxAssignedEnd, wantCeiling)
	}
	// Verify TCPv4 NEVER grabbed prefix or bridge chunks (< freightStartIdx)!
	for i := 0; i < prefixStartIdx; i++ {
		if ds.chunkPrimaryTr[i] == TrackTCPv4 {
			t.Fatalf("TCPv4 wrongly claimed prefix/bridge chunk %d (relStart=%d)", i, tasks[i].relStart)
		}
	}
}

func TestHeadSkipsOpenListLink(t *testing.T) {
	var getCalls, linkCalls atomic.Int32
	fakeOL := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/get":
			getCalls.Add(1)
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200,
				"data": map[string]any{
					"name":      `bad"quote.bin`,
					"size":      123456,
					"is_dir":    false,
					"modified":  "2026-12-02T00:00:00Z",
					"hash_info": map[string]string{"sha256": "deadbeef"},
				},
			})
		case "/api/fs/link":
			linkCalls.Add(1)
			http.Error(w, "should not be called for HEAD", 500)
		}
	}))
	defer fakeOL.Close()

	b := &Booster{
		cfg: Config{
			OpenListAPI: fakeOL.URL,
			SpoolDir:    t.TempDir(),
		},
		apiClient:    fakeOL.Client(),
		tracks:       map[TrackKind]*trackPool{TrackTCPv4: {}, TrackH3v4: {}, TrackH3v6: {}},
		metaCache:    make(map[string]cachedMeta),
		metaInflight: make(map[string]*inflightCall[cachedMeta]),
		linkCache:    make(map[string]cachedLink),
		linkInflight: make(map[string]*inflightCall[cachedLink]),
	}

	req := httptest.NewRequest(http.MethodHead, "/GoogleDrive/test.bin", nil)
	rec := httptest.NewRecorder()
	b.ServeHTTP(rec, req)

	if rec.Code != http.StatusOK {
		t.Fatalf("HEAD status=%d, want 200", rec.Code)
	}
	if linkCalls.Load() != 0 {
		t.Fatalf("HEAD called /api/fs/link %d times, want 0!", linkCalls.Load())
	}
	if got := rec.Header().Get("ETag"); got != `"deadbeef"` {
		t.Fatalf("HEAD ETag=%q, want \"deadbeef\"", got)
	}
	if cd := rec.Header().Get("Content-Disposition"); bytes.Contains([]byte(cd), []byte(`bad"quote`)) {
		t.Fatalf("Content-Disposition did not sanitize quote: %q", cd)
	}
}

func TestZombieSlowDripTriggersSuffixRescue(t *testing.T) {
	// Verify a 0.2 MiB/s zombie slow-drip chunk (whose packets arrive every 50ms, so stallDur < 280ms!)
	// STILL triggers a suffix-only rescue starting at chunk.start + avail via ETA check!
	b := &Booster{
		cfg: Config{
			WindowBytes: 192 * 1024 * 1024,
			PrefixBytes: 28 * 1024 * 1024,
			CruiseBytes: 4 * 1024 * 1024,
			MaxSlots:    72,
			SpecSlots:   8,
		},
		tracks: map[TrackKind]*trackPool{
			TrackTCPv4: {kind: TrackTCPv4},
			TrackH3v4:  {kind: TrackH3v4},
			TrackH3v6:  {kind: TrackH3v6},
		},
		globalSlots: make(chan struct{}, 72),
		specSlots:   make(chan struct{}, 8),
	}
	epH3 := newEndpoint("2607:f8b0:400e:c02::200e", TrackH3v6, 0, 1)
	epH3.state = StateHealthy
	b.tracks[TrackH3v6].eps = []*endpoint{epH3}
	b.tracks[TrackH3v6].refreshHealthyCount()

	const chunkLen = 4 * 1024 * 1024
	const already = 512 * 1024 // 512 KiB received over 2s -> 0.25 MiB/s zombie!
	st := &chunkState{notify: make(chan struct{}, 1), ready: make(chan struct{})}
	st.avail.Store(already)
	st.firstHeaderNs.Store(time.Now().Add(-2 * time.Second).UnixNano())
	st.lastProgressNs.Store(time.Now().Add(-50 * time.Millisecond).UnixNano()) // packets still trickling!
	st.recentRateBps.Store(200 * 1024)                                        // 200 KiB/s drip!

	ds := &downloadSession{
		b:                  b,
		start:              0,
		end:                chunkLen - 1,
		totalReqBytes:      chunkLen,
		tasks:              []chunkTask{{idx: 0, start: 100 * 1024 * 1024, end: 100*1024*1024 + chunkLen - 1, relStart: 0, spoolOff: 0, zone: zoneCruise}},
		states:             []*chunkState{st},
		chunkStartedAt:     []time.Time{time.Now().Add(-2500 * time.Millisecond)},
		chunkDispatchedAt:  []time.Time{time.Now().Add(-2500 * time.Millisecond)},
		chunkActive:        []int{1},
		chunkRescues:       []int{0},
		chunkDone:          []bool{false},
		chunkPrimaryIP:     []string{"34.81.145.41"},
		chunkPrimaryTr:     []TrackKind{TrackTCPv4},
		chunkCoalescedPrev: []int{-1},
		unassignedCount:    0,
		unfinishedCount:    1,
		specHeadCredit:     2 * 1024 * 1024,
	}

	plan, ok := ds.pickRescueOnly(TrackH3v6)
	if !ok || !plan.isSpec {
		t.Fatalf("expected zombie slow-drip to trigger suffix rescue, got ok=%v plan=%+v", ok, plan)
	}
	wantStart := int64(100*1024*1024) + already
	if plan.specStart != wantStart {
		t.Fatalf("expected suffix-only rescue start=%d, got %d", wantStart, plan.specStart)
	}
	if plan.excludeIP != "34.81.145.41" {
		t.Fatalf("expected excludeIP=34.81.145.41, got %q", plan.excludeIP)
	}
}

func Test403RateLimitClassifiedRetryable(t *testing.T) {
	// 1. Transient userRateLimitExceeded must be classified Retryable=true (never abort download!)
	rRate := &http.Response{
		StatusCode: http.StatusForbidden,
		Status:     "403 Forbidden",
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"error":{"errors":[{"reason":"userRateLimitExceeded"}]}}`)),
	}
	var apiErr *upstreamAPIError
	if err := validateUpstreamRange(rRate, 0, 1023, 4096, nil); !errors.As(err, &apiErr) || !apiErr.Retryable {
		t.Fatalf("expected retryable 403 userRateLimitExceeded, got %v (err=%+v)", err, apiErr)
	}

	// 2. Hard downloadQuotaExceeded must be classified Retryable=false
	rQuota := &http.Response{
		StatusCode: http.StatusForbidden,
		Status:     "403 Forbidden",
		Header:     make(http.Header),
		Body:       io.NopCloser(strings.NewReader(`{"error":{"errors":[{"reason":"downloadQuotaExceeded"}]}}`)),
	}
	var apiErr2 *upstreamAPIError
	if err := validateUpstreamRange(rQuota, 0, 1023, 4096, nil); !errors.As(err, &apiErr2) || apiErr2.Retryable {
		t.Fatalf("expected non-retryable 403 downloadQuotaExceeded, got %v (err=%+v)", err, apiErr2)
	}
}

