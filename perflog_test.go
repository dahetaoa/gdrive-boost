package main

import (
	"bufio"
	"context"
	"crypto/sha256"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

func TestPerfLoggerEverySecondEndToEnd(t *testing.T) {
	// 8 MiB download paced to ~2.3 seconds so default 1s sampling records sec=1, sec=2, and final sample.
	const totalSz = 8 * 1048576
	payload := make([]byte, totalSz)
	for i := range payload {
		payload[i] = byte((i*29 + 11) & 0xff)
	}
	wantSum := sha256.Sum256(payload)

	var srvURL string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/get":
			_ = json.NewEncoder(w).Encode(map[string]any{
				"code": 200, "data": map[string]any{"name": "perf8m.bin", "size": totalSz, "is_dir": false},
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
			// Pace writes smoothly so the full download spans >2 seconds.
			const step = 128 * 1024
			for pos := s; pos <= e; pos += step {
				end := min(pos+step, e+1)
				if _, werr := w.Write(payload[pos:end]); werr != nil {
					return
				}
				if fl, ok := w.(http.Flusher); ok {
					fl.Flush()
				}
				select {
				case <-time.After(35 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	logDir := t.TempDir()
	b := makeTestBooster(t, Config{
		OpenListAPI: srv.URL, WindowBytes: 16 * 1048576, ResidentBytes: 16 * 1048576, GlobalResCap: 32 * 1048576,
		PrefixBytes: 2 * 1048576, CruiseBytes: 2 * 1048576, TCPWorkers: 2, H3v4Workers: 1, H3v6Workers: 1,
		TCPCoalesceMax: 1, H3CruiseCap: 0,
		PerfLog: PerfLogConfig{
			Enabled:  true,
			Dir:      logDir,
			Interval: time.Second,
			Stdout:   true,
		},
	})
	b.perf = newPerfLogger(b.cfg.PerfLog, b.cfg.SpoolDir)
	defer b.perf.Close()
	b.apiClient = srv.Client()
	for idx, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		ep := &endpoint{ip: fmt.Sprintf("127.0.0.%d", idx+1), track: k, state: StateHealthy, rts: []http.RoundTripper{srv.Client().Transport}}
		b.tracks[k].eps = []*endpoint{ep}
		b.tracks[k].refreshHealthyCount()
	}

	boostSrv := httptest.NewServer(b)
	defer boostSrv.Close()

	// Poll /perf concurrently while download is running to verify live snapshots are race-free!
	var liveSawRunning atomic.Bool
	pollStop := make(chan struct{})
	pollDone := make(chan struct{})
	go func() {
		defer close(pollDone)
		for {
			select {
			case <-pollStop:
				return
			case <-time.After(250 * time.Millisecond):
				resp, err := http.Get(boostSrv.URL + "/perf")
				if err != nil {
					continue
				}
				var list struct {
					ActiveCount int                  `json:"active_count"`
					Active      []PerfDownloadReport `json:"active"`
				}
				_ = json.NewDecoder(resp.Body).Decode(&list)
				resp.Body.Close()
				if list.ActiveCount > 0 && len(list.Active) > 0 && list.Active[0].Status == "running" {
					liveSawRunning.Store(true)
					// Also query live detail endpoint /perf/<id>
					if dresp, derr := http.Get(boostSrv.URL + "/perf/" + list.Active[0].DownloadID); derr == nil {
						_, _ = io.Copy(io.Discard, dresp.Body)
						dresp.Body.Close()
					}
				}
			}
		}
	}()

	req, _ := http.NewRequest("GET", boostSrv.URL+"/GoogleDrive/perf8m.bin", nil)
	req.Header.Set("User-Agent", "perf-test-client/1.0")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	dlID := resp.Header.Get("X-Download-ID")
	if dlID == "" {
		t.Fatalf("missing X-Download-ID header")
	}
	// Read with a slight client pacing so the full transfer lasts ~2.4s (covering sec=1, sec=2, and final).
	var gotBuf []byte
	tmp := make([]byte, 256*1024)
	for {
		n, rerr := resp.Body.Read(tmp)
		if n > 0 {
			gotBuf = append(gotBuf, tmp[:n]...)
			time.Sleep(70 * time.Millisecond)
		}
		if rerr == io.EOF {
			break
		}
		if rerr != nil {
			t.Fatalf("client read error: %v", rerr)
		}
	}
	resp.Body.Close()
	close(pollStop)
	<-pollDone

	if len(gotBuf) != totalSz || sha256.Sum256(gotBuf) != wantSum {
		t.Fatalf("downloaded payload mismatch: len=%d", len(gotBuf))
	}
	if !liveSawRunning.Load() {
		t.Fatalf("expected /perf to observe active running download")
	}

	// Verify /perf/<id> and /perf/latest return complete report with every-second samples.
	for _, epPath := range []string{"/perf/" + dlID, "/perf/latest"} {
		dresp, err := http.Get(boostSrv.URL + epPath)
		if err != nil {
			t.Fatalf("GET %s failed: %v", epPath, err)
		}
		if dresp.StatusCode != http.StatusOK {
			t.Fatalf("GET %s status=%d", epPath, dresp.StatusCode)
		}
		var rep PerfDownloadReport
		if err := json.NewDecoder(dresp.Body).Decode(&rep); err != nil {
			dresp.Body.Close()
			t.Fatalf("decode %s failed: %v", epPath, err)
		}
		dresp.Body.Close()

		if rep.DownloadID != dlID || rep.Status != "completed" || rep.FileName != "perf8m.bin" {
			t.Fatalf("unexpected report header: id=%s status=%s file=%s", rep.DownloadID, rep.Status, rep.FileName)
		}
		if rep.DeliveredMiB != 8.0 || rep.RequestedMiB != 8.0 {
			t.Fatalf("expected 8.0 MiB delivered, got %.2f/%.2f", rep.DeliveredMiB, rep.RequestedMiB)
		}
		if len(rep.Samples) < 2 {
			t.Fatalf("expected >=2 per-second samples for ~2.3s download, got %d", len(rep.Samples))
		}
		for idx, s := range rep.Samples {
			if s.Sec != idx+1 {
				t.Fatalf("sample %d has sec=%d", idx, s.Sec)
			}
			if idx > 0 && s.ElapsedS < rep.Samples[idx-1].ElapsedS {
				t.Fatalf("non-monotonic elapsed_s: %v -> %v", rep.Samples[idx-1].ElapsedS, s.ElapsedS)
			}
			if s.Goroutines == 0 {
				t.Fatalf("sample %d missing goroutines count", idx)
			}
		}
		if rep.Samples[len(rep.Samples)-1].DeliveredBytes != totalSz {
			t.Fatalf("final sample delivered=%d, want %d", rep.Samples[len(rep.Samples)-1].DeliveredBytes, totalSz)
		}
		if rep.Speed.AvgMbps <= 0 || rep.Speed.PeakSecMbps <= 0 {
			t.Fatalf("expected positive speed summary, got %+v", rep.Speed)
		}
		if rep.Speed.RampMilestonesS["1M"] <= 0 || rep.Speed.RampMilestonesS["4M"] <= 0 {
			t.Fatalf("expected 1M and 4M ramp milestones, got %+v", rep.Speed.RampMilestonesS)
		}
		if rep.Latencies.FirstDownBodyMs <= 0 || rep.Latencies.FirstUpBodyMs <= 0 {
			t.Fatalf("expected positive latency milestones, got %+v", rep.Latencies)
		}
		if len(rep.Tracks) == 0 || len(rep.Endpoints) == 0 {
			t.Fatalf("expected non-empty track and endpoint summaries: tracks=%d eps=%d", len(rep.Tracks), len(rep.Endpoints))
		}
		if rep.Scheduler.TotalAttempts == 0 || rep.Scheduler.MemfdChunks == 0 {
			t.Fatalf("expected scheduler attempt & spool stats, got %+v", rep.Scheduler)
		}
		if rep.Overhead.PeakGoroutines == 0 || rep.Overhead.PeakHeapInuseMiB <= 0 {
			t.Fatalf("expected runtime overhead metrics, got %+v", rep.Overhead)
		}
		if len(rep.Events) < 2 {
			t.Fatalf("expected start & completed events, got %+v", rep.Events)
		}
	}

	// Verify /metrics includes additive overhead fields.
	mresp, err := http.Get(boostSrv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	var mBody struct {
		Recent []DownloadMetrics `json:"recent"`
	}
	if err := json.NewDecoder(mresp.Body).Decode(&mBody); err != nil {
		mresp.Body.Close()
		t.Fatal(err)
	}
	mresp.Body.Close()
	if len(mBody.Recent) != 1 || mBody.Recent[0].Status != "completed" || mBody.Recent[0].PeakSecMbps <= 0 {
		t.Fatalf("unexpected /metrics recent: %+v", mBody.Recent)
	}

	// Close logger to force flush, then inspect persisted JSONL file.
	b.perf.Close()
	entries, err := os.ReadDir(logDir)
	if err != nil || len(entries) != 1 {
		t.Fatalf("expected 1 JSONL log file in %s, got %d (err=%v)", logDir, len(entries), err)
	}
	f, err := os.Open(filepath.Join(logDir, entries[0].Name()))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()

	var startCnt, tickCnt, summaryCnt int
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 64*1024), 1024*1024)
	for sc.Scan() {
		var env perfLogEnvelope
		if err := json.Unmarshal(sc.Bytes(), &env); err != nil {
			t.Fatalf("invalid JSONL line: %v", err)
		}
		if env.DownloadID != dlID {
			t.Fatalf("unexpected download_id in JSONL: %s", env.DownloadID)
		}
		switch env.Type {
		case "start":
			startCnt++
		case "tick":
			tickCnt++
		case "summary":
			summaryCnt++
		default:
			t.Fatalf("unexpected envelope type: %s", env.Type)
		}
	}
	if err := sc.Err(); err != nil {
		t.Fatal(err)
	}
	if startCnt != 1 || tickCnt < 2 || summaryCnt != 1 {
		t.Fatalf("unexpected JSONL counts: start=%d tick=%d summary=%d", startCnt, tickCnt, summaryCnt)
	}
}

func TestPerfLoggerAbortedDownloadRecorded(t *testing.T) {
	const totalSz = 16 * 1048576
	payload := make([]byte, totalSz)
	var srvURL string
	srv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/api/fs/get":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"name": "abort.bin", "size": totalSz}})
		case "/api/fs/link":
			_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"url": srvURL + "/raw", "header": map[string][]string{}}})
		case "/raw":
			s, e, _, _ := parseRange(r.Header.Get("Range"), totalSz)
			w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", s, e, totalSz))
			w.Header().Set("Content-Length", strconv.FormatInt(e-s+1, 10))
			w.WriteHeader(http.StatusPartialContent)
			for pos := s; pos <= e; pos += 64 * 1024 {
				if _, err := w.Write(payload[pos:min(pos+64*1024, e+1)]); err != nil {
					return
				}
				select {
				case <-time.After(25 * time.Millisecond):
				case <-r.Context().Done():
					return
				}
			}
		}
	}))
	defer srv.Close()
	srvURL = srv.URL

	logDir := t.TempDir()
	b := makeTestBooster(t, Config{
		OpenListAPI: srv.URL, WindowBytes: 16 * 1048576, ResidentBytes: 16 * 1048576, GlobalResCap: 32 * 1048576,
		PrefixBytes: 2 * 1048576, CruiseBytes: 4 * 1048576, TCPWorkers: 2, H3v4Workers: 1, H3v6Workers: 1,
		PerfLog: PerfLogConfig{Enabled: true, Dir: logDir, Interval: 200 * time.Millisecond, Stdout: false},
	})
	b.perf = newPerfLogger(b.cfg.PerfLog, b.cfg.SpoolDir)
	defer b.perf.Close()
	b.apiClient = srv.Client()
	for _, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		b.tracks[k].eps = []*endpoint{{ip: "127.0.0.1", track: k, state: StateHealthy, rts: []http.RoundTripper{srv.Client().Transport}}}
		b.tracks[k].refreshHealthyCount()
	}

	boostSrv := httptest.NewServer(b)
	defer boostSrv.Close()

	ctx, cancel := context.WithCancel(context.Background())
	req, _ := http.NewRequestWithContext(ctx, "GET", boostSrv.URL+"/abort.bin", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	dlID := resp.Header.Get("X-Download-ID")
	buf := make([]byte, 32*1024)
	_, _ = io.ReadFull(resp.Body, buf)
	time.Sleep(250 * time.Millisecond)
	cancel()
	resp.Body.Close()

	// Wait briefly for server handler to finish recording abort.
	deadline := time.Now().Add(3 * time.Second)
	var rep PerfDownloadReport
	for time.Now().Before(deadline) {
		r2, err := http.Get(boostSrv.URL + "/perf/" + dlID)
		if err == nil && r2.StatusCode == http.StatusOK {
			_ = json.NewDecoder(r2.Body).Decode(&rep)
			r2.Body.Close()
			if rep.Status == "aborted" {
				break
			}
		} else if r2 != nil {
			r2.Body.Close()
		}
		time.Sleep(50 * time.Millisecond)
	}
	if rep.Status != "aborted" {
		t.Fatalf("expected status=aborted, got %q", rep.Status)
	}
	if rep.SamplesCount < 1 {
		t.Fatalf("expected >=1 sample even on aborted download, got %d", rep.SamplesCount)
	}
}

func TestPerfLoggerRotationAndPruning(t *testing.T) {
	logDir := t.TempDir()
	// Pre-seed 4 old perf log files so pruning trims oldest ones.
	oldNames := []string{
		"perf-2026-01-01.jsonl",
		"perf-2026-01-02.jsonl",
		"perf-2026-01-03.jsonl",
		"perf-2026-01-04.jsonl",
	}
	for i, name := range oldNames {
		p := filepath.Join(logDir, name)
		if err := os.WriteFile(p, []byte(strings.Repeat("x", 4096)+"\n"), 0644); err != nil {
			t.Fatal(err)
		}
		mt := time.Now().Add(-time.Duration(10-i) * 24 * time.Hour)
		_ = os.Chtimes(p, mt, mt)
	}

	pl := newPerfLogger(PerfLogConfig{
		Enabled:     true,
		Dir:         logDir,
		Interval:    time.Second,
		MaxFiles:    3,
		MaxTotalMB:  16,
		MaxRotateMB: 1,
	}, "")
	pl.enqueueJSONL(perfLogEnvelope{
		Type:       "start",
		Version:    appVersion,
		Timestamp:  time.Now().Format(time.RFC3339Nano),
		DownloadID: "dl-test-prune",
	})
	pl.Close()

	entries, err := os.ReadDir(logDir)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) > 3 {
		t.Fatalf("expected pruning to keep <=3 files, got %d", len(entries))
	}
	if _, err := os.Stat(filepath.Join(logDir, "perf-2026-01-01.jsonl")); !os.IsNotExist(err) {
		t.Fatalf("expected oldest perf log file to be pruned")
	}
}
