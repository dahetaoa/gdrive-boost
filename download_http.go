package main

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"path"
	"runtime"
	"runtime/debug"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
)

var errIntegrityMismatch = errors.New("upstream content-range/version mismatch")
var errSpoolIO = errors.New("local spool io error")
var idleFreeDelay = 8 * time.Second
var freeOSMemory = func() {
	runtime.GC()
	debug.FreeOSMemory()
}

func validateUpstreamRange(resp *http.Response, reqStart, reqEnd, expectedTotalSize int64, expectedETag *atomic.Value) error {
	if ce := strings.TrimSpace(strings.ToLower(resp.Header.Get("Content-Encoding"))); ce != "" && ce != "identity" {
		return fmt.Errorf("%w: unexpected Content-Encoding=%q", errIntegrityMismatch, ce)
	}
	wantLen := reqEnd - reqStart + 1
	switch resp.StatusCode {
	case http.StatusPartialContent:
		rs, re, tot, ok := parseContentRange(strings.TrimSpace(resp.Header.Get("Content-Range")))
		if !ok || rs != reqStart || re != reqEnd || (expectedTotalSize > 0 && tot != expectedTotalSize) {
			return fmt.Errorf("%w: Content-Range mismatch (%q vs %d-%d/%d)", errIntegrityMismatch, resp.Header.Get("Content-Range"), reqStart, reqEnd, expectedTotalSize)
		}
		if resp.ContentLength >= 0 && resp.ContentLength != wantLen {
			return fmt.Errorf("%w: Content-Length %d != want %d", errIntegrityMismatch, resp.ContentLength, wantLen)
		}
	case http.StatusOK:
		if reqStart != 0 || expectedTotalSize <= 0 || wantLen != expectedTotalSize || (resp.ContentLength >= 0 && resp.ContentLength != expectedTotalSize) {
			return fmt.Errorf("%w: unexpected 200 OK for range %d-%d/%d", errIntegrityMismatch, reqStart, reqEnd, expectedTotalSize)
		}
	default:
		ra := parseRetryAfter(resp.Header.Get("Retry-After"))
		var until time.Time
		retryable, reason := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500, ""
		if resp.StatusCode == http.StatusForbidden && resp.Body != nil {
			snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			low := strings.ToLower(string(snippet))
			switch {
			case strings.Contains(low, "userratelimitexceeded"):
				reason, retryable = "userRateLimitExceeded", true
			case strings.Contains(low, "ratelimitexceeded"), strings.Contains(low, "rate_limit_exceeded"):
				reason, retryable = "rateLimitExceeded", true
			case strings.Contains(low, "downloadquotaexceeded"):
				reason, retryable = "downloadQuotaExceeded", false
			case strings.Contains(low, "quotaexceeded"):
				reason, retryable = "quotaExceeded", true
			}
			if retryable {
				until = quotaWindowEnd(snippet)
			}
		}
		return &upstreamAPIError{QuotaUntil: until, Status: resp.StatusCode, RetryAfter: ra, Retryable: retryable, Reason: reason, Msg: resp.Status}
	}
	return checkUpstreamETag(resp, expectedETag)
}

func checkUpstreamETag(resp *http.Response, expectedETag *atomic.Value) error {
	if etag := strings.TrimSpace(resp.Header.Get("ETag")); etag != "" && expectedETag != nil {
		prev := expectedETag.Load()
		if prev == nil && !expectedETag.CompareAndSwap(nil, etag) {
			prev = expectedETag.Load()
		}
		if prevStr, ok := prev.(string); ok && prevStr != "" && prevStr != etag {
			return fmt.Errorf("%w: upstream ETag changed %q -> %q", errIntegrityMismatch, prevStr, etag)
		}
	}
	return nil
}

// Drive reports the drifting quota window start as Unix seconds in ErrorInfo.
func quotaWindowEnd(body []byte) time.Time {
	var reply struct {
		Error struct {
			Details []struct{ Metadata map[string]string }
		}
	}
	if json.Unmarshal(body, &reply) != nil {
		return time.Time{}
	}
	for _, detail := range reply.Error.Details {
		if sec, err := strconv.ParseInt(detail.Metadata["window_start_time"], 10, 64); err == nil && sec > 0 {
			return time.Unix(sec, 0).Add(66 * time.Second)
		}
	}
	return time.Time{}
}

func parseContentRange(hdr string) (int64, int64, int64, bool) {
	if !strings.HasPrefix(hdr, "bytes ") {
		return 0, 0, 0, false
	}
	parts := strings.SplitN(strings.TrimSpace(strings.TrimPrefix(hdr, "bytes ")), "/", 2)
	if len(parts) != 2 || parts[1] == "*" {
		return 0, 0, 0, false
	}
	tot, err := strconv.ParseInt(parts[1], 10, 64)
	se := strings.SplitN(parts[0], "-", 2)
	if err != nil || tot <= 0 || len(se) != 2 {
		return 0, 0, 0, false
	}
	s, err1 := strconv.ParseInt(se[0], 10, 64)
	e, err2 := strconv.ParseInt(se[1], 10, 64)
	if err1 != nil || err2 != nil || s < 0 || e < s || e >= tot {
		return 0, 0, 0, false
	}
	return s, e, tot, true
}

func parseRetryAfter(val string) time.Duration {
	val = strings.TrimSpace(val)
	if secs, err := strconv.ParseInt(val, 10, 64); err == nil && secs > 0 {
		return time.Duration(min(secs, int64(1<<63-1)/int64(time.Second))) * time.Second
	}
	if date, err := http.ParseTime(val); err == nil {
		return max(0, time.Until(date))
	}
	return 0
}

func parseRange(hdr string, size int64) (int64, int64, bool, error) {
	if hdr == "" {
		if size == 0 {
			return 0, -1, false, nil
		}
		return 0, size - 1, false, nil
	}
	if size == 0 || !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false, fmt.Errorf("range not satisfiable")
	}
	parts := strings.SplitN(strings.TrimSpace(strings.SplitN(strings.TrimPrefix(hdr, "bytes="), ",", 2)[0]), "-", 2)
	if len(parts) != 2 {
		return 0, 0, false, fmt.Errorf("invalid range syntax")
	}
	if parts[0] == "" {
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false, fmt.Errorf("invalid suffix length")
		}
		return max(int64(0), size-suffix), size - 1, true, nil
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false, fmt.Errorf("range start out of bounds")
	}
	end := size - 1
	if parts[1] != "" {
		if end, err = strconv.ParseInt(parts[1], 10, 64); err != nil || end < start {
			return 0, 0, false, fmt.Errorf("invalid range end")
		}
		end = min(end, size-1)
	}
	return start, end, true, nil
}

func setDownloadHeaders(w http.ResponseWriter, fileName, etag, lastMod string) {
	safe := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || r == '"' || r == '\\' {
			return '_'
		}
		return r
	}, fileName)
	if safe == "" {
		safe = "download.bin"
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	if lastMod != "" {
		w.Header().Set("Last-Modified", lastMod)
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"; filename*=UTF-8''%s`, safe, url.PathEscape(fileName)))
}

func (b *Booster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	case "/stats":
		b.handleStats(w, r)
		return
	case "/metrics":
		b.metricsMu.Lock()
		cp := append([]DownloadMetrics(nil), b.recentMetrics...)
		b.metricsMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"version": appVersion, "recent": cp})
		return
	case "/perf":
		b.perf.HandlePerfList(w, r)
		return
	case "/perf/latest":
		b.perf.HandlePerfDetail(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/perf/dl-") {
		b.perf.HandlePerfDetail(w, r)
		return
	}

	corsOrigin := b.cfg.CORSOrigin
	if corsOrigin == "" {
		corsOrigin = "*"
	}
	w.Header().Set("Access-Control-Allow-Origin", corsOrigin)
	w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Range, If-Range, Authorization, Content-Type")
	w.Header().Set("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges, Content-Disposition, ETag, Last-Modified, X-Download-ID")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	reqPath := r.URL.Path
	if reqPath == "" || reqPath == "/" {
		http.Error(w, "missing path", http.StatusBadRequest)
		return
	}

	if !b.enter() {
		http.Error(w, "service shutting down", http.StatusServiceUnavailable)
		return
	}
	defer b.handlers.Done()
	b.sched.send(Event{Kind: evDemand})
	tReq := time.Now()
	b.noteClientAccess(tReq)
	ctx, cancel := context.WithCancel(r.Context())
	defer cancel()
	stop := context.AfterFunc(b.ctx, cancel)
	defer stop()
	var startProc procSnapshot
	if r.Method == http.MethodGet && b.perf != nil && b.perf.cfg.Enabled {
		startProc = captureProcSnapshot()
	}
	var (
		meta   cachedMeta
		link   cachedLink
		mlTime metaLinkTiming
		err    error
	)
	if r.Method == http.MethodHead {
		meta, err = b.getMeta(ctx, reqPath)
	} else {
		conditionalRange := r.Header.Get("If-Range") != "" && r.Header.Get("Range") != ""
		meta, link, mlTime, err = b.getMetaAndLinkTracked(ctx, reqPath, conditionalRange)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if meta.Size < 0 {
		http.Error(w, "invalid upstream object size", http.StatusBadGateway)
		return
	}
	if meta.IsDir {
		http.Error(w, "cannot download directory", http.StatusBadRequest)
		return
	}
	fileName := meta.Name
	if fileName == "" {
		fileName = path.Base(reqPath)
	}
	if r.Method == http.MethodHead || meta.Size == 0 {
		setDownloadHeaders(w, fileName, meta.ETag, meta.LastModified)
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		w.WriteHeader(http.StatusOK)
		if r.Method == http.MethodHead {
			b.prefetchHeadLink(reqPath)
		}
		return
	}
	metaLinkMs := float64(time.Since(tReq).Microseconds()) / 1000.0

	rangeHdr := r.Header.Get("Range")
	origRangeHdr := rangeHdr
	if ifRange := strings.TrimSpace(r.Header.Get("If-Range")); ifRange != "" && rangeHdr != "" {
		etagMatch := !strings.HasPrefix(ifRange, "W/") && meta.ETag != "" && !strings.HasPrefix(meta.ETag, "W/") && ifRange == meta.ETag
		dateMatch := meta.LastModified != "" && ifRange == meta.LastModified
		if !etagMatch && !dateMatch {
			rangeHdr = ""
		}
	}
	start, end, isPartial, err := parseRange(rangeHdr, meta.Size)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
		http.Error(w, "Range Not Satisfiable", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if start == 0 {
		b.prefetchDirSiblings(reqPath)
	}
	seq := b.dlSeq.Add(1)
	dlID := fmt.Sprintf("dl-%d-%d", time.Now().UnixMilli(), seq)
	w.Header().Set("X-Download-ID", dlID)
	perfReq := PerfRequestInfo{
		DownloadID:     dlID,
		Method:         r.Method,
		ReqPath:        reqPath,
		FileName:       fileName,
		RemoteAddr:     r.RemoteAddr,
		UserAgent:      r.UserAgent(),
		RangeHeader:    origRangeHdr,
		IsPartial:      isPartial,
		RangeStart:     start,
		RangeEnd:       end,
		FileTotalBytes: meta.Size,
		RequestedBytes: end - start + 1,
		MetaMs:         mlTime.MetaMs,
		MetaCacheHit:   mlTime.MetaHit,
		LinkMs:         mlTime.LinkMs,
		LinkCacheHit:   mlTime.LinkHit,
		MetaLinkMs:     metaLinkMs,

		StartTime: tReq,
		StartProc: startProc,
	}
	b.serveDownload(ctx, w, perfReq, meta, link, isOpenRange(rangeHdr), seq)
}

func isOpenRange(h string) bool {
	first, _, _ := strings.Cut(strings.TrimPrefix(h, "bytes="), ",")
	first = strings.TrimSpace(first)
	return len(first) > 1 && first[0] != '-' && strings.HasSuffix(first, "-")
}

func (b *Booster) serveDownload(ctx context.Context, w http.ResponseWriter, info PerfRequestInfo, meta cachedMeta, link cachedLink, open bool, id uint64) {
	spool, err := b.spool.New(info.RequestedBytes)
	if err != nil {
		http.Error(w, "local buffer unavailable", http.StatusInternalServerError)
		return
	}
	s := &downloadSession{b: b, id: id, base: info.RangeStart, size: meta.Size, reqPath: info.ReqPath, link: link, spool: spool, ctx: ctx, wake: make(chan struct{}, 1), done: make(chan struct{})}
	b.dlEpoch.Add(1)
	b.activeDLs.Add(1)
	b.idleFreeMu.Lock()
	if b.idleTimer != nil {
		b.idleTimer.Stop()
		b.idleTimer = nil
	}
	b.idleFreeMu.Unlock()
	var sent int64
	defer func() {
		b.noteClientAccess(time.Now())
		if b.activeDLs.Add(-1) == 0 && sent >= SmallFile {
			b.scheduleIdleFree(b.dlEpoch.Load())
		}
	}()
	s.perf = newPerfSession(b.perf, s, info)
	if s.perf != nil && b.spool.Mode != "heap-blocks" {
		s.perf.memfdChunks.Store(1)
	}
	b.sched.post(runtimeMessage{session: s, event: Event{Kind: evOpen, Session: s.id, Size: info.RequestedBytes, OpenRange: open}})
	rc := http.NewResponseController(w)
	writeInterrupted := make(chan struct{})
	stopInterrupt := context.AfterFunc(ctx, func() {
		_ = rc.SetWriteDeadline(time.Now())
		close(writeInterrupted)
	})
	var reclaimed int64
	var status, message string
	sent, reclaimed, status, message = s.stream(w, rc, info, meta)
	if !stopInterrupt() {
		<-writeInterrupted
	}
	b.sched.send(Event{Kind: evDetach, Session: s.id, To: sent, Reclaimed: reclaimed})
	<-s.done
	p := s.perf.Finish(status, message, sent)
	b.recordMetrics(s.metrics(info, status, p))
}

func (b *Booster) scheduleIdleFree(epoch uint64) {
	b.idleFreeMu.Lock()
	defer b.idleFreeMu.Unlock()
	if b.ctx.Err() != nil {
		return
	}
	if b.idleTimer != nil {
		b.idleTimer.Stop()
	}
	b.idleTimer = time.AfterFunc(idleFreeDelay, func() {
		if b.ctx.Err() != nil || b.activeDLs.Load() != 0 || b.dlEpoch.Load() != epoch {
			return
		}
		b.runBackground(func() {
			if b.ctx.Err() == nil && b.activeDLs.Load() == 0 && b.dlEpoch.Load() == epoch {
				freeOSMemory()
			}
		})
	})
}

func (s *downloadSession) stream(w http.ResponseWriter, rc *http.ResponseController, info PerfRequestInfo, meta cachedMeta) (sent, reclaimed int64, status, message string) {
	var header bool
	var lastWrite time.Time
	var flushedFirst bool
	for sent < info.RequestedBytes {
		snapshot := s.view()
		if err := s.ctx.Err(); err != nil {
			return sent, reclaimed, "aborted", err.Error()
		}
		if snapshot.Closed {
			if !header {
				http.Error(w, snapshot.Message, snapshot.Status)
			}
			return sent, reclaimed, "error", snapshot.Message
		}
		if snapshot.Header && !header {
			setDownloadHeaders(w, info.FileName, meta.ETag, meta.LastModified)
			w.Header().Set("Content-Length", strconv.FormatInt(info.RequestedBytes, 10))
			if info.IsPartial {
				w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", info.RangeStart, info.RangeEnd, info.FileTotalBytes))
				w.WriteHeader(206)
			} else {
				w.WriteHeader(200)
			}
			s.responseHeaderNs.Store(time.Now().UnixNano())
			header = true
		}
		if snapshot.SendLimit <= sent {
			if snapshot.Ready <= sent && !snapshot.Waiting {
				s.b.sched.send(Event{Kind: evConsumer, Session: s.id, To: sent, Reclaimed: reclaimed, Waiting: true})
			}
			waiting := time.Now()
			select {
			case <-s.wake:
			case <-s.ctx.Done():
			}
			s.perf.RecordWriterWait(time.Since(waiting))
			continue
		}
		now := time.Now()

		s.writeStarted.Store(now.UnixNano())
		n, file, err := s.spool.Send(w, Span{sent, sent + min(snapshot.SendLimit-sent, WriteBatch)})
		if n > 0 {
			var gap time.Duration
			if !lastWrite.IsZero() {
				gap = now.Sub(lastWrite)
			}
			lastWrite = time.Now()
			sent += n
			s.sentBytes.Store(sent)
			s.perf.RecordWriterWrite(sent, n, lastWrite.Sub(now), file, gap)
		}
		if to := blockStart(sent); to > reclaimed {
			if reclaimErr := s.spool.Reclaim(Span{reclaimed, to}); reclaimErr != nil {
				return sent, reclaimed, "error", fmt.Sprintf("%v: reclaim: %v", errSpoolIO, reclaimErr)
			}
			reclaimed = to
		}
		s.writeStarted.Store(0)
		s.b.sched.send(Event{Kind: evConsumer, Session: s.id, To: sent, Reclaimed: reclaimed, WritingSince: now})
		if err != nil {
			if errors.Is(err, errSpoolIO) {
				return sent, reclaimed, "error", err.Error()
			}
			return sent, reclaimed, "aborted", err.Error()
		}
		if !flushedFirst && n > 0 {
			flushedFirst = true
			if err := rc.Flush(); err != nil && !errors.Is(err, http.ErrNotSupported) {
				return sent, reclaimed, "aborted", err.Error()
			}
		}
	}
	return sent, reclaimed, "completed", ""
}

func (s *downloadSession) metrics(info PerfRequestInfo, status string, p *PerfDownloadReport) DownloadMetrics {
	snap := s.view()
	sent, up := s.sentBytes.Load(), s.upstreamReadBytes.Load()
	duration := max(.001, time.Since(info.StartTime).Seconds())
	m := DownloadMetrics{DownloadID: info.DownloadID, Timestamp: time.Now().Format(time.RFC3339), FileName: info.FileName, RemoteAddr: info.RemoteAddr, Status: status, RequestedMiB: round2(float64(info.RequestedBytes) / MiB), DeliveredMiB: round2(float64(sent) / MiB), Completed: status == "completed", DurationS: round3(duration), AvgMiBs: round2(float64(sent) / MiB / duration), AvgMbps: round1(float64(sent) * 8 / 1e6 / duration), MetaLinkMs: round1(info.MetaLinkMs), UniqueMiB: round2(float64(snap.Unique) / MiB), UpstreamReadMiB: round2(float64(up) / MiB), SpeculativeMiB: round2(float64(s.speculativeBytes.Load()) / MiB), RetryMiB: round2(float64(s.retryBytes.Load()) / MiB), DiscardedDupMiB: round2(float64(s.discardedDupBytes.Load()) / MiB), PeakAheadMiB: round2(float64(snap.PeakAhead) / MiB), PeakResidentMiB: round2(float64(snap.PeakResident) / MiB), RescuesLaunched: snap.Hedges + snap.Splits + snap.Takeovers, TotalAttempts: snap.Attempts, BodyAmplification: 1}
	m.PeakStagingMiB = round2(float64(s.stagingPeak.Load()) / MiB)
	if snap.Unique > 0 {
		m.BodyAmplification = round3(float64(up) / float64(snap.Unique))
	}
	if up > 0 {
		m.H3BodySharePct = round1(100 * float64(s.h3v4BodyBytes.Load()+s.h3v6BodyBytes.Load()) / float64(up))
	}
	if snap.Attempts > 0 {
		m.ReusedConnPct = round1(100 * float64(s.reusedConnsCnt.Load()) / float64(snap.Attempts))
	}
	if first := s.firstUpBodyNs.Load(); first > 0 {
		m.FirstUpstreamBodyMs = round1(float64(time.Unix(0, first).Sub(info.StartTime)) / float64(time.Millisecond))
	}
	if p != nil {
		m.FirstDownstreamBodyMs, m.MaxWriterGapMs = p.Latencies.FirstDownBodyMs, p.Latencies.MaxWriterGapMs
		m.PeakSecMbps, m.SpeedCV = p.Speed.PeakSecMbps, p.Speed.SpeedCV
		m.CPUTotalS, m.CPUsPerGiB, m.AvgCPUPct, m.PeakCPUPct = p.Overhead.CPUTotalS, p.Overhead.CPUsPerGiB, p.Overhead.AvgCPUPct, p.Overhead.PeakCPUPct
		m.PeakRSSMiB, m.GCCycles, m.GCCPUS = p.Overhead.PeakRSSMiB, p.Overhead.GCCycles, p.Overhead.GCCPUS
	}
	return m
}
