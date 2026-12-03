package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net/http"
	"net/http/httptrace"
	"os"
	"sync"
	"sync/atomic"
	"time"
)

type chunkTask struct {
	idx                  int
	start, end, relStart int64
	zone                 chunkZone
}

type chunkSlot struct {
	task                                 chunkTask
	commitMu                             sync.Mutex
	spool                                *os.File
	creditHeld, committed                int64
	winStartNs, winStartBytes            int64
	writeRefs                            int32
	writeClosed, readerDone, readyClosed bool
	notify, ready                        chan struct{}

	avail, recentRateBps, firstHeaderNs, lastProgressNs atomic.Int64
	waitingCredit                                       atomic.Int32

	startedAt, dispatchedAt time.Time
	active, rescues         int
	done                    bool
	primaryIP               string
	primaryTr               TrackKind
	cancels                 []context.CancelFunc
}

type activeAttempt struct {
	id                   uint64
	ep                   *endpoint
	wasHalfOp            bool
	hdrTimeout, expected int64
	startNs, prevBytes   int64
	slowTicks            int
	stage                atomic.Uint32
	lastRecvNs, gotBytes atomic.Int64
	timedOut             atomic.Bool
	cancel               context.CancelFunc
}

type dispatchPlan struct {
	ci                               int
	track                            TrackKind
	sprint, isSpec, isH3Cruise       bool
	excludeIP                        string
	specStart, specEnd, specReserved int64
	waitCh                           chan struct{}
}

type downloadSession struct {
	dlID, reqPath             string
	b                         *Booster
	meta                      cachedMeta
	start, end, totalReqBytes int64
	prefixStartIdx            int
	slots                     []chunkSlot

	linkMu   sync.RWMutex
	dlURL    string
	dlHdr    map[string][]string
	etagVal  atomic.Value
	authOnce sync.Mutex
	lastAuth time.Time

	dlCtx    context.Context
	dlCancel context.CancelFunc

	schedMu                                 sync.Mutex
	unassignedCount, unfinishedCount        int
	nextH3Idx, nextTCPIdx                   int
	activeTCP, activeH3Cruise               int
	h3AssistOpen                            bool
	specInFlight, specSpent, specHeadCredit int64
	lastWinGrowAt                           time.Time
	tcpWakeCh, h3WakeCh                     chan struct{}

	attMu    sync.Mutex
	attSeq   uint64
	attempts map[uint64]*activeAttempt

	resUsed, peakResBytes, readerIdx, sentBytes, curWindowBytes  atomic.Int64
	writerBackpressured, writerWaitingCur, h3AssistFlag          atomic.Bool
	deliverKiBs, writerBlockedNs, uniqueCommitted                atomic.Int64
	upstreamReadBytes, h3BodyBytes, speculativeBytes, retryBytes atomic.Int64
	discardedDupBytes, peakAheadBytes, windowBlockedCnt          atomic.Int64
	rescuesLaunchedCnt, reusedConnsCnt, totalAttemptsCnt         atomic.Int64
	firstUpBodyNs                                                atomic.Int64

	superWakeCh chan struct{}
	errCh       chan error
}

func buildChunkTasks(start, end, prefixBytes, cruiseBytes int64) ([]chunkTask, int) {
	if cruiseBytes < 1048576 {
		cruiseBytes = 4 * 1048576
	}
	totalLen, tailStartRel := end-start+1, int64(math.MaxInt64)
	if totalLen >= 192*1048576 {
		tailStartRel = totalLen - 64*1048576
	}
	var tasks []chunkTask
	freightStartIdx := -1
	for pos, idx := start, 0; pos <= end; idx++ {
		rel, csz, z := pos-start, cruiseBytes, zoneCruise
		switch {
		case rel < prefixBytes && rel < 512*1024:
			csz, z = 256*1024, zoneHead
		case rel < prefixBytes && rel < 2*1048576:
			csz, z = 512*1024, zoneHead
		case rel < prefixBytes && rel < 8*1048576:
			csz, z = 1048576, zoneRamp
		case rel < prefixBytes:
			csz, z = 2*1048576, zoneRamp
		case rel >= tailStartRel:
			z = zoneTail
		}
		if (z == zoneCruise || z == zoneTail) && freightStartIdx < 0 {
			freightStartIdx = idx
		}
		cend := min(pos+csz-1, end)
		if rel < prefixBytes && pos+csz-start > prefixBytes {
			cend = min(start+prefixBytes-1, end)
		}
		tasks = append(tasks, chunkTask{idx: idx, start: pos, end: cend, relStart: rel, zone: z})
		pos = cend + 1
	}
	if freightStartIdx < 0 {
		freightStartIdx = len(tasks)
	}
	return tasks, freightStartIdx
}

func pushTokens(ch chan struct{}, n int) {
	if ch == nil {
		return
	}
	for range n {
		select {
		case ch <- struct{}{}:
		default:
			return
		}
	}
}

func updateAtomicMax(dst *atomic.Int64, val int64) {
	for {
		if old := dst.Load(); val <= old || dst.CompareAndSwap(old, val) {
			return
		}
	}
}

func (ds *downloadSession) isSlotReady(i int) bool {
	s := &ds.slots[i]
	return s.avail.Load() >= (s.task.end - s.task.start + 1)
}

func (ds *downloadSession) registerSlotCancel(ci int) (context.Context, context.CancelFunc) {
	cctx, cancel := context.WithCancel(ds.dlCtx)
	ds.schedMu.Lock()
	if ds.slots[ci].done {
		ds.schedMu.Unlock()
		cancel()
		return cctx, cancel
	}
	ds.slots[ci].cancels = append(ds.slots[ci].cancels, cancel)
	ds.schedMu.Unlock()
	return cctx, cancel
}

func (ds *downloadSession) ensureSlotChannels(s *chunkSlot) (chan struct{}, chan struct{}) {
	s.commitMu.Lock()
	if s.notify == nil {
		s.notify, s.ready = make(chan struct{}, 1), make(chan struct{})
		if s.readyClosed {
			close(s.ready)
		}
	}
	nCh, rCh := s.notify, s.ready
	s.commitMu.Unlock()
	return nCh, rCh
}

func (ds *downloadSession) acquireSlotSpool(ctx context.Context, i int, att *activeAttempt) (*os.File, func(), bool, error) {
	s := &ds.slots[i]
	chunkLen := s.task.end - s.task.start + 1
	needCredit := (chunkLen + 4095) &^ 4095
	gotQuota := false
	for {
		s.commitMu.Lock()
		if s.writeClosed || s.readerDone || s.committed >= chunkLen {
			done := s.committed >= chunkLen
			s.commitMu.Unlock()
			if gotQuota {
				ds.releaseQuota(needCredit)
			}
			return nil, nil, done, nil
		}
		if s.spool != nil {
			s.writeRefs++
			f := s.spool
			s.commitMu.Unlock()
			if gotQuota {
				ds.releaseQuota(needCredit)
			}
			return f, func() { ds.dropSlotRef(i, false) }, false, nil
		}
		if gotQuota {
			spoolDir := ""
			if ds.b != nil {
				spoolDir = ds.b.cfg.SpoolDir
			}
			f, serr := newChunkSpool(spoolDir)
			if serr != nil {
				s.commitMu.Unlock()
				ds.releaseQuota(needCredit)
				return nil, nil, false, fmt.Errorf("%w: %v", errSpoolIO, serr)
			}
			s.spool, s.creditHeld, s.writeRefs = f, needCredit, 1
			s.firstHeaderNs.CompareAndSwap(0, time.Now().UnixNano())
			if s.notify == nil {
				s.notify, s.ready = make(chan struct{}, 1), make(chan struct{})
			}
			s.commitMu.Unlock()
			return f, func() { ds.dropSlotRef(i, false) }, false, nil
		}
		s.commitMu.Unlock()

		if att != nil {
			att.stage.Store(uint32(stageWaitCredit))
		}
		s.waitingCredit.Add(1)
		err := ds.waitResidentQuota(ctx, i, needCredit)
		s.waitingCredit.Add(-1)
		if err != nil {
			return nil, nil, false, err
		}
		if att != nil {
			att.lastRecvNs.Store(time.Now().UnixNano())
			att.stage.Store(uint32(stageReadBody))
		}
		gotQuota = true
	}
}

func (ds *downloadSession) waitResidentQuota(ctx context.Context, chunkIdx int, bytes int64) error {
	if ds.b == nil || ds.b.resPool == nil {
		updateAtomicMax(&ds.peakResBytes, ds.resUsed.Add(bytes))
		return nil
	}
	rb, perDL := ds.b.resPool, max(int64(24*1048576), ds.b.cfg.ResidentBytes)
	for {
		isHead := chunkIdx <= int(ds.readerIdx.Load())+1
		rb.mu.Lock()
		if isHead || (ds.resUsed.Load()+bytes <= perDL && rb.used+bytes <= rb.cap) {
			rb.used += bytes
			newSess := ds.resUsed.Add(bytes)
			rb.mu.Unlock()
			updateAtomicMax(&ds.peakResBytes, newSess)
			return nil
		}
		wch := rb.wakeCh
		rb.waiters++
		rb.mu.Unlock()
		select {
		case <-wch:
		case <-ctx.Done():
			rb.mu.Lock()
			rb.waiters--
			rb.mu.Unlock()
			return ctx.Err()
		case <-ds.dlCtx.Done():
			rb.mu.Lock()
			rb.waiters--
			rb.mu.Unlock()
			return ds.dlCtx.Err()
		}
		rb.mu.Lock()
		rb.waiters--
		rb.mu.Unlock()
	}
}

func (ds *downloadSession) releaseQuota(bytes int64) {
	if bytes > 0 {
		ds.resUsed.Add(-bytes)
		if ds.b != nil {
			ds.b.resPool.release(bytes)
		}
	}
}

func (ds *downloadSession) dropSlotRef(i int, fromReader bool) {
	s := &ds.slots[i]
	var toClose *os.File
	var credit int64
	s.commitMu.Lock()
	if fromReader {
		s.readerDone, s.writeClosed = true, true
	} else {
		s.writeRefs--
	}
	if s.writeRefs <= 0 && s.readerDone && s.spool != nil {
		toClose, credit = s.spool, s.creditHeld
		s.spool, s.creditHeld = nil, 0
	}
	s.commitMu.Unlock()
	if toClose != nil {
		_ = toClose.Close()
		ds.releaseQuota(credit)
	}
}

func (ds *downloadSession) markReady(i int, chunkLen int64) {
	s := &ds.slots[i]
	s.commitMu.Lock()
	s.writeClosed = true
	s.avail.Store(chunkLen)
	if !s.readyClosed {
		s.readyClosed = true
		if s.ready != nil {
			close(s.ready)
		}
	}
	s.commitMu.Unlock()

	ds.schedMu.Lock()
	var toCancel []context.CancelFunc
	if !s.done {
		s.done = true
		if ds.unfinishedCount > 0 {
			ds.unfinishedCount--
		}
		toCancel, s.cancels = s.cancels, nil
	}
	s.active = 0
	allDone := ds.unfinishedCount <= 0
	ds.schedMu.Unlock()
	for _, fn := range toCancel {
		fn()
	}
	if allDone {
		pushTokens(ds.tcpWakeCh, 64)
		pushTokens(ds.h3WakeCh, 32)
	}
}

func (ds *downloadSession) commitBytes(i int, chunkRelPos int64, data []byte, spoolFile *os.File) (int64, bool, error) {
	s := &ds.slots[i]
	t := s.task
	chunkLen := t.end - t.start + 1
	endPos := min(chunkRelPos+int64(len(data)), chunkLen)
	data = data[:endPos-chunkRelPos]

	if fastAvail := s.avail.Load(); endPos <= fastAvail {
		ds.discardedDupBytes.Add(int64(len(data)))
		return 0, fastAvail >= chunkLen, nil
	}
	s.commitMu.Lock()
	cur := s.committed
	if s.writeClosed || s.readerDone || endPos <= cur {
		done := cur >= chunkLen || s.readerDone
		s.commitMu.Unlock()
		ds.discardedDupBytes.Add(int64(len(data)))
		return 0, done, nil
	}
	if chunkRelPos > cur {
		s.commitMu.Unlock()
		return 0, false, nil
	}
	if spoolFile == nil {
		spoolFile = s.spool
	}
	if spoolFile == nil {
		s.commitMu.Unlock()
		return 0, true, nil
	}
	if skip := cur - chunkRelPos; skip > 0 {
		ds.discardedDupBytes.Add(skip)
		data = data[skip:]
	}
	wn, werr := spoolFile.WriteAt(data, cur)
	if werr != nil || wn != len(data) {
		s.commitMu.Unlock()
		return 0, false, fmt.Errorf("%w: %v", errSpoolIO, werr)
	}
	newCommitted, nowNs := cur+int64(wn), time.Now().UnixNano()
	s.committed = newCommitted
	s.avail.Store(newCommitted)
	s.lastProgressNs.Store(nowNs)
	if s.winStartNs == 0 {
		s.winStartNs, s.winStartBytes = nowNs, cur
	} else if elapsedNs := nowNs - s.winStartNs; elapsedNs >= int64(350*time.Millisecond) {
		s.recentRateBps.Store(((newCommitted - s.winStartBytes) * int64(time.Second)) / elapsedNs)
		s.winStartNs, s.winStartBytes = nowNs, newCommitted
	}
	nCh := s.notify
	s.commitMu.Unlock()

	ds.uniqueCommitted.Add(int64(wn))
	if ds.firstUpBodyNs.Load() == 0 {
		ds.firstUpBodyNs.CompareAndSwap(0, nowNs)
	}
	updateAtomicMax(&ds.peakAheadBytes, (t.relStart+newCommitted)-ds.sentBytes.Load())
	if nCh != nil {
		select {
		case nCh <- struct{}{}:
		default:
		}
	}
	if newCommitted >= chunkLen {
		ds.markReady(i, chunkLen)
	}
	return int64(wn), newCommitted >= chunkLen, nil
}

func (ds *downloadSession) currentLink() (string, map[string][]string) {
	ds.linkMu.RLock()
	defer ds.linkMu.RUnlock()
	return ds.dlURL, ds.dlHdr
}

func (ds *downloadSession) refreshLinkOnce(ctx context.Context) error {
	ds.authOnce.Lock()
	defer ds.authOnce.Unlock()
	if time.Since(ds.lastAuth) < 3*time.Second {
		return nil
	}
	cl, err := ds.b.getLink(ctx, ds.reqPath, true)
	if err != nil {
		return err
	}
	ds.linkMu.Lock()
	ds.dlURL, ds.dlHdr = cl.URL, cl.Header
	ds.linkMu.Unlock()
	ds.lastAuth = time.Now()
	return nil
}

func (ds *downloadSession) maxAllowedWindowBytes() int64 {
	return max(int64(48*1048576), min(ds.b.cfg.WindowBytes, int64(256*1048576)/max(int64(1), ds.b.activeDLs.Load())))
}

func (ds *downloadSession) currentWindowBytes() int64 {
	maxWin, cur := ds.maxAllowedWindowBytes(), ds.curWindowBytes.Load()
	if cur <= 0 || cur > maxWin {
		cur = min(maxWin, 144*1048576)
		ds.curWindowBytes.Store(cur)
	}
	return cur
}

func (ds *downloadSession) registerAttempt(ep *endpoint, wasHalfOpen bool, expected int64, cancel context.CancelFunc) *activeAttempt {
	hdrTO := int64(3200 * time.Millisecond)
	if ep.track == TrackTCPv4 {
		hdrTO = int64(5000 * time.Millisecond)
	}
	nowNs := time.Now().UnixNano()
	att := &activeAttempt{ep: ep, wasHalfOp: wasHalfOpen, hdrTimeout: hdrTO, expected: expected, startNs: nowNs, cancel: cancel}
	att.lastRecvNs.Store(nowNs)
	ds.attMu.Lock()
	ds.attSeq++
	att.id = ds.attSeq
	if ds.attempts == nil {
		ds.attempts = make(map[uint64]*activeAttempt)
	}
	ds.attempts[att.id] = att
	ds.attMu.Unlock()
	return att
}

func (ds *downloadSession) checkAttempts(nowNs int64) {
	var toKill []*activeAttempt
	ds.attMu.Lock()
	for _, a := range ds.attempts {
		switch attemptStage(a.stage.Load()) {
		case stageDialHeader:
			if nowNs-a.startNs >= a.hdrTimeout {
				a.timedOut.Store(true)
				toKill = append(toKill, a)
			}
		case stageReadBody:
			stallLim := int64(1800 * time.Millisecond)
			if a.expected <= 1048576 {
				stallLim = int64(1200 * time.Millisecond)
			}
			if nowNs-a.lastRecvNs.Load() >= stallLim {
				a.timedOut.Store(true)
				toKill = append(toKill, a)
				continue
			}
			curB := a.gotBytes.Load()
			delta := curB - a.prevBytes
			a.prevBytes = curB
			if a.expected >= 2*1048576 && delta < 40*1024 {
				if a.slowTicks++; a.slowTicks >= 16 {
					a.timedOut.Store(true)
					toKill = append(toKill, a)
				}
			} else {
				a.slowTicks = 0
			}
		}
	}
	ds.attMu.Unlock()
	for _, a := range toKill {
		a.cancel()
	}
}

// fetchRangeOnce streams [reqStart..reqEnd] into chunk ci using a per-chunk private memfd and 64 KiB non-HoL write batching.
func (ds *downloadSession) fetchRangeOnce(
	ctx context.Context, track TrackKind, ci int, reqStart, reqEnd int64,
	excludeIP string, sprint, isSpeculative, isRetry bool,
) (string, int64, error) {
	ep, relEp, wasHalfOpen := ds.b.pickAcquireOnTrack(track, excludeIP, sprint)
	if ep == nil {
		return "", 0, fmt.Errorf("no direct endpoints configured")
	}
	defer relEp()

	if !isSpeculative {
		ds.schedMu.Lock()
		ds.slots[ci].primaryIP, ds.slots[ci].primaryTr, ds.slots[ci].dispatchedAt = ep.ip, ep.track, time.Now()
		ds.schedMu.Unlock()
	}

	ds.totalAttemptsCnt.Add(1)
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()

	expected := reqEnd - reqStart + 1
	att := ds.registerAttempt(ep, wasHalfOpen, expected, cancel)
	defer func() {
		att.stage.Store(uint32(stageDone))
		ds.attMu.Lock()
		delete(ds.attempts, att.id)
		ds.attMu.Unlock()
	}()

	var reused atomic.Bool
	dlURL, dlHdr := ds.currentLink()
	trace := &httptrace.ClientTrace{GotConn: func(info httptrace.GotConnInfo) {
		if info.Reused {
			reused.Store(true)
		}
	}}
	req, err := http.NewRequestWithContext(httptrace.WithClientTrace(cctx, trace), "GET", dlURL, nil)
	if err != nil {
		return ep.ip, 0, err
	}
	for k, vs := range dlHdr {
		for _, v := range vs {
			req.Header.Add(k, v)
		}
	}
	req.Header.Set("Range", fmt.Sprintf("bytes=%d-%d", reqStart, reqEnd))
	req.Header.Set("User-Agent", "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 Chrome/131.0.0.0")

	t0 := time.Now()
	resp, err := ep.pickRT().RoundTrip(req)
	if err != nil {
		if att.timedOut.Load() || ctx.Err() == nil {
			ep.recordTransportFailure(wasHalfOpen)
			ds.b.tracks[ep.track].refreshHealthyCount()
		}
		return ep.ip, 0, fmt.Errorf("%s/%s dial/hdr: %w", ep.track, ep.ip, err)
	}
	defer resp.Body.Close()

	if reused.Load() {
		ds.reusedConnsCnt.Add(1)
	}
	att.lastRecvNs.Store(time.Now().UnixNano())
	att.stage.Store(uint32(stageReadBody))

	if verr := validateUpstreamRange(resp, reqStart, reqEnd, ds.meta.Size, &ds.etagVal); verr != nil {
		return ep.ip, 0, verr
	}
	if ds.isSlotReady(ci) {
		return ep.ip, 0, context.Canceled
	}

	spoolF, relSpool, alreadyDone, lerr := ds.acquireSlotSpool(cctx, ci, att)
	if lerr != nil {
		return ep.ip, 0, lerr
	}
	if alreadyDone || spoolF == nil {
		return ep.ip, 0, context.Canceled
	}
	defer relSpool()

	ttfb := time.Since(t0)
	ct := ds.slots[ci].task
	tmp := ds.b.ioBufPool.Get().([]byte)
	defer ds.b.ioBufPool.Put(tmp)

	var got, pendRelStart int64
	pendLen := 0
	flushPend := func() (bool, error) {
		if pendLen == 0 {
			return false, nil
		}
		_, done, cerr := ds.commitBytes(ci, pendRelStart, tmp[:pendLen], spoolF)
		pendLen = 0
		return done, cerr
	}
	finishOK := func() (string, int64, error) {
		ep.recordBusinessSuccess(expected, ttfb, time.Since(t0), reused.Load())
		if wasHalfOpen {
			ds.b.tracks[ep.track].refreshHealthyCount()
		}
		return ep.ip, got, nil
	}

	for got < expected {
		remRoom := min(int64(len(tmp)-pendLen), expected-got)
		n, rerr := resp.Body.Read(tmp[pendLen : pendLen+int(remRoom)])
		if n > 0 {
			nb := int64(n)
			ds.upstreamReadBytes.Add(nb)
			if ep.track != TrackTCPv4 {
				ds.h3BodyBytes.Add(nb)
			}
			att.gotBytes.Add(nb)
			if isSpeculative {
				ds.speculativeBytes.Add(nb)
			} else if isRetry {
				ds.retryBytes.Add(nb)
			}
			rNow := time.Now().UnixNano()
			att.lastRecvNs.Store(rNow)
			ds.slots[ci].firstHeaderNs.CompareAndSwap(0, rNow)

			if pendLen == 0 {
				pendRelStart = (reqStart + got) - ct.start
			}
			pendLen += n
			got += nb
			if ci <= int(ds.readerIdx.Load())+2 || got >= expected || pendLen >= len(tmp) || rerr != nil {
				chunkDone, cerr := flushPend()
				if cerr != nil {
					return ep.ip, got, cerr
				}
				if chunkDone {
					if got == expected {
						return finishOK()
					}
					return ep.ip, got, context.Canceled
				}
			}
		}
		if rerr != nil {
			if _, cerr := flushPend(); cerr != nil {
				return ep.ip, got, cerr
			}
			if rerr == io.EOF && got == expected {
				return finishOK()
			}
			if att.timedOut.Load() || ctx.Err() == nil {
				ep.recordTransportFailure(wasHalfOpen)
				ds.b.tracks[ep.track].refreshHealthyCount()
			}
			return ep.ip, got, fmt.Errorf("%s/%s read %d/%d: %w", ep.track, ep.ip, got, expected, rerr)
		}
	}
	if _, cerr := flushPend(); cerr != nil {
		return ep.ip, got, cerr
	}
	return finishOK()
}

func (ds *downloadSession) fetchPrimary(primaryTrack TrackKind, ci int, sprint bool) error {
	var lastErr error
	var lastIP string
	for round := range 6 {
		if ds.dlCtx.Err() != nil {
			return ds.dlCtx.Err()
		}
		if ds.isSlotReady(ci) {
			return nil
		}
		remStart := ds.slots[ci].task.start + ds.slots[ci].avail.Load()
		remEnd := ds.slots[ci].task.end
		if remStart > remEnd {
			return nil
		}
		useCtx, cancel := ds.registerSlotCancel(ci)
		tr := primaryTrack
		if round >= 1 {
			order := []TrackKind{TrackH3v6, TrackH3v4, TrackTCPv4}
			for kIdx, k := range order {
				if k == primaryTrack {
					tr = order[(kIdx+round)%len(order)]
					break
				}
			}
		}
		usedIP, _, err := ds.fetchRangeOnce(useCtx, tr, ci, remStart, remEnd, lastIP, sprint || round >= 1, false, round >= 1)
		cancel()
		if err == nil || ds.isSlotReady(ci) {
			return nil
		}
		lastIP, lastErr = usedIP, err
		if errors.Is(err, errIntegrityMismatch) || errors.Is(err, errSpoolIO) {
			return err
		}
		var apiErr *upstreamAPIError
		if errors.As(err, &apiErr) {
			if apiErr.Status == http.StatusUnauthorized {
				if rerr := ds.refreshLinkOnce(ds.dlCtx); rerr != nil {
					return fmt.Errorf("401 refresh failed: %w", rerr)
				}
				continue
			}
			if apiErr.Retryable {
				wait := apiErr.RetryAfter
				if wait == 0 {
					wait = time.Duration(350*(round+1)+rand.Intn(300)) * time.Millisecond
				}
				select {
				case <-time.After(wait):
				case <-ds.dlCtx.Done():
					return ds.dlCtx.Err()
				}
				continue
			}
			return apiErr
		}
		if ds.dlCtx.Err() == nil && round >= 1 {
			log.Printf("[retry] chunk %d range %d-%d round %d (%s): %v", ci, remStart, remEnd, round, tr, err)
		}
	}
	return fmt.Errorf("chunk %d failed after retries: %w", ci, lastErr)
}

func (ds *downloadSession) contiguousReadyBytesLocked(cur int, sent int64) int64 {
	if cur >= len(ds.slots) {
		return 0
	}
	readyEndRel := ds.slots[cur].task.relStart
	for i := cur; i < len(ds.slots); i++ {
		av := ds.slots[i].avail.Load()
		readyEndRel = ds.slots[i].task.relStart + av
		if av < ds.slots[i].task.end-ds.slots[i].task.start+1 {
			break
		}
	}
	return max(int64(0), readyEndRel-sent)
}

func (ds *downloadSession) liveH3RescueStats() (ttfbSec, bodyBps float64) {
	now := time.Now()
	var tSum, bSum float64
	n := 0
	for _, k := range []TrackKind{TrackH3v6, TrackH3v4} {
		for _, ep := range ds.b.tracks[k].allEndpoints() {
			if s := ep.snapshot(now); s.state == StateHealthy && s.okCnt > 0 {
				tSum += s.ttfbMs / 1000.0
				bSum += s.bodyMBps
				n++
			}
		}
	}
	if n == 0 {
		return 0.45, 3.0 * 1048576
	}
	return min(0.85, max(0.35, tSum/float64(n))), min(12.0, max(1.2, bSum/float64(n))) * 1048576
}

func (ds *downloadSession) tryAcquireSpecSlot() bool {
	select {
	case ds.b.specSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

func pickDur(cond bool, a, b time.Duration) time.Duration {
	if cond {
		return a
	}
	return b
}

func (ds *downloadSession) pickRescueOnly(preferredTrack TrackKind) (dispatchPlan, bool) {
	ds.schedMu.Lock()
	defer ds.schedMu.Unlock()
	cur := int(ds.readerIdx.Load())
	if cur >= len(ds.slots) {
		return dispatchPlan{}, false
	}
	h6OK := ds.b.tracks[TrackH3v6].healthyCountFast() > 0
	h4OK := ds.b.tracks[TrackH3v4].healthyCountFast() > 0
	h3Healthy := h6OK || h4OK

	// 1. Cross-track head micro-race on initial 256 KiB chunks
	if preferredTrack != TrackTCPv4 && ds.totalReqBytes >= 16*1048576 && ds.b.cfg.RaceHead > 0 {
		for i := cur; i < min(ds.b.cfg.RaceHead, len(ds.slots)); i++ {
			s := &ds.slots[i]
			if s.done || s.active == 0 || s.rescues > 0 || s.primaryTr == preferredTrack {
				continue
			}
			cLen := s.task.end - s.task.start + 1
			if ds.tryAcquireSpecSlot() {
				s.active++
				s.rescues++
				ds.specInFlight += cLen
				ds.rescuesLaunchedCnt.Add(1)
				return dispatchPlan{
					ci: i, track: preferredTrack, sprint: true, isSpec: true,
					excludeIP: s.primaryIP, specStart: s.task.start, specEnd: s.task.end, specReserved: cLen,
				}, true
			}
		}
	}

	if ds.writerBackpressured.Load() {
		return dispatchPlan{}, false
	}
	if bns := ds.writerBlockedNs.Load(); bns > 0 && time.Since(time.Unix(0, bns)) > 250*time.Millisecond {
		return dispatchPlan{}, false
	}

	now := time.Now()
	maxSpecBytes := ds.specHeadCredit + (ds.uniqueCommitted.Load()*30)/1000
	tailEndgame := ds.unassignedCount == 0 && ds.unfinishedCount > 0 && ds.unfinishedCount <= 6
	scanEnd := min(len(ds.slots), cur+4)
	if cur < ds.prefixStartIdx {
		scanEnd = min(len(ds.slots), max(scanEnd, ds.prefixStartIdx))
	}
	if tailEndgame {
		scanEnd = len(ds.slots)
	}
	writerWaiting := ds.writerWaitingCur.Load()
	h3TTFB, h3Bps := ds.liveH3RescueStats()

	for i := cur; i < scanEnd; i++ {
		s := &ds.slots[i]
		if s.done || s.active == 0 || s.rescues >= 2 {
			continue
		}
		avail := s.avail.Load()
		rem := (s.task.end - s.task.start + 1) - avail
		if rem <= 128*1024 {
			continue
		}
		refTime := s.dispatchedAt
		if refTime.IsZero() {
			refTime = s.startedAt
		}
		elapsed, hdrNs := now.Sub(refTime), s.firstHeaderNs.Load()
		rescueETA, need, zombie := h3TTFB+float64(rem)/h3Bps, false, false

		if hdrNs == 0 {
			if s.waitingCredit.Load() > 0 {
				continue
			}
			isTCP := s.primaryTr == TrackTCPv4
			thresh := pickDur(isTCP, 1650*time.Millisecond, 720*time.Millisecond)
			if i == cur {
				thresh = pickDur(isTCP, 1250*time.Millisecond, 500*time.Millisecond)
				if writerWaiting && s.rescues == 0 && rem > 256*1024 {
					thresh = pickDur(isTCP, 1100*time.Millisecond, 450*time.Millisecond)
				}
			} else if tailEndgame && s.rescues == 0 && rem > 256*1024 {
				thresh = 750 * time.Millisecond
			}
			if elapsed >= thresh && (s.rescues == 0 || elapsed >= thresh+time.Duration(s.rescues)*800*time.Millisecond) {
				need, zombie = true, (i <= cur+1 || tailEndgame) && elapsed >= thresh+350*time.Millisecond
			}
		} else {
			lastProg := max(hdrNs, s.lastProgressNs.Load())
			stallDur, stallThresh := time.Since(time.Unix(0, lastProg)), 500*time.Millisecond
			if i == cur {
				stallThresh = 280 * time.Millisecond
			}
			if stallDur >= stallThresh && (s.rescues == 0 || stallDur >= stallThresh+time.Duration(s.rescues)*700*time.Millisecond) {
				need, zombie = true, i <= cur+1 && stallDur >= 650*time.Millisecond
			} else if bodyDur := time.Since(time.Unix(0, hdrNs)); bodyDur >= 450*time.Millisecond || (i == cur && writerWaiting && bodyDur >= 220*time.Millisecond) {
				effBps := float64(avail) / bodyDur.Seconds()
				if rec := s.recentRateBps.Load(); rec >= 0 && float64(rec) < effBps {
					effBps = float64(rec)
				}
				eta, margin := float64(rem)/max(64*1024.0, effBps), 0.65
				if i == cur {
					margin = 0.25
				}
				if eta > rescueETA+margin && (s.rescues == 0 || bodyDur >= time.Duration(1100+s.rescues*900)*time.Millisecond) {
					need, zombie = true, eta >= 2.2
				}
			}
		}
		if !need || (!zombie && ds.specSpent+ds.specInFlight+rem > maxSpecBytes) {
			continue
		}
		if !ds.tryAcquireSpecSlot() {
			break
		}
		rTrack := preferredTrack
		if h3Healthy && (rTrack == TrackTCPv4 || s.primaryTr == rTrack) {
			if rTrack == TrackH3v6 && h4OK {
				rTrack = TrackH3v4
			} else if h6OK {
				rTrack = TrackH3v6
			} else {
				rTrack = TrackH3v4
			}
		}
		s.active++
		s.rescues++
		ds.specInFlight += rem
		ds.rescuesLaunchedCnt.Add(1)
		return dispatchPlan{
			ci: i, track: rTrack, sprint: true, isSpec: true, excludeIP: s.primaryIP,
			specStart: s.task.start + avail, specEnd: s.task.end, specReserved: rem,
		}, true
	}
	return dispatchPlan{}, false
}

// shouldAllowH3CruiseLocked enables bounded H3 cruise assistance (<=8 concurrent chunks strictly at >= cur+12)
// ONLY when TCPv4 is degraded or throttled below gigabit, keeping nighttime gigabit runs 100% low-CPU TCPv4.
func (ds *downloadSession) shouldAllowH3CruiseLocked(cur int, sent int64) bool {
	tcpHealthy := ds.b.tracks[TrackTCPv4].healthyCountFast()
	if tcpHealthy < 6 {
		ds.h3AssistOpen = true
		ds.h3AssistFlag.Store(true)
		return true
	}
	if cur < ds.prefixStartIdx || ds.writerBackpressured.Load() {
		ds.h3AssistOpen = false
		ds.h3AssistFlag.Store(false)
		return false
	}
	contigBytes := ds.contiguousReadyBytesLocked(cur, sent)
	rateMiBs := ds.deliverKiBs.Load() / 1024
	if ds.h3AssistOpen {
		if (rateMiBs >= 92 || contigBytes >= 72*1048576) && tcpHealthy >= 6 {
			ds.h3AssistOpen = false
			ds.h3AssistFlag.Store(false)
			return false
		}
		return ds.activeH3Cruise < 8 && ds.activeTCP >= 20
	}
	if rateMiBs > 0 && rateMiBs < 80 && contigBytes < 40*1048576 && ds.activeTCP >= 20 {
		ds.h3AssistOpen = true
		ds.h3AssistFlag.Store(true)
		return ds.activeH3Cruise < 8
	}
	return false
}

func (ds *downloadSession) pickTask(workerTrack TrackKind) (dispatchPlan, bool) {
	ds.schedMu.Lock()
	defer ds.schedMu.Unlock()
	cur := int(ds.readerIdx.Load())
	if cur >= len(ds.slots) || ds.unfinishedCount <= 0 {
		return dispatchPlan{}, false
	}
	now, sent := time.Now(), ds.sentBytes.Load()
	maxEndOff := max(ds.start, ds.start+sent+ds.currentWindowBytes()-1)
	h3Healthy := ds.b.tracks[TrackH3v6].healthyCountFast()+ds.b.tracks[TrackH3v4].healthyCountFast() > 0

	hitWindow := false
	if workerTrack != TrackTCPv4 || !h3Healthy {
		ds.nextH3Idx = max(ds.nextH3Idx, cur)
		h3Start, h3Limit, isCruiseAssist := ds.nextH3Idx, min(len(ds.slots), ds.prefixStartIdx), false
		if workerTrack != TrackTCPv4 && h3Healthy && h3Start >= ds.prefixStartIdx && ds.shouldAllowH3CruiseLocked(cur, sent) {
			// Pick behind TCP's frontier (>= cur+12) so slow H3 never stalls the reader or steals front slots!
			h3Start = max(ds.nextTCPIdx, cur+12)
			h3Limit = len(ds.slots)
			isCruiseAssist = true
		} else if !h3Healthy {
			h3Limit = len(ds.slots)
		}
		for i := h3Start; i < h3Limit; i++ {
			s := &ds.slots[i]
			if i > cur && s.task.end > maxEndOff {
				hitWindow = true
				break
			}
			if !s.done && s.active == 0 {
				s.active, s.startedAt, s.primaryTr = 1, now, workerTrack
				if isCruiseAssist {
					ds.activeH3Cruise++
					ds.nextTCPIdx = max(ds.nextTCPIdx, i+1)
				} else {
					ds.nextH3Idx = i + 1
				}
				if ds.unassignedCount > 0 {
					ds.unassignedCount--
				}
				return dispatchPlan{ci: i, track: workerTrack, sprint: s.task.zone != zoneCruise || i < cur+4, isH3Cruise: isCruiseAssist}, true
			}
		}
	} else {
		for i := max(cur, max(ds.prefixStartIdx, ds.nextTCPIdx)); i < len(ds.slots); i++ {
			s := &ds.slots[i]
			if i > cur && s.task.end > maxEndOff {
				hitWindow = true
				break
			}
			if !s.done && s.active == 0 {
				s.active, s.startedAt, s.primaryTr, ds.nextTCPIdx = 1, now, TrackTCPv4, i+1
				ds.activeTCP++
				if ds.unassignedCount > 0 {
					ds.unassignedCount--
				}
				return dispatchPlan{ci: i, track: TrackTCPv4}, true
			}
		}
	}

	if hitWindow {
		ds.windowBlockedCnt.Add(1)
		if !ds.writerBackpressured.Load() && now.Sub(ds.lastWinGrowAt) >= 250*time.Millisecond {
			if maxWin, curWin := ds.maxAllowedWindowBytes(), ds.curWindowBytes.Load(); curWin < maxWin {
				ds.curWindowBytes.Store(min(maxWin, curWin+32*1048576))
				ds.lastWinGrowAt = now
				pushTokens(ds.tcpWakeCh, 8)
			}
		}
	}
	if workerTrack == TrackTCPv4 {
		return dispatchPlan{waitCh: ds.tcpWakeCh}, true
	}
	return dispatchPlan{waitCh: ds.h3WakeCh}, true
}

func (ds *downloadSession) releaseActive(ci int, track TrackKind, isH3Cruise bool) {
	ds.schedMu.Lock()
	s := &ds.slots[ci]
	if s.active > 0 {
		s.active--
	}
	if track == TrackTCPv4 && ds.activeTCP > 0 {
		ds.activeTCP--
	} else if isH3Cruise && ds.activeH3Cruise > 0 {
		ds.activeH3Cruise--
	}
	requeueTCP, requeueH3 := false, false
	if !s.done && s.active == 0 {
		if ci < ds.prefixStartIdx {
			ds.nextH3Idx = min(ds.nextH3Idx, ci)
			requeueH3 = true
		} else {
			ds.nextTCPIdx = min(ds.nextTCPIdx, ci)
			requeueTCP = true
		}
	}
	ds.schedMu.Unlock()
	if requeueTCP {
		pushTokens(ds.tcpWakeCh, 1)
	}
	if requeueH3 {
		pushTokens(ds.h3WakeCh, 1)
	}
}

func (ds *downloadSession) startWorkers(workerTracks []TrackKind) *sync.WaitGroup {
	var wg sync.WaitGroup
	b := ds.b
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk := time.NewTicker(100 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-ds.dlCtx.Done():
				return
			case <-ds.superWakeCh:
			case now := <-tk.C:
				ds.checkAttempts(now.UnixNano())
			}
			for len(ds.superWakeCh) > 0 {
				select {
				case <-ds.superWakeCh:
				default:
				}
			}
			pref := TrackH3v6
			if b.tracks[TrackH3v6].healthyCountFast() == 0 {
				pref = TrackH3v4
			}
			for {
				plan, ok := ds.pickRescueOnly(pref)
				if !ok {
					break
				}
				wg.Add(1)
				go func(p dispatchPlan) {
					defer wg.Done()
					defer func() { <-b.specSlots }()
					specCtx, specCancel := ds.registerSlotCancel(p.ci)
					_, actualRead, rerr := ds.fetchRangeOnce(specCtx, p.track, p.ci, p.specStart, p.specEnd, p.excludeIP, true, true, false)
					specCancel()
					ds.schedMu.Lock()
					ds.specInFlight = max(int64(0), ds.specInFlight-p.specReserved)
					if actualRead > 0 {
						ds.specSpent += actualRead
					}
					ds.schedMu.Unlock()
					ds.releaseActive(p.ci, "", false)
					if errors.Is(rerr, errIntegrityMismatch) || errors.Is(rerr, errSpoolIO) {
						select {
						case ds.errCh <- rerr:
						default:
						}
						ds.dlCancel()
					}
				}(plan)
			}
		}
	}()

	for _, tr := range workerTracks {
		wg.Add(1)
		go func(track TrackKind) {
			defer wg.Done()
			for ds.dlCtx.Err() == nil {
				plan, ok := ds.pickTask(track)
				if !ok {
					return
				}
				if plan.waitCh != nil {
					select {
					case <-plan.waitCh:
						continue
					case <-ds.dlCtx.Done():
						return
					}
				}
				select {
				case b.globalSlots <- struct{}{}:
				case <-ds.dlCtx.Done():
					ds.releaseActive(plan.ci, plan.track, plan.isH3Cruise)
					return
				}
				err := ds.fetchPrimary(plan.track, plan.ci, plan.sprint)
				<-b.globalSlots
				ds.releaseActive(plan.ci, plan.track, plan.isH3Cruise)
				if err != nil && !ds.isSlotReady(plan.ci) {
					select {
					case ds.errCh <- err:
					default:
					}
					ds.dlCancel()
					return
				}
			}
		}(tr)
	}
	return &wg
}

func (ds *downloadSession) streamDownstream(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, fileName string) (int64, int64, float64, float64, bool) {
	var written, lastWinWakeSent, firstDownNs, rateWinBytes int64
	var handoffGapMs, maxGapMs float64
	var lastWriteAt time.Time
	bpWinStart, rateWinStart, bpConsecTicks := time.Now(), time.Now(), 0
	var bpWriteDur time.Duration
	_, canSendFile := w.(io.ReaderFrom)
	var fallbackBuf []byte
	if !canSendFile {
		fallbackBuf = make([]byte, 128*1024)
	}

	for i := range ds.slots {
		ds.readerIdx.Store(int64(i))
		ds.b.resPool.wake()
		s := &ds.slots[i]
		chunkLen := s.task.end - s.task.start + 1
		nCh, rCh := ds.ensureSlotChannels(s)
		var sent int64
		var handoffWaitStart time.Time
		if i == ds.prefixStartIdx && s.avail.Load() == 0 {
			handoffWaitStart = time.Now()
		}

		for sent < chunkLen {
			if avail := s.avail.Load(); avail > sent {
				ds.writerWaitingCur.Store(false)
				if !handoffWaitStart.IsZero() {
					handoffGapMs = float64(time.Since(handoffWaitStart).Microseconds()) / 1000.0
					handoffWaitStart = time.Time{}
				}
				toSend := min(avail-sent, int64(1048576))
				s.commitMu.Lock()
				spoolF := s.spool
				s.commitMu.Unlock()
				if spoolF == nil {
					return written, firstDownNs, handoffGapMs, maxGapMs, false
				}
				nowW := time.Now()
				if !lastWriteAt.IsZero() {
					maxGapMs = max(maxGapMs, float64(nowW.Sub(lastWriteAt).Microseconds())/1000.0)
				}
				ds.writerBlockedNs.Store(nowW.UnixNano())
				_ = rc.SetWriteDeadline(nowW.Add(30 * time.Second))

				var wn int64
				var werr error
				if canSendFile {
					wn, werr = io.CopyN(w, spoolF, toSend)
					if written == 0 && wn > 0 && wn < 512 {
						_ = rc.Flush()
					}
				} else {
					nRead, rerr := spoolF.ReadAt(fallbackBuf[:min(toSend, int64(len(fallbackBuf)))], sent)
					if nRead > 0 {
						var nW int
						nW, werr = w.Write(fallbackBuf[:nRead])
						wn = int64(nW)
						_ = rc.Flush()
					} else if rerr != nil && rerr != io.EOF {
						werr = rerr
					}
				}
				ds.writerBlockedNs.Store(0)

				if wn > 0 {
					if firstDownNs == 0 {
						firstDownNs = time.Now().UnixNano()
					}
					written += wn
					sent += wn
					ds.sentBytes.Store(written)
					lastWriteAt = time.Now()
					bpWriteDur += lastWriteAt.Sub(nowW)
					if span := lastWriteAt.Sub(bpWinStart); span >= 250*time.Millisecond {
						if bpWriteDur > (span*6)/10 {
							if bpConsecTicks++; bpConsecTicks >= 2 {
								ds.writerBackpressured.Store(true)
								if curWin := ds.curWindowBytes.Load(); curWin > 64*1048576 {
									ds.curWindowBytes.Store(max(int64(64*1048576), (curWin*3)/4))
								}
							}
						} else {
							bpConsecTicks = 0
							ds.writerBackpressured.Store(false)
						}
						bpWinStart, bpWriteDur = lastWriteAt, 0
					}
					if rSpan := lastWriteAt.Sub(rateWinStart); rSpan >= 500*time.Millisecond {
						kibs := ((written - rateWinBytes) * int64(time.Second)) / (1024 * int64(rSpan))
						ds.deliverKiBs.Store(kibs)
						rateWinStart, rateWinBytes = lastWriteAt, written
						if kibs < 80*1024 && !ds.writerBackpressured.Load() {
							pushTokens(ds.h3WakeCh, 2)
						}
					}
					step := max(int64(1048576), ds.b.cfg.CruiseBytes)
					if written-lastWinWakeSent >= step {
						nNew := int((written - lastWinWakeSent) / step)
						lastWinWakeSent += int64(nNew) * step
						pushTokens(ds.tcpWakeCh, nNew)
						if ds.h3AssistFlag.Load() {
							pushTokens(ds.h3WakeCh, 1)
						}
					}
				}
				if werr != nil {
					log.Printf("[abort %s] client closed %s after %.1f MiB: %v", appVersion, fileName, float64(written)/1048576.0, werr)
					return written, firstDownNs, handoffGapMs, maxGapMs, false
				}
				continue
			}

			if !canSendFile {
				_ = rc.Flush()
			}
			ds.writerWaitingCur.Store(true)
			select {
			case ds.superWakeCh <- struct{}{}:
			default:
			}
			select {
			case <-nCh:
			case <-rCh:
			case derr := <-ds.errCh:
				log.Printf("[error %s] %s failed after %.1f MiB: %v", appVersion, fileName, float64(written)/1048576.0, derr)
				return written, firstDownNs, handoffGapMs, maxGapMs, false
			case <-ctx.Done():
				return written, firstDownNs, handoffGapMs, maxGapMs, false
			}
		}
		ds.dropSlotRef(i, true)
	}
	ds.writerWaitingCur.Store(false)
	_ = rc.SetWriteDeadline(time.Time{})
	_ = rc.Flush()
	return written, firstDownNs, handoffGapMs, maxGapMs, true
}

func (b *Booster) serveDownload(
	ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, remoteAddr, reqPath, dlID, fileName string,
	meta cachedMeta, link cachedLink, start, end int64, tReq time.Time, metaLinkMs float64,
) {
	tasks, prefixStartIdx := buildChunkTasks(start, end, b.cfg.PrefixBytes, b.cfg.CruiseBytes)
	dlCtx, dlCancel := context.WithCancel(ctx)
	ds := &downloadSession{
		dlID: dlID, b: b, reqPath: reqPath, meta: meta, start: start, end: end,
		totalReqBytes: end - start + 1, prefixStartIdx: prefixStartIdx,
		slots: make([]chunkSlot, len(tasks)), dlURL: link.URL, dlHdr: link.Header,
		dlCtx: dlCtx, dlCancel: dlCancel, unassignedCount: len(tasks), unfinishedCount: len(tasks),
		nextTCPIdx: prefixStartIdx, specHeadCredit: 2 * 1048576,
		tcpWakeCh: make(chan struct{}, 64), h3WakeCh: make(chan struct{}, 32),
		superWakeCh: make(chan struct{}, 1), errCh: make(chan error, 1),
	}
	ds.curWindowBytes.Store(min(ds.maxAllowedWindowBytes(), 144*1048576))
	for i, t := range tasks {
		ds.slots[i].task = t
		ds.slots[i].recentRateBps.Store(-1)
	}

	roster := make([]TrackKind, 0, b.cfg.H3v6Workers+b.cfg.H3v4Workers+b.cfg.TCPWorkers)
	for i := range max(b.cfg.H3v6Workers, b.cfg.H3v4Workers) {
		if i < b.cfg.H3v6Workers {
			roster = append(roster, TrackH3v6)
		}
		if i < b.cfg.H3v4Workers {
			roster = append(roster, TrackH3v4)
		}
	}
	for range b.cfg.TCPWorkers {
		roster = append(roster, TrackTCPv4)
	}
	roster = roster[:min(len(roster), len(tasks))]

	log.Printf("[start %s] %s (%.1f MiB, %d chunks [tcpStart=%dM:%d], %d workers, win=%dM, resCap=%dM) -> %s",
		appVersion, fileName, float64(ds.totalReqBytes)/1048576.0, len(tasks),
		b.cfg.PrefixBytes/1048576, prefixStartIdx, len(roster),
		ds.currentWindowBytes()/1048576, b.cfg.ResidentBytes/1048576, remoteAddr)

	wg := ds.startWorkers(roster)
	select {
	case ds.superWakeCh <- struct{}{}:
	default:
	}
	written, firstDownNs, handoffGapMs, maxGapMs, completed := ds.streamDownstream(ctx, w, rc, fileName)
	dlCancel()
	b.resPool.wake()
	wg.Wait()
	for i := range ds.slots {
		ds.dropSlotRef(i, true)
	}

	toMiB := func(n int64) float64 { return round2(float64(n) / 1048576.0) }
	dur := max(0.001, time.Since(tReq).Seconds())
	uniq, upRead, totAtt := ds.uniqueCommitted.Load(), ds.upstreamReadBytes.Load(), ds.totalAttemptsCnt.Load()
	aBody, reusedPct, h3Share, firstUpMs, firstDownMs := 1.0, 0.0, 0.0, 0.0, 0.0
	if uniq > 0 {
		aBody = float64(upRead) / float64(uniq)
	}
	if totAtt > 0 {
		reusedPct = float64(ds.reusedConnsCnt.Load()) * 100.0 / float64(totAtt)
	}
	if upRead > 0 {
		h3Share = float64(ds.h3BodyBytes.Load()) * 100.0 / float64(upRead)
	}
	if ns := ds.firstUpBodyNs.Load(); ns > 0 {
		firstUpMs = float64(time.Unix(0, ns).Sub(tReq).Microseconds()) / 1000.0
	}
	if firstDownNs > 0 {
		firstDownMs = float64(time.Unix(0, firstDownNs).Sub(tReq).Microseconds()) / 1000.0
	}
	m := DownloadMetrics{
		DownloadID: dlID, Timestamp: time.Now().Format(time.RFC3339), FileName: fileName, RemoteAddr: remoteAddr,
		RequestedMiB: toMiB(ds.totalReqBytes), DeliveredMiB: toMiB(written), Completed: completed,
		DurationS: round3(dur), AvgMiBs: round2(float64(written) / 1048576.0 / dur),
		AvgMbps: round1(float64(written) * 8 / 1e6 / dur), MetaLinkMs: round1(metaLinkMs),
		FirstUpstreamBodyMs: round1(firstUpMs), FirstDownstreamBodyMs: round1(firstDownMs),
		HandoffGapMs: round1(handoffGapMs), MaxWriterGapMs: round1(maxGapMs),
		UniqueMiB: toMiB(uniq), UpstreamReadMiB: toMiB(upRead), BodyAmplification: round3(aBody),
		SpeculativeMiB: toMiB(ds.speculativeBytes.Load()), RetryMiB: toMiB(ds.retryBytes.Load()),
		DiscardedDupMiB: toMiB(ds.discardedDupBytes.Load()), PeakAheadMiB: toMiB(ds.peakAheadBytes.Load()),
		PeakResidentMiB: toMiB(ds.peakResBytes.Load()), H3BodySharePct: round1(h3Share),
		WindowBlockedCount: ds.windowBlockedCnt.Load(), RescuesLaunched: ds.rescuesLaunchedCnt.Load(),
		ReusedConnPct: round1(reusedPct), TotalAttempts: totAtt,
	}
	b.recordMetrics(m)
	if completed {
		log.Printf("[done %s] %s %.1f MiB in %.2fs => %.2f MiB/s (%.1f Mbps) | A_body=%.3fx h3=%.1f%% resPeak=%.1fM ahead=%.1fM | 1stByte=%.0fms maxGap=%.0fms reused=%.0f%%",
			appVersion, fileName, m.DeliveredMiB, m.DurationS, m.AvgMiBs, m.AvgMbps,
			m.BodyAmplification, m.H3BodySharePct, m.PeakResidentMiB, m.PeakAheadMiB,
			m.FirstDownstreamBodyMs, m.MaxWriterGapMs, m.ReusedConnPct)
	}
}
