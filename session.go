package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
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
	tailStart, tailCommitted             int64
	winStartNs, winStartBytes            int64
	writeRefs                            int32
	writeClosed, readerDone, readyClosed bool
	isDirect                             bool
	notify, ready                        chan struct{}

	avail, recentRateBps, firstHeaderNs, lastProgressNs atomic.Int64
	waitingCredit                                       atomic.Int32

	startedAt, dispatchedAt        time.Time
	active, rescues                int
	assigned, hedged               bool
	coalescedParent                int // 1-based parent slot index while trailing a coalesced request
	done                           bool
	primaryIP                      string
	triedIPs                       []string
	primaryTr                      TrackKind
	cancels                        []context.CancelFunc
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
	timedOut, slowKilled atomic.Bool
	cancel               context.CancelFunc
}

type dispatchPlan struct {
	ci, endCi                        int
	track                            TrackKind
	sprint, isSpec, isH3Cruise, isSplit bool
	excludeIPs                       []string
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
	tcpHeadBackstops                        int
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
		case rel < prefixBytes:
			csz, z = 1048576, zoneRamp
		case totalLen >= 32*1048576 && rel < prefixBytes+16*1048576 && cruiseBytes >= 2*1048576:
			csz, z = 1048576, zoneCruise
		case totalLen >= 64*1048576 && rel < prefixBytes+48*1048576 && cruiseBytes >= 4*1048576:
			csz, z = 2*1048576, zoneCruise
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

func (ds *downloadSession) acquireSlotSpool(ctx context.Context, i int, att *activeAttempt) (*os.File, func(), bool, bool, error) {
	s := &ds.slots[i]
	chunkLen := s.task.end - s.task.start + 1
	gotQuota := false
	for {
		s.commitMu.Lock()
		if s.writeClosed || s.readerDone || s.committed >= chunkLen {
			done := s.committed >= chunkLen
			s.commitMu.Unlock()
			return nil, nil, false, done, nil
		}
		if s.spool != nil {
			s.writeRefs++
			f, direct := s.spool, s.isDirect
			s.commitMu.Unlock()
			return f, func() { ds.dropSlotRef(i, false) }, direct, false, nil
		}
		spoolDir := ""
		if ds.b != nil {
			spoolDir = ds.b.cfg.SpoolDir
		}
		cur := int(ds.readerIdx.Load())
		// Tier-2 O_DIRECT overflow for deep-window 4K-aligned chunks (> cur+32 or when memfd pool > 80% full):
		// pre-allocated unlinked file with 0 bytes of kernel page cache and zero RAM quota blocking.
		wantDirect := spoolDir != "" && chunkLen%4096 == 0 && (i > cur+24 || ds.resUsed.Load() >= (ds.perSessionResCap()*85)/100)
		if wantDirect || gotQuota {
			var (
				f      *os.File
				direct bool
				serr   error
			)
			if wantDirect {
				f, direct, serr = newDirectChunkSpool(spoolDir, chunkLen)
			} else {
				f, serr = newChunkSpool(spoolDir)
			}
			if serr != nil {
				s.commitMu.Unlock()
				return nil, nil, false, false, fmt.Errorf("%w: %v", errSpoolIO, serr)
			}
			s.spool, s.isDirect, s.writeRefs = f, direct, 1
			if s.notify == nil {
				s.notify, s.ready = make(chan struct{}, 1), make(chan struct{})
			}
			s.commitMu.Unlock()
			return f, func() { ds.dropSlotRef(i, false) }, direct, false, nil
		}
		s.commitMu.Unlock()

		if att != nil {
			att.stage.Store(uint32(stageWaitCredit))
		}
		s.waitingCredit.Add(1)
		err := ds.waitResidentQuota(ctx, i)
		s.waitingCredit.Add(-1)
		if err != nil {
			return nil, nil, false, false, err
		}
		if att != nil {
			att.lastRecvNs.Store(time.Now().UnixNano())
			att.stage.Store(uint32(stageReadBody))
		}
		gotQuota = true
	}
}

func (ds *downloadSession) perSessionResCap() int64 {
	perDL := max(int64(24*1048576), ds.b.cfg.ResidentBytes)
	if ds.b.resPool != nil {
		if n := ds.b.activeDLs.Load(); n > 1 {
			perDL = min(perDL, max(int64(24*1048576), ds.b.resPool.cap/n))
		}
	}
	return perDL
}

func (ds *downloadSession) waitResidentQuota(ctx context.Context, chunkIdx int) error {
	if ds.b == nil || ds.b.resPool == nil {
		return nil
	}
	rb := ds.b.resPool
	for {
		cur := int(ds.readerIdx.Load())
		isHead := chunkIdx <= cur+2
		perDL := ds.perSessionResCap()
		limitDL := perDL
		if ds.b.cfg.WindowBytes > perDL && chunkIdx > cur+12 {
			limitDL = max(int64(24*1048576), (perDL*85)/100)
		}
		rb.mu.Lock()
		if isHead || (ds.resUsed.Load() < limitDL && rb.used < rb.cap) {
			rb.mu.Unlock()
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
		pushTokens(ds.tcpWakeCh, 2)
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
	if spoolFile == nil {
		spoolFile = s.spool
	}
	if spoolFile == nil {
		s.commitMu.Unlock()
		return 0, true, nil
	}

	// Branch A: disjoint split-suffix write into [s.tailStart .. chunkLen)
	if s.tailStart > 0 && chunkRelPos >= s.tailStart {
		tailCur := s.tailStart + s.tailCommitted
		if endPos <= tailCur {
			s.commitMu.Unlock()
			ds.discardedDupBytes.Add(int64(len(data)))
			return 0, tailCur >= chunkLen, nil
		}
		if chunkRelPos > tailCur {
			s.commitMu.Unlock()
			return 0, false, nil
		}
		if skip := tailCur - chunkRelPos; skip > 0 {
			ds.discardedDupBytes.Add(skip)
			data = data[skip:]
		}
		wn, werr := spoolFile.WriteAt(data, tailCur)
		if werr != nil || wn != len(data) {
			s.commitMu.Unlock()
			return 0, false, fmt.Errorf("%w: %v", errSpoolIO, werr)
		}
		s.tailCommitted += int64(wn)
		newTailEnd := s.tailStart + s.tailCommitted
		direct := s.isDirect
		if !direct {
			s.creditHeld += int64(wn)
		}
		nowNs := time.Now().UnixNano()
		s.lastProgressNs.Store(nowNs)
		// Check if front already reached tailStart (rare race) -> stitch immediately
		stitched := false
		var newCommitted int64
		if s.committed >= s.tailStart {
			s.committed = max(s.committed, newTailEnd)
			s.tailStart, s.tailCommitted = 0, 0
			newCommitted = s.committed
			s.avail.Store(newCommitted)
			stitched = true
		}
		nCh := s.notify
		s.commitMu.Unlock()

		if !direct {
			newRes := ds.resUsed.Add(int64(wn))
			updateAtomicMax(&ds.peakResBytes, newRes)
			if ds.b != nil {
				ds.b.resPool.add(int64(wn))
			}
		}
		ds.uniqueCommitted.Add(int64(wn))
		if ds.firstUpBodyNs.Load() == 0 {
			ds.firstUpBodyNs.CompareAndSwap(0, nowNs)
		}
		if stitched {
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
		}
		return int64(wn), newTailEnd >= chunkLen, nil
	}

	// Branch B: normal contiguous prefix write at cur
	if chunkRelPos > cur {
		s.commitMu.Unlock()
		return 0, false, nil
	}
	if skip := cur - chunkRelPos; skip > 0 {
		ds.discardedDupBytes.Add(skip)
		data = data[skip:]
	}
	// If a split-suffix helper already wrote bytes starting at s.tailStart, trim front write at s.tailStart to avoid dup write!
	if s.tailStart > 0 && cur+int64(len(data)) > s.tailStart && s.tailCommitted > 0 {
		keep := s.tailStart - cur
		if keep < int64(len(data)) {
			ds.discardedDupBytes.Add(int64(len(data)) - keep)
			data = data[:keep]
		}
	}
	var wn int
	if len(data) > 0 {
		var werr error
		wn, werr = spoolFile.WriteAt(data, cur)
		if werr != nil || wn != len(data) {
			s.commitMu.Unlock()
			return 0, false, fmt.Errorf("%w: %v", errSpoolIO, werr)
		}
	}
	newCommitted, nowNs := cur+int64(wn), time.Now().UnixNano()
	s.committed = newCommitted
	// Stitch atomically with split-suffix if front reached tailStart!
	if s.tailStart > 0 && s.committed >= s.tailStart {
		if s.tailCommitted > 0 {
			s.committed = max(s.committed, s.tailStart+s.tailCommitted)
			newCommitted = s.committed
		}
		s.tailStart, s.tailCommitted = 0, 0
	}
	direct := s.isDirect
	if !direct && wn > 0 {
		s.creditHeld += int64(wn)
	}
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

	if !direct && wn > 0 {
		newRes := ds.resUsed.Add(int64(wn))
		updateAtomicMax(&ds.peakResBytes, newRes)
		if ds.b != nil {
			ds.b.resPool.add(int64(wn))
		}
	}
	if wn > 0 {
		ds.uniqueCommitted.Add(int64(wn))
		if ds.firstUpBodyNs.Load() == 0 {
			ds.firstUpBodyNs.CompareAndSwap(0, nowNs)
		}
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
	return max(int64(48*1048576), min(ds.b.cfg.WindowBytes, int64(1024*1048576)/max(int64(1), ds.b.activeDLs.Load())))
}

func (ds *downloadSession) currentWindowBytes() int64 {
	maxWin := ds.maxAllowedWindowBytes()
	cur := ds.curWindowBytes.Load()
	if cur <= 0 || cur > maxWin {
		cur = maxWin
		ds.curWindowBytes.Store(cur)
	}
	// Smooth linear window ramp: starts at 160 MiB to keep 0..128 MiB uncontended,
	// then grows smoothly (160 MiB + 2*sent) up to maxWin without a sudden dispatch cliff.
	if ds.totalReqBytes > 640*1048576 && !ds.writerBackpressured.Load() {
		stageCap := min(maxWin, 640*1048576+ds.sentBytes.Load()*2)
		return min(cur, stageCap)
	}
	return cur
}

func (ds *downloadSession) registerAttempt(ep *endpoint, wasHalfOpen bool, expected int64, cancel context.CancelFunc) *activeAttempt {
	hdrTO := int64(3000 * time.Millisecond)
	if ep.track == TrackTCPv4 {
		hdrTO = int64(3500 * time.Millisecond)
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
				stallLim = int64(1100 * time.Millisecond)
			}
			if nowNs-a.lastRecvNs.Load() >= stallLim {
				a.timedOut.Store(true)
				toKill = append(toKill, a)
				continue
			}
			curB := a.gotBytes.Load()
			delta := curB - a.prevBytes
			a.prevBytes = curB
			if (a.expected >= 2*1048576 && a.expected-curB > 512*1024 && delta < 70*1024) ||
				(a.expected >= 1048576 && a.expected < 2*1048576 && a.expected-curB > 256*1024 && delta < 50*1024) {
				lim := 12
				if a.expected < 2*1048576 {
					lim = 10
				}
				if a.slowTicks++; a.slowTicks >= lim {
					a.slowKilled.Store(true)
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

// fetchRangeOnce streams [reqStart..reqEnd] across chunks [ci..endCi] using per-chunk memfds and 64 KiB non-HoL write batching.
func (ds *downloadSession) fetchRangeOnce(
	ctx context.Context, track TrackKind, ci, endCi int, reqStart, reqEnd int64,
	excludeIPs []string, sprint, isSpeculative, isRetry bool,
) (string, int64, error) {
	if endCi < ci {
		endCi = ci
	}
	ep, relEp, wasHalfOpen := ds.b.pickAcquireOnTrack(track, excludeIPs, sprint)
	if ep == nil {
		return "", 0, fmt.Errorf("no direct endpoints configured")
	}
	defer relEp()

	nowD := time.Now()
	ds.schedMu.Lock()
	for c := ci; c <= endCi; c++ {
		ds.slots[c].triedIPs = append(ds.slots[c].triedIPs, ep.ip)
		if !isSpeculative {
			ds.slots[c].primaryIP, ds.slots[c].primaryTr, ds.slots[c].dispatchedAt = ep.ip, ep.track, nowD
			if c < ds.prefixStartIdx+12 {
				select {
				case ds.superWakeCh <- struct{}{}:
				default:
				}
			}
			if c > ci {
				ds.slots[c].coalescedParent = ci + 1
			}
		}
	}
	ds.schedMu.Unlock()
	if endCi > ci {
		defer func() {
			ds.schedMu.Lock()
			for c := ci + 1; c <= endCi; c++ {
				if ds.slots[c].coalescedParent == ci+1 {
					ds.slots[c].coalescedParent = 0
				}
			}
			ds.schedMu.Unlock()
		}()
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
	var gotConnVal atomic.Value
	dlURL, dlHdr := ds.currentLink()
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if info.Reused {
				reused.Store(true)
			}
			if info.Conn != nil {
				gotConnVal.Store(info.Conn)
			}
		},
		GotFirstResponseByte: func() {
			ds.slots[ci].firstHeaderNs.CompareAndSwap(0, time.Now().UnixNano())
		},
	}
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
		} else if !isSpeculative && ds.dlCtx.Err() == nil && time.Since(t0) >= 1200*time.Millisecond {
			ep.recordSlowLoss(false)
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
	allDone := true
	for c := ci; c <= endCi; c++ {
		if !ds.isSlotReady(c) {
			allDone = false
			break
		}
	}
	if allDone {
		return ep.ip, 0, context.Canceled
	}

	curC := ci
	var spoolF *os.File
	var relSpool func()
	var curDirect bool
	releaseCur := func() {
		if relSpool != nil {
			relSpool()
			relSpool, spoolF, curDirect = nil, nil, false
		}
	}
	defer releaseCur()
	acquireCur := func() error {
		releaseCur()
		f, rel, direct, done, lerr := ds.acquireSlotSpool(cctx, curC, att)
		if lerr != nil {
			return lerr
		}
		if !done && f != nil {
			spoolF, relSpool, curDirect = f, rel, direct
		}
		return nil
	}
	if err := acquireCur(); err != nil {
		return ep.ip, 0, err
	}
	if curC == endCi && spoolF == nil {
		return ep.ip, 0, context.Canceled
	}

	ttfb := time.Since(t0)
	var tmp []byte
	var putBuf func()
	if curDirect && ds.b.directBufPool.New != nil {
		tmp = ds.b.directBufPool.Get().([]byte)
		putBuf = func() { ds.b.directBufPool.Put(tmp) }
	} else {
		tmp = ds.b.ioBufPool.Get().([]byte)
		putBuf = func() { ds.b.ioBufPool.Put(tmp) }
	}
	defer putBuf()

	var got, pendRelStart int64
	pendLen := 0
	flushPend := func(discardTail bool) (bool, error) {
		if pendLen == 0 {
			return false, nil
		}
		if spoolF == nil {
			pendLen = 0
			return curC >= endCi, nil
		}
		if curDirect {
			aligned := pendLen &^ 4095
			if aligned == 0 {
				if discardTail {
					pendLen = 0
				}
				return false, nil
			}
			_, done, cerr := ds.commitBytes(curC, pendRelStart, tmp[:aligned], spoolF)
			rem := pendLen - aligned
			if rem > 0 && !discardTail {
				copy(tmp[:rem], tmp[aligned:pendLen])
				pendRelStart += int64(aligned)
				pendLen = rem
			} else {
				pendLen = 0
			}
			return done, cerr
		}
		_, done, cerr := ds.commitBytes(curC, pendRelStart, tmp[:pendLen], spoolF)
		pendLen = 0
		return done, cerr
	}
	finishOK := func() (string, int64, error) {
		totDur := time.Since(t0)
		ep.recordBusinessSuccess(expected, ttfb, totDur, reused.Load())
		if wasHalfOpen {
			ds.b.tracks[ep.track].refreshHealthyCount()
		}
		// ECMP Natural Selection: evict persistently slow (<1.2 MiB/s) TCP 5-tuples from keep-alive pool
		// so subsequent requests dial fresh ephemeral ports while fast (3-15 MiB/s) warm-cwnd sockets are reused!
		if ep.track == TrackTCPv4 && expected >= 1048576 {
			bodyMBps := (float64(expected) / 1048576.0) / max(0.01, (totDur-ttfb).Seconds())
			if bodyMBps < 0.40 {
				if cn, ok := gotConnVal.Load().(net.Conn); ok && cn != nil {
					_ = resp.Body.Close()
					_ = cn.Close()
				}
			}
		}
		return ep.ip, got, nil
	}

	for got < expected {
		if !curDirect && pendLen == 0 && curC > int(ds.readerIdx.Load())+12 && ds.resUsed.Load() >= ds.perSessionResCap() {
			att.stage.Store(uint32(stageWaitCredit))
			if werr := ds.waitResidentQuota(cctx, curC); werr != nil {
				return ep.ip, got, werr
			}
			att.lastRecvNs.Store(time.Now().UnixNano())
			att.stage.Store(uint32(stageReadBody))
		}
		ct := ds.slots[curC].task
		slotRem := (ct.end + 1) - (reqStart + got)
		remRoom := min(int64(len(tmp)-pendLen), min(expected-got, slotRem))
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
			ds.slots[curC].firstHeaderNs.CompareAndSwap(0, rNow)

			if pendLen == 0 {
				pendRelStart = (reqStart + got) - ct.start
			}
			pendLen += n
			got += nb
			atBoundary := reqStart+got >= ct.end+1
			shouldFlush := atBoundary || got >= expected || pendLen >= len(tmp) || rerr != nil ||
				(curC <= int(ds.readerIdx.Load())+2 && (!curDirect || pendLen >= 65536))
			if shouldFlush {
				chunkDone, cerr := flushPend(atBoundary || rerr != nil)
				if cerr != nil {
					return ep.ip, got, cerr
				}
				if atBoundary {
					if curC >= endCi {
						if got == expected {
							return finishOK()
						}
						return ep.ip, got, context.Canceled
					}
					curC++
					ds.schedMu.Lock()
					if ds.slots[curC].coalescedParent == ci+1 {
						ds.slots[curC].coalescedParent = 0
					}
					if !isSpeculative {
						ds.slots[curC].dispatchedAt = time.Now()
					}
					ds.schedMu.Unlock()
					if err := acquireCur(); err != nil {
						return ep.ip, got, err
					}
					if curC == endCi && spoolF == nil {
						return ep.ip, got, context.Canceled
					}
				} else if chunkDone {
					moreNeed := false
					for c := curC + 1; c <= endCi; c++ {
						if !ds.isSlotReady(c) {
							moreNeed = true
							break
						}
					}
					if !moreNeed {
						return ep.ip, got, context.Canceled
					}
					releaseCur()
				}
			}
		}
		if rerr != nil {
			if _, cerr := flushPend(true); cerr != nil {
				return ep.ip, got, cerr
			}
			if rerr == io.EOF && got == expected {
				return finishOK()
			}
			if att.slowKilled.Load() {
				ep.recordSlowLoss(true)
			} else if att.timedOut.Load() || ctx.Err() == nil {
				ep.recordTransportFailure(wasHalfOpen)
				ds.b.tracks[ep.track].refreshHealthyCount()
			} else if !isSpeculative && ds.dlCtx.Err() == nil && time.Since(t0) >= 1200*time.Millisecond {
				ep.recordSlowLoss(false)
			}
			return ep.ip, got, fmt.Errorf("%s/%s read %d/%d: %w", ep.track, ep.ip, got, expected, rerr)
		}
	}
	if _, cerr := flushPend(true); cerr != nil {
		return ep.ip, got, cerr
	}
	return finishOK()
}

func (ds *downloadSession) fetchPrimary(primaryTrack TrackKind, ci, endCi int, sprint bool) error {
	if endCi > ci {
		remStart := ds.slots[ci].task.start + ds.slots[ci].avail.Load()
		remEnd := ds.slots[endCi].task.end
		if remStart <= remEnd {
			_, _, err := ds.fetchRangeOnce(ds.dlCtx, primaryTrack, ci, endCi, remStart, remEnd, nil, sprint, false, false)
			if err != nil && (errors.Is(err, errIntegrityMismatch) || errors.Is(err, errSpoolIO)) {
				return err
			}
		}
		for c := ci; c <= endCi; c++ {
			if !ds.isSlotReady(c) {
				if err := ds.fetchPrimary(primaryTrack, c, c, sprint); err != nil {
					return err
				}
			}
		}
		return nil
	}
	var lastErr error
	var tried []string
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
		if round >= 4 || (round >= 2 && (primaryTrack != TrackTCPv4 || ds.b.tracks[TrackTCPv4].healthyCountFast() < 4)) {
			order := []TrackKind{TrackH3v6, TrackH3v4, TrackTCPv4}
			for kIdx, k := range order {
				if k == primaryTrack {
					tr = order[(kIdx+round-1)%len(order)]
					break
				}
			}
		}
		usedIP, _, err := ds.fetchRangeOnce(useCtx, tr, ci, ci, remStart, remEnd, tried, sprint || round >= 1, false, round >= 1)
		cancel()
		if err == nil || ds.isSlotReady(ci) {
			return nil
		}
		if usedIP != "" { tried = append(tried, usedIP) }
		lastErr = err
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

func (ds *downloadSession) liveTrackRescueStats(isTCP bool) (ttfbSec, bodyBps float64) {
	now := time.Now()
	tracks := []TrackKind{TrackH3v6, TrackH3v4}
	if isTCP {
		tracks = []TrackKind{TrackTCPv4}
	}
	var tSum, bSum float64
	n := 0
	for _, k := range tracks {
		for _, ep := range ds.b.tracks[k].allEndpoints() {
			if s := ep.snapshot(now); s.state == StateHealthy && s.okCnt > 0 {
				if isTCP && s.bodyMBps < 1.5 {
					continue
				}
				tSum += s.ttfbMs / 1000.0
				bSum += s.bodyMBps
				n++
			}
		}
	}
	if n == 0 {
		if isTCP {
			return 0.90, 5.0 * 1048576
		}
		return 0.45, 3.0 * 1048576
	}
	if isTCP {
		return min(1.35, max(0.35, tSum/float64(n))), min(18.0, max(2.0, bSum/float64(n))) * 1048576
	}
	return min(0.85, max(0.35, tSum/float64(n))), min(12.0, max(1.2, bSum/float64(n))) * 1048576
}

func (ds *downloadSession) tryAcquireSpecSlot(isFrontier bool) bool {
	if !isFrontier && cap(ds.b.specSlots) > 12 && len(ds.b.specSlots) >= cap(ds.b.specSlots)-12 {
		return false
	}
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
	tcpHealthy := ds.b.tracks[TrackTCPv4].healthyCountFast()
	h3Healthy := h6OK || h4OK

	// 0. 2-way TCPv4 head-backstop on 0..prefixBytes (2 MiB) at t=0:
	// H3 wins first byte (~450ms), while 2 fast TCPv4 flows guarantee 0..2 MiB completes in ~1.4-1.55s!
	// Uses s.assigned separately from s.active so H3 workers are NEVER locked out of 0..4!
	if ds.tcpHeadBackstops < 2 && ds.prefixStartIdx > 0 && cur < ds.prefixStartIdx && tcpHealthy >= 2 && ds.totalReqBytes >= 16*1048576 {
		endP := ds.prefixStartIdx - 1
		backBytes := ds.slots[endP].task.end - ds.slots[cur].task.start + 1
		if backBytes <= 4*1048576 && ds.tryAcquireSpecSlot(true) {
			ds.tcpHeadBackstops++
			nowB := time.Now()
			for c := cur; c <= endP; c++ {
				ds.slots[c].active++
				if ds.slots[c].startedAt.IsZero() {
					ds.slots[c].startedAt = nowB
				}
			}
			ds.specInFlight += backBytes
			ds.rescuesLaunchedCnt.Add(1)
			return dispatchPlan{
				ci: cur, endCi: endP, track: TrackTCPv4, sprint: true, isSpec: true,
				excludeIPs: append([]string(nil), ds.slots[cur].triedIPs...),
				specStart: ds.slots[cur].task.start, specEnd: ds.slots[endP].task.end, specReserved: backBytes,
			}, true
		}
	}

	// 1. Cross-track head micro-race on initial H3 prefix chunks (always race the opposite healthy H3 family)
	if h6OK && h4OK && ds.totalReqBytes >= 16*1048576 && ds.b.cfg.RaceHead > 0 {
		for i := cur; i < min(ds.b.cfg.RaceHead, min(ds.prefixStartIdx, len(ds.slots))); i++ {
			s := &ds.slots[i]
			if s.done || !s.assigned || s.rescues > 0 || s.primaryTr == TrackTCPv4 {
				continue
			}
			raceTr := TrackH3v4
			if s.primaryTr == TrackH3v4 {
				raceTr = TrackH3v6
			}
			cLen := s.task.end - s.task.start + 1
			if ds.tryAcquireSpecSlot(true) {
				s.active++
				s.rescues++
				ds.specInFlight += cLen
				ds.rescuesLaunchedCnt.Add(1)
				return dispatchPlan{
					ci: i, track: raceTr, sprint: true, isSpec: true,
					excludeIPs: append([]string(nil), s.triedIPs...), specStart: s.task.start, specEnd: s.task.end, specReserved: cLen,
				}, true
			}
		}
	}

	// 1b. Proactive 2-way TCPv4 hedge on the first 10 x 1 MiB staircase chunks right after prefix (2..12 MiB):
	// crushes max-of-10 Drive TTFB tail during t=1.2..2.0s (<0.5% overhead on 2 GiB)!
	if tcpHealthy >= 4 && ds.totalReqBytes >= 64*1048576 && cur < ds.prefixStartIdx+10 {
		rampEnd := min(len(ds.slots), ds.prefixStartIdx+10)
		for i := max(cur, ds.prefixStartIdx); i < rampEnd; i++ {
			s := &ds.slots[i]
			cLen := s.task.end - s.task.start + 1
			if s.done || !s.assigned || s.hedged || s.rescues > 0 || s.primaryIP == "" || cLen > 1048576 {
				continue
			}
			if ds.tryAcquireSpecSlot(true) {
				s.active++
				s.hedged = true
				ds.specInFlight += cLen
				ds.rescuesLaunchedCnt.Add(1)
				return dispatchPlan{
					ci: i, track: TrackTCPv4, sprint: true, isSpec: true,
					excludeIPs: append([]string(nil), s.triedIPs...), specStart: s.task.start, specEnd: s.task.end, specReserved: cLen,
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
	writerWaiting := ds.writerWaitingCur.Load()
	aheadBytes := ds.uniqueCommitted.Load() - ds.sentBytes.Load()
	winPressured := writerWaiting || aheadBytes >= (ds.currentWindowBytes()*65)/100
	specPct := int64(40)
	if winPressured {
		specPct = 55
	}
	maxSpecBytes := ds.specHeadCredit + (ds.uniqueCommitted.Load()*specPct)/1000
	hardSpecCap := ds.specHeadCredit + (ds.uniqueCommitted.Load()*70)/1000
	tailEndgame := ds.unassignedCount == 0 && ds.unfinishedCount > 0 && ds.unfinishedCount <= 10
	scanEnd := min(len(ds.slots), cur+56)
	if tailEndgame {
		scanEnd = len(ds.slots)
	}
	h3TTFB, h3Bps := ds.liveTrackRescueStats(false)
	tcpTTFB, tcpBps := ds.liveTrackRescueStats(true)

	for i := cur; i < scanEnd; i++ {
		s := &ds.slots[i]
		maxResc := 2
		if i <= cur+3 {
			maxResc = 3
		}
		if s.done || s.active == 0 || s.rescues >= maxResc {
			continue
		}
		chunkLen := s.task.end - s.task.start + 1
		avail := s.avail.Load()
		s.commitMu.Lock()
		curTailStart := s.tailStart
		s.commitMu.Unlock()
		rem := chunkLen - avail
		if rem <= 128*1024 {
			continue
		}
		refTime := s.dispatchedAt
		if refTime.IsZero() {
			refTime = s.startedAt
		}
		elapsed, hdrNs := now.Sub(refTime), s.firstHeaderNs.Load()
		h3ETA := h3TTFB + float64(rem)/h3Bps
		tcpETA := tcpTTFB + float64(rem)/tcpBps
		useTCPRescue := i >= ds.prefixStartIdx && rem >= 256*1024 && tcpHealthy >= 4
		rescueETA := h3ETA
		if useTCPRescue {
			rescueETA = tcpETA
		}
		need, zombie, wantSplit := false, false, false
		nearHead := i <= cur+16 || s.task.relStart < 64*1048576
		deepFar := i > cur+24 && s.task.relStart >= 64*1048576

		if hdrNs == 0 {
			if s.waitingCredit.Load() > 0 {
				continue
			}
			if s.coalescedParent > 0 {
				if p := &ds.slots[s.coalescedParent-1]; !p.done && p.active > 0 {
					continue
				}
			}
			isTCP := s.primaryTr == TrackTCPv4
			thresh := pickDur(isTCP, pickDur(nearHead, 1150*time.Millisecond, pickDur(deepFar, 2100*time.Millisecond, 1550*time.Millisecond)), 480*time.Millisecond)
			if i == cur {
				thresh = pickDur(isTCP, 1000*time.Millisecond, 380*time.Millisecond)
			} else if tailEndgame && s.rescues == 0 && rem > 256*1024 {
				thresh = 700 * time.Millisecond
			}
			if elapsed >= thresh && (s.rescues == 0 || elapsed >= thresh+time.Duration(s.rescues)*650*time.Millisecond) {
				need, zombie = true, (i <= cur+4 || tailEndgame) && elapsed >= thresh+250*time.Millisecond
			}
		} else {
			lastProg := max(hdrNs, s.lastProgressNs.Load())
			stallDur, stallThresh := time.Since(time.Unix(0, lastProg)), pickDur(deepFar, 850*time.Millisecond, pickDur(winPressured, 380*time.Millisecond, 500*time.Millisecond))
			if i == cur {
				stallThresh = 240 * time.Millisecond
			}
			if stallDur >= stallThresh && (s.rescues == 0 || stallDur >= stallThresh+time.Duration(s.rescues)*650*time.Millisecond) {
				need, zombie = true, (i <= cur+4 && stallDur >= 550*time.Millisecond) || (deepFar && stallDur >= 900*time.Millisecond)
			} else if bodyDur := time.Since(time.Unix(0, hdrNs)); bodyDur >= pickDur(deepFar, 1100*time.Millisecond, 400*time.Millisecond) || (i == cur && writerWaiting && bodyDur >= 200*time.Millisecond) {
				effBps := float64(avail) / bodyDur.Seconds()
				if rec := s.recentRateBps.Load(); rec >= 0 && float64(rec) < effBps {
					effBps = float64(rec)
				}
				eta, margin := float64(rem)/max(64*1024.0, effBps), 0.35
				if deepFar {
					margin = 0.85
				} else if winPressured || i <= cur+14 {
					margin = 0.15
				}
				if i == cur {
					margin = 0.05
				}
				// Split-suffix work stealing: only for genuinely slow chunks within cur+32 (0 duplicate bytes!)
				splitMargin := 0.60
				if i <= cur+10 {
					splitMargin = 0.25
				}
				if curTailStart == 0 && i <= cur+32 && i >= ds.prefixStartIdx && avail >= 256*1024 && rem >= 2*1048576 && tcpHealthy >= 4 && effBps >= 256*1024 {
					halfETA := tcpTTFB + float64(rem/2)/tcpBps
					if eta > halfETA+splitMargin {
						need, wantSplit = true, true
					}
				} else if eta > rescueETA+margin && (s.rescues == 0 || (bodyDur >= time.Duration(800+s.rescues*700)*time.Millisecond || (i <= cur+2 && bodyDur >= time.Duration(400+s.rescues*350)*time.Millisecond))) {
					need, zombie = true, (i <= cur+8 && eta >= 1.3) || eta >= 2.5
				}
			}
		}
		if !need {
			continue
		}
		// Split-suffix has ~0 duplicate bytes so it doesn't consume duplicate spec budget!
		if !wantSplit {
			urgent := i <= cur+10 && (zombie || elapsed >= 1450*time.Millisecond)
			if (!urgent && ds.specSpent+ds.specInFlight+rem > maxSpecBytes) || (urgent && i > cur+2 && ds.specSpent+ds.specInFlight+rem > hardSpecCap) {
				continue
			}
		}
		if !ds.tryAcquireSpecSlot(i <= cur+16) {
			break
		}
		excl := append([]string(nil), s.triedIPs...)
		if len(excl) == 0 && s.primaryIP != "" {
			excl = []string{s.primaryIP}
		}
		if wantSplit {
			s.commitMu.Lock()
			curC := s.committed
			splitAt := ((curC + chunkLen) / 2) &^ 4095
			if s.tailStart == 0 && !s.writeClosed && !s.readerDone && splitAt >= curC+512*1024 && chunkLen-splitAt >= 1048576 {
				s.tailStart = splitAt
				s.tailCommitted = 0
				s.commitMu.Unlock()
				s.active++
				s.rescues++
				ds.rescuesLaunchedCnt.Add(1)
				return dispatchPlan{
					ci: i, track: TrackTCPv4, sprint: true, isSpec: true, isSplit: true, excludeIPs: excl,
					specStart: s.task.start + splitAt, specEnd: s.task.end, specReserved: 0,
				}, true
			}
			s.commitMu.Unlock()
			<-ds.b.specSlots
			continue
		}
		rTrack := preferredTrack
		if useTCPRescue {
			rTrack = TrackTCPv4
		} else if h3Healthy && (rTrack == TrackTCPv4 || s.primaryTr == rTrack) {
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
			ci: i, track: rTrack, sprint: true, isSpec: true, excludeIPs: excl,
			specStart: s.task.start + avail, specEnd: s.task.end, specReserved: rem,
		}, true
	}
	return dispatchPlan{}, false
}

func (ds *downloadSession) shouldAllowH3CruiseLocked(cur int, sent int64) bool {
	tcpHealthy := ds.b.tracks[TrackTCPv4].healthyCountFast()
	if tcpHealthy < 6 {
		ds.h3AssistOpen = true
		ds.h3AssistFlag.Store(true)
		return ds.activeH3Cruise < max(8, ds.b.cfg.H3CruiseCap)
	}
	capH3 := ds.b.cfg.H3CruiseCap
	if capH3 <= 0 || ds.writerBackpressured.Load() {
		ds.h3AssistOpen = false
		ds.h3AssistFlag.Store(false)
		return false
	}
	contigBytes := ds.contiguousReadyBytesLocked(cur, sent)
	rateMiBs := ds.deliverKiBs.Load() / 1024
	if ds.h3AssistOpen {
		if rateMiBs >= 98 && contigBytes >= 120*1048576 && tcpHealthy >= 6 {
			ds.h3AssistOpen = false
			ds.h3AssistFlag.Store(false)
			return false
		}
		return ds.activeH3Cruise < capH3
	}
	if rateMiBs < 88 {
		ds.h3AssistOpen = true
		ds.h3AssistFlag.Store(true)
		return ds.activeH3Cruise < capH3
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
			h3Start = max(ds.nextH3Idx, cur)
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
			if !s.done && !s.assigned {
				s.assigned = true
				s.active++
				s.startedAt, s.primaryTr = now, workerTrack
				if isCruiseAssist {
					ds.activeH3Cruise++
				} else if i < ds.b.cfg.RaceHead {
					select {
					case ds.superWakeCh <- struct{}{}:
					default:
					}
				}
				ds.nextH3Idx = i + 1
				if ds.unassignedCount > 0 {
					ds.unassignedCount--
				}
				return dispatchPlan{ci: i, track: workerTrack, sprint: s.task.zone != zoneCruise || i < cur+4, isH3Cruise: isCruiseAssist}, true
			}
		}
	} else {
		tcpFloor := ds.prefixStartIdx
		if ds.h3AssistOpen && h3Healthy && cur+8 < len(ds.slots) {
			tcpFloor = max(tcpFloor, cur+8)
		}
		for i := max(cur, max(tcpFloor, ds.nextTCPIdx)); i < len(ds.slots); i++ {
			s := &ds.slots[i]
			if i > cur && s.task.end > maxEndOff {
				hitWindow = true
				break
			}
			if !s.done && !s.assigned {
				s.assigned = true
				s.active++
				s.startedAt, s.primaryTr = now, TrackTCPv4
				wantSpan := 1
				if ds.b.cfg.TCPCoalesceMax > 1 && s.task.relStart >= 96*1048576 && i >= cur+2 {
					wantSpan = 2
					if s.task.relStart >= 160*1048576 && i >= cur+8 && ds.b.cfg.TCPCoalesceMax > 2 {
						wantSpan = ds.b.cfg.TCPCoalesceMax
					}
				}
				endCi := i
				for k := 1; k < wantSpan && i+k < len(ds.slots); k++ {
					sk := &ds.slots[i+k]
					if sk.done || sk.assigned || sk.task.zone != zoneCruise || sk.task.end > maxEndOff {
						break
					}
					sk.assigned = true
					sk.active++
					sk.startedAt, sk.primaryTr = now, TrackTCPv4
					endCi = i + k
				}
				cnt := endCi - i + 1
				ds.nextTCPIdx = endCi + 1
				ds.activeTCP += cnt
				ds.unassignedCount = max(0, ds.unassignedCount-cnt)
				return dispatchPlan{ci: i, endCi: endCi, track: TrackTCPv4, sprint: i < cur+12 || s.task.relStart < 36*1048576}, true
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

func (ds *downloadSession) releaseActive(ci, endCi int, track TrackKind, isH3Cruise bool) {
	if endCi < ci {
		endCi = ci
	}
	ds.schedMu.Lock()
	requeueTCP, requeueH3 := 0, 0
	for c := ci; c <= endCi; c++ {
		s := &ds.slots[c]
		if s.active > 0 {
			s.active--
		}
		if track == TrackTCPv4 && ds.activeTCP > 0 {
			ds.activeTCP--
		} else if isH3Cruise && ds.activeH3Cruise > 0 {
			ds.activeH3Cruise--
		}
		if !s.done && s.active == 0 {
			s.assigned = false
			if c < ds.prefixStartIdx {
				ds.nextH3Idx = min(ds.nextH3Idx, c)
				requeueH3++
			} else {
				ds.nextTCPIdx = min(ds.nextTCPIdx, c)
				requeueTCP++
			}
		}
	}
	ds.schedMu.Unlock()
	if requeueTCP > 0 {
		pushTokens(ds.tcpWakeCh, requeueTCP)
	}
	if requeueH3 > 0 {
		pushTokens(ds.h3WakeCh, requeueH3)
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
		rateTicks, prevCommitted := 0, int64(0)
		for {
			select {
			case <-ds.dlCtx.Done():
				return
			case <-ds.superWakeCh:
			case now := <-tk.C:
				ds.checkAttempts(now.UnixNano())
				if rateTicks++; rateTicks >= 5 {
					curC := ds.uniqueCommitted.Load()
					instKiBs := ((curC - prevCommitted) * 2) / 1024
					prevCommitted, rateTicks = curC, 0
					if old := ds.deliverKiBs.Load(); old > 0 {
						instKiBs = (old*3 + instKiBs) / 4
					}
					ds.deliverKiBs.Store(instKiBs)
					if instKiBs < 80*1024 && !ds.writerBackpressured.Load() {
						pushTokens(ds.h3WakeCh, 3)
					}
				}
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
					endC := max(p.ci, p.endCi)
					var specCtx context.Context
					var specCancel context.CancelFunc
					if endC == p.ci {
						specCtx, specCancel = ds.registerSlotCancel(p.ci)
					} else {
						specCtx, specCancel = context.WithCancel(ds.dlCtx)
					}
					_, actualRead, rerr := ds.fetchRangeOnce(specCtx, p.track, p.ci, endC, p.specStart, p.specEnd, p.excludeIPs, true, !p.isSplit, false)
					specCancel()
					if p.isSplit && rerr != nil {
						sl := &ds.slots[p.ci]
						sl.commitMu.Lock()
						if sl.tailCommitted == 0 {
							sl.tailStart = 0
						}
						sl.commitMu.Unlock()
					}
					ds.schedMu.Lock()
					ds.specInFlight = max(int64(0), ds.specInFlight-p.specReserved)
					if !p.isSplit && actualRead > 0 {
						ds.specSpent += actualRead
					}
					ds.schedMu.Unlock()
					ds.releaseActive(p.ci, endC, "", false)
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
					ds.releaseActive(plan.ci, plan.endCi, plan.track, plan.isH3Cruise)
					return
				}
				err := ds.fetchPrimary(plan.track, plan.ci, plan.endCi, plan.sprint)
				<-b.globalSlots
				ds.releaseActive(plan.ci, plan.endCi, plan.track, plan.isH3Cruise)
				if err != nil {
					endC := max(plan.ci, plan.endCi)
					allDone := true
					for c := plan.ci; c <= endC; c++ {
						if !ds.isSlotReady(c) {
							allDone = false
							break
						}
					}
					if !allDone {
						select {
						case ds.errCh <- err:
						default:
						}
						ds.dlCancel()
						return
					}
				}
			}
		}(tr)
	}
	return &wg
}

func (ds *downloadSession) streamDownstream(ctx context.Context, w http.ResponseWriter, rc *http.ResponseController, fileName string) (int64, int64, float64, float64, bool) {
	var written, lastWinWakeSent, firstDownNs int64
	var handoffGapMs, maxGapMs float64
	var lastWriteAt time.Time
	bpWinStart, bpConsecTicks := time.Now(), 0
	var bpWriteDur time.Duration
	_, canSendFile := w.(io.ReaderFrom)
	directBuf := alignedBuf(512 * 1024)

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
				toSend := avail - sent
				s.commitMu.Lock()
				spoolF, isDirect := s.spool, s.isDirect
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
				if canSendFile && !isDirect {
					wn, werr = io.CopyN(w, spoolF, toSend)
					if written == 0 && wn > 0 && wn < 512 {
						_ = rc.Flush()
					}
				} else {
					readLen := min(toSend, int64(len(directBuf)))
					if isDirect {
						readLen &= ^int64(4095)
					}
					if readLen > 0 {
						nRead, rerr := spoolF.ReadAt(directBuf[:readLen], sent)
						if nRead > 0 {
							var nW int
							nW, werr = w.Write(directBuf[:nRead])
							wn = int64(nW)
							if !canSendFile {
								_ = rc.Flush()
							}
						} else if rerr != nil && rerr != io.EOF {
							werr = rerr
						}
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
					step := max(int64(1048576), ds.b.cfg.CruiseBytes)
					if written-lastWinWakeSent >= step {
						nNew := int((written - lastWinWakeSent) / step)
						lastWinWakeSent += int64(nNew) * step
						if written < 256*1048576 {
							nNew *= 3
						}
						pushTokens(ds.tcpWakeCh, nNew)
						if ds.h3AssistFlag.Load() {
							pushTokens(ds.h3WakeCh, max(2, nNew))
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
		nextTCPIdx: prefixStartIdx, specHeadCredit: 24 * 1048576,
		h3AssistOpen: b.cfg.H3CruiseCap > 0,
		tcpWakeCh: make(chan struct{}, 128), h3WakeCh: make(chan struct{}, 64),
		superWakeCh: make(chan struct{}, 1), errCh: make(chan error, 1),
	}
	ds.h3AssistFlag.Store(b.cfg.H3CruiseCap > 0)
	ds.curWindowBytes.Store(ds.maxAllowedWindowBytes())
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
