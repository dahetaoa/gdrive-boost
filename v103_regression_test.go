package main

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestLaneRosterConcurrentDialH3ZeroRace(t *testing.T) {
	tun := defaults()
	buses := map[TrackKind]*sharedUDPBus{
		TrackH3v4: {proto: "udp4"},
		TrackH3v6: {proto: "udp6"},
	}
	var seq uint64
	mixedCfg := Config{MaxSlots: 112, TCPWorkers: 64, TCPWarmConns: 2, H3v4Workers: 8, H3v6Workers: 8, H3Lanes: 2}
	h3OnlyCfg := Config{MaxSlots: 112, TCPWorkers: 0, H3v4Workers: 8, H3v6Workers: 8, H3Lanes: 2}
	mixedFiles := map[TrackKind][]string{TrackTCPv4: {"1.1.1.1"}, TrackH3v4: {"2.2.2.2", "2.2.2.3"}}
	h3OnlyFiles := map[TrackKind][]string{TrackH3v4: {"2.2.2.2", "2.2.2.3"}}

	lanes := laneRoster(mixedCfg, tun, mixedFiles, buses, nil, &seq)
	var h3Lanes []*wireLane
	for _, l := range lanes {
		if l.Track == TrackH3v4 {
			h3Lanes = append(h3Lanes, l)
		}
	}
	if len(h3Lanes) == 0 {
		t.Fatal("expected H3 lanes")
	}

	var wg sync.WaitGroup
	stop := make(chan struct{})
	// Readers simulate concurrent dialH3 accessing l.tun while reloadLoop invokes laneRoster.
	for _, l := range h3Lanes {
		l := l
		wg.Go(func() {
			for {
				select {
				case <-stop:
					return
				default:
					if l.tun.QUICStream != 3*MiB || l.tun.QUICConn != 6*MiB {
						t.Errorf("mutated QUIC windows on reused lane: %+v", l.tun)
						return
					}
					// Also invoke dialH3 with an already-canceled context so it reads l.tun safely.
					ctx, cancel := context.WithCancel(context.Background())
					cancel()
					_, _ = l.dialH3(ctx, "invalid-origin-no-port")
				}
			}
		})
	}
	for i := range 200 {
		if i%2 == 0 {
			lanes = laneRoster(h3OnlyCfg, tun, h3OnlyFiles, buses, lanes, &seq)
		} else {
			lanes = laneRoster(mixedCfg, tun, mixedFiles, buses, lanes, &seq)
		}
	}
	close(stop)
	wg.Wait()
}

func TestRateLimit403HalvesReqRateDespiteSyncedCoolUntil(t *testing.T) {
	tun := defaults()
	st := newSchedState(tun, schedLimits{slots: 16, specs: 4, softTCP: 16})
	now := time.Unix(1000, 0)
	Step(st, Event{Kind: evRoster, At: now, Lanes: simLanes(4, 0)})
	Step(st, Event{Kind: evOpen, At: now, Session: 1, Size: 16 * MiB})
	if len(st.attempts) < 2 {
		t.Fatalf("expected >=2 initial attempts, got %d", len(st.attempts))
	}
	var ids []uint64
	for id := range st.attempts {
		ids = append(ids, id)
	}

	// Simulate runtime_scheduler.go:237 syncing coolUntil into the future BEFORE Step sees evTerminal(resultRate).
	t1 := now.Add(200 * time.Millisecond)
	exactUntil := t1.Add(45 * time.Second)
	st.coolUntil = exactUntil
	Step(st, Event{
		Kind: evTerminal, At: t1, Session: 1, ID: ids[0],
		Result: attemptResult{Kind: resultRate, Status: 403, RetryAfter: 45 * time.Second, QuotaUntil: exactUntil},
	})
	if st.reqRate != tun.ReqRate/2 {
		t.Fatalf("reqRate was not halved when coolUntil was pre-synced: got %v want %v", st.reqRate, tun.ReqRate/2)
	}
	if st.tokens != 0 {
		t.Fatalf("tokens not drained on 403 rate limit: got %v", st.tokens)
	}
	// Exact QuotaUntil <= 70s must also push scheduler nextLifeline to coolUntil (no premature probe).
	if st.nextLifeline.Before(st.coolUntil) {
		t.Fatalf("expected nextLifeline >= coolUntil for exact QuotaUntil, got %v < %v", st.nextLifeline, st.coolUntil)
	}

	// A second concurrent 403 from the same wave (started before quotaEpoch) must NOT halve again.
	Step(st, Event{
		Kind: evTerminal, At: t1.Add(10 * time.Millisecond), Session: 1, ID: ids[1],
		Result: attemptResult{Kind: resultRate, Status: 403, RetryAfter: 45 * time.Second, QuotaUntil: exactUntil},
	})
	if st.reqRate != tun.ReqRate/2 {
		t.Fatalf("same-wave 403 halved reqRate twice: got %v want %v", st.reqRate, tun.ReqRate/2)
	}

	// Advance a tick inside cooldown (as runtime ticks every 25ms) so StallAbort stays paused,
	// then a new attempt started after recovery encountering another 403 must halve again (10 -> 5).
	Step(st, Event{Kind: evTick, At: exactUntil.Add(-time.Second)})
	t2 := exactUntil.Add(time.Second)
	Step(st, Event{Kind: evTick, At: t2})
	var nextID uint64
	for id, a := range st.attempts {
		if !a.started.Before(t2) {
			nextID = id
			break
		}
	}
	if nextID == 0 {
		t.Fatal("expected new attempt after cooldown expiry")
	}
	t3 := t2.Add(100 * time.Millisecond)
	st.coolUntil = t3.Add(20 * time.Second)
	Step(st, Event{
		Kind: evTerminal, At: t3, Session: 1, ID: nextID,
		Result: attemptResult{Kind: resultRate, Status: 403, RetryAfter: 20 * time.Second},
	})
	if st.reqRate != tun.ReqRate/4 {
		t.Fatalf("second-episode 403 failed to halve reqRate: got %v want %v", st.reqRate, tun.ReqRate/4)
	}
}

func TestOwnerlessHeadRedispatchAndHighQuotaFrontierRescue(t *testing.T) {
	t.Run("ownerless_head_bypasses_normalLimit_and_reclaims_at_hard_cap", func(t *testing.T) {
		tun := defaults()
		st := newSchedState(tun, schedLimits{slots: 6, specs: 2, softTCP: 6})
		now := time.Unix(2000, 0)
		Step(st, Event{Kind: evRoster, At: now, Lanes: simLanes(6, 0)})
		s := &schedSession{id: 1, size: 64 * MiB, opened: now, lastReady: now, generation: 1, window: tun.Window}
		s.charged = make(map[int64]struct{})
		st.sessions[1] = s
		st.live = []*schedSession{s}

		// Create ownerless head hole (0..2 MiB) plus 4 distant streams occupying all normalLimit=4 slots.
		headPart := &interval{span: Span{0, NearSize}, committed: 0}
		s.parts = []*interval{headPart}
		for i := range 4 {
			lo := int64(10+i*4) * MiB
			p := &interval{span: Span{lo, lo + 4*MiB}, committed: lo}
			s.parts = append(s.parts, p)
			var out []Effect
			a := st.start(s, p, st.lanes[i], false, false, &out)
			a.header = now
		}
		s.next = 30 * MiB
		st.now = now.Add(Check)
		st.tokens = 10

		// normalLimit (4) is full, active=4 < slots=6: ownerless head hole MUST still dispatch!
		var out []Effect
		st.dispatch(&out)
		if headPart.owner == 0 {
			t.Fatalf("ownerless head hole blocked by normalLimit (active=%d normalLimit=%d)", st.active, st.normalLimit())
		}

		// Now fill global hard cap (slots=6) with 6 distant unconsumed streams and drop headPart.owner.
		headPart.owner = 0
		for _, a := range st.attempts {
			if a.part == headPart {
				delete(st.attempts, a.lease.ID)
				a.lane.active[0] = nil
				a.lane.node.inflight--
				st.active--
				s.active--
				s.activeTCP--
			}
		}
		for i := 4; i < 6; i++ {
			lo := int64(30+(i-4)*4) * MiB
			p := &interval{span: Span{lo, lo + 4*MiB}, committed: lo}
			s.parts = append(s.parts, p)
			var tmp []Effect
			a := st.start(s, p, st.lanes[i], false, false, &tmp)
			a.header = now
		}
		if st.active != st.lim.slots {
			t.Fatalf("setup expected active=%d, got %d", st.lim.slots, st.active)
		}
		out = nil
		st.dispatch(&out)
		canceledFarthest := false
		for _, ef := range out {
			if ef.Kind == efCancel {
				canceledFarthest = true
			}
		}
		if !canceledFarthest {
			t.Fatalf("expected dispatch at global slots cap to reclaim farthest distant stream for ownerless head")
		}
	})

	t.Run("high_quota_945_to_1279_preserves_unique_frontier_rescue_and_blocks_at_1280", func(t *testing.T) {
		b := requestBudget{rate: 2000, burst: 2000}
		now := time.Now()
		// Fill to 945 (70% of 1350): specClosed=true, rescueClosed=false.
		for range minuteLimit * 7 / 10 {
			if _, err := b.admitLocked(now, wireNormal); err != nil {
				t.Fatal(err)
			}
		}
		specClosed, rescueClosed, _ := b.pressure(now, time.Time{})
		if !specClosed || rescueClosed {
			t.Fatalf("at 945 expected specClosed=true rescueClosed=false, got %v/%v", specClosed, rescueClosed)
		}
		if _, err := b.admitLocked(now, wireSpec); !errors.Is(err, errSpecSuppressed) {
			t.Fatalf("wireSpec not suppressed at 945: %v", err)
		}
		if wait, err := b.admitLocked(now, wireRescue); wait != 0 || err != nil {
			t.Fatalf("wireRescue blocked in 945..1279 zone: wait=%v err=%v", wait, err)
		}

		// Fill up to 1280 (rescueMinuteLimit): rescueClosed=true, wireRescue suppressed, wireHead still admitted.
		for len(b.times) < rescueMinuteLimit {
			if _, err := b.admitLocked(now, wireNormal); err != nil {
				t.Fatal(err)
			}
		}
		specClosed, rescueClosed, _ = b.pressure(now, time.Time{})
		if !specClosed || !rescueClosed {
			t.Fatalf("at 1280 expected specClosed=true rescueClosed=true, got %v/%v", specClosed, rescueClosed)
		}
		if _, err := b.admitLocked(now, wireRescue); !errors.Is(err, errSpecSuppressed) {
			t.Fatalf("wireRescue not suppressed at 1280: %v", err)
		}
		if wait, err := b.admitLocked(now, wireHead); wait != 0 || err != nil {
			t.Fatalf("wireHead blocked at 1280 (<1350): wait=%v err=%v", wait, err)
		}

		// Scheduler check: with specClosed=true & rescueClosed=false, stalled frontier rescues,
		// while non-frontier and openingCopy stay closed; with rescueClosed=true, frontier does not rescue.
		r := newRig(t, defaults(), simLanes(10, 4))
		st := r.st
		for _, l := range st.lanes {
			l.reserved = false
			l.node.state = StateHealthy
			l.node.speed = 6 * MiB
			l.node.successes = 4
			l.rate = 6 * MiB
			l.lastBody = r.now
		}
		s := &schedSession{id: 1, size: 256 * MiB, opened: r.now.Add(-5 * time.Second), lastReady: r.now, ready: 100 * MiB, sent: 100 * MiB, next: 120 * MiB, generation: 1, target: 8}
		s.charged = make(map[int64]struct{})
		st.sessions[1] = s
		st.live = []*schedSession{s}

		pFront := &interval{span: Span{100 * MiB, 108 * MiB}, committed: 100 * MiB}
		pBack := &interval{span: Span{108 * MiB, 116 * MiB}, committed: 108 * MiB}
		s.parts = []*interval{pFront, pBack}
		var tmp []Effect
		aFront := st.start(s, pFront, st.lanes[0], false, false, &tmp)
		aFront.header = r.now.Add(-3 * time.Second)
		aFront.grant = 104 * MiB
		aFront.lastProgress = r.now.Add(-2 * time.Second)
		aFront.rate = 0.1 * MiB
		aBack := st.start(s, pBack, st.lanes[1], false, false, &tmp)
		aBack.header = r.now.Add(-3 * time.Second)
		aBack.grant = 112 * MiB
		aBack.lastProgress = r.now.Add(-2 * time.Second)
		aBack.rate = 0.1 * MiB

		st.specClosed = true
		st.rescueClosed = true
		var out []Effect
		st.watchAttempts(&out)
		if pFront.hasShadow() || pBack.hasShadow() {
			t.Fatalf("expected 0 rescues when rescueClosed=true (count>=1280)")
		}

		st.rescueClosed = false
		st.watchAttempts(&out)
		if !pFront.hasShadow() {
			t.Fatalf("expected unique frontier emergency rescue in 945..1279 zone")
		}
		if pBack.hasShadow() {
			t.Fatalf("non-frontier piece must stay suppressed when specClosed=true")
		}
	})
}

func TestIdleFreeOSMemory8sDebounce(t *testing.T) {
	origDelay := idleFreeDelay
	origFree := freeOSMemory
	defer func() {
		idleFreeDelay = origDelay
		freeOSMemory = origFree
	}()

	idleFreeDelay = 120 * time.Millisecond
	var freeCalls atomic.Int32
	freeOSMemory = func() { freeCalls.Add(1) }

	data := testPayload(int(SmallFile))
	up, _, closeUp := localUpstreams(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if span, ok := testServeRange(w, r, data); ok {
			_, _ = w.Write(data[span.Lo:span.Hi])
		}
	}), "h2")
	defer closeUp()
	ol := testOpenList(t, len(data), up.URL)
	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 4})
	testLanes(b, up.Client().Transport, 4)

	// Two back-to-back downloads within idleFreeDelay must NOT trigger FreeOSMemory between them.
	for i := range 2 {
		w := httptest.NewRecorder()
		b.ServeHTTP(w, httptest.NewRequest(http.MethodGet, "/debounce.bin", nil))
		if w.Code != 200 || w.Body.Len() != len(data) {
			t.Fatalf("dl %d failed: status=%d len=%d", i, w.Code, w.Body.Len())
		}
		if i == 0 {
			time.Sleep(40 * time.Millisecond)
			if freeCalls.Load() != 0 {
				t.Fatalf("FreeOSMemory fired prematurely during consecutive downloads: %d", freeCalls.Load())
			}
		}
	}
	// After genuine idle >= idleFreeDelay, FreeOSMemory fires exactly once.
	deadline := time.Now().Add(time.Second)
	for freeCalls.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(15 * time.Millisecond)
	}
	if got := freeCalls.Load(); got != 1 {
		t.Fatalf("expected FreeOSMemory to fire once after debounce window, got %d", got)
	}
}

func TestHasTrackIPv6H3AndOtherTrackFiltersInvalid(t *testing.T) {
	r := newRig(t, defaults(), []laneSpec{
		{ID: 1, IP: "10.0.0.1", Track: TrackTCPv4, InitiallyUp: true},
		{ID: 2, IP: "2001:db8::1", Track: TrackH3v6, InitiallyUp: true},
	})
	st := r.st
	if st.hasTrack(TrackH3v4) || !st.hasTrack(TrackH3v6) {
		t.Fatalf("hasTrack mismatch for IPv6-only H3: h3v4=%v h3v6=%v", st.hasTrack(TrackH3v4), st.hasTrack(TrackH3v6))
	}
	if !st.otherTrack(TrackTCPv4) {
		t.Fatal("expected otherTrack(TCP) to be true with healthy H3v6")
	}
	// Mark H3v6 invalid -> otherTrack(TCP) must return false.
	st.laneByID[2].invalid = true
	if st.otherTrack(TrackTCPv4) {
		t.Fatal("otherTrack(TCP) included invalid H3v6 lane")
	}
	// Clear invalid, quarantine H3v6 -> otherTrack(TCP) must still return false.
	st.laneByID[2].invalid = false
	st.laneByID[2].node.state = StateQuarantined
	if st.otherTrack(TrackTCPv4) {
		t.Fatal("otherTrack(TCP) included quarantined H3v6 lane")
	}
}

func TestV103TargetedFixes(t *testing.T) {
	t.Run("h3_only_prefix_8MiB_and_cruise_floor_4MiB", func(t *testing.T) {
		r := newRig(t, defaults(), simLanes(0, 16))
		st := r.st
		if got := st.startupPrefix(); got != 8*MiB {
			t.Fatalf("h3_only startupPrefix=%d MiB, want 8 MiB", got/MiB)
		}
		l := st.lanes[0]
		l.rate = 1.6 * MiB
		st.readers = 4
		st.readerTarget = 30
		s := &schedSession{id: 1, size: 2048 * MiB, attempts: 10, chunks: 10}
		if got := st.cruiseSize(l, s); got < 4*MiB {
			t.Fatalf("h3_only hot lane cruiseSize=%d MiB, want >= 4 MiB", got/MiB)
		}
	})

	t.Run("opening_head_piece_exempt_from_specClosed_below_rescueLimit", func(t *testing.T) {
		r := newRig(t, defaults(), simLanes(4, 4))
		st := r.st
		for _, l := range st.lanes {
			l.ready = true
			l.reserved = false
			l.node.state = StateHealthy
			if l.Track != TrackTCPv4 {
				l.warmPrimedAt = r.now
				l.warmRate = 4 * MiB
			}
		}
		s := &schedSession{id: 1, size: 256 * MiB, opened: r.now, generation: 1}
		pHead := &interval{span: Span{0, HeadSeed}}
		pNext := &interval{span: Span{HeadSeed, 2 * HeadSeed}}

		st.specClosed = true
		st.rescueClosed = false
		var out []Effect
		st.openingCopy(s, pNext, &out)
		if len(out) != 0 {
			t.Fatalf("non-head opening piece must stay closed under specClosed, got %d effects", len(out))
		}
		st.openingCopy(s, pHead, &out)
		if len(out) == 0 {
			t.Fatal("head piece (Lo==0) should still launch H3 head race when specClosed=true and rescueClosed=false")
		}

		// Under rescueClosed=true or active 403 cooldown, head race must stop.
		pHead2 := &interval{span: Span{0, HeadSeed}}
		st.rescueClosed = true
		out = nil
		st.openingCopy(s, pHead2, &out)
		if len(out) != 0 {
			t.Fatalf("head piece must stop when rescueClosed=true, got %d effects", len(out))
		}
		st.rescueClosed = false
		st.coolUntil = r.now.Add(5 * time.Second)
		st.openingCopy(s, pHead2, &out)
		if len(out) != 0 {
			t.Fatalf("head piece must stop during 403 cooldown, got %d effects", len(out))
		}
	})

	t.Run("early_slow_write_triggers_backpressure_across_hol_stall_and_clamps_budget", func(t *testing.T) {
		r := newRig(t, defaults(), simLanes(8, 0))
		st := r.st
		s := &schedSession{
			id: 1, size: 256 * MiB, opened: r.now,
			sent: 16 * MiB, ready: 17 * MiB, unique: 48 * MiB,
		}
		for range 10 {
			st.now = st.now.Add(30 * time.Millisecond)
			s.ready = s.sent + MiB
			st.consume(s, Event{
				Kind: evConsumer, At: st.now,
				To: s.sent + 256<<10, WritingSince: st.now.Add(-26 * time.Millisecond),
			}, new([]Effect))
		}
		if !s.backpressure {
			t.Fatalf("expected backpressure after sustained slow partial writes with unique-sent>=FirstReserve (slowWrites=%d dur=%v)", s.slowWrites, s.slowWriteDur)
		}
		if defaults().H2Stream != 3*MiB {
			t.Fatalf("expected H2Stream=3MiB, got %d", defaults().H2Stream)
		}
	})
}
