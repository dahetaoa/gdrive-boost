package main

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

func TestQuotaWindowAndHeadLifeline(t *testing.T) {
	// Same reason and Unix-seconds metadata shape as the captured 403, after
	// an unrelated detail. Do not depend on the external benchmark tree.
	body := "{\"error\":{\"details\":[{}, {\"reason\":\"RATE_LIMIT_EXCEEDED\",\"metadata\":{\"window_start_time\":\"1796455593\"}}]}}"
	resp := &http.Response{StatusCode: 403, Header: http.Header{}, Body: io.NopCloser(strings.NewReader(body))}
	r := classifyAttempt(validateUpstreamRange(resp, 0, 0, 1, nil), false)
	if r.Kind != resultRate || r.QuotaUntil.Unix() != 1796455659 {
		t.Fatal(r)
	}
	now := time.Now()
	b := requestBudget{burst: 150, rate: 20}
	until := now.Add(40 * time.Second)
	b.quotaRejected(now, 0, until)
	b.quotaRejected(now, 0, until)
	if !b.blockedUntil.Equal(until) {
		t.Fatal(b.blockedUntil, until)
	}
	at := now.Add(11 * time.Second)
	// Exact QuotaUntil <= 70s suppresses premature lifeline probes; waits cleanly for window end.
	if d, err := b.admitLocked(at, wireHead); d != until.Sub(at) || err != nil {
		t.Fatal(d, err)
	}
	if d, _ := b.admitLocked(at, wireNormal); d != until.Sub(at) {
		t.Fatal(d)
	}
	if _, err := b.admitLocked(at, wireSpec); !errors.Is(err, errSpecSuppressed) {
		t.Fatal(err)
	}
	if _, err := b.admitLocked(at, wireRescue); !errors.Is(err, errSpecSuppressed) {
		t.Fatal(err)
	}
	// Without exact QuotaUntil (only Retry-After), wireHead keeps 10s lifeline probe.
	noExact := requestBudget{burst: 150, rate: 20}
	noExact.quotaRejected(now, 40*time.Second, time.Time{})
	if d, err := noExact.admitLocked(at, wireHead); d != 0 || err != nil {
		t.Fatal(d, err)
	}
	if d, _ := noExact.admitLocked(at, wireHead); d != lifelineInterval {
		t.Fatal(d)
	}
	fallback := requestBudget{rate: 20, burst: 150}
	fallback.quotaRejected(now, 0, time.Time{})
	first := fallback.blockedUntil
	fallback.quotaRejected(now, 0, time.Time{})
	if fallback.blockedUntil != first {
		t.Fatal("duplicate reply multiplied delay")
	}
	fallback.quotaRejected(first, 0, time.Time{})
	if fallback.fallbackDelay != 10*time.Second {
		t.Fatal(fallback.fallbackDelay)
	}
}

func TestHeadPriorityAcrossSessions(t *testing.T) {
	priority := func(p wirePriority) func() wirePriority { return func() wirePriority { return p } }
	b := requestBudget{lastSession: 1, queue: []*wireTicket{{session: 2, priority: priority(wireSpec)}, {session: 3, priority: priority(wireNormal)}, {session: 1, priority: priority(wireHead)}}}
	for _, i := range []int{2, 1, 0} {
		if b.first() != b.queue[i] {
			t.Fatal(i)
		}
		b.queue = b.queue[:i]
	}
}

func TestHotAndColdWave(t *testing.T) {
	for _, hot := range []bool{false, true} {
		r := newRig(t, defaults(), simLanes(64, 32))
		for _, l := range r.st.lanes {
			if l.Track != TrackTCPv4 {
				l.lastBody = r.now.Add(-31 * time.Second)
				if hot {
					l.lastBody = r.now.Add(-20 * time.Second)
					l.openingRate = 4 * MiB
				}
			}
		}
		leases := starts(r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB}))
		s := r.st.sessions[1]
		if hot != s.trainedPrefix {
			t.Fatalf("hot=%v, trained=%v", hot, s.trainedPrefix)
		}
		var copies, bytes int
		var tcpEnd int64
		for _, q := range leases {
			l := r.st.laneByID[q.Lane]
			if l.Track == TrackTCPv4 && !q.Hedge && q.Span.Lo == tcpEnd {
				tcpEnd = q.Span.Hi
			}
			if l.Track != TrackTCPv4 && q.Span.Lo < openingFront {
				copies++
				bytes += int(q.Span.Len())
				if !q.Hedge || q.BodyProbe < int64(ReadBuffer) || (q.Span.Lo > 0 && q.BodyProbe != q.Span.Len()) {
					t.Fatal("QUIC qualified on headers", q)
				}
				if !hot && q.Span.Lo > 0 {
					t.Fatal("cold QUIC sprayed past head piece", q)
				}
			}
		}
		if tcpEnd < openingFront || copies == 0 || bytes > int(SmallFile+HeadSeed) || !hot && copies > 2 {
			t.Fatal(tcpEnd, copies, bytes)
		}
	}
}

func TestOpeningTailDelay(t *testing.T) {
	tun := defaults()
	tun.TailDelay = 150 * time.Millisecond
	r := newRig(t, tun, simLanes(64, 32))
	r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})
	s := r.st.sessions[1]
	if s.next != openingFront {
		t.Fatal(s.next)
	}
	r.advance(149 * time.Millisecond)
	r.step(Event{Kind: evTick})
	if s.next != openingFront {
		t.Fatal(s.next)
	}
	r.advance(time.Millisecond)
	if len(starts(r.step(Event{Kind: evTick}))) == 0 || s.next <= openingFront {
		t.Fatal("tail did not start")
	}
}

func TestOpeningBodyRaceAcrossPrefix(t *testing.T) {
	for _, track := range []TrackKind{TrackTCPv4, TrackH3v4} {
		r := newRig(t, defaults(), simLanes(4, 4))
		st := r.st
		s := &schedSession{id: 1, size: 128 * MiB, unique: 48 * MiB}
		st.sessions[1] = s
		p := &interval{span: Span{56 * MiB, 60 * MiB}, committed: 56 * MiB}
		var owner *schedLane
		for _, l := range st.lanes {
			if l.Track == track && owner == nil {
				owner = l
			} else {
				l.lastBody = r.now
				l.rate = 8 * MiB
			}
		}
		var effects []Effect
		a := st.start(s, p, owner, false, false, &effects)
		a.header = r.now
		a.lastProgress = r.now
		a.grant = a.stop
		st.now = r.now.Add(450 * time.Millisecond)
		if !st.repairOpening(s, a, &effects) {
			t.Fatal(track)
		}
		copy := st.attempts[p.shadow]
		if copy.lease.BodyProbe == 0 || copy.lane == owner || !st.freshBody(copy.lane) || a.canceled || p.owner != a.lease.ID {
			t.Fatal("repair did not race a real body")
		}
	}
}

func TestMemorySkipsSlowPrefixAfterRestart(t *testing.T) {
	now := time.Now()
	file := filepath.Join(t.TempDir(), "state", "nodes.json")
	rows := simLanes(45, 2)
	r := newRig(t, defaults(), rows)
	l := r.st.lanes[0]
	l.lastBody = now
	l.rate = MiB / 2
	if err := saveNodeMemory(file, r.st.memory(), now); err != nil {
		t.Fatal(err)
	}
	hints := loadNodeMemory(file, now)
	if len(hints) != 1 || len(loadNodeMemory(file, now.Add(13*time.Hour))) != 0 {
		t.Fatal(hints)
	}
	m := hints[nodeKey{l.Track, l.IP}]
	rows[0].Hint, rows[0].HintAt = m.Rate, m.At
	r = newRig(t, defaults(), rows)
	r.now = now
	r.st.laneByID[l.ID].reserved = false
	for _, q := range starts(r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})) {
		if q.Span.Lo < openingFront && q.Lane == l.ID {
			t.Fatal("remembered slow TCP in prefix", q)
		}
	}
}

func TestReleaseThrough256MiB(t *testing.T) {
	r := newRig(t, defaults(), nil)
	st := r.st
	st.capRate = 20 * MiB
	s := &schedSession{size: 1 << 30, unique: 500 * MiB, opened: r.now.Add(-time.Minute)}
	for _, sent := range []int64{1, 16 * MiB, 64 * MiB, 256*MiB - 1} {
		s.sent, s.ready = sent, sent+1
		st.advanceDelivery(s)
		if s.sendLimit != s.ready {
			t.Fatal(sent)
		}
	}
}

func TestWarmPeriodModesAndPublicAccounting(t *testing.T) {
	r := newRig(t, defaults(), simLanes(0, 1))
	st := r.st
	st.tun.H3WarmBytes = 512 << 10
	st.idleSince = st.now
	l := st.lanes[0]
	st.now = st.now.Add(4 * time.Minute)
	if st.warmBytes(l) != 512<<10 {
		t.Fatal("warm period ended early")
	}
	st.now = st.now.Add(time.Minute)
	if st.warmBytes(l) != 0 {
		t.Fatalf("expected strictly 0 warmBytes past WarmFor, got %d", st.warmBytes(l))
	}
	st.tun.WarmFor = -time.Second
	if st.warmBytes(l) != 512<<10 {
		t.Fatal("always-on is cold")
	}
	st.tun.WarmFor = 0
	if st.warmBytes(l) != 0 {
		t.Fatal("disabled is warm")
	}
	b := &requestBudget{rate: 20, burst: 1, blockedUntil: time.Now().Add(time.Minute)}
	w := &wireLane{budget: b, tun: defaults(), testTransport: probeTransportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 200, Body: io.NopCloser(strings.NewReader("discovery"))}, nil
	})}
	if n, _, err := w.primeWindow(context.Background(), 9, 1); n != 9 || err != nil {
		t.Fatal(n, err)
	}
	if all, warm, peak := b.counts(); all != 1 || warm != 1 || peak != 0 || b.minuteHighWater() != 0 {
		t.Fatal(all, warm, peak)
	}
}

func TestColdHeadPrimesFirstGetAndRecentRefresh(t *testing.T) {
	data := testPayload(128 << 10)
	up, _, closeUp := localUpstreams(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if span, ok := testServeRange(w, r, data); ok {
			_, _ = w.Write(data[span.Lo:span.Hi])
		}
	}), "h2")
	defer closeUp()
	ol := testOpenList(t, len(data), up.URL)
	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 2})
	testLanes(b, up.Client().Transport, 2)
	const path = "/cold-file"
	w := httptest.NewRecorder()
	b.ServeHTTP(w, httptest.NewRequest(http.MethodHead, path, nil))
	b.background.Wait()
	if w.Code != 200 {
		t.Fatal(w.Code)
	}
	_, hit, err := b.getLinkHit(context.Background(), path, false)
	if !hit || err != nil {
		t.Fatal(hit, err)
	}
	w = httptest.NewRecorder()
	b.ServeHTTP(w, httptest.NewRequest(http.MethodGet, path, nil))
	if w.Code != 200 || !bytes.Equal(w.Body.Bytes(), data) {
		t.Fatal(w.Code, w.Body.Len())
	}
	now := time.Now()
	b.linkCache.mu.Lock()
	saved := b.linkCache.entries[path]
	saved.LastAccess = now.Add(-25 * time.Minute)
	saved.ExpiresAt = now.Add(time.Minute)
	b.linkCache.entries[path] = saved
	idle := saved
	idle.LastAccess = now.Add(-time.Hour)
	b.linkCache.entries["/idle"] = idle
	b.linkCache.mu.Unlock()
	b.refreshRecentLinks(now)
	b.background.Wait()
	b.linkCache.mu.Lock()
	defer b.linkCache.mu.Unlock()
	if fresh := b.linkCache.entries[path]; fresh.ExpiresAt.Before(now.Add(30*time.Minute)) || !fresh.LastAccess.Equal(saved.LastAccess) || !b.linkCache.entries["/idle"].ExpiresAt.Equal(idle.ExpiresAt) {
		t.Fatal("refresh ignored TTL or renewed idle interest")
	}
}
