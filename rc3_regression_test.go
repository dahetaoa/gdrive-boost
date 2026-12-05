package main

import (
	"bytes"
	"crypto/sha256"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"
)

// Problem 1 reproduction:
// (a) After >30s idle (as in ABBA single-stream rounds r2/r6/r8), one TCP node
// crawls on 2 MiB prefix pieces while healthy TCP lanes finish their prefix
// ranges and immediately park on distant steady-state ranges; the prefix must
// still be rescued promptly so Ready reaches 64 MiB well within 5s with almost
// no unshadowed stalled head time.
// (b) Within the same download, once a TCP node stalls a prefix piece, it must
// not be assigned to later prefix pieces.
func TestPrefixSlowTCPNodeRescuedAndSkipped(t *testing.T) {
	t.Run("idle_pool_parked_peers", func(t *testing.T) {
		tun := defaults()
		roster := simLanes(64, 16)
		for i := 0; i < 64; i++ {
			roster[i].IP = roster[i%14].IP
		}
		badIP := roster[5].IP
		s := newSim(t, tun, roster)
		s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
		s.capacity = 120 * MiB
		s.state.capRate = s.capacity
		s.state.capFill = 4
		for _, l := range s.state.lanes {
			l.lastBody = s.now.Add(-time.Minute)
			if l.Track == TrackTCPv4 {
				l.rate = 6 * MiB
				if l.ID%14 >= 10 {
					l.rate = 1.5 * MiB
				}
			}
		}
		s.state.measureFreight()
		s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			if a.track == TrackTCPv4 {
				return time.Second, resultOK, 0
			}
			return 450 * time.Millisecond, resultOK, 0
		}
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			if a.track == TrackTCPv4 && s.lanes[a.lease.Lane].IP == badIP {
				return .025 * MiB
			}
			if a.track != TrackTCPv4 {
				return .2 * MiB
			}
			return 8 * MiB
		}
		s.open(1, 2048*MiB, false)
		var t64, unshadowedStall time.Duration
		for s.now.Sub(s.epoch) < 35*time.Second && t64 == 0 && !s.sessions[1].closed {
			s.tick()
			st := s.state
			sess := st.sessions[1]
			if sess == nil {
				break
			}
			if sess.ready >= openingFront {
				t64 = s.now.Sub(s.epoch)
				break
			}
			if len(sess.parts) > 0 {
				p0 := sess.parts[0]
				a := st.attempts[p0.owner]
				if p0.shadow == 0 && a != nil && !a.header.IsZero() && a.grant > a.commit {
					elapsed := st.now.Sub(a.header) - a.paused
					if elapsed >= 2*RateSample && (st.now.Sub(a.lastProgress) >= RateSample || float64(a.commit-a.lease.Span.Lo)/elapsed.Seconds() < MiB) {
						unshadowedStall += Check
					}
				}
			}
		}
		t.Logf("t64=%v unshadowedStall=%v", t64, unshadowedStall)
		if t64 == 0 || t64 > 5*time.Second || unshadowedStall > 500*time.Millisecond {
			t.Fatalf("prefix stalled on poison TCP node: t64=%v unshadowedStall=%v", t64, unshadowedStall)
		}
		s.run(30 * time.Second)
	})

	t.Run("same_download_skips_stalled_prefix_node", func(t *testing.T) {
		tun := defaults()
		tun.RequestBurst = 8
		roster := simLanes(16, 0)
		for i := 0; i < 16; i++ {
			roster[i].IP = roster[i%4].IP
		}
		badIP := roster[0].IP
		s := newSim(t, tun, roster)
		s.state.lim = schedLimits{slots: 32, specs: 8, softTCP: 8}
		s.capacity = 80 * MiB
		s.header = func(_ *sim, _ *fakeAttempt) (time.Duration, resultKind, time.Duration) {
			return 300 * time.Millisecond, resultOK, 0
		}
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			if s.lanes[a.lease.Lane].IP == badIP {
				return .04 * MiB
			}
			return 10 * MiB
		}
		s.open(1, 128*MiB, false)
		var rescueSeenAt time.Time
		for s.now.Sub(s.epoch) < 20*time.Second && !s.sessions[1].closed {
			s.tick()
			if rescueSeenAt.IsZero() {
				for _, w := range s.startLog {
					if w.lease.Hedge && w.lease.Span.Lo < openingFront {
						rescueSeenAt = w.at
						break
					}
				}
			}
		}
		if rescueSeenAt.IsZero() {
			t.Fatal("expected prefix rescue on slow TCP node")
		}
		for _, w := range s.startLog {
			if w.at.After(rescueSeenAt) && w.lease.Span.Lo < openingFront && s.lanes[w.lease.Lane].IP == badIP {
				t.Fatalf("stalled prefix node %s assigned again at %v for span %+v", badIP, w.at.Sub(s.epoch), w.lease.Span)
			}
		}
		s.run(5 * time.Second)
	})

	t.Run("second_rescue_after_slow_takeover", func(t *testing.T) {
		tun := defaults()
		roster := simLanes(12, 0)
		s := newSim(t, tun, roster)
		s.capacity = 80 * MiB
		for _, l := range s.state.lanes {
			l.lastBody = s.now
			l.rate = 8 * MiB
		}
		var firstShadow uint64
		s.speed = func(_ *sim, a *fakeAttempt) float64 {
			if a.lease.Span.Lo == 512<<10 && !a.lease.Hedge {
				return .04 * MiB
			}
			if a.lease.Hedge && a.lease.Span.Lo < 2*MiB && (firstShadow == 0 || firstShadow == a.lease.ID) {
				firstShadow = a.lease.ID
				if !a.opened {
					return 8 * MiB // qualifies probe quickly, then crawls after takeover (as in r1 at 16 MiB)
				}
				return .25 * MiB
			}
			return 10 * MiB
		}
		s.open(1, 64*MiB, false)
		var t16 time.Duration
		for s.now.Sub(s.epoch) < 10*time.Second && t16 == 0 && !s.sessions[1].closed {
			s.tick()
			if s.sessions[1].snapshot.Ready >= 16*MiB {
				t16 = s.now.Sub(s.epoch)
			}
		}
		if t16 == 0 || t16 > 2500*time.Millisecond {
			t.Fatalf("crawling replacement held prefix without second rescue: t16=%v", t16)
		}
		s.run(10 * time.Second)
	})
}

// Problem 2 reproduction:
// Local HTTPS/H2 upstream delays the last 32 KiB of every non-final Range
// response by 1.2s. With tail padding + discard, non-final chunks reach their
// logical stop before the delayed tail, complete without stalling delivery, do
// not extend past EOF, and account the surplus bytes in multi-read metrics.
func TestDelayedRangeTailDoesNotStallDelivery(t *testing.T) {
	data := testPayload(8 * MiB)
	want := sha256.Sum256(data)
	var mu sync.Mutex
	var spans []Span
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/generate_204" {
			w.WriteHeader(204)
			return
		}
		if strings.HasPrefix(r.URL.Path, "/download/") {
			http.Error(w, "path disabled", http.StatusNotFound)
			return
		}
		span, ok := testServeRange(w, r, data)
		if !ok {
			return
		}
		mu.Lock()
		spans = append(spans, span)
		mu.Unlock()
		rc := http.NewResponseController(w)
		if span.Hi < int64(len(data)) && span.Len() > 64<<10 {
			cut := span.Hi - (32 << 10)
			if _, err := w.Write(data[span.Lo:cut]); err != nil {
				return
			}
			_ = rc.Flush()
			select {
			case <-time.After(1200 * time.Millisecond):
			case <-r.Context().Done():
				return
			}
			_, _ = w.Write(data[cut:span.Hi])
			return
		}
		_, _ = w.Write(data[span.Lo:span.Hi])
	})
	server, tc, closeTCP := localUpstreams(t, handler, "h2")
	defer closeTCP()
	ol := testOpenList(t, len(data), server.URL+"/drive/v3/files/fixture?alt=media")
	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 10, StallAbort: 5 * time.Second, PerfLog: PerfLogConfig{Enabled: true}})
	localhostTestLanes(b, tc, false, 10)
	boost := httptest.NewServer(b)
	defer boost.Close()

	t0 := time.Now()
	resp, err := (&http.Client{Timeout: 10 * time.Second}).Get(boost.URL + "/fixture.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	elapsed := time.Since(t0)
	if err != nil || len(got) != len(data) {
		t.Fatalf("download len=%d err=%v", len(got), err)
	}
	if sum := sha256.Sum256(got); !bytes.Equal(sum[:], want[:]) {
		t.Fatal("payload sha256 mismatch")
	}
	if elapsed >= 900*time.Millisecond {
		t.Fatalf("delayed range tail stalled delivery: elapsed=%v", elapsed)
	}
	b.metricsMu.Lock()
	var m DownloadMetrics
	if len(b.recentMetrics) > 0 {
		m = b.recentMetrics[len(b.recentMetrics)-1]
	}
	b.metricsMu.Unlock()
	if m.UpstreamReadMiB <= m.UniqueMiB || m.DiscardedDupMiB <= 0 {
		t.Fatalf("expected tail overread to be accounted in metrics: up=%.2f unique=%.2f dup=%.2f", m.UpstreamReadMiB, m.UniqueMiB, m.DiscardedDupMiB)
	}
	mu.Lock()
	var sawEOF bool
	for _, sp := range spans {
		if sp.Hi > int64(len(data)) {
			mu.Unlock()
			t.Fatalf("range extended beyond EOF: %+v > %d", sp, len(data))
		}
		if sp.Hi == int64(len(data)) {
			sawEOF = true
		}
	}
	mu.Unlock()
	if !sawEOF {
		t.Fatal("missing final range ending at EOF")
	}
	boost.Close()
	assertRuntimeReleased(t, b)
}
