package main

import (
	"bytes"
	"crypto/sha256"
	"crypto/tls"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"path/filepath"
	"sync/atomic"
	"testing"
	"time"
)

// Problem 3 reproduction:
// One TCP endpoint (127.0.0.3) hangs inside real TCP+TLS connection setup (never
// completes TLS or sends headers, reproducing St="Q" on 34.150.39.53). A 16 MiB
// small-file download must hedge the hung range instead of waiting out the 4s
// DialTimeout, record the failure into node scoring and node-memory.json, and
// skip/demote that node on a subsequent download after restart.
func TestHungHeaderAndDialRescuedAndRemembered(t *testing.T) {
	var badDials atomic.Int64
	blackholeLn, err := net.Listen("tcp4", "127.0.0.3:0")
	if err != nil {
		t.Fatal(err)
	}
	defer blackholeLn.Close()
	port := hostPortOr443(blackholeLn.Addr().String())
	blackholeDone := make(chan struct{})
	defer close(blackholeDone)
	go func() {
		for {
			c, err := blackholeLn.Accept()
			if err != nil {
				return
			}
			badDials.Add(1)
			go func(conn net.Conn) {
				<-blackholeDone
				_ = conn.Close()
			}(c)
		}
	}()

	data := testPayload(16 * MiB)
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/generate_204" {
			w.WriteHeader(204)
			return
		}
		if r.URL.Path != "/drive/v3/files/fixture" {
			http.Error(w, "path disabled", http.StatusNotFound)
			return
		}
		if span, ok := testServeRange(w, r, data); ok {
			_, _ = w.Write(data[span.Lo:span.Hi])
		}
	})
	goodSrv, tc, closeGood := localUpstreams(t, handler, "h2")
	defer closeGood()

	goodIPs := []string{"127.0.0.2", "127.0.0.4", "127.0.0.5", "127.0.0.6", "127.0.0.7"}
	for _, ip := range goodIPs {
		ln, err := net.Listen("tcp4", net.JoinHostPort(ip, port))
		if err != nil {
			t.Fatal(err)
		}
		defer ln.Close()
		tln := tls.NewListener(ln, goodSrv.TLS)
		go func() { _ = goodSrv.Config.Serve(tln) }()
	}

	memFile := filepath.Join(t.TempDir(), "node-memory.json")
	allIPs := []string{"127.0.0.2", "127.0.0.3", "127.0.0.4", "127.0.0.5", "127.0.0.6", "127.0.0.7"}
	runOnce := func(loadHints bool, rangeHdr string, want []byte) time.Duration {
		ol := testOpenList(t, len(data), "https://example.com:"+port+"/drive/v3/files/fixture?alt=media")
		b := makeTestBooster(t, Config{
			NodeMemory:  memFile,
			OpenListAPI: ol.URL,
			TCPWorkers:  12,
			StallAbort:  8 * time.Second,
			PerfLog:     PerfLogConfig{Enabled: true},
		})
		hints := map[nodeKey]nodeMemo{}
		if loadHints {
			hints = loadNodeMemory(memFile, time.Now())
		}
		eps := make(map[string]*laneEndpoint)
		var lanes []*wireLane
		for i := range 12 {
			ip := allIPs[i%len(allIPs)]
			ep := eps[ip]
			if ep == nil {
				ep = newLaneEndpoint(nil, tc)
				eps[ip] = ep
			}
			h := hints[nodeKey{TrackTCPv4, ip}]
			lanes = append(lanes, &wireLane{
				laneSpec: laneSpec{ID: uint64(i + 1), IP: ip, Track: TrackTCPv4, InitiallyUp: true, Hint: h.Rate, HintAt: h.At},
				endpoint: ep,
				tun:      b.tun,
			})
		}
		b.setLanes(lanes)
		boost := httptest.NewServer(b)
		req, _ := http.NewRequest(http.MethodGet, boost.URL+"/fixture.bin", nil)
		if rangeHdr != "" {
			req.Header.Set("Range", rangeHdr)
		}
		t0 := time.Now()
		resp, err := (&http.Client{Timeout: 10 * time.Second}).Do(req)
		if err != nil {
			boost.Close()
			b.Close()
			t.Fatal(err)
		}
		got, err := io.ReadAll(resp.Body)
		resp.Body.Close()
		elapsed := time.Since(t0)
		boost.Close()
		b.Close()
		if err != nil || len(got) != len(want) {
			t.Fatalf("len=%d want=%d err=%v", len(got), len(want), err)
		}
		wantSum := sha256.Sum256(want)
		if sum := sha256.Sum256(got); !bytes.Equal(sum[:], wantSum[:]) {
			t.Fatal("sha256 mismatch")
		}
		return elapsed
	}

	firstElapsed := runOnce(false, "", data)
	t.Logf("first 16MiB with hung node: %v (badDials=%d)", firstElapsed, badDials.Load())
	if badDials.Load() == 0 {
		t.Fatal("expected hung node to be dialed on cold run")
	}
	if firstElapsed >= 3200*time.Millisecond {
		t.Fatalf("hung dial/header blocked small download until DialTimeout: %v", firstElapsed)
	}

	hints := loadNodeMemory(memFile, time.Now())
	badMemo, ok := hints[nodeKey{TrackTCPv4, "127.0.0.3"}]
	if !ok || badMemo.Rate >= TCPRate {
		t.Fatalf("hung node not persisted as slow in node-memory.json: ok=%v memo=%+v", ok, badMemo)
	}

	dialsBeforeRestart := badDials.Load()
	secondElapsed := runOnce(true, "bytes=4194304-", data[4*MiB:])
	t.Logf("seek after restart: %v (extraBadDials=%d)", secondElapsed, badDials.Load()-dialsBeforeRestart)
	if badDials.Load() != dialsBeforeRestart {
		t.Fatalf("remembered hung node was dialed again after restart: +%d", badDials.Load()-dialsBeforeRestart)
	}
}

// Problem 4 reproduction:
// In H3-only mode (0 TCP lanes, 32 H3 lanes capped at 4 MiB/s each on a 100 MiB/s
// line), readerTarget must be computed from measured H3 lane rates rather than
// staying 0 and starving 14+ streams in permit-paused state.
func TestH3OnlyComputesReaderTarget(t *testing.T) {
	tun := defaults()
	tun.H3Header = 400 * time.Millisecond
	s := newSim(t, tun, simLanes(0, 32))
	s.state.lim = schedLimits{slots: 64, specs: 16, softTCP: 0, softH4: 16, softH6: 16}
	s.capacity = 100 * MiB
	s.exact = true
	s.header = func(_ *sim, _ *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		return 400 * time.Millisecond, resultOK, 0
	}
	s.speed = func(s *sim, _ *fakeAttempt) float64 {
		active := 0
		for _, o := range s.attempts {
			if o.needsNetwork() {
				active++
			}
		}
		return min(4*MiB, s.capacity/float64(max(1, active)))
	}
	s.open(1, 512*MiB, false)
	var maxTarget int
	var startAt, endAt time.Duration
	for !s.sessions[1].closed && s.now.Sub(s.epoch) < 30*time.Second {
		s.tick()
		maxTarget = max(maxTarget, s.state.readerTarget)
		sent := s.sessions[1].sent
		if sent >= 64*MiB && startAt == 0 {
			startAt = s.now.Sub(s.epoch)
		}
		if sent >= 448*MiB && endAt == 0 {
			endAt = s.now.Sub(s.epoch)
		}
	}
	if endAt <= startAt {
		t.Fatalf("h3_only did not reach 448 MiB in time: sent=%d", s.sessions[1].sent/MiB)
	}
	steadyMiBs := 384.0 / (endAt - startAt).Seconds()
	t.Logf("h3_only maxReaderTarget=%d steady=%.1f MiB/s", maxTarget, steadyMiBs)
	if maxTarget == 0 || steadyMiBs < 75 {
		t.Fatalf("h3_only starved readers: maxReaderTarget=%d steady=%.1f MiB/s", maxTarget, steadyMiBs)
	}
	s.run(10 * time.Second)
}
