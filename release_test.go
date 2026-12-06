package main

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"

	"sync/atomic"
	"testing"
	"time"
)

func TestBootstrapReserveDuringArrivalWave(t *testing.T) {
	st := newSchedState(defaults(), schedLimits{})
	st.now = time.Unix(10, 0)
	s := &schedSession{size: 32 * MiB}
	st.live = []*schedSession{s, {size: 32 * MiB, authBlocked: true}, {size: 32 * MiB, errStatus: 500}, {size: 32 * MiB, detached: true}}
	if n := st.startReserve(s, 64*MiB); n != 0 {
		t.Fatalf("reserved %d for self/inactive peers", n)
	}
	for i := 0; i < 60; i++ {
		st.live = append(st.live, &schedSession{size: 32 * MiB})
	}
	st.backed = 48 * MiB
	if n := st.startReserve(s, 64*MiB); n != 8*MiB {
		t.Fatalf("reserved %d of 16 MiB free", n)
	}
	if n := st.startReserve(s, 40*MiB); n != 0 {
		t.Fatalf("negative free room reserved %d", n)
	}
}

func TestStagingQuota(t *testing.T) {
	d := &schedulerRuntime{st: newSchedState(defaults(), schedLimits{})}
	d.st.tun.Resident, d.st.tun.GlobalResident = 16*MiB, 24*MiB
	a, b := new(downloadSession), new(downloadSession)
	c := d.chargeStaging(a, 2*MiB)
	if c == nil || d.chargeStaging(a, 1) != nil {
		t.Fatal("session limit")
	}
	c2 := d.chargeStaging(b, MiB)
	if c2 == nil || d.chargeStaging(b, 1) != nil {
		t.Fatal("global limit")
	}
	c.release()
	c2.release()
	if d.staging.used != 0 || a.stagingUsed != 0 || b.stagingUsed != 0 || a.stagingPeak.Load() != 2*MiB {
		t.Fatal("staging charge leaked")
	}
}

func TestIfRangeRechecksSameSizeReplacement(t *testing.T) {
	var version atomic.Int32
	var metadata, links atomic.Int32
	mux := http.NewServeMux()
	up := httptest.NewTLSServer(mux)
	defer up.Close()
	mux.HandleFunc("/api/fs/get", func(w http.ResponseWriter, r *http.Request) {
		metadata.Add(1)
		json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]any{"name": "f", "size": 16, "hash_info": map[string]string{"sha256": fmt.Sprint(version.Load())}}})
	})
	mux.HandleFunc("/api/fs/link", func(w http.ResponseWriter, r *http.Request) {
		links.Add(1)
		json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": map[string]string{"url": fmt.Sprintf("%s/raw/%d", up.URL, version.Load())}})
	})
	mux.HandleFunc("/raw/", func(w http.ResponseWriter, r *http.Request) {
		payload := bytes.Repeat([]byte(r.URL.Path[len("/raw/"):]), 16)
		span, ok := testServeRange(w, r, payload)
		if ok {
			w.Write(payload[span.Lo:span.Hi])
		}
	})
	b := makeTestBooster(t, Config{OpenListAPI: up.URL, TCPWorkers: 4})
	b.apiClient = up.Client()
	testLanes(b, up.Client().Transport, 4)
	req := httptest.NewRequest("GET", "/f", nil)
	old := httptest.NewRecorder()
	b.ServeHTTP(old, req)
	version.Store(1)
	req = httptest.NewRequest("GET", "/f", nil)
	req.Header.Set("Range", "bytes=8-")
	req.Header.Set("If-Range", old.Header().Get("ETag"))
	out := httptest.NewRecorder()
	b.ServeHTTP(out, req)
	if out.Code != 200 || out.Header().Get("ETag") != `"1"` || out.Body.String() != string(bytes.Repeat([]byte("1"), 16)) || metadata.Load() != 2 || links.Load() != 2 {
		t.Fatalf("served old revision: status=%d tag=%s, meta/link=%d/%d", out.Code, out.Header().Get("ETag"), metadata.Load(), links.Load())
	}
}

func TestDownstreamPauseOutlivesUpstreamTimeout(t *testing.T) {
	data := testPayload(8 * MiB)
	up, _, closeUp := localUpstreams(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if span, ok := testServeRange(w, r, data); ok {
			w.Write(data[span.Lo:span.Hi])
		}
	}), "h2")
	defer closeUp()
	ol := testOpenList(t, len(data), up.URL)
	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 4, StallAbort: 300 * time.Millisecond})
	testLanes(b, up.Client().Transport, 4)
	srv := httptest.NewUnstartedServer(b)
	srv.Config.ConnState = func(c net.Conn, state http.ConnState) {
		if state == http.StateNew {
			if tcp, ok := c.(*net.TCPConn); ok {
				tcp.SetWriteBuffer(64 << 10)
			}
		}
	}
	srv.Start()
	defer srv.Close()
	resp, err := srv.Client().Get(srv.URL + "/f")
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	if _, err = io.ReadFull(resp.Body, make([]byte, 1)); err != nil {
		t.Fatal(err)
	}
	time.Sleep(900 * time.Millisecond)
	body, err := io.ReadAll(resp.Body)
	if err != nil || !bytes.Equal(body, data[1:]) {
		t.Fatalf("resume %d/%d: %v", len(body), len(data)-1, err)
	}
}

func TestSingleLaneRateCeilingCanFillSharedLine(t *testing.T) {
	tun := defaults()
	capacity := float64(24 * MiB)
	rate, _, _, _, _ := astraSim(t, tun, 48, 0, capacity, 384*MiB, func(s *sim) {
		s.exact = false
		s.speed = func(_ *sim, _ *fakeAttempt) float64 { return 1.5 * MiB }
	})
	if rate < .80*capacity/MiB {
		t.Fatalf("stuck at %.2f MiB/s with 48 available lanes", rate)
	}
	t.Logf("capped lanes delivered %.2f MiB/s", rate)
}

func TestLateHeadersHedgedWithBufferedPrefix(t *testing.T) {
	tun := defaults()
	r := newRig(t, tun, simLanes(48, 0))
	r.step(Event{Kind: evOpen, Session: 1, Size: 1 << 30})
	st := r.st
	s := st.sessions[1]
	var part *interval
	for _, p := range s.parts {
		if p.span.Lo >= 16*MiB && p.owner != 0 && p.shadow == 0 {
			part = p
			break
		}
	}
	if part == nil {
		t.Fatal("missing mid-window interval")
	}
	for _, p := range s.parts {
		if p == part {
			break
		}
		p.committed = p.span.Hi
	}
	s.ready, s.sent = part.span.Lo, part.span.Lo-6*MiB
	st.capRate = 128 * MiB
	s.opened = r.now.Add(-time.Minute)
	owner := st.attempts[part.owner]
	owner.started = r.now.Add(-3 * time.Second)
	for _, l := range st.lanes {
		if l.IP != owner.lane.IP && !l.busy() {
			l.warmBusy = false
			l.ready = true
			l.rate = 16 * MiB
			l.lastBody = r.now
		}
	}
	st.tokens = 20
	var out []Effect
	st.watchAttempts(&out)
	if part.shadow == 0 {
		t.Fatal("buffered contiguous bytes hid an overdue header")
	}
}

func TestRateLimitedSingleTokenStillDispatches(t *testing.T) {
	tun := defaults()
	r := newRig(t, tun, simLanes(8, 0))
	st := r.st
	st.reqRate = st.tun.MinReqRate
	st.tokens = 1
	r.step(Event{Kind: evOpen, Session: 1, Size: 64 * MiB})
	s := st.sessions[1]
	// Use the normal dispatch path with a nonempty assigned prefix; reserve
	// an arrival token only when the bucket can actually refill above one.
	s.parts[0].hedged = true
	st.tokens = 1
	var out []Effect
	if !st.dispatchOne(s, 1, &out) {
		t.Fatal("one-token backoff cannot dispatch next range")
	}
}

func TestReadHorizonTracksNetworkAndExpansion(t *testing.T) {
	st := newSchedState(defaults(), schedLimits{})
	st.now = time.Unix(10, 0)
	st.capRate = 80 * MiB
	s := &schedSession{size: 512 * MiB, target: 16, activeTCP: 1, opened: st.now.Add(-time.Minute)}
	st.headers[trackIndex(TrackTCPv4)] = 400 * time.Millisecond
	small := st.readAhead(s, 1)
	st.headers[trackIndex(TrackTCPv4)] = 800 * time.Millisecond
	if st.readAhead(s, 1) != 2*small {
		t.Fatal("horizon failed to follow measured header time")
	}
	st.readScale = 2
	if st.readAhead(s, 1) != 4*small {
		t.Fatal("adaptive gain was bypassed")
	}
}

func TestManySimultaneousOpensOnSmallHost(t *testing.T) {
	tun := defaults()
	tun.GlobalResident, tun.Resident = SmallGlobal, SmallResident
	tun.StartupSlots, tun.StartupH3 = SmallStartup, 4
	s := newSim(t, tun, simLanes(16, 8))
	for id := uint64(1); id <= 32; id++ {
		s.open(id, 8*MiB, false)
	}
	s.run(90 * time.Second)
}

func TestFirstTimedOutFrontierImmediatelyChangesPeer(t *testing.T) {
	tun := defaults()
	st := newSchedState(tun, schedLimits{slots: 8, specs: 2, softTCP: 8})
	st.now = time.Unix(100, 0)
	var out []Effect
	st.roster(simLanes(3, 0))
	s := &schedSession{id: 1, size: 4 * MiB, generation: 1}
	st.sessions[s.id] = s
	p := &interval{span: Span{0, s.size}}
	s.parts = []*interval{p}
	a := st.start(s, p, st.lanes[0], false, false, &out)
	a.phaseTimeout = true
	st.finishAttempt(a, Event{Kind: evTerminal, At: st.now, To: 0, Result: attemptResult{Kind: resultCanceled}}, &out)
	if p.retryAt.After(st.now) || p.retries != 1 {
		t.Fatalf("first alternate delayed: %+v", p)
	}
	second := st.start(s, p, st.lanes[1], false, false, &out)
	second.phaseTimeout = true
	st.finishAttempt(second, Event{Kind: evTerminal, At: st.now, Result: attemptResult{Kind: resultCanceled}}, &out)
	if !p.retryAt.After(st.now) {
		t.Fatal("repeated timeout failed to back off")
	}
}

func TestIdleH3PrimingStopsWithDemandOrInactivity(t *testing.T) {
	tun := defaults()
	tun.H3WarmBytes = 512 << 10
	state := newSchedState(tun, schedLimits{slots: 32, softH4: 4, softH6: 4})
	state.now = time.Unix(10, 0)
	state.started = state.now
	state.roster(simLanes(0, 4))
	count := func() int {
		for _, l := range state.lanes {
			l.warmBusy = false
			l.nextWarm = time.Time{}
		}
		var effects []Effect
		state.warm(&effects)
		n := 0
		for _, e := range effects {
			if e.Kind == efWarm && e.WarmBytes > 0 {
				n++
			}
		}
		return n
	}
	if n := count(); n != 4 {
		t.Fatalf("expected one initial probe per lane, got %d", n)
	}
	state.live = []*schedSession{{id: 1, size: 32 * MiB}}
	if count() != 0 {
		t.Fatal("primed a body while serving data")
	}
	state.live = nil
	state.now = state.now.Add(tun.WarmFor)
	var longEffects []Effect
	for _, l := range state.lanes {
		l.warmBusy = false
		l.nextWarm = time.Time{}
	}
	state.warm(&longEffects)
	for _, e := range longEffects {
		if e.Kind == efWarm && (e.WarmBytes != MinSize || !e.SingleProbe) {
			t.Fatalf("expected long-idle single 256 KiB micro-probe, got %+v", e)
		}
	}
	for _, l := range state.lanes {
		l.warmPrimedAt = state.now
	}
	if count() != 0 {
		t.Fatal("long-idle probe repeated before 3*Keepalive period elapsed")
	}
	state.tun.WarmFor = 0
	for _, l := range state.lanes {
		l.warmPrimedAt = time.Time{}
	}
	if count() != 0 {
		t.Fatal("WarmFor=0 still emitted idle probes")
	}
	state.tun.WarmFor = tun.WarmFor
	state.lastDemand = state.now
	state.tun.H3WarmBytes = 0
	if count() != 0 {
		t.Fatal("disabled priming still requested content")
	}
}

func TestDiscoveryProbeUsesNoDriveCredentials(t *testing.T) {
	payload := testPayload(32 << 10)
	c := int64(10 << 10)
	tun := defaults()
	rt := probeTransportFunc(func(req *http.Request) (*http.Response, error) {
		if req.Method != "GET" || req.URL.Host != warmOrigin || req.URL.Path != "/discovery/v1/apis/youtube/v3/rest" ||
			req.Header.Get("Authorization") != "" || req.Header.Get("Cookie") != "" || req.Header.Get("Range") != "bytes=0-10239" {
			t.Fatalf("unexpected discovery request %s %s", req.Method, req.URL.Path)
		}
		return &http.Response{StatusCode: 200, Body: io.NopCloser(bytes.NewReader(payload))}, nil
	})
	l := &wireLane{tun: tun, testTransport: rt}
	got, _, err := l.primeWindow(context.Background(), c, H3Rate)
	if err != nil || got != c {
		t.Fatalf("unbounded or failed probe: %d %v", got, err)
	}
	l.close()
}

func TestReadAheadTrialTracksUpstreamGain(t *testing.T) {
	for _, tc := range []struct {
		name      string
		rate      float64
		users     int
		pressured bool
		keep      bool
	}{
		{name: "useful", rate: 110 * MiB, users: 1, keep: true},
		{name: "no_gain", rate: 100 * MiB, users: 1},
		{name: "second_client", rate: 110 * MiB, users: 2},
		{name: "memory_pressure", rate: 110 * MiB, users: 1, pressured: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			st := newSchedState(defaults(), schedLimits{})
			st.now = time.Unix(100, 0)
			st.admitBlocked = true
			st.learnedRate = 100 * MiB
			st.steerReadAhead(1)
			st.now = st.now.Add(RateSample)
			st.steerReadAhead(1)
			trial := st.readScale
			if trial <= 1 {
				t.Fatal("blocked admission never tested a larger horizon")
			}
			st.learnedRate = tc.rate
			if tc.pressured {
				st.resident = st.tun.GlobalResident
			}
			st.now = st.now.Add(LearnPeriod)
			st.steerReadAhead(tc.users)
			want := 1.0
			if tc.keep {
				want = trial
			}
			if st.probeScale != 0 || st.readScale != want {
				t.Fatalf("finished trial retained scale %g, want %g", st.readScale, want)
			}
		})
	}
}
