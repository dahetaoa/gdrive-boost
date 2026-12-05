package main

import (
	"bytes"
	"context"
	"io"
	"math/rand"
	"net/http"
	"net/http/httptest"
	"strconv"
	"testing"
	"time"
)

type probeTransportFunc func(*http.Request) (*http.Response, error)

func (f probeTransportFunc) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }

func TestBodyQualifiedStandby(t *testing.T) {
	data := testPayload(64 << 10)
	reader, writer := io.Pipe()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	d := &schedulerRuntime{st: newSchedState(defaults(), schedLimits{}), sent: make(chan runtimeMessage, 8), progressWake: make(chan struct{}, 1)}
	d.buf.New = func() any { buf := make([]byte, 4096); return &buf }
	spool := heapSpool()
	defer spool.Close()
	session := &downloadSession{b: &Booster{}, spool: spool, size: int64(len(data))}
	lane := &wireLane{testTransport: probeTransportFunc(func(*http.Request) (*http.Response, error) {
		return &http.Response{StatusCode: 206, ContentLength: int64(len(data)), Header: http.Header{"Content-Range": []string{"bytes 0-65535/65536"}}, Body: reader}, nil
	})}
	a := &activeWire{session: session, lane: lane, ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), lease: Lease{ID: 1, Span: Span{0, int64(len(data))}, BodyProbe: 8192, Hedge: true}}
	a.stop.Store(int64(len(data)))
	done := make(chan struct{})
	go func() { defer close(done); d.attempt(a, cachedLink{URL: "https://example.test/file"}) }()
	defer func() { cancel(); writer.Close(); <-done }()
	if _, err := writer.Write(data[:8191]); err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-d.sent:
		t.Fatalf("premature event %v", e.event.Kind)
	default:
	}
	if _, err := writer.Write(data[8191:8192]); err != nil {
		t.Fatal(err)
	}
	select {
	case e := <-d.sent:
		if e.event.Kind != evHeader {
			t.Fatalf("event %v", e.event.Kind)
		}
	case <-time.After(time.Second):
		t.Fatal("standby did not announce buffered body")
	}
	if a.committed.Load() != 0 {
		t.Fatal("standby wrote before receiving ownership")
	}
	a.until.Store(int64(len(data)))
	signal(a.wake)
	if _, err := writer.Write(data[8192:]); err != nil {
		t.Fatal(err)
	}
	writer.Close()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("writer did not finish")
	}
	var body bytes.Buffer
	if _, _, err := spool.Send(&body, a.lease.Span); err != nil || !bytes.Equal(body.Bytes(), data) {
		t.Fatalf("bad probe replay: %v", err)
	}
	if session.upstreamReadBytes.Load() != int64(len(data)) {
		t.Fatal("replay double-counted upstream bytes")
	}
}

func TestLateQuotaReplyPreservesBackoff(t *testing.T) {
	tun := defaults()
	st := newSchedState(tun, schedLimits{})
	st.now = time.Unix(1000, 0)
	s := &schedSession{}
	old := &schedAttempt{started: st.now.Add(-time.Second), part: &interval{}}
	st.handleResult(s, old, attemptResult{Kind: resultRate}, new([]Effect))
	want := st.reqRate
	st.now = st.now.Add(time.Second)
	st.handleResult(s, old, attemptResult{Kind: resultRate, RetryAfter: 3 * time.Second}, new([]Effect))
	if st.reqRate != want || st.coolUntil.Before(st.now.Add(3*time.Second)) {
		t.Fatalf("late quota reply rate %v, retry %v", st.reqRate, st.coolUntil)
	}
	st.now = st.coolUntil.Add(time.Millisecond)
	fresh := &schedAttempt{started: st.now, part: &interval{}}
	st.handleResult(s, fresh, attemptResult{Kind: resultRate}, new([]Effect))
	if st.reqRate >= want {
		t.Fatal("new quota event was ignored")
	}
}

// Verify all independently served seams across non-periodic offsets, including
// the client's nonzero range base. The wire hash in a full-size run alone
// would not localize a suffix copied at the wrong response-relative offset.
func TestUnalignedSeekSpoolAssembly(t *testing.T) {
	data := make([]byte, 38*MiB+1231)
	if _, err := rand.New(rand.NewSource(73)).Read(data); err != nil {
		t.Fatal(err)
	}
	srv, _, closeServer := localUpstreams(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span, ok := testServeRange(w, r, data)
		if ok {
			_, _ = w.Write(data[span.Lo:span.Hi])
		}
	}), "h2")
	defer closeServer()
	list := testOpenList(t, len(data), srv.URL)
	b := makeTestBooster(t, Config{OpenListAPI: list.URL, TCPWorkers: 12})
	testLanes(b, srv.Client().Transport, 12)
	req, _ := http.NewRequest("GET", "/fixture", nil)
	lo, hi := 1337, len(data)-761
	req.Header.Set("Range", "bytes="+strconv.Itoa(lo)+"-"+strconv.Itoa(hi-1))
	out := httptest.NewRecorder()
	b.ServeHTTP(out, req)
	if out.Code != 206 || !bytes.Equal(out.Body.Bytes(), data[lo:hi]) {
		t.Fatalf("seek status %d, length %d", out.Code, out.Body.Len())
	}
}

func TestStartupLaneShareIsNotDividedTwice(t *testing.T) {
	st := newSchedState(defaults(), schedLimits{})
	st.now = time.Unix(100, 0)
	s := &schedSession{opened: st.now}
	const users, lanes = 2, 12
	st.capRate = 2 * MiB // only the priming request has returned
	if got, want := st.sessionRate(s, users, lanes), lanes*TCPRate; got != want {
		t.Fatalf("per-session %d-lane prior %.0f, got %.0f", lanes, want, got)
	}
	s.opened = st.now.Add(-time.Minute)
	st.capRate = 90 * MiB
	if got := st.sessionRate(s, users, lanes); got != 45*MiB {
		t.Fatalf("global capacity not shared: %.0f", got)
	}
}

func TestCachedSuffixDoesNotInflateCompletedLaneRate(t *testing.T) {
	st := newSchedState(defaults(), schedLimits{})
	st.now = time.Unix(100, 0)
	n := &nodeScore{key: nodeKey{Track: TrackTCPv4, IP: "test-path"}}
	st.nodes[n.key] = n
	l := &schedLane{node: n}
	a := &schedAttempt{started: st.now.Add(-2 * time.Second), header: st.now.Add(-time.Second), lane: l, commit: 4 * MiB, rate: 60 * MiB}
	// Half of the spool bytes came from the adjacent response; the wire
	// reader itself spent a second transferring the other half.
	r := attemptResult{Read: 2 * MiB, BodyTime: time.Second}
	st.observeLane(a, r)
	st.recordBody(a, r, false)
	if l.rate != 2*MiB || n.speed != 2*MiB {
		t.Fatalf("cached bytes counted as upstream service: lane %.0f node %.0f", l.rate, n.speed)
	}
}
