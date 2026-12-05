package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"testing"
	"time"
)

// Drive previously ran at 4 MiB/s on these QUIC lanes. All return headers
// quickly today, but half crawl as in the afternoon traces.
func TestPrefixFastHeadersCrawlingBodies(t *testing.T) {
	s := newSim(t, defaults(), simLanes(48, 24))
	s.capacity = 100 * MiB
	s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 48, softH4: 16, softH6: 16}
	for _, l := range s.state.lanes {
		l.lastBody = s.now
		l.rate = 4 * MiB
		l.openingRate = 4 * MiB
	}
	s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		if a.track == TrackTCPv4 {
			return time.Second, resultOK, 0
		}
		return 375 * time.Millisecond, resultOK, 0
	}
	s.speed = func(_ *sim, a *fakeAttempt) float64 {
		if a.track != TrackTCPv4 && a.lease.Lane%2 == 0 {
			return .08 * MiB
		}
		return 12 * MiB
	}
	s.open(1, 256*MiB, false)
	var unique, ready time.Duration
	for s.now.Sub(s.epoch) < 10*time.Second && ready == 0 {
		s.tick()
		ss := s.sessions[1].snapshot
		if unique == 0 && ss.Unique >= 64*MiB {
			unique = s.now.Sub(s.epoch)
		}
		if ss.Ready >= 64*MiB {
			ready = s.now.Sub(s.epoch)
		}
	}
	t.Logf("Unique64=%v Ready64=%v gap=%v", unique, ready, ready-unique)
	if ready == 0 || ready-unique > 500*time.Millisecond {
		t.Fatal("crawling QUIC held prefix")
	}
	s.run(30 * time.Second)
}

func TestAfternoonMixedTCPReaders(t *testing.T) {
	s := newSim(t, defaults(), simLanes(55, 0))
	s.state.lim = schedLimits{slots: 96, specs: 12, softTCP: 55}
	s.capacity = 88 * MiB
	speed := func(id uint64) float64 { return []float64{.65, 2, 3, 4, 5}[id%5] * MiB }
	for _, l := range s.state.lanes {
		l.rate = speed(l.ID)
		l.lastBody = s.now
	}
	s.state.capRate = s.capacity
	s.speed = func(_ *sim, a *fakeAttempt) float64 { return speed(a.lease.Lane) }
	s.header = func(_ *sim, _ *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		return time.Second, resultOK, 0
	}
	s.open(1, 1024*MiB, false)
	var peak int
	var start, end time.Duration
	for !s.sessions[1].closed && s.now.Sub(s.epoch) < 50*time.Second {
		s.tick()
		d := s.sessions[1]
		if d.sent >= 256*MiB && start == 0 {
			start = s.now.Sub(s.epoch)
		}
		if d.sent >= 768*MiB && end == 0 {
			end = s.now.Sub(s.epoch)
		}
		if start > 0 && end == 0 {
			n := 0
			for _, a := range s.attempts {
				if a.needsNetwork() {
					n++
				}
			}
			peak = max(n, peak)
		}
	}
	var poison int
	var slowMax int64
	for _, w := range s.startLog {
		q := w.lease
		if q.Span.Lo < 256*MiB || q.Hedge || q.Retry {
			continue
		}
		if speed(q.Lane) < MiB {
			poison++
		}
		if speed(q.Lane) == 2*MiB {
			slowMax = max(slowMax, q.Span.Len())
		}
	}
	rate := 512 / (end - start).Seconds()
	t.Logf("steady %.1f MiB/s, active readers peak=%d, weak assignments=%d, 2MiB/s max piece=%.2f MiB", rate, peak, poison, float64(slowMax)/MiB)
	if end <= start || peak < 22 || rate < 70 || poison != 0 || slowMax > 6*MiB {
		t.Fatal("slow lanes hold large freight or too few readers")
	}
	s.run(time.Second)
}

func TestNonfinalRangeRejectsExtraByte(t *testing.T) {
	const total = 32 * MiB
	runCase := func(start, end, wantWireEnd int64, contentRange string, contentLength, bodyLen int64, wantCommitBelowEnd bool) attemptResult {
		b := makeTestBooster(t, Config{})
		sess := &downloadSession{b: b, size: total, spool: heapSpool()}
		defer sess.spool.Close()
		d := &schedulerRuntime{st: newSchedState(defaults(), schedLimits{}), sent: make(chan runtimeMessage, 4), progressWake: make(chan struct{}, 1)}
		d.buf.New = func() any { buf := make([]byte, ReadBuffer); return &buf }
		lane := &wireLane{tun: defaults(), testTransport: probeTransportFunc(func(req *http.Request) (*http.Response, error) {
			if req.Header.Get("Range") != fmt.Sprintf("bytes=%d-%d", start, wantWireEnd-1) {
				t.Fatalf("got Range %s, want bytes=%d-%d", req.Header.Get("Range"), start, wantWireEnd-1)
			}
			return &http.Response{StatusCode: 206, ContentLength: contentLength, Header: http.Header{"Content-Range": {contentRange}}, Body: io.NopCloser(bytes.NewReader(make([]byte, bodyLen)))}, nil
		})}
		ctx, cancel := context.WithCancel(context.Background())
		a := &activeWire{session: sess, lane: lane, ctx: ctx, cancel: cancel, lease: Lease{Span: Span{start, end}}, wake: make(chan struct{}, 1)}
		a.stop.Store(end)
		a.until.Store(end)
		a.skip.Store(start)
		d.attempt(a, cachedLink{URL: "https://fixture.test/file"})
		first := (<-d.sent).event
		var result Event
		if first.Kind == evTerminal {
			result = first
		} else {
			result = (<-d.sent).event
		}
		if result.Result.Kind != resultIntegrity || (wantCommitBelowEnd && result.To >= end) {
			t.Fatalf("got %+v (to=%d end=%d)", result.Result, result.To, end)
		}
		return result.Result
	}
	const start = MiB
	const end = start + MinSize
	const wireEnd = end + TailPad
	// 1. Extra byte beyond extended non-final range (unknown Content-Length).
	runCase(start, end, wireEnd, fmt.Sprintf("bytes %d-%d/%d", start, wireEnd-1, total), -1, wireEnd-start+1, true)
	// 2. Extra byte beyond extended non-final range (declared Content-Length).
	runCase(start, end, wireEnd, fmt.Sprintf("bytes %d-%d/%d", start, wireEnd-1, total), wireEnd-start, wireEnd-start+1, false)
	// 3. Unextended Content-Range mismatch against extended request.
	runCase(start, end, wireEnd, fmt.Sprintf("bytes %d-%d/%d", start, end-1, total), MinSize, MinSize, true)
	// 4. Final range at EOF is not extended and still rejects an extra byte.
	runCase(total-MinSize, total, total, fmt.Sprintf("bytes %d-%d/%d", total-MinSize, total-1, total), -1, MinSize+1, true)
}
func TestDiscoveryDoesNotQualifySprint(t *testing.T) {
	r := newRig(t, defaults(), simLanes(40, 8))
	for _, l := range r.st.lanes {
		if l.Track != TrackTCPv4 {
			r.step(Event{Kind: evWarmDone, ID: l.ID, Result: attemptResult{Kind: resultOK, Read: 512 << 10, BodyTime: 10 * time.Millisecond}})
		}
	}
	r.step(Event{Kind: evOpen, Session: 1, Size: 256 * MiB})
	s := r.st.sessions[1]
	if s.trainedPrefix || s.parts[0].shadow == 0 {
		t.Fatal("public body became a Drive sprint sample")
	}
}
