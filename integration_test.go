package main

import (
	"bytes"
	"context"
	"crypto/sha256"
	"crypto/tls"
	"crypto/x509"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/quic-go/quic-go/http3"
)

func localUpstreams(t *testing.T, handler http.Handler, mode string) (*httptest.Server, *tls.Config, func()) {
	t.Helper()
	server := httptest.NewUnstartedServer(handler)
	server.EnableHTTP2 = mode != "h1"
	server.StartTLS()
	roots := x509.NewCertPool()
	roots.AddCert(server.Certificate())
	tlsClient := &tls.Config{MinVersion: tls.VersionTLS12, RootCAs: roots}
	return server, tlsClient, server.Close
}

func testOpenList(t *testing.T, size int, rawURL string) *httptest.Server {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var data any
		switch r.URL.Path {
		case "/api/fs/get":
			data = map[string]any{"name": "fixture.bin", "size": size}
		case "/api/fs/link":
			data = map[string]any{"url": rawURL}
		default:
			http.NotFound(w, r)
			return
		}
		_ = json.NewEncoder(w).Encode(map[string]any{"code": 200, "data": data})
	}))
	t.Cleanup(server.Close)
	return server
}

func testPayload(n int) []byte {
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = byte((i >> 16) ^ (i >> 8) ^ (i*29 + 17))
	}
	return buf
}

func testServeRange(w http.ResponseWriter, r *http.Request, data []byte) (Span, bool) {
	lo, hi, _, err := parseRange(r.Header.Get("Range"), int64(len(data)))
	if err != nil {
		http.Error(w, "bad Range", 416)
		return Span{}, false
	}
	w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", lo, hi, len(data)))
	w.Header().Set("Content-Length", strconv.FormatInt(hi-lo+1, 10))
	w.Header().Set("ETag", `"fixture"`)
	w.WriteHeader(http.StatusPartialContent)
	return Span{lo, hi + 1}, true
}

func localhostTestLanes(b *Booster, tc *tls.Config, h3 bool, count int) {
	var lanes []*wireLane
	eps := make(map[nodeKey]*laneEndpoint)
	for i := range count {
		tr := TrackTCPv4
		ip := "127.0.0.1"
		if h3 && i%3 == 0 {
			tr = TrackH3v4
		}
		key := nodeKey{tr, ip}
		ep := eps[key]
		if ep == nil {
			ep = newLaneEndpoint(b.buses[tr], tc)
			eps[key] = ep
		}
		lanes = append(lanes, &wireLane{laneSpec: laneSpec{ID: uint64(i + 1), IP: ip, Track: tr, InitiallyUp: true}, endpoint: ep, tun: b.tun})
	}
	b.setLanes(lanes)
}

func TestRealTCPAndQUICLanes(t *testing.T) {
	for _, mode := range []string{"h2_and_h3", "auto_h1"} {
		t.Run(mode, func(t *testing.T) {
			data := testPayload(20 * MiB)
			want := sha256.Sum256(data)
			var handlerH1, handlerH2, handlerH3, shortened atomic.Int32
			var alternate atomic.Int32
			handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if r.URL.Path == "/generate_204" {
					w.WriteHeader(204)
					return
				}
				switch r.ProtoMajor {
				case 1:
					handlerH1.Add(1)
				case 2:
					handlerH2.Add(1)
				case 3:
					handlerH3.Add(1)
				}
				if strings.HasPrefix(r.URL.Path, "/download/") {
					alternate.Add(1)
					http.Error(w, "path disabled", 404)
					return
				}
				span, ok := testServeRange(w, r, data)
				if !ok {
					return
				}
				if span.Lo == 0 && shortened.CompareAndSwap(0, 1) {
					_, _ = w.Write(data[:1024])
					return // Real protocol-level short read without altering headers.
				}
				for off := span.Lo; off < span.Hi; {
					stop := min(span.Hi, off+73*1024)
					if _, err := w.Write(data[off:stop]); err != nil {
						return
					}
					off = stop
				}
			})
			tcpMode := "h2"
			enableH3 := mode == "h2_and_h3"
			if !enableH3 {
				tcpMode = "h1"
			}
			server, tc, closeTCP := localUpstreams(t, handler, tcpMode)
			defer closeTCP()
			if enableH3 {
				u, _ := url.Parse(server.URL)
				udp, err := net.ListenPacket("udp4", u.Host)
				if err != nil {
					t.Fatal(err)
				}
				h3 := &http3.Server{TLSConfig: server.TLS.Clone(), Handler: handler}
				done := make(chan struct{})
				go func() { defer close(done); _ = h3.Serve(udp) }()
				defer func() { _ = h3.Close(); _ = udp.Close(); <-done }()
			}
			ol := testOpenList(t, len(data), server.URL+"/drive/v3/files/fixture?alt=media")
			b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 12, H3v4Workers: 8, ResidentBytes: 12 * MiB, GlobalResCap: 16 * MiB, StallAbort: 3 * time.Second, PerfLog: PerfLogConfig{Enabled: true}})
			localhostTestLanes(b, tc, enableH3, 12)
			boost := httptest.NewServer(b)
			defer boost.Close()
			client := &http.Client{Timeout: 12 * time.Second}
			resp, err := client.Get(boost.URL + "/fixture.bin")
			if err != nil {
				t.Fatal(err)
			}
			h := sha256.New()
			got, err := io.Copy(h, resp.Body)
			resp.Body.Close()
			if err != nil || resp.StatusCode != 200 || got != int64(len(data)) || !bytes.Equal(h.Sum(nil), want[:]) {

				t.Fatalf("download failed status=%d bytes=%d sha=%x err=%v", resp.StatusCode, got, h.Sum(nil), err)
			}
			if enableH3 && (handlerH2.Load() == 0 || handlerH3.Load() == 0) || !enableH3 && handlerH1.Load() == 0 {
				t.Fatalf("protocols: h1=%d h2=%d h3=%d", handlerH1.Load(), handlerH2.Load(), handlerH3.Load())
			}
			if !b.oldDrivePath.Load() || alternate.Load() == 0 || shortened.Load() != 1 {
				t.Fatal("path fallback or short-read recovery was not exercised")
			}
			boost.Close()
			assertRuntimeReleased(t, b)
		})
	}
}

func TestRealH2RevocationAndConnectionReuse(t *testing.T) {
	data := testPayload(5 * MiB)
	var requests atomic.Int32
	var canceled atomic.Bool
	var connIDs sync.Map
	entered := make(chan struct{})
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		span, ok := testServeRange(w, r, data)
		if !ok {
			return
		}
		connIDs.Store(r.RemoteAddr, true)
		if requests.Add(1) == 1 {
			_, _ = w.Write(data[span.Lo : span.Lo+32*1024])
			w.(http.Flusher).Flush()
			close(entered)
			select {
			case <-r.Context().Done():
				canceled.Store(true)
			case <-time.After(4 * time.Second):
			}
		} else {
			_, _ = w.Write(data[span.Lo:span.Hi])
		}
	})
	server, tc, closeTCP := localUpstreams(t, handler, "h2")
	defer closeTCP()
	ol := testOpenList(t, len(data), server.URL+"/raw")
	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 1, StallAbort: 4 * time.Second})
	localhostTestLanes(b, tc, false, 1)
	boost := httptest.NewServer(b)
	defer boost.Close()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", boost.URL+"/fixture.bin", nil)
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	<-entered
	buf := make([]byte, 4096)
	if _, err = io.ReadFull(resp.Body, buf); err != nil {
		t.Fatal(err)
	}
	cancel()
	_ = resp.Body.Close()
	until := time.Now().Add(time.Second)
	for !canceled.Load() && time.Now().Before(until) {
		time.Sleep(time.Millisecond)
	}
	if !canceled.Load() {
		t.Fatal("RST_STREAM did not reach the server")
	}
	resp, err = http.Get(boost.URL + "/fixture.bin")
	if err != nil {
		t.Fatal(err)
	}
	got, err := io.ReadAll(resp.Body)
	resp.Body.Close()
	if err != nil || sha256.Sum256(got) != sha256.Sum256(data) {
		t.Fatalf("reuse failed %v", err)
	}
	var count int
	connIDs.Range(func(_, _ any) bool { count++; return true })
	if count != 1 {
		t.Fatalf("expected one reused TCP connection, got %d", count)
	}
	boost.Close()
	assertRuntimeReleased(t, b)
}

type shortSink struct{}

func (shortSink) Write(p []byte) (int, error) { return len(p) / 2, nil }

func TestSpoolDisjointWritesReclaimAndShortWrite(t *testing.T) {
	for _, factory := range []spoolFactory{detectSpool(), {Mode: "heap-blocks", New: func(int64) (Spool, error) { return heapSpool(), nil }}} {
		t.Run(factory.Mode, func(t *testing.T) {
			data := testPayload(4 * MiB)
			spool, err := factory.New(int64(len(data)))
			if err != nil {
				t.Fatal(err)
			}
			defer spool.Close()
			var wg sync.WaitGroup
			for i := range 8 {
				wg.Go(func() {
					start, end := i*(512<<10), (i+1)*(512<<10)
					n, err := spool.WriteAt(data[start:end], int64(start))
					if err != nil || n != end-start {
						t.Errorf("short spool write n=%d err=%v", n, err)
					}
				})
			}
			wg.Wait()
			n, _, err := spool.Send(shortSink{}, Span{0, 64 << 10})
			if !errors.Is(err, io.ErrShortWrite) || n <= 0 {
				t.Fatalf("short downstream write went unnoticed: n=%d err=%v", n, err)
			}
			var out bytes.Buffer
			if _, _, err := spool.Send(&out, Span{0, spoolBlock}); err != nil {
				t.Fatal(err)
			}
			if err := spool.Reclaim(Span{1, spoolBlock}); err == nil {
				t.Fatal("accepted partial-page reclaim")
			}
			if err := spool.Reclaim(Span{0, spoolBlock}); err != nil {
				t.Fatal(err)
			}
			if _, _, err := spool.Send(&out, Span{spoolBlock, 2 * spoolBlock}); err != nil {
				t.Fatal(err)
			}
			if sha256.Sum256(out.Bytes()) != sha256.Sum256(data) {
				t.Fatal("punch or stitching corrupted data")
			}
		})
	}
}

func TestShutdownReleasesRuntimeResources(t *testing.T) {
	data := testPayload(4 * MiB)
	before, _ := os.ReadDir("/proc/self/fd")
	var active atomic.Int32
	server, tc, closeTCP := localUpstreams(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		active.Add(1)
		defer active.Add(-1)
		if _, ok := testServeRange(w, r, data); ok {
			w.(http.Flusher).Flush()
			<-r.Context().Done()
		}
	}), "h2")
	ol := testOpenList(t, len(data), server.URL+"/raw")
	b := makeTestBooster(t, Config{OpenListAPI: ol.URL, TCPWorkers: 8, StallAbort: 5 * time.Second})
	localhostTestLanes(b, tc, false, 8)
	boost := httptest.NewServer(b)
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	req, _ := http.NewRequestWithContext(ctx, "GET", boost.URL+"/fixture.bin", nil)
	client := &http.Client{Transport: &http.Transport{DisableKeepAlives: true}}
	done := make(chan struct{})
	go func() {
		defer close(done)
		resp, err := client.Do(req)
		if err == nil {
			defer resp.Body.Close()
			_, _ = io.Copy(io.Discard, resp.Body)
		}
	}()
	deadline := time.Now().Add(2 * time.Second)
	for active.Load() == 0 && time.Now().Before(deadline) {
		time.Sleep(time.Millisecond)
	}
	if active.Load() == 0 {
		t.Fatal("did not start upstream streams")
	}
	assertRuntimeReleased(t, b)
	<-done
	boost.Close()
	closeTCP()
	ol.Close()
	if active.Load() != 0 || len(b.sched.wires) != 0 || b.sched.warmJobs != 0 {
		t.Fatal("stream handlers or scheduler workers leaked")
	}
	if before != nil {
		after, _ := os.ReadDir("/proc/self/fd")
		for _, entry := range after {
			target, _ := os.Readlink("/proc/self/fd/" + entry.Name())
			if strings.Contains(target, "memfd:gd-ram-spool") {
				t.Fatalf("leaked fd %s -> %s", entry.Name(), target)
			}
		}
		if len(after) > len(before)+2 {
			t.Fatalf("fd count grew from %d to %d", len(before), len(after))
		}
	}
}
