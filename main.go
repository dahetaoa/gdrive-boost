package main

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"log"
	"math"
	"math/rand"
	"net"
	"net/http"
	"net/url"
	"os"
	"os/signal"
	"path"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
	"unsafe"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

const appVersion = "v9.0"

type (
	TrackKind     string
	EndpointState string
	chunkZone     uint8
	attemptStage  uint32
)

const (
	TrackTCPv4 TrackKind = "tcp4"
	TrackH3v4  TrackKind = "h3v4"
	TrackH3v6  TrackKind = "h3v6"

	StateCandidate   EndpointState = "candidate"
	StateHealthy     EndpointState = "healthy"
	StateQuarantined EndpointState = "quarantined"
	StateHalfOpen    EndpointState = "half_open"

	zoneHead chunkZone = iota
	zoneRamp
	zoneCruise
	zoneTail

	stageDialHeader attemptStage = iota
	stageWaitCredit
	stageReadBody
	stageDone
)

type Config struct {
	Listen, OpenListAPI, OpenListTok, CORSOrigin       string
	TCPFile, H3v4File, H3v6File, SpoolDir              string
	MaxSlots, SpecSlots                                int
	TCPWorkers, H3v4Workers, H3v6Workers               int
	WindowBytes, ResidentBytes, GlobalResCap           int64
	PrefixBytes, CruiseBytes                           int64
	FreeOSMem                                          bool
	RaceHead, H3Lanes, TCPWarmConns, RcvBufBytes       int
	TCPCoalesceMax, H3CruiseCap                        int
	PerfLog                                            PerfLogConfig
}

type linkResp struct {
	Code    int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		URL    string              `json:"url"`
		Header map[string][]string `json:"header"`
	} `json:"data"`
}

type getResp struct {
	CodeAlt int    `json:"code"`
	Message string `json:"message"`
	Data    struct {
		Name, Modified string
		Size           int64             `json:"size"`
		IsDir          bool              `json:"is_dir"`
		HashInfo       map[string]string `json:"hash_info"`
	} `json:"data"`
}

var (
	sharedTLSCache       = tls.NewLRUClientSessionCache(256)
	sharedQUICTokenStore = quic.NewLRUTokenStore(128, 8)
	errIntegrityMismatch = errors.New("upstream content-range/version mismatch")
	errSpoolIO           = errors.New("local spool io error")
)

type upstreamAPIError struct {
	Status      int
	RetryAfter  time.Duration
	Retryable   bool
	Reason, Msg string
}

func (e *upstreamAPIError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("upstream http %d (%s): %s", e.Status, e.Reason, e.Msg)
	}
	return fmt.Sprintf("upstream http %d: %s", e.Status, e.Msg)
}

// sharedUDPBus multiplexes all HTTP/3 endpoints of an IP family onto one UDP socket + quic.Transport.
type sharedUDPBus struct {
	mu      sync.Mutex
	proto   string
	bind    *net.UDPAddr
	tr      *quic.Transport
	udpConn *net.UDPConn
}

func (u *sharedUDPBus) get() (*quic.Transport, error) {
	u.mu.Lock()
	defer u.mu.Unlock()
	if u.tr == nil {
		conn, err := net.ListenUDP(u.proto, u.bind)
		if err != nil {
			return nil, err
		}
		_ = conn.SetReadBuffer(12 * 1024 * 1024)
		_ = conn.SetWriteBuffer(1 * 1024 * 1024)
		u.udpConn, u.tr = conn, &quic.Transport{Conn: conn}
	}
	return u.tr, nil
}

func (u *sharedUDPBus) close() {
	u.mu.Lock()
	if u.tr != nil {
		_ = u.tr.Close()
		u.tr = nil
	}
	if u.udpConn != nil {
		_ = u.udpConn.Close()
		u.udpConn = nil
	}
	u.mu.Unlock()
}

type endpoint struct {
	ip       string
	track    TrackKind
	rts      []http.RoundTripper
	rtSeq    atomic.Uint64
	closers  []func()
	inFlight atomic.Int64
	retired  atomic.Bool
	closeOne sync.Once

	mu                                         sync.Mutex
	state                                      EndpointState
	ewmaTTFBms, ewmaBodyMBps, ewmaEffMBps      float64
	lastWarmedAt, quarantineUntil              time.Time
	failStreak                                 int
	halfOpenInFlight                           bool
	totalOK, totalFail, totalReused, totalReqs uint64
}

func hostPortOr443(addr string) string {
	if _, port, err := net.SplitHostPort(addr); err == nil {
		return port
	}
	return "443"
}

func makeTCPTransport(targetIP string, rcvBuf int) *http.Transport {
	dialer := &net.Dialer{Timeout: 2800 * time.Millisecond, KeepAlive: 30 * time.Second}
	if rcvBuf > 0 {
		dialer.Control = func(_, _ string, c syscall.RawConn) error {
			var serr error
			_ = c.Control(func(fd uintptr) { serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, rcvBuf) })
			return serr
		}
	}
	return &http.Transport{
		DialContext: func(ctx context.Context, _, addr string) (net.Conn, error) {
			return dialer.DialContext(ctx, "tcp4", net.JoinHostPort(targetIP, hostPortOr443(addr)))
		},
		TLSClientConfig:       &tls.Config{MinVersion: tls.VersionTLS12, ClientSessionCache: sharedTLSCache},
		TLSNextProto:          make(map[string]func(string, *tls.Conn) http.RoundTripper),
		MaxIdleConns:          128,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       75 * time.Second,
		TLSHandshakeTimeout:   2800 * time.Millisecond,
		ResponseHeaderTimeout: 5500 * time.Millisecond,
		DisableCompression:    true,
		ReadBufferSize:        128 * 1024,
		WriteBufferSize:       8 * 1024,
	}
}

func makeH3Transport(targetIP string, isV6 bool, bus *sharedUDPBus) (*http3.Transport, func()) {
	netProto, bind := "udp4", &net.UDPAddr{IP: net.IPv4zero}
	if isV6 {
		netProto, bind = "udp6", &net.UDPAddr{IP: net.IPv6zero}
	}
	var ownBus *sharedUDPBus
	if bus == nil {
		ownBus = &sharedUDPBus{proto: netProto, bind: bind}
		bus = ownBus
	}
	h3tr := &http3.Transport{
		TLSClientConfig: &tls.Config{MinVersion: tls.VersionTLS13, ClientSessionCache: sharedTLSCache},
		QUICConfig: &quic.Config{
			MaxIdleTimeout: 60 * time.Second, HandshakeIdleTimeout: 3000 * time.Millisecond,
			InitialStreamReceiveWindow: 4 * 1048576, MaxStreamReceiveWindow: 12 * 1048576,
			InitialConnectionReceiveWindow: 8 * 1048576, MaxConnectionReceiveWindow: 24 * 1048576,
			TokenStore: sharedQUICTokenStore,
		},
		Dial: func(ctx context.Context, addr string, tc *tls.Config, qcfg *quic.Config) (*quic.Conn, error) {
			udpAddr, err := net.ResolveUDPAddr(netProto, net.JoinHostPort(targetIP, hostPortOr443(addr)))
			if err != nil {
				return nil, err
			}
			qt, err := bus.get()
			if err != nil {
				return nil, err
			}
			return qt.Dial(ctx, udpAddr, tc, qcfg)
		},
		DisableCompression: true,
	}
	return h3tr, func() {
		_ = h3tr.Close()
		if ownBus != nil {
			ownBus.close()
		}
	}
}

func newEndpoint(ip string, track TrackKind, rcvBuf, h3Lanes int, bus ...*sharedUDPBus) *endpoint {
	initTTFB, initBody := 550.0, 2.0
	if track == TrackTCPv4 {
		initTTFB, initBody = 1250.0, 3.5
	} else if track == TrackH3v6 {
		initTTFB, initBody = 460.0, 2.2
	}
	ep := &endpoint{ip: ip, track: track, state: StateCandidate, ewmaTTFBms: initTTFB, ewmaBodyMBps: initBody, ewmaEffMBps: 1.6}
	var b *sharedUDPBus
	if len(bus) > 0 {
		b = bus[0]
	}
	if track == TrackTCPv4 {
		t1 := makeTCPTransport(ip, rcvBuf)
		ep.rts, ep.closers = []http.RoundTripper{t1}, []func(){t1.CloseIdleConnections}
	} else {
		for range max(1, h3Lanes) {
			h3, cl := makeH3Transport(ip, track == TrackH3v6, b)
			ep.rts, ep.closers = append(ep.rts, h3), append(ep.closers, cl)
		}
	}
	return ep
}

func (ep *endpoint) tryAcquire() (func(), bool) {
	if ep.retired.Load() {
		return nil, false
	}
	ep.inFlight.Add(1)
	if ep.retired.Load() {
		if ep.inFlight.Add(-1) == 0 {
			ep.closeNow()
		}
		return nil, false
	}
	return func() {
		if ep.inFlight.Add(-1) == 0 && ep.retired.Load() {
			ep.closeNow()
		}
	}, true
}

func (ep *endpoint) retire() {
	ep.retired.Store(true)
	if ep.inFlight.Load() == 0 {
		ep.closeNow()
		return
	}
	go func() {
		for dl := time.Now().Add(20 * time.Second); time.Now().Before(dl) && ep.inFlight.Load() > 0; time.Sleep(250 * time.Millisecond) {
		}
		ep.closeNow()
	}()
}

func (ep *endpoint) closeNow() {
	ep.closeOne.Do(func() {
		for _, fn := range ep.closers {
			fn()
		}
	})
}

func (ep *endpoint) pickRT() http.RoundTripper {
	if len(ep.rts) == 1 {
		return ep.rts[0]
	}
	return ep.rts[int(ep.rtSeq.Add(1))%len(ep.rts)]
}

func (ep *endpoint) recordWarm(ok bool) {
	ep.mu.Lock()
	defer ep.mu.Unlock()
	if !ok {
		if ep.state == StateCandidate {
			if ep.failStreak++; ep.failStreak >= 3 {
				ep.state, ep.quarantineUntil = StateQuarantined, time.Now().Add(30*time.Second)
			}
		}
		return
	}
	ep.lastWarmedAt = time.Now()
	if ep.state == StateCandidate {
		ep.state = StateHealthy
	}
}

func (ep *endpoint) recordBusinessSuccess(bytesRead int64, ttfb, total time.Duration, reused bool) {
	ttfbMs := max(1.0, float64(ttfb.Microseconds())/1000.0)
	effMBps := (float64(bytesRead) / 1048576.0) / max(0.01, total.Seconds())
	bodyMBps := min(45.0, (float64(bytesRead)/1048576.0)/max(0.005, (total-ttfb).Seconds()))
	ep.mu.Lock()
	minSample := int64(512 * 1024)
	if ep.track != TrackTCPv4 {
		minSample = 256 * 1024
	}
	if ep.totalOK == 0 {
		ep.ewmaTTFBms = ttfbMs
		if bytesRead >= minSample {
			ep.ewmaBodyMBps, ep.ewmaEffMBps = bodyMBps, effMBps
		}
	} else {
		ep.ewmaTTFBms = 0.65*ep.ewmaTTFBms + 0.35*ttfbMs
		if bytesRead >= minSample {
			ep.ewmaBodyMBps = 0.60*ep.ewmaBodyMBps + 0.40*bodyMBps
			ep.ewmaEffMBps = 0.60*ep.ewmaEffMBps + 0.40*effMBps
		}
	}
	ep.state, ep.failStreak, ep.halfOpenInFlight = StateHealthy, 0, false
	ep.quarantineUntil, ep.lastWarmedAt = time.Time{}, time.Now()
	ep.totalOK++
	ep.totalReqs++
	if reused {
		ep.totalReused++
	}
	ep.mu.Unlock()
}

func (ep *endpoint) recordSlowLoss(killed bool) {
	ep.mu.Lock()
	if killed {
		ep.ewmaEffMBps = max(0.20, ep.ewmaEffMBps*0.60)
		ep.ewmaBodyMBps = max(0.25, ep.ewmaBodyMBps*0.60)
	} else {
		ep.ewmaEffMBps = max(0.25, ep.ewmaEffMBps*0.88)
		ep.ewmaBodyMBps = max(0.35, ep.ewmaBodyMBps*0.88)
	}
	ep.mu.Unlock()
}

func (ep *endpoint) recordTransportFailure(wasHalfOpen bool) {
	ep.mu.Lock()
	ep.failStreak++
	ep.totalFail++
	ep.totalReqs++
	ep.halfOpenInFlight = false
	ep.ewmaEffMBps, ep.ewmaBodyMBps = max(0.15, ep.ewmaEffMBps*0.50), max(0.20, ep.ewmaBodyMBps*0.50)
	if wasHalfOpen || ep.failStreak >= 3 {
		ep.state = StateQuarantined
		ep.quarantineUntil = time.Now().Add(min(120*time.Second, time.Duration(15<<min(max(0, ep.failStreak-3), 3))*time.Second))
	}
	ep.mu.Unlock()
}

type epSnapshot struct {
	ep                                             *endpoint
	state                                          EndpointState
	ttfbMs, bodyMBps, effMBps, warmAgeS, reusedPct float64
	sprintKey, freightKey                          float64
	inFlight                                       int64
	okCnt, failCnt                                 uint64
}

func (ep *endpoint) snapshot(now time.Time) epSnapshot {
	ep.mu.Lock()
	st, qUntil, warmAt := ep.state, ep.quarantineUntil, ep.lastWarmedAt
	ttfb, body, eff := ep.ewmaTTFBms, ep.ewmaBodyMBps, ep.ewmaEffMBps
	okc, failc, reused, reqs := ep.totalOK, ep.totalFail, ep.totalReused, ep.totalReqs
	ep.mu.Unlock()

	if st == StateQuarantined && !now.Before(qUntil) {
		st = StateHalfOpen
	}
	warmAge, warmS, warmF := 9999.0, 1.0, 1.0
	if !warmAt.IsZero() {
		if warmAge = now.Sub(warmAt).Seconds(); warmAge < 55.0 {
			warmS, warmF = 1.35, 1.15
		}
	}
	inF := ep.inFlight.Load()
	slowPen := 1.0
	if ep.track == TrackTCPv4 {
		if body < 0.8 {
			slowPen = 0.04
		} else if body < 1.5 {
			slowPen = 0.22
		} else if body < 2.2 {
			slowPen = 0.60
		}
	} else if ep.track != TrackTCPv4 && body < 0.5 {
		slowPen = 0.15
	}
	sprintKey := (1000.0 / max(150.0, ttfb)) * max(0.4, body) * warmS * slowPen / (1.0 + 0.28*float64(inF))
	freightKey := max(0.2, eff) * max(0.4, body) * warmF * slowPen / (1.0 + 0.14*float64(inF))
	if st == StateCandidate {
		sprintKey, freightKey = sprintKey*0.85, freightKey*0.85
	} else if st == StateQuarantined {
		sprintKey, freightKey = sprintKey*0.01, freightKey*0.01
	}
	reusedPct := 0.0
	if reqs > 0 {
		reusedPct = float64(reused) * 100.0 / float64(reqs)
	}
	return epSnapshot{
		ep: ep, state: st, ttfbMs: ttfb, bodyMBps: body, effMBps: eff, warmAgeS: warmAge,
		reusedPct: reusedPct, sprintKey: sprintKey, freightKey: freightKey, inFlight: inF, okCnt: okc, failCnt: failc,
	}
}

type trackPool struct {
	kind       TrackKind
	file       string
	mu         sync.RWMutex
	eps        []*endpoint
	modTime    time.Time
	seq        atomic.Uint64
	healthyCnt atomic.Int32
}

func (tp *trackPool) allEndpoints() []*endpoint {
	tp.mu.RLock()
	defer tp.mu.RUnlock()
	return append([]*endpoint(nil), tp.eps...)
}

func (tp *trackPool) refreshHealthyCount() int {
	now, n := time.Now(), 0
	for _, ep := range tp.allEndpoints() {
		if s := ep.snapshot(now); s.state == StateHealthy || s.state == StateCandidate {
			n++
		}
	}
	tp.healthyCnt.Store(int32(n))
	return n
}

func (tp *trackPool) healthyCountFast() int {
	if n := int(tp.healthyCnt.Load()); n > 0 {
		return n
	}
	tp.mu.RLock()
	has := len(tp.eps) > 0
	tp.mu.RUnlock()
	if has {
		return tp.refreshHealthyCount()
	}
	return 0
}

func tryClaimHalfOpen(cands []*endpoint, now time.Time) (*endpoint, func(), bool) {
	for _, c := range cands {
		c.mu.Lock()
		ok := !c.halfOpenInFlight && !now.Before(c.quarantineUntil)
		if ok {
			c.halfOpenInFlight, c.state = true, StateHalfOpen
		}
		c.mu.Unlock()
		if ok {
			if rel, acq := c.tryAcquire(); acq {
				return c, rel, true
			}
			c.mu.Lock()
			c.halfOpenInFlight = false
			c.mu.Unlock()
		}
	}
	return nil, nil, false
}

func (tp *trackPool) pickAcquire(excludeIPs []string, sprint, allowHalfOpen bool) (*endpoint, func(), bool) {
	eps := tp.allEndpoints()
	if len(eps) == 0 {
		return nil, nil, false
	}
	now := time.Now()
	var healthy []epSnapshot
	var halfOpen []*endpoint
	for _, ep := range eps {
		excl := false
		for _, x := range excludeIPs {
			if ep.ip == x {
				excl = true
				break
			}
		}
		if excl {
			continue
		}
		switch s := ep.snapshot(now); s.state {
		case StateHealthy, StateCandidate:
			healthy = append(healthy, s)
		case StateHalfOpen:
			halfOpen = append(halfOpen, ep)
		}
	}
	if !sprint && allowHalfOpen && len(halfOpen) > 0 && tp.seq.Add(1)%17 == 0 {
		if ep, rel, ho := tryClaimHalfOpen(halfOpen, now); ep != nil {
			return ep, rel, ho
		}
	}
	if len(healthy) > 0 {
		top := min(10, len(healthy))
		if sprint {
			// Frontline isolation: if we have >=4 proven-fast TCP IPs (ok>=1, body>=1.8 MiB/s), keep frontline strictly on them.
			if tp.kind == TrackTCPv4 {
				var frontline []epSnapshot
				for _, h := range healthy {
					if h.okCnt >= 1 && h.bodyMBps >= 1.8 {
						frontline = append(frontline, h)
					}
				}
				if len(frontline) >= 2 {
					healthy = frontline
				}
			}
			sort.Slice(healthy, func(i, j int) bool { return healthy[i].sprintKey > healthy[j].sprintKey })
			top = min(6, len(healthy))
		} else {
			sort.Slice(healthy, func(i, j int) bool { return healthy[i].freightKey > healthy[j].freightKey })
		}
		start := int(tp.seq.Add(1)) % top
		for k := range healthy {
			ep := healthy[(start+k)%len(healthy)].ep
			if rel, ok := ep.tryAcquire(); ok {
				return ep, rel, false
			}
		}
	}
	if allowHalfOpen {
		return tryClaimHalfOpen(halfOpen, now)
	}
	return nil, nil, false
}

type cachedLink struct {
	URL          string
	Header       map[string][]string
	ExpiresAt    time.Time
	RefreshAfter time.Time
}

type cachedMeta struct {
	Size                     int64
	Name, ETag, LastModified string
	IsDir                    bool
	FreshUntil, RefreshAfter time.Time
	ExpiresAt                time.Time
}

type inflightCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

type sfCache[T any] struct {
	mu       sync.Mutex
	entries  map[string]T
	inflight map[string]*inflightCall[T]
	expOf    func(T) time.Time
}

func newSFCache[T any](expFn func(T) time.Time) sfCache[T] {
	return sfCache[T]{entries: make(map[string]T), inflight: make(map[string]*inflightCall[T]), expOf: expFn}
}

func (c *sfCache[T]) do(ctx context.Context, key string, bypass bool, onHit func(*T), fetch func() (T, error)) (T, bool, error) {
	now := time.Now()
	c.mu.Lock()
	if !bypass {
		if v, ok := c.entries[key]; ok && now.Before(c.expOf(v)) {
			if onHit != nil {
				onHit(&v)
				c.entries[key] = v
			}
			c.mu.Unlock()
			return v, true, nil
		}
	}
	if call, ok := c.inflight[key]; ok {
		c.mu.Unlock()
		select {
		case <-call.done:
			return call.val, false, call.err
		case <-ctx.Done():
			var zero T
			return zero, false, ctx.Err()
		}
	}
	call := &inflightCall[T]{done: make(chan struct{})}
	c.inflight[key] = call
	c.mu.Unlock()

	val, err := fetch()
	c.mu.Lock()
	if err == nil {
		if len(c.entries) > 512 {
			now2 := time.Now()
			for k, old := range c.entries {
				if now2.After(c.expOf(old)) {
					delete(c.entries, k)
				}
			}
		}
		c.entries[key] = val
	}
	call.val, call.err = val, err
	delete(c.inflight, key)
	close(call.done)
	c.mu.Unlock()
	return val, false, err
}

type DownloadMetrics struct {
	DownloadID            string  `json:"download_id"`
	Timestamp             string  `json:"timestamp"`
	FileName              string  `json:"file_name"`
	RemoteAddr            string  `json:"remote_addr"`
	Status                string  `json:"status,omitempty"`
	RequestedMiB          float64 `json:"requested_mib"`
	DeliveredMiB          float64 `json:"delivered_mib"`
	Completed             bool    `json:"completed"`
	DurationS             float64 `json:"duration_s"`
	AvgMiBs               float64 `json:"avg_mib_s"`
	AvgMbps               float64 `json:"avg_mbps"`
	PeakSecMbps           float64 `json:"peak_sec_mbps,omitempty"`
	SpeedCV               float64 `json:"speed_cv,omitempty"`
	MetaLinkMs            float64 `json:"meta_link_ms"`
	FirstUpstreamBodyMs   float64 `json:"first_upstream_body_ms"`
	FirstDownstreamBodyMs float64 `json:"first_downstream_body_ms"`
	HandoffGapMs          float64 `json:"handoff_gap_ms"`
	MaxWriterGapMs        float64 `json:"max_writer_gap_ms"`
	UniqueMiB             float64 `json:"unique_mib"`
	UpstreamReadMiB       float64 `json:"upstream_read_mib"`
	BodyAmplification     float64 `json:"a_body"`
	SpeculativeMiB        float64 `json:"speculative_mib"`
	RetryMiB              float64 `json:"retry_mib"`
	DiscardedDupMiB       float64 `json:"discarded_dup_mib"`
	PeakAheadMiB          float64 `json:"peak_ahead_mib"`
	PeakResidentMiB       float64 `json:"peak_resident_mib"`
	H3BodySharePct        float64 `json:"h3_body_share_pct"`
	WindowBlockedCount    int64   `json:"window_blocked_count"`
	RescuesLaunched       int64   `json:"rescues_launched"`
	ReusedConnPct         float64 `json:"reused_conn_pct"`
	TotalAttempts         int64   `json:"total_attempts"`
	CPUTotalS             float64 `json:"cpu_total_s,omitempty"`
	CPUsPerGiB            float64 `json:"cpu_s_per_gib,omitempty"`
	AvgCPUPct             float64 `json:"avg_cpu_pct,omitempty"`
	PeakCPUPct            float64 `json:"peak_cpu_pct,omitempty"`
	PeakRSSMiB            float64 `json:"peak_rss_mib,omitempty"`
	GCCycles              uint64  `json:"gc_cycles,omitempty"`
	GCCPUS                float64 `json:"gc_cpu_s,omitempty"`
}

type resBudget struct {
	mu        sync.Mutex
	used, cap int64
	waiters   int
	wakeCh    chan struct{}
}

func newResBudget(capBytes int64) *resBudget {
	if capBytes <= 0 {
		capBytes = 208 * 1048576
	}
	return &resBudget{cap: capBytes, wakeCh: make(chan struct{})}
}

func (rb *resBudget) broadcastLocked() {
	if rb.waiters > 0 {
		old := rb.wakeCh
		rb.wakeCh = make(chan struct{})
		close(old)
	}
}

func (rb *resBudget) wake() {
	if rb != nil {
		rb.mu.Lock()
		rb.broadcastLocked()
		rb.mu.Unlock()
	}
}

func (rb *resBudget) add(n int64) {
	if rb != nil && n > 0 {
		rb.mu.Lock()
		rb.used += n
		rb.mu.Unlock()
	}
}

func (rb *resBudget) release(n int64) {
	if rb != nil && n > 0 {
		rb.mu.Lock()
		rb.used = max(0, rb.used-n)
		rb.broadcastLocked()
		rb.mu.Unlock()
	}
}

type Booster struct {
	cfg                    Config
	apiClient              *http.Client
	udp4Bus, udp6Bus       *sharedUDPBus
	tracks                 map[TrackKind]*trackPool
	globalSlots, specSlots chan struct{}
	resPool                *resBudget
	metaCache              sfCache[cachedMeta]
	linkCache              sfCache[cachedLink]
	ioBufPool              sync.Pool
	directBufPool          sync.Pool
	activeDLs              atomic.Int64
	spoolChecked           atomic.Bool
	dlSeq         atomic.Uint64
	metricsMu     sync.Mutex
	recentMetrics []DownloadMetrics
	perf          *PerfLogger
}

func parseIPListFile(filePath string, wantV6 bool) ([]string, time.Time, error) {
	st, err := os.Stat(filePath)
	if err != nil {
		return nil, time.Time{}, err
	}
	raw, err := os.ReadFile(filePath)
	if err != nil {
		return nil, time.Time{}, err
	}
	seen := make(map[string]bool)
	var out []string
	for _, line := range strings.Split(string(raw), "\n") {
		if idx := strings.IndexByte(line, '#'); idx >= 0 {
			line = line[:idx]
		}
		for _, tok := range strings.FieldsFunc(strings.TrimSpace(line), func(r rune) bool { return r == ',' || r == ' ' || r == '\t' }) {
			if ip := net.ParseIP(strings.Trim(tok, "[]")); ip != nil && wantV6 == (ip.To4() == nil) {
				if norm := ip.String(); !seen[norm] {
					seen[norm] = true
					out = append(out, norm)
				}
			}
		}
	}
	return out, st.ModTime(), nil
}

func alignedBuf(size int) []byte {
	const align = 4096
	raw := make([]byte, size+align)
	rem := int(uintptr(unsafe.Pointer(&raw[0])) & (align - 1))
	off := 0
	if rem != 0 {
		off = align - rem
	}
	return raw[off : off+size : off+size]
}

func newBooster(cfg Config) *Booster {
	_ = os.MkdirAll(cfg.SpoolDir, 0755)
	if cfg.ResidentBytes <= 0 {
		cfg.ResidentBytes = 160 * 1048576
	}
	if cfg.GlobalResCap <= 0 {
		cfg.GlobalResCap = 208 * 1048576
	}
	b := &Booster{
		cfg:       cfg,
		apiClient: &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second}},
		udp4Bus:   &sharedUDPBus{proto: "udp4", bind: &net.UDPAddr{IP: net.IPv4zero}},
		udp6Bus:   &sharedUDPBus{proto: "udp6", bind: &net.UDPAddr{IP: net.IPv6zero}},
		tracks: map[TrackKind]*trackPool{
			TrackTCPv4: {kind: TrackTCPv4, file: cfg.TCPFile},
			TrackH3v4:  {kind: TrackH3v4, file: cfg.H3v4File},
			TrackH3v6:  {kind: TrackH3v6, file: cfg.H3v6File},
		},
		globalSlots: make(chan struct{}, max(4, cfg.MaxSlots)),
		specSlots:   make(chan struct{}, max(1, cfg.SpecSlots)),
		resPool:     newResBudget(cfg.GlobalResCap),
		metaCache:   newSFCache(func(m cachedMeta) time.Time { return m.ExpiresAt }),
		linkCache:   newSFCache(func(l cachedLink) time.Time { return l.ExpiresAt }),
		ioBufPool:     sync.Pool{New: func() any { return alignedBuf(64 * 1024) }},
		directBufPool: sync.Pool{New: func() any { return alignedBuf(128 * 1024) }},
		perf:          newPerfLogger(cfg.PerfLog, cfg.SpoolDir),
	}
	b.reloadAllTracks(true)
	go func() {
		for range time.Tick(15 * time.Second) {
			b.reloadAllTracks(false)
		}
	}()
	go b.keepWarmLoop()
	return b
}

func (b *Booster) recordMetrics(m DownloadMetrics) {
	b.metricsMu.Lock()
	b.recentMetrics = append(b.recentMetrics, m)
	if len(b.recentMetrics) > 20 {
		b.recentMetrics = b.recentMetrics[len(b.recentMetrics)-20:]
	}
	b.metricsMu.Unlock()
}

func (b *Booster) keepWarmLoop() {
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for {
		if b.activeDLs.Load() == 0 {
			ctx, cancel := context.WithTimeout(context.Background(), 4500*time.Millisecond)
			now := time.Now()
			var wg sync.WaitGroup
			for _, spec := range []struct {
				k        TrackKind
				lim, par int
			}{{TrackH3v6, 16, 1}, {TrackH3v4, 18, 1}, {TrackTCPv4, 15, max(1, b.cfg.TCPWarmConns)}} {
				var snaps []epSnapshot
				for _, ep := range b.tracks[spec.k].allEndpoints() {
					if s := ep.snapshot(now); s.state != StateQuarantined {
						snaps = append(snaps, s)
					}
				}
				sort.Slice(snaps, func(i, j int) bool {
					if spec.k == TrackTCPv4 {
						return snaps[i].freightKey > snaps[j].freightKey
					}
					return snaps[i].sprintKey > snaps[j].sprintKey
				})
				for i := range min(spec.lim, len(snaps)) {
					ep := snaps[i].ep
					for _, rt := range ep.rts {
						for range spec.par {
							if rel, ok := ep.tryAcquire(); ok {
								wg.Add(1)
								go func(e *endpoint, r http.RoundTripper) {
									defer wg.Done()
									defer rel()
									req, _ := http.NewRequestWithContext(ctx, "HEAD", "https://www.googleapis.com/generate_204", nil)
									resp, err := r.RoundTrip(req)
									if err == nil {
										_, _ = io.Copy(io.Discard, resp.Body)
										_ = resp.Body.Close()
									}
									e.recordWarm(err == nil && (resp.StatusCode == 204 || resp.StatusCode == 200))
								}(ep, rt)
							}
						}
					}
				}
			}
			wg.Wait()
			cancel()
			for _, tp := range b.tracks {
				tp.refreshHealthyCount()
			}
		}
		time.Sleep(26*time.Second + time.Duration(rng.Intn(4000))*time.Millisecond)
	}
}

func (b *Booster) reloadTrack(tp *trackPool, initial bool) {
	if tp.file == "" {
		return
	}
	st, err := os.Stat(tp.file)
	if err != nil {
		return
	}
	tp.mu.RLock()
	same := !initial && st.ModTime().Equal(tp.modTime) && len(tp.eps) > 0
	tp.mu.RUnlock()
	if same {
		return
	}
	ips, mt, err := parseIPListFile(tp.file, tp.kind == TrackH3v6)
	if err != nil || len(ips) == 0 {
		return
	}
	var bus *sharedUDPBus
	if tp.kind == TrackH3v4 {
		bus = b.udp4Bus
	} else if tp.kind == TrackH3v6 {
		bus = b.udp6Bus
	}
	tp.mu.Lock()
	existing := make(map[string]*endpoint, len(tp.eps))
	for _, ep := range tp.eps {
		existing[ep.ip] = ep
	}
	next := make([]*endpoint, 0, len(ips))
	for _, ip := range ips {
		if old, ok := existing[ip]; ok {
			next = append(next, old)
			delete(existing, ip)
		} else {
			next = append(next, newEndpoint(ip, tp.kind, b.cfg.RcvBufBytes, b.cfg.H3Lanes, bus))
		}
	}
	tp.eps, tp.modTime = next, mt
	tp.mu.Unlock()
	for _, old := range existing {
		old.retire()
	}
	tp.refreshHealthyCount()
	log.Printf("[pool:%s] loaded %d direct GFE endpoints from %s", tp.kind, len(next), tp.file)
}

func (b *Booster) reloadAllTracks(initial bool) {
	for _, tp := range b.tracks {
		b.reloadTrack(tp, initial)
	}
}

func (b *Booster) pickAcquireOnTrack(preferred TrackKind, excludeIPs []string, sprint bool) (*endpoint, func(), bool) {
	order := []TrackKind{preferred, TrackH3v6, TrackH3v4, TrackTCPv4}
	for _, useExcl := range [][]string{excludeIPs, nil} {
		for _, allowHO := range []bool{false, true} {
			seen := make(map[TrackKind]bool, 3)
			for _, k := range order {
				if seen[k] {
					continue
				}
				seen[k] = true
				if tp := b.tracks[k]; tp != nil {
					if ep, rel, ho := tp.pickAcquire(useExcl, sprint, allowHO); ep != nil {
						return ep, rel, ho
					}
				}
			}
		}
		if len(excludeIPs) == 0 {
			break
		}
	}
	return nil, nil, false
}

func (b *Booster) callOpenList(ctx context.Context, ep string, bodyObj, out any) error {
	raw, _ := json.Marshal(bodyObj)
	req, err := http.NewRequestWithContext(ctx, "POST", b.cfg.OpenListAPI+ep, bytes.NewReader(raw))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", b.cfg.OpenListTok)
	resp, err := b.apiClient.Do(req)
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return fmt.Errorf("openlist %s status=%d", ep, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (b *Booster) getMeta(ctx context.Context, reqPath string) (cachedMeta, error) {
	cm, _, err := b.getMetaOptHit(ctx, reqPath, false)
	return cm, err
}

func (b *Booster) getMetaOpt(ctx context.Context, reqPath string, forceRefresh bool) (cachedMeta, error) {
	cm, _, err := b.getMetaOptHit(ctx, reqPath, forceRefresh)
	return cm, err
}

func (b *Booster) getMetaOptHit(ctx context.Context, reqPath string, forceRefresh bool) (cachedMeta, bool, error) {
	onHit := func(cm *cachedMeta) {
		now := time.Now()
		if now.After(cm.FreshUntil) && now.After(cm.RefreshAfter) {
			cm.RefreshAfter = now.Add(30 * time.Second)
			go func(p string) {
				rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, _ = b.getMetaOpt(rctx, p, true)
			}(reqPath)
		}
	}
	return b.metaCache.do(ctx, reqPath, forceRefresh, onHit, func() (cachedMeta, error) {
		var gResp getResp
		if err := b.callOpenList(context.Background(), "/api/fs/get", map[string]any{"path": reqPath}, &gResp); err != nil || gResp.CodeAlt != 200 {
			return cachedMeta{}, fmt.Errorf("openlist get failed: %v (%s)", err, gResp.Message)
		}
		etag, lastMod := "", ""
		for _, k := range []string{"sha256", "sha1", "md5"} {
			if h := strings.TrimSpace(gResp.Data.HashInfo[k]); h != "" {
				etag = fmt.Sprintf(`"%s"`, h)
				break
			}
		}
		if etag == "" && gResp.Data.Modified != "" {
			etag = fmt.Sprintf(`W/"%d-%s"`, gResp.Data.Size, gResp.Data.Modified)
		}
		if tm, err := time.Parse(time.RFC3339Nano, gResp.Data.Modified); err == nil {
			lastMod = tm.UTC().Format(http.TimeFormat)
		}
		now := time.Now()
		return cachedMeta{
			Size: gResp.Data.Size, Name: gResp.Data.Name, IsDir: gResp.Data.IsDir,
			ETag: etag, LastModified: lastMod, FreshUntil: now.Add(5 * time.Minute), ExpiresAt: now.Add(60 * time.Minute),
		}, nil
	})
}

func (b *Booster) getLink(ctx context.Context, reqPath string, forceRefresh bool) (cachedLink, error) {
	cl, _, err := b.getLinkHit(ctx, reqPath, forceRefresh)
	return cl, err
}

func (b *Booster) getLinkHit(ctx context.Context, reqPath string, forceRefresh bool) (cachedLink, bool, error) {
	onHit := func(cl *cachedLink) {
		now := time.Now()
		if time.Until(cl.ExpiresAt) < 20*time.Minute && now.After(cl.RefreshAfter) {
			cl.RefreshAfter = now.Add(30 * time.Second)
			go func(p string) {
				rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
				defer cancel()
				_, _ = b.getLink(rctx, p, true)
			}(reqPath)
		}
	}
	return b.linkCache.do(ctx, reqPath, forceRefresh, onHit, func() (cachedLink, error) {
		var lResp linkResp
		if err := b.callOpenList(context.Background(), "/api/fs/link", map[string]any{"path": reqPath}, &lResp); err != nil || lResp.Code != 200 || lResp.Data.URL == "" {
			return cachedLink{}, fmt.Errorf("openlist link failed: %v (%s)", err, lResp.Message)
		}
		if u, uerr := url.Parse(lResp.Data.URL); uerr != nil || u.Scheme != "https" || u.Host == "" {
			return cachedLink{}, fmt.Errorf("invalid upstream link url: %q", lResp.Data.URL)
		}
		return cachedLink{URL: lResp.Data.URL, Header: lResp.Data.Header, ExpiresAt: time.Now().Add(40 * time.Minute)}, nil
	})
}

type metaLinkTiming struct {
	MetaMs  float64
	MetaHit bool
	LinkMs  float64
	LinkHit bool
}

func (b *Booster) getMetaAndLink(ctx context.Context, reqPath string) (cachedMeta, cachedLink, error) {
	cm, cl, _, err := b.getMetaAndLinkTracked(ctx, reqPath)
	return cm, cl, err
}

func (b *Booster) getMetaAndLinkTracked(ctx context.Context, reqPath string) (cachedMeta, cachedLink, metaLinkTiming, error) {
	var wg sync.WaitGroup
	var cm cachedMeta
	var cl cachedLink
	var errM, errL error
	var tm metaLinkTiming
	wg.Add(2)
	go func() {
		defer wg.Done()
		t0 := time.Now()
		cm, tm.MetaHit, errM = b.getMetaOptHit(ctx, reqPath, false)
		tm.MetaMs = float64(time.Since(t0).Microseconds()) / 1000.0
	}()
	go func() {
		defer wg.Done()
		t0 := time.Now()
		cl, tm.LinkHit, errL = b.getLinkHit(ctx, reqPath, false)
		tm.LinkMs = float64(time.Since(t0).Microseconds()) / 1000.0
	}()
	wg.Wait()
	if errM != nil {
		return cachedMeta{}, cachedLink{}, tm, errM
	}
	return cm, cl, tm, errL
}

func validateUpstreamRange(resp *http.Response, reqStart, reqEnd, expectedTotalSize int64, expectedETag *atomic.Value) error {
	if ce := strings.TrimSpace(strings.ToLower(resp.Header.Get("Content-Encoding"))); ce != "" && ce != "identity" {
		return fmt.Errorf("%w: unexpected Content-Encoding=%q", errIntegrityMismatch, ce)
	}
	wantLen := reqEnd - reqStart + 1
	switch resp.StatusCode {
	case http.StatusPartialContent:
		rs, re, tot, ok := parseContentRange(strings.TrimSpace(resp.Header.Get("Content-Range")))
		if !ok || rs != reqStart || re != reqEnd || (expectedTotalSize > 0 && tot != expectedTotalSize) {
			return fmt.Errorf("%w: Content-Range mismatch (%q vs %d-%d/%d)", errIntegrityMismatch, resp.Header.Get("Content-Range"), reqStart, reqEnd, expectedTotalSize)
		}
		if resp.ContentLength >= 0 && resp.ContentLength != wantLen {
			return fmt.Errorf("%w: Content-Length %d != want %d", errIntegrityMismatch, resp.ContentLength, wantLen)
		}
	case http.StatusOK:
		if reqStart != 0 || expectedTotalSize <= 0 || wantLen != expectedTotalSize || (resp.ContentLength >= 0 && resp.ContentLength != expectedTotalSize) {
			return fmt.Errorf("%w: unexpected 200 OK for range %d-%d/%d", errIntegrityMismatch, reqStart, reqEnd, expectedTotalSize)
		}
	default:
		ra := parseRetryAfter(resp.Header.Get("Retry-After"))
		retryable, reason := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500, ""
		if resp.StatusCode == http.StatusForbidden && resp.Body != nil {
			snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			low := strings.ToLower(string(snippet))
			switch {
			case strings.Contains(low, "userratelimitexceeded"):
				reason, retryable = "userRateLimitExceeded", true
			case strings.Contains(low, "ratelimitexceeded"):
				reason, retryable = "rateLimitExceeded", true
			case strings.Contains(low, "downloadquotaexceeded"):
				reason, retryable = "downloadQuotaExceeded", false
			case strings.Contains(low, "quotaexceeded"):
				reason, retryable = "quotaExceeded", true
			}
		}
		return &upstreamAPIError{Status: resp.StatusCode, RetryAfter: ra, Retryable: retryable, Reason: reason, Msg: resp.Status}
	}
	if etag := strings.TrimSpace(resp.Header.Get("ETag")); etag != "" && expectedETag != nil {
		prev := expectedETag.Load()
		if prev == nil && !expectedETag.CompareAndSwap(nil, etag) {
			prev = expectedETag.Load()
		}
		if prevStr, ok := prev.(string); ok && prevStr != "" && prevStr != etag {
			return fmt.Errorf("%w: upstream ETag changed %q -> %q", errIntegrityMismatch, prevStr, etag)
		}
	}
	return nil
}

func parseContentRange(hdr string) (int64, int64, int64, bool) {
	if !strings.HasPrefix(hdr, "bytes ") {
		return 0, 0, 0, false
	}
	parts := strings.SplitN(strings.TrimSpace(strings.TrimPrefix(hdr, "bytes ")), "/", 2)
	if len(parts) != 2 || parts[1] == "*" {
		return 0, 0, 0, false
	}
	tot, err := strconv.ParseInt(parts[1], 10, 64)
	se := strings.SplitN(parts[0], "-", 2)
	if err != nil || tot <= 0 || len(se) != 2 {
		return 0, 0, 0, false
	}
	s, err1 := strconv.ParseInt(se[0], 10, 64)
	e, err2 := strconv.ParseInt(se[1], 10, 64)
	if err1 != nil || err2 != nil || s < 0 || e < s || e >= tot {
		return 0, 0, 0, false
	}
	return s, e, tot, true
}

func parseRetryAfter(val string) time.Duration {
	if secs, err := strconv.Atoi(strings.TrimSpace(val)); err == nil && secs > 0 {
		return time.Duration(min(secs, 30)) * time.Second
	}
	return 0
}

func parseRange(hdr string, size int64) (int64, int64, bool, error) {
	if hdr == "" {
		if size == 0 {
			return 0, -1, false, nil
		}
		return 0, size - 1, false, nil
	}
	if size == 0 || !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false, fmt.Errorf("range not satisfiable")
	}
	parts := strings.SplitN(strings.TrimSpace(strings.SplitN(strings.TrimPrefix(hdr, "bytes="), ",", 2)[0]), "-", 2)
	if len(parts) != 2 {
		return 0, 0, false, fmt.Errorf("invalid range syntax")
	}
	if parts[0] == "" {
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false, fmt.Errorf("invalid suffix length")
		}
		return max(int64(0), size-suffix), size - 1, true, nil
	}
	start, err := strconv.ParseInt(parts[0], 10, 64)
	if err != nil || start < 0 || start >= size {
		return 0, 0, false, fmt.Errorf("range start out of bounds")
	}
	end := size - 1
	if parts[1] != "" {
		if end, err = strconv.ParseInt(parts[1], 10, 64); err != nil || end < start {
			return 0, 0, false, fmt.Errorf("invalid range end")
		}
		end = min(end, size-1)
	}
	return start, end, true, nil
}

func setDownloadHeaders(w http.ResponseWriter, fileName, etag, lastMod string) {
	safe := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f || r == '"' || r == '\\' {
			return '_'
		}
		return r
	}, fileName)
	if safe == "" {
		safe = "download.bin"
	}
	if etag != "" {
		w.Header().Set("ETag", etag)
	}
	if lastMod != "" {
		w.Header().Set("Last-Modified", lastMod)
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"; filename*=UTF-8''%s`, safe, url.PathEscape(fileName)))
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
func round2(v float64) float64 { return math.Round(v*100) / 100 }
func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

func (b *Booster) handleStats(w http.ResponseWriter, _ *http.Request) {
	type row struct {
		Track      TrackKind     `json:"track"`
		IP         string        `json:"ip"`
		State      EndpointState `json:"state"`
		EwmaTTFBms float64       `json:"ewma_ttfb_ms"`
		EwmaBody   float64       `json:"ewma_body_mib_s"`
		EwmaEff    float64       `json:"ewma_eff_mib_s"`
		WarmAgeS   float64       `json:"warm_age_s"`
		InFlight   int64         `json:"in_flight"`
		ReusedPct  float64       `json:"reused_pct"`
		OK         uint64        `json:"ok_chunks"`
		Fail       uint64        `json:"fail_chunks"`
	}
	now, out := time.Now(), map[string]any{"version": appVersion, "active_downloads": b.activeDLs.Load()}
	for _, kind := range []TrackKind{TrackH3v6, TrackH3v4, TrackTCPv4} {
		eps := b.tracks[kind].allEndpoints()
		rows := make([]row, 0, len(eps))
		for _, ep := range eps {
			s := ep.snapshot(now)
			rows = append(rows, row{
				Track: kind, IP: ep.ip, State: s.state, EwmaTTFBms: round1(s.ttfbMs),
				EwmaBody: round2(s.bodyMBps), EwmaEff: round2(s.effMBps), WarmAgeS: round1(s.warmAgeS),
				InFlight: s.inFlight, ReusedPct: round1(s.reusedPct), OK: s.okCnt, Fail: s.failCnt,
			})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].EwmaEff > rows[j].EwmaEff })
		out[string(kind)] = rows
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (b *Booster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	switch r.URL.Path {
	case "/healthz":
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	case "/stats":
		b.handleStats(w, r)
		return
	case "/metrics":
		b.metricsMu.Lock()
		cp := append([]DownloadMetrics(nil), b.recentMetrics...)
		b.metricsMu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"version": appVersion, "recent": cp})
		return
	case "/perf":
		b.perf.HandlePerfList(w, r)
		return
	case "/perf/latest":
		b.perf.HandlePerfDetail(w, r)
		return
	}
	if strings.HasPrefix(r.URL.Path, "/perf/dl-") {
		b.perf.HandlePerfDetail(w, r)
		return
	}

	corsOrigin := b.cfg.CORSOrigin
	if corsOrigin == "" {
		corsOrigin = "*"
	}
	w.Header().Set("Access-Control-Allow-Origin", corsOrigin)
	w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Range, If-Range, Authorization, Content-Type")
	w.Header().Set("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges, Content-Disposition, ETag, Last-Modified, X-Download-ID")
	if r.Method == http.MethodOptions {
		w.WriteHeader(http.StatusNoContent)
		return
	}
	if r.Method != http.MethodGet && r.Method != http.MethodHead {
		http.Error(w, "method not allowed", http.StatusMethodNotAllowed)
		return
	}
	reqPath := r.URL.Path
	if reqPath == "" || reqPath == "/" {
		http.Error(w, "missing path", http.StatusBadRequest)
		return
	}

	tReq, ctx := time.Now(), r.Context()
	var startProc procSnapshot
	if r.Method == http.MethodGet && b.perf != nil && b.perf.cfg.Enabled {
		startProc = captureProcSnapshot()
	}
	var (
		meta   cachedMeta
		link   cachedLink
		mlTime metaLinkTiming
		err    error
	)
	if r.Method == http.MethodHead {
		meta, err = b.getMeta(ctx, reqPath)
	} else {
		meta, link, mlTime, err = b.getMetaAndLinkTracked(ctx, reqPath)
	}
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if meta.IsDir {
		http.Error(w, "cannot download directory", http.StatusBadRequest)
		return
	}
	fileName := meta.Name
	if fileName == "" {
		fileName = path.Base(reqPath)
	}
	if r.Method == http.MethodHead || meta.Size == 0 {
		setDownloadHeaders(w, fileName, meta.ETag, meta.LastModified)
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		w.WriteHeader(http.StatusOK)
		return
	}
	metaLinkMs := float64(time.Since(tReq).Microseconds()) / 1000.0

	rangeHdr := r.Header.Get("Range")
	origRangeHdr := rangeHdr
	if ifRange := strings.TrimSpace(r.Header.Get("If-Range")); ifRange != "" && rangeHdr != "" {
		etagMatch := !strings.HasPrefix(ifRange, "W/") && meta.ETag != "" && !strings.HasPrefix(meta.ETag, "W/") && ifRange == meta.ETag
		dateMatch := meta.LastModified != "" && ifRange == meta.LastModified
		if !etagMatch && !dateMatch {
			rangeHdr = ""
		}
	}
	start, end, isPartial, err := parseRange(rangeHdr, meta.Size)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", meta.Size))
		http.Error(w, "Range Not Satisfiable", http.StatusRequestedRangeNotSatisfiable)
		return
	}
	if !b.spoolChecked.Load() {
		probeSpool, serr := newChunkSpool(b.cfg.SpoolDir)
		if serr != nil {
			http.Error(w, "spool unavailable", http.StatusInternalServerError)
			return
		}
		_ = probeSpool.Close()
		b.spoolChecked.Store(true)
	}

	seq := b.dlSeq.Add(1)
	dlID := fmt.Sprintf("dl-%d-%d", time.Now().UnixMilli(), seq)
	w.Header().Set("X-Download-ID", dlID)
	setDownloadHeaders(w, fileName, meta.ETag, meta.LastModified)
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	if isPartial {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, meta.Size))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	rc := http.NewResponseController(w)
	_ = rc.Flush()
	respHeaderMs := float64(time.Since(tReq).Microseconds()) / 1000.0

	b.activeDLs.Add(1)
	defer func() {
		if b.activeDLs.Add(-1) == 0 && b.cfg.FreeOSMem {
			go func(mySeq uint64) {
				time.Sleep(8 * time.Second)
				if b.activeDLs.Load() == 0 && b.dlSeq.Load() == mySeq {
					debug.FreeOSMemory()
				}
			}(seq)
		}
	}()
	perfReq := PerfRequestInfo{
		DownloadID:     dlID,
		Method:         r.Method,
		ReqPath:        reqPath,
		FileName:       fileName,
		RemoteAddr:     r.RemoteAddr,
		UserAgent:      r.UserAgent(),
		RangeHeader:    origRangeHdr,
		IsPartial:      isPartial,
		RangeStart:     start,
		RangeEnd:       end,
		FileTotalBytes: meta.Size,
		RequestedBytes: end - start + 1,
		MetaMs:         mlTime.MetaMs,
		MetaCacheHit:   mlTime.MetaHit,
		LinkMs:         mlTime.LinkMs,
		LinkCacheHit:   mlTime.LinkHit,
		MetaLinkMs:     metaLinkMs,
		RespHeaderMs:   respHeaderMs,
		StartTime:      tReq,
		StartProc:      startProc,
	}
	b.serveDownload(ctx, w, rc, perfReq, meta, link)
}

func main() {
	listen := flag.String("listen", ":5249", "listen address")
	olistAPI := flag.String("openlist-api", "http://127.0.0.1:5244", "OpenList local base URL")
	olistTok := flag.String("openlist-token", "", "OpenList API token (or OPENLIST_TOKEN env)")
	corsOrigin := flag.String("cors-origin", "*", "Access-Control-Allow-Origin header value")
	tcpFile := flag.String("tcp-file", "/etc/gdrive-boost/direct-ips.txt", "direct APAC GCP IPv4 TCP GFE pool")
	h3v4File := flag.String("h3v4-file", "/etc/gdrive-boost/direct-h3-v4.txt", "direct Google IPv4 HTTP/3 GFE pool")
	h3v6File := flag.String("h3v6-file", "/etc/gdrive-boost/direct-h3-v6.txt", "direct Google IPv6 HTTP/3 GFE pool")
	spoolDir := flag.String("spool-dir", "/var/cache/gdrive-boost", "fallback spool directory")
	maxSlots := flag.Int("max-slots", 112, "global active upstream request slot cap")
	specSlots := flag.Int("spec-slots", 24, "global speculative/rescue slot cap")
	tcpWorkers := flag.Int("tcp-workers", 64, "per-download TCPv4 freight workers")
	h3v4Workers := flag.Int("h3v4-workers", 16, "per-download H3v4 sprinter workers")
	h3v6Workers := flag.Int("h3v6-workers", 16, "per-download H3v6 sprinter workers")
	windowMB := flag.Int64("window-mb", 768, "logical dispatch lookahead window in MiB")
	residentMB := flag.Int64("resident-mb", 112, "per-download Tier-1 memfd residency cap in MiB")
	globalResMB := flag.Int64("global-resident-mb", 160, "process-wide Tier-1 memfd residency cap in MiB")
	prefixMB := flag.Int64("prefix-mb", 0, "H3 sprinter prefix in MiB before TCPv4 cruise starts")
	cruiseMB := flag.Int64("cruise-mb", 4, "logical cruise chunk size in MiB")
	raceHead := flag.Int("race-head", 8, "initial 256KiB head chunks to cross-track race")
	h3Lanes := flag.Int("h3-lanes", 1, "HTTP/3 client lanes per H3 IP on shared UDP transport")
	tcpWarmConns := flag.Int("tcp-warm-conns", 5, "warm TCP+TLS connections per top TCP IP")
	rcvBufMB := flag.Int("rcvbuf-mb", 0, "deprecated: TCP SO_RCVBUF in MiB (overrides -rcvbuf-kb when >0)")
	rcvBufKB := flag.Int("rcvbuf-kb", 0, "TCP SO_RCVBUF in KiB (0 = kernel autotuning)")
	freeOSMem := flag.Bool("free-os-mem", true, "return idle heap pages to OS when downloads finish")
	tcpCoalesce := flag.Bool("tcp-coalesce", true, "enable TCPv4 cruise range coalescing")
	tcpCoalesceMax := flag.Int("tcp-coalesce-max", 4, "max consecutive cruise chunks coalesced per TCPv4 request")
	h3CruiseCap := flag.Int("h3-cruise-cap", 32, "max H3 adaptive cruise slots when TCPv4 is healthy (0 = TCPv4-only cruise)")
	legacyChunkMB := flag.Int64("chunk-mb", 0, "deprecated alias for -cruise-mb")
	perfLogEnabled := flag.Bool("perf-log", true, "enable comprehensive per-second download performance logging")
	perfLogDir := flag.String("perf-log-dir", defaultPerfLogDir, "directory for structured JSONL performance logs (empty = memory/stdout only)")
	perfLogInterval := flag.Duration("perf-log-interval", defaultPerfInterval, "sampling interval for per-second download telemetry (e.g. 1s, 500ms)")
	perfLogStdout := flag.Bool("perf-log-stdout", true, "emit compact per-second performance lines to stdout during downloads")
	perfLogMaxMB := flag.Int64("perf-log-max-mb", defaultPerfMaxTotalMB, "max total disk usage in MiB for persisted performance logs")
	perfLogMaxFiles := flag.Int("perf-log-max-files", defaultPerfMaxFiles, "max number of performance log files to retain")
	perfLogRotateMB := flag.Int64("perf-log-rotate-mb", defaultPerfRotateMB, "max single performance log file size in MiB before rotating")
	perfLogKeepRecent := flag.Int("perf-log-keep-recent", defaultPerfKeepRecent, "number of complete download performance reports retained in memory for /perf")
	flag.Parse()
	if *olistTok == "" {
		*olistTok = os.Getenv("OPENLIST_TOKEN")
	}
	if *legacyChunkMB > 0 && *cruiseMB == 4 {
		*cruiseMB = *legacyChunkMB
	}
	coalMax := max(1, *tcpCoalesceMax)
	if !*tcpCoalesce {
		coalMax = 1
	}
	rcvBytes := *rcvBufKB * 1024
	if *rcvBufMB > 0 {
		rcvBytes = *rcvBufMB * 1048576
	}
	cfg := Config{
		Listen: *listen, OpenListAPI: strings.TrimRight(*olistAPI, "/"), OpenListTok: *olistTok, CORSOrigin: *corsOrigin,
		TCPFile: *tcpFile, H3v4File: *h3v4File, H3v6File: *h3v6File, SpoolDir: *spoolDir,
		MaxSlots: max(4, *maxSlots), SpecSlots: max(1, *specSlots),
		TCPWorkers: *tcpWorkers, H3v4Workers: *h3v4Workers, H3v6Workers: *h3v6Workers,
		WindowBytes: max(int64(32), *windowMB) * 1048576, ResidentBytes: max(int64(24), *residentMB) * 1048576,
		GlobalResCap: max(int64(32), *globalResMB) * 1048576, PrefixBytes: max(int64(0), *prefixMB) * 1048576,
		CruiseBytes: max(int64(1), *cruiseMB) * 1048576, RaceHead: *raceHead, H3Lanes: max(1, *h3Lanes),
		TCPWarmConns: max(1, *tcpWarmConns), RcvBufBytes: rcvBytes, FreeOSMem: *freeOSMem,
		TCPCoalesceMax: coalMax, H3CruiseCap: max(0, *h3CruiseCap),
		PerfLog: PerfLogConfig{
			Enabled:     *perfLogEnabled,
			Dir:         *perfLogDir,
			Interval:    *perfLogInterval,
			Stdout:      *perfLogStdout,
			MaxFiles:    *perfLogMaxFiles,
			MaxTotalMB:  *perfLogMaxMB,
			MaxRotateMB: *perfLogRotateMB,
			KeepRecent:  *perfLogKeepRecent,
		},
	}
	booster := newBooster(cfg)
	srv := &http.Server{Addr: cfg.Listen, Handler: booster, ReadHeaderTimeout: 10 * time.Second}
	sigCh := make(chan os.Signal, 1)
	signal.Notify(sigCh, syscall.SIGINT, syscall.SIGTERM)
	go func() {
		sig := <-sigCh
		log.Printf("[gdrive-boost %s] received %v, shutting down and flushing perf logs...", appVersion, sig)
		shutCtx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = srv.Shutdown(shutCtx)
		booster.perf.Close()
	}()
	log.Printf("[gdrive-boost %s] listening on %s (win=%dM, resCap=%d/%dM, slots=%d+%d, workers tcp=%d/h3v4=%d/h3v6=%d, perfLog=%v dir=%q every=%s)",
		appVersion, cfg.Listen, *windowMB, *residentMB, *globalResMB, cfg.MaxSlots, cfg.SpecSlots, cfg.TCPWorkers, cfg.H3v4Workers, cfg.H3v6Workers,
		booster.perf.cfg.Enabled, booster.perf.cfg.Dir, booster.perf.cfg.Interval)
	if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
		booster.perf.Close()
		log.Fatal(err)
	}
	booster.perf.Close()
}
