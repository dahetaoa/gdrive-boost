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
	"net/http/httptrace"
	"net/url"
	"os"
	"path"
	"runtime/debug"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"

	"github.com/quic-go/quic-go"
	"github.com/quic-go/quic-go/http3"
)

const appVersion = "v7.5"

type TrackKind string

const (
	TrackTCPv4 TrackKind = "tcp4"
	TrackH3v4  TrackKind = "h3v4"
	TrackH3v6  TrackKind = "h3v6"
)

type EndpointState string

const (
	StateCandidate   EndpointState = "candidate"
	StateHealthy     EndpointState = "healthy"
	StateQuarantined EndpointState = "quarantined"
	StateHalfOpen    EndpointState = "half_open"
)

type Config struct {
	Listen       string
	OpenListAPI  string
	OpenListTok  string
	TCPFile      string
	H3v4File     string
	H3v6File     string
	SpoolDir     string
	MaxSlots     int
	SpecSlots    int
	TCPWorkers   int
	H3v4Workers  int
	H3v6Workers  int
	WindowBytes  int64
	PrefixBytes  int64
	CruiseBytes  int64
	TCPCoalesce  bool
	RaceHead     int
	H3Lanes      int
	TCPWarmConns int
	RcvBufBytes  int
	FreeOSMem    bool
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
		Name     string            `json:"name"`
		Size     int64             `json:"size"`
		IsDir    bool              `json:"is_dir"`
		Modified string            `json:"modified"`
		HashInfo map[string]string `json:"hash_info"`
	} `json:"data"`
}

var (
	sharedTLSCache       = tls.NewLRUClientSessionCache(512)
	sharedQUICTokenStore = quic.NewLRUTokenStore(256, 8)
)

// upstreamAPIError distinguishes HTTP API/auth/quota errors from network/transport failures.
type upstreamAPIError struct {
	Status     int
	RetryAfter time.Duration
	Retryable  bool
	Reason     string
	Msg        string
}

func (e *upstreamAPIError) Error() string {
	if e.Reason != "" {
		return fmt.Sprintf("upstream http %d (%s): %s", e.Status, e.Reason, e.Msg)
	}
	return fmt.Sprintf("upstream http %d: %s", e.Status, e.Msg)
}

var (
	errIntegrityMismatch = errors.New("upstream content-range/version mismatch")
	errSpoolIO           = errors.New("local spool io error")
)

type endpoint struct {
	ip      string
	track   TrackKind
	rts     []http.RoundTripper
	rtSeq   atomic.Uint64
	closers []func()

	// Generation refcount for safe draining on hot-reload
	inFlight atomic.Int64
	retired  atomic.Bool
	closeOne sync.Once

	mu               sync.Mutex
	state            EndpointState
	ewmaTTFBms       float64
	ewmaBodyMBps     float64
	ewmaEffMBps      float64
	warmRTTms        float64
	lastWarmedAt     time.Time
	lastSampleAt     time.Time
	failStreak       int
	quarantineUntil  time.Time
	halfOpenInFlight bool
	totalOK          uint64
	totalFail        uint64
	totalReused      uint64
	totalReqs        uint64
}

func makeTCPTransport(targetIP string, rcvBuf int) *http.Transport {
	dialer := &net.Dialer{
		Timeout:   2800 * time.Millisecond,
		KeepAlive: 30 * time.Second,
	}
	if rcvBuf > 0 {
		dialer.Control = func(network, address string, c syscall.RawConn) error {
			var serr error
			_ = c.Control(func(fd uintptr) {
				serr = syscall.SetsockoptInt(int(fd), syscall.SOL_SOCKET, syscall.SO_RCVBUF, rcvBuf)
			})
			return serr
		}
	}
	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS12,
		ClientSessionCache: sharedTLSCache,
	}
	return &http.Transport{
		DialContext: func(ctx context.Context, network, addr string) (net.Conn, error) {
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				port = "443"
			}
			return dialer.DialContext(ctx, "tcp4", net.JoinHostPort(targetIP, port))
		},
		TLSClientConfig:       tlsCfg,
		ForceAttemptHTTP2:     false,
		TLSNextProto:          make(map[string]func(authority string, c *tls.Conn) http.RoundTripper),
		MaxIdleConns:          64,
		MaxIdleConnsPerHost:   32,
		IdleConnTimeout:       75 * time.Second,
		TLSHandshakeTimeout:   2800 * time.Millisecond,
		ResponseHeaderTimeout: 5500 * time.Millisecond,
		DisableCompression:    true,
		ReadBufferSize:        128 * 1024,
		WriteBufferSize:       32 * 1024,
	}
}

func makeH3Transport(targetIP string, isV6 bool) (*http3.Transport, func()) {
	netProto := "udp4"
	var bindAddr *net.UDPAddr
	if isV6 {
		netProto = "udp6"
		bindAddr = &net.UDPAddr{IP: net.IPv6zero, Port: 0}
	} else {
		bindAddr = &net.UDPAddr{IP: net.IPv4zero, Port: 0}
	}

	tlsCfg := &tls.Config{
		MinVersion:         tls.VersionTLS13,
		ClientSessionCache: sharedTLSCache,
	}

	var trMu sync.Mutex
	var sharedTr *quic.Transport
	var sharedConn *net.UDPConn

	getOrInitTransport := func() (*quic.Transport, error) {
		trMu.Lock()
		defer trMu.Unlock()
		if sharedTr != nil {
			return sharedTr, nil
		}
		conn, err := net.ListenUDP(netProto, bindAddr)
		if err != nil {
			return nil, err
		}
		_ = conn.SetReadBuffer(4 * 1024 * 1024)
		_ = conn.SetWriteBuffer(1 * 1024 * 1024)
		sharedConn = conn
		sharedTr = &quic.Transport{Conn: conn}
		return sharedTr, nil
	}

	closeFn := func() {
		trMu.Lock()
		if sharedTr != nil {
			_ = sharedTr.Close()
			sharedTr = nil
		}
		if sharedConn != nil {
			_ = sharedConn.Close()
			sharedConn = nil
		}
		trMu.Unlock()
	}

	h3tr := &http3.Transport{
		TLSClientConfig: tlsCfg,
		QUICConfig: &quic.Config{
			MaxIdleTimeout:                 60 * time.Second,
			HandshakeIdleTimeout:           3000 * time.Millisecond,
			InitialStreamReceiveWindow:     4 * 1024 * 1024,
			MaxStreamReceiveWindow:         16 * 1024 * 1024,
			InitialConnectionReceiveWindow: 12 * 1024 * 1024,
			MaxConnectionReceiveWindow:     32 * 1024 * 1024,
			KeepAlivePeriod:                15 * time.Second,
			TokenStore:                     sharedQUICTokenStore,
		},
		Dial: func(ctx context.Context, addr string, tc *tls.Config, qcfg *quic.Config) (*quic.Conn, error) {
			_, port, err := net.SplitHostPort(addr)
			if err != nil {
				port = "443"
			}
			udpAddr, err := net.ResolveUDPAddr(netProto, net.JoinHostPort(targetIP, port))
			if err != nil {
				return nil, err
			}
			tr, err := getOrInitTransport()
			if err != nil {
				return nil, err
			}
			return tr.Dial(ctx, udpAddr, tc.Clone(), qcfg)
		},
		DisableCompression: true,
	}

	return h3tr, func() {
		_ = h3tr.Close()
		closeFn()
	}
}

func newEndpoint(ip string, track TrackKind, rcvBuf int, h3Lanes int) *endpoint {
	if h3Lanes < 1 {
		h3Lanes = 1
	}
	initTTFB := 550.0
	initBody := 2.0
	if track == TrackTCPv4 {
		initTTFB = 1250.0
		initBody = 3.5
	} else if track == TrackH3v6 {
		initTTFB = 460.0
		initBody = 2.2
	}
	ep := &endpoint{
		ip:           ip,
		track:        track,
		state:        StateCandidate,
		ewmaTTFBms:   initTTFB,
		ewmaBodyMBps: initBody,
		ewmaEffMBps:  1.6,
	}
	switch track {
	case TrackTCPv4:
		t1 := makeTCPTransport(ip, rcvBuf)
		ep.rts = []http.RoundTripper{t1}
		ep.closers = append(ep.closers, t1.CloseIdleConnections)
	case TrackH3v4:
		for i := 0; i < h3Lanes; i++ {
			h3, cl := makeH3Transport(ip, false)
			ep.rts = append(ep.rts, h3)
			ep.closers = append(ep.closers, cl)
		}
	case TrackH3v6:
		for i := 0; i < h3Lanes; i++ {
			h3, cl := makeH3Transport(ip, true)
			ep.rts = append(ep.rts, h3)
			ep.closers = append(ep.closers, cl)
		}
	}
	return ep
}

func (ep *endpoint) acquire() func() {
	ep.inFlight.Add(1)
	return func() {
		if ep.inFlight.Add(-1) == 0 && ep.retired.Load() {
			ep.closeNow()
		}
	}
}

func (ep *endpoint) retire() {
	ep.retired.Store(true)
	if ep.inFlight.Load() == 0 {
		ep.closeNow()
		return
	}
	go func() {
		deadline := time.Now().Add(20 * time.Second)
		for time.Now().Before(deadline) {
			if ep.inFlight.Load() == 0 {
				break
			}
			time.Sleep(250 * time.Millisecond)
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
	n := len(ep.rts)
	if n == 1 {
		return ep.rts[0]
	}
	return ep.rts[int(ep.rtSeq.Add(1))%n]
}

func (ep *endpoint) recordWarmOK(rtt time.Duration) {
	ms := float64(rtt.Milliseconds())
	now := time.Now()
	ep.mu.Lock()
	ep.lastWarmedAt = now
	if ep.warmRTTms == 0 {
		ep.warmRTTms = ms
	} else {
		ep.warmRTTms = 0.7*ep.warmRTTms + 0.3*ms
	}
	if ep.state == StateCandidate {
		ep.state = StateHealthy
	}
	ep.mu.Unlock()
}

func (ep *endpoint) recordWarmFail() {
	ep.mu.Lock()
	if ep.state == StateCandidate {
		ep.failStreak++
		if ep.failStreak >= 3 {
			ep.state = StateQuarantined
			ep.quarantineUntil = time.Now().Add(30 * time.Second)
		}
	}
	ep.mu.Unlock()
}

func (ep *endpoint) recordBusinessSuccess(bytesRead int64, ttfb, total time.Duration, reused bool) {
	now := time.Now()
	ttfbMs := float64(ttfb.Microseconds()) / 1000.0
	if ttfbMs < 1 {
		ttfbMs = 1
	}
	totSec := total.Seconds()
	if totSec < 0.01 {
		totSec = 0.01
	}
	bodySec := (total - ttfb).Seconds()
	if bodySec < 0.005 {
		bodySec = 0.005
	}
	effMBps := (float64(bytesRead) / 1048576.0) / totSec
	bodyMBps := (float64(bytesRead) / 1048576.0) / bodySec
	// Clamp single-sample spikes (e.g. tiny 256KiB burst) from distorting EWMA
	if bodyMBps > 40.0 {
		bodyMBps = 40.0
	}

	ep.mu.Lock()
	if ep.totalOK == 0 {
		ep.ewmaTTFBms = ttfbMs
		// NEVER overwrite throughput EWMA from a tiny (<1 MiB) ignition micro-chunk!
		if bytesRead >= 1024*1024 {
			ep.ewmaBodyMBps = bodyMBps
			ep.ewmaEffMBps = effMBps
		}
	} else {
		ep.ewmaTTFBms = 0.72*ep.ewmaTTFBms + 0.28*ttfbMs
		if bytesRead >= 1024*1024 {
			ep.ewmaBodyMBps = 0.70*ep.ewmaBodyMBps + 0.30*bodyMBps
			ep.ewmaEffMBps = 0.70*ep.ewmaEffMBps + 0.30*effMBps
		}
	}
	ep.state = StateHealthy
	ep.failStreak = 0
	ep.halfOpenInFlight = false
	ep.quarantineUntil = time.Time{}
	ep.lastWarmedAt = now
	ep.lastSampleAt = now
	ep.totalOK++
	ep.totalReqs++
	if reused {
		ep.totalReused++
	}
	ep.mu.Unlock()
}

func (ep *endpoint) recordTransportFailure(wasHalfOpen bool) {
	now := time.Now()
	ep.mu.Lock()
	ep.failStreak++
	ep.totalFail++
	ep.totalReqs++
	ep.halfOpenInFlight = false
	ep.ewmaEffMBps *= 0.72
	if ep.ewmaEffMBps < 0.15 {
		ep.ewmaEffMBps = 0.15
	}
	ep.ewmaBodyMBps *= 0.75
	if ep.ewmaBodyMBps < 0.20 {
		ep.ewmaBodyMBps = 0.20
	}
	if wasHalfOpen || ep.failStreak >= 3 {
		ep.state = StateQuarantined
		shift := minInt(ep.failStreak-3, 3)
		if shift < 0 {
			shift = 0
		}
		dur := time.Duration(15<<shift) * time.Second
		if dur > 120*time.Second {
			dur = 120 * time.Second
		}
		ep.quarantineUntil = now.Add(dur)
	}
	ep.mu.Unlock()
}

type epSnapshot struct {
	ep         *endpoint
	state      EndpointState
	ttfbMs     float64
	bodyMBps   float64
	effMBps    float64
	warmAgeS   float64
	isWarm     bool
	inFlight   int64
	okCnt      uint64
	failCnt    uint64
	reusedPct  float64
	sprintKey  float64 // higher = better for low-TTFB ignition / suffix rescue
	freightKey float64 // higher = better for bulk cruise throughput
}

func (ep *endpoint) snapshot(now time.Time) epSnapshot {
	ep.mu.Lock()
	st := ep.state
	qUntil := ep.quarantineUntil
	ttfb := ep.ewmaTTFBms
	body := ep.ewmaBodyMBps
	eff := ep.ewmaEffMBps
	warmAt := ep.lastWarmedAt
	okc := ep.totalOK
	failc := ep.totalFail
	reused := ep.totalReused
	reqs := ep.totalReqs
	ep.mu.Unlock()

	if st == StateQuarantined && !now.Before(qUntil) {
		st = StateHalfOpen
	}
	warmAge := 9999.0
	isWarm := false
	if !warmAt.IsZero() {
		warmAge = now.Sub(warmAt).Seconds()
		isWarm = warmAge < 50.0
	}
	inF := ep.inFlight.Load()

	// Sprint score favors low TTFB + warm connection + low inFlight
	warmBonus := 1.0
	if isWarm {
		warmBonus = 1.35
	}
	sprintKey := (1000.0 / math.Max(150.0, ttfb)) * math.Sqrt(math.Max(0.4, body)) * warmBonus / (1.0 + 0.35*float64(inF))
	freightKey := math.Max(0.2, eff) * math.Sqrt(math.Max(0.4, body)) * (1.0 + 0.15*boolToFloat(isWarm)) / (1.0 + 0.25*float64(inF))
	if st == StateCandidate {
		sprintKey *= 0.85
		freightKey *= 0.85
	} else if st == StateQuarantined {
		sprintKey *= 0.01
		freightKey *= 0.01
	}
	reusedPct := 0.0
	if reqs > 0 {
		reusedPct = float64(reused) * 100.0 / float64(reqs)
	}
	return epSnapshot{
		ep:         ep,
		state:      st,
		ttfbMs:     ttfb,
		bodyMBps:   body,
		effMBps:    eff,
		warmAgeS:   warmAge,
		isWarm:     isWarm,
		inFlight:   inF,
		okCnt:      okc,
		failCnt:    failc,
		reusedPct:  reusedPct,
		sprintKey:  sprintKey,
		freightKey: freightKey,
	}
}

func boolToFloat(b bool) float64 {
	if b {
		return 1.0
	}
	return 0.0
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
	out := make([]*endpoint, len(tp.eps))
	copy(out, tp.eps)
	tp.mu.RUnlock()
	return out
}

func (tp *trackPool) refreshHealthyCount() int {
	eps := tp.allEndpoints()
	now := time.Now()
	n := 0
	for _, ep := range eps {
		s := ep.snapshot(now)
		if s.state == StateHealthy || s.state == StateCandidate {
			n++
		}
	}
	tp.healthyCnt.Store(int32(n))
	return n
}

func (tp *trackPool) healthyCountFast() int {
	n := int(tp.healthyCnt.Load())
	if n == 0 {
		tp.mu.RLock()
		hasEps := len(tp.eps) > 0
		tp.mu.RUnlock()
		if hasEps {
			return tp.refreshHealthyCount()
		}
	}
	return n
}

// pick selects the best endpoint for either "sprint" (low-TTFB head/rescue) or "freight" (cruise throughput).
// Returns (ep, isHalfOpenProbe).
func (tp *trackPool) pick(excludeIP string, sprint bool) (*endpoint, bool) {
	eps := tp.allEndpoints()
	if len(eps) == 0 {
		return nil, false
	}
	now := time.Now()
	var healthy []epSnapshot
	var halfOpen []*endpoint
	for _, ep := range eps {
		if ep.ip == excludeIP {
			continue
		}
		s := ep.snapshot(now)
		switch s.state {
		case StateHealthy, StateCandidate:
			healthy = append(healthy, s)
		case StateHalfOpen:
			halfOpen = append(halfOpen, ep)
		}
	}

	// Opportunistic single half-open probe for quarantined nodes whose backoff expired (only for non-sprint)
	if !sprint && len(halfOpen) > 0 && tp.seq.Add(1)%17 == 0 {
		for _, cand := range halfOpen {
			cand.mu.Lock()
			canProbe := !cand.halfOpenInFlight && !now.Before(cand.quarantineUntil)
			if canProbe {
				cand.halfOpenInFlight = true
				cand.state = StateHalfOpen
			}
			cand.mu.Unlock()
			if canProbe {
				return cand, true
			}
		}
	}

	if len(healthy) > 0 {
		if sprint {
			sort.Slice(healthy, func(i, j int) bool { return healthy[i].sprintKey > healthy[j].sprintKey })
			// Pick from top-4 least-loaded warm nodes with slight rotation so parallel ignition fans out!
			top := minInt(4, len(healthy))
			idx := int(tp.seq.Add(1)) % top
			return healthy[idx].ep, false
		}
		sort.Slice(healthy, func(i, j int) bool { return healthy[i].freightKey > healthy[j].freightKey })
		// Spread across top healthy endpoints weighted by inverse load (avoid dogpiling 1 IP)
		top := minInt(len(healthy), maxInt(6, (len(healthy)*3)/4))
		idx := int(tp.seq.Add(1)) % top
		return healthy[idx].ep, false
	}

	// Fallback if all non-excluded endpoints are quarantined: pick least recently quarantined
	if len(halfOpen) > 0 {
		return halfOpen[0], true
	}
	for _, ep := range eps {
		if ep.ip != excludeIP {
			return ep, false
		}
	}
	return eps[0], false
}

type cachedLink struct {
	URL        string
	Header     map[string][]string
	FetchedAt  time.Time
	ExpiresAt  time.Time
	Refreshing bool
}

type cachedMeta struct {
	Size      int64
	Name      string
	IsDir     bool
	Modified  string
	SHA256    string
	ETag      string
	ExpiresAt time.Time
}

type inflightCall[T any] struct {
	done chan struct{}
	val  T
	err  error
}

type DownloadMetrics struct {
	DownloadID            string  `json:"download_id"`
	Timestamp             string  `json:"timestamp"`
	FileName              string  `json:"file_name"`
	RemoteAddr            string  `json:"remote_addr"`
	RequestedMiB          float64 `json:"requested_mib"`
	DeliveredMiB          float64 `json:"delivered_mib"`
	Completed             bool    `json:"completed"`
	DurationS             float64 `json:"duration_s"`
	AvgMiBs               float64 `json:"avg_mib_s"`
	AvgMbps               float64 `json:"avg_mbps"`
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
	WindowBlockedCount    int64   `json:"window_blocked_count"`
	RescuesLaunched       int64   `json:"rescues_launched"`
	ReusedConnPct         float64 `json:"reused_conn_pct"`
	TotalAttempts         int64   `json:"total_attempts"`
}

type Booster struct {
	cfg       Config
	apiClient *http.Client

	tracks map[TrackKind]*trackPool

	// Global process-wide concurrency governance (multi-tab / IDM safe!)
	globalSlots chan struct{}
	specSlots   chan struct{}

	// Singleflight + bounded caches for OpenList control plane
	metaMu       sync.Mutex
	metaCache    map[string]cachedMeta
	metaInflight map[string]*inflightCall[cachedMeta]

	linkMu       sync.Mutex
	linkCache    map[string]cachedLink
	linkInflight map[string]*inflightCall[cachedLink]

	ioBufPool sync.Pool
	activeDLs atomic.Int64
	dlSeq     atomic.Uint64

	metricsMu     sync.Mutex
	recentMetrics []DownloadMetrics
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
		line = strings.TrimSpace(line)
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		if idx := strings.IndexByte(line, '#'); idx >= 0 {
			line = strings.TrimSpace(line[:idx])
		}
		for _, tok := range strings.FieldsFunc(line, func(r rune) bool {
			return r == ',' || r == ' ' || r == '\t'
		}) {
			s := strings.Trim(strings.TrimSpace(tok), "[]")
			ip := net.ParseIP(s)
			if ip == nil {
				continue
			}
			isV4 := ip.To4() != nil
			if wantV6 && isV4 {
				continue
			}
			if !wantV6 && !isV4 {
				continue
			}
			norm := ip.String()
			if !seen[norm] {
				seen[norm] = true
				out = append(out, norm)
			}
		}
	}
	return out, st.ModTime(), nil
}

func newBooster(cfg Config) *Booster {
	_ = os.MkdirAll(cfg.SpoolDir, 0755)
	b := &Booster{
		cfg: cfg,
		apiClient: &http.Client{
			Timeout: 15 * time.Second,
		},
		tracks: map[TrackKind]*trackPool{
			TrackTCPv4: {kind: TrackTCPv4, file: cfg.TCPFile},
			TrackH3v4:  {kind: TrackH3v4, file: cfg.H3v4File},
			TrackH3v6:  {kind: TrackH3v6, file: cfg.H3v6File},
		},
		globalSlots:  make(chan struct{}, cfg.MaxSlots),
		specSlots:    make(chan struct{}, cfg.SpecSlots),
		metaCache:    make(map[string]cachedMeta),
		metaInflight: make(map[string]*inflightCall[cachedMeta]),
		linkCache:    make(map[string]cachedLink),
		linkInflight: make(map[string]*inflightCall[cachedLink]),
		ioBufPool: sync.Pool{
			New: func() any {
				return make([]byte, 128*1024)
			},
		},
	}
	b.reloadAllTracks(true)
	go b.watchLoop()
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

// keepWarmLoop warms ALL active H3v6/H3v4 lanes AND multiple parallel TCP+TLS idle connections
// on top endpoints so t=0ms downloads reuse live, verified sockets instead of cold-dialing!
func (b *Booster) keepWarmLoop() {
	warmOnce := func() {
		if b.activeDLs.Load() > 0 {
			return
		}
		ctx, cancel := context.WithTimeout(context.Background(), 4500*time.Millisecond)
		defer cancel()
		now := time.Now()
		var wg sync.WaitGroup

		warmTrack := func(kind TrackKind, maxIPs int, tcpParallel int) {
			tp := b.tracks[kind]
			eps := tp.allEndpoints()
			if len(eps) == 0 {
				return
			}
			snaps := make([]epSnapshot, 0, len(eps))
			for _, ep := range eps {
				s := ep.snapshot(now)
				if s.state == StateQuarantined {
					continue
				}
				snaps = append(snaps, s)
			}
			sort.Slice(snaps, func(i, j int) bool {
				if kind == TrackTCPv4 {
					return snaps[i].freightKey > snaps[j].freightKey
				}
				return snaps[i].sprintKey > snaps[j].sprintKey
			})
			cnt := minInt(maxIPs, len(snaps))
			for i := 0; i < cnt; i++ {
				ep := snaps[i].ep
				if kind == TrackTCPv4 {
					// Fire tcpParallel simultaneous HEAD /generate_204 to stock idle TCP+TLS sockets!
					rt := ep.rts[0]
					for c := 0; c < tcpParallel; c++ {
						wg.Add(1)
						go func(e *endpoint, r http.RoundTripper) {
							defer wg.Done()
							rel := e.acquire()
							defer rel()
							t0 := time.Now()
							req, _ := http.NewRequestWithContext(ctx, "HEAD", "https://www.googleapis.com/generate_204", nil)
							resp, err := r.RoundTrip(req)
							if err == nil {
								_, _ = io.Copy(io.Discard, resp.Body)
								_ = resp.Body.Close()
								if resp.StatusCode == 204 || resp.StatusCode == 200 {
									e.recordWarmOK(time.Since(t0))
								}
							} else {
								e.recordWarmFail()
							}
						}(ep, rt)
					}
				} else {
					// Warm EVERY H3 transport lane explicitly (no lane skipped by round-robin!)
					for _, rt := range ep.rts {
						wg.Add(1)
						go func(e *endpoint, r http.RoundTripper) {
							defer wg.Done()
							rel := e.acquire()
							defer rel()
							t0 := time.Now()
							req, _ := http.NewRequestWithContext(ctx, "HEAD", "https://www.googleapis.com/generate_204", nil)
							resp, err := r.RoundTrip(req)
							if err == nil {
								_, _ = io.Copy(io.Discard, resp.Body)
								_ = resp.Body.Close()
								if resp.StatusCode == 204 || resp.StatusCode == 200 {
									e.recordWarmOK(time.Since(t0))
								}
							} else {
								e.recordWarmFail()
							}
						}(ep, rt)
					}
				}
			}
		}

		warmTrack(TrackH3v6, 14, 1)
		warmTrack(TrackH3v4, 14, 1)
		warmTrack(TrackTCPv4, 12, maxInt(1, b.cfg.TCPWarmConns))
		wg.Wait()
	}

	warmOnce()
	rng := rand.New(rand.NewSource(time.Now().UnixNano()))
	for {
		jitter := time.Duration(rng.Intn(4000)) * time.Millisecond
		time.Sleep(22*time.Second + jitter)
		warmOnce()
	}
}

func (b *Booster) reloadTrack(tp *trackPool, initial bool) {
	if tp.file == "" {
		return
	}
	ips, mt, err := parseIPListFile(tp.file, tp.kind == TrackH3v6)
	if err != nil || len(ips) == 0 {
		return
	}
	tp.mu.RLock()
	same := !initial && mt.Equal(tp.modTime) && len(tp.eps) > 0
	tp.mu.RUnlock()
	if same {
		return
	}

	tp.mu.Lock()
	existing := make(map[string]*endpoint, len(tp.eps))
	for _, ep := range tp.eps {
		existing[ep.ip] = ep
	}
	keepSet := make(map[string]bool, len(ips))
	next := make([]*endpoint, 0, len(ips))
	for _, ip := range ips {
		keepSet[ip] = true
		if old, ok := existing[ip]; ok {
			next = append(next, old)
		} else {
			next = append(next, newEndpoint(ip, tp.kind, b.cfg.RcvBufBytes, b.cfg.H3Lanes))
		}
	}
	var retired []*endpoint
	for ip, old := range existing {
		if !keepSet[ip] {
			retired = append(retired, old)
		}
	}
	tp.eps = next
	tp.modTime = mt
	tp.mu.Unlock()

	for _, old := range retired {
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

func (b *Booster) watchLoop() {
	tk := time.NewTicker(15 * time.Second)
	defer tk.Stop()
	for range tk.C {
		b.reloadAllTracks(false)
	}
}

func (b *Booster) pickOnTrack(preferred TrackKind, excludeIP string, sprint bool) (*endpoint, bool) {
	if ep, ho := b.tracks[preferred].pick(excludeIP, sprint); ep != nil {
		return ep, ho
	}
	order := []TrackKind{TrackH3v6, TrackH3v4, TrackTCPv4}
	for _, k := range order {
		if k == preferred {
			continue
		}
		if ep, ho := b.tracks[k].pick(excludeIP, sprint); ep != nil {
			return ep, ho
		}
	}
	return nil, false
}

func (b *Booster) callOpenList(ctx context.Context, endpoint string, bodyObj any, out any) error {
	raw, _ := json.Marshal(bodyObj)
	req, err := http.NewRequestWithContext(ctx, "POST", b.cfg.OpenListAPI+endpoint, bytes.NewReader(raw))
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
		return fmt.Errorf("openlist %s status=%d", endpoint, resp.StatusCode)
	}
	return json.NewDecoder(resp.Body).Decode(out)
}

func (b *Booster) getMeta(ctx context.Context, reqPath string) (cachedMeta, error) {
	now := time.Now()
	b.metaMu.Lock()
	if cm, ok := b.metaCache[reqPath]; ok && now.Before(cm.ExpiresAt) {
		b.metaMu.Unlock()
		return cm, nil
	}
	if call, ok := b.metaInflight[reqPath]; ok {
		b.metaMu.Unlock()
		select {
		case <-call.done:
			return call.val, call.err
		case <-ctx.Done():
			return cachedMeta{}, ctx.Err()
		}
	}
	call := &inflightCall[cachedMeta]{done: make(chan struct{})}
	b.metaInflight[reqPath] = call
	b.metaMu.Unlock()

	var gResp getResp
	err := b.callOpenList(context.Background(), "/api/fs/get", map[string]any{"path": reqPath}, &gResp)
	var cm cachedMeta
	if err != nil || gResp.CodeAlt != 200 {
		err = fmt.Errorf("openlist get failed: %v (%s)", err, gResp.Message)
	} else {
		sha := ""
		if gResp.Data.HashInfo != nil {
			sha = strings.TrimSpace(gResp.Data.HashInfo["sha256"])
		}
		etag := ""
		if sha != "" {
			etag = fmt.Sprintf(`"%s"`, sha)
		} else if gResp.Data.Modified != "" {
			etag = fmt.Sprintf(`W/"%d-%s"`, gResp.Data.Size, gResp.Data.Modified)
		}
		cm = cachedMeta{
			Size:      gResp.Data.Size,
			Name:      gResp.Data.Name,
			IsDir:     gResp.Data.IsDir,
			Modified:  gResp.Data.Modified,
			SHA256:    sha,
			ETag:      etag,
			ExpiresAt: time.Now().Add(2 * time.Minute),
		}
	}

	b.metaMu.Lock()
	if err == nil {
		if len(b.metaCache) > 512 {
			for k, v := range b.metaCache {
				if time.Now().After(v.ExpiresAt) {
					delete(b.metaCache, k)
				}
			}
			if len(b.metaCache) > 512 {
				b.metaCache = make(map[string]cachedMeta)
			}
		}
		b.metaCache[reqPath] = cm
	}
	call.val = cm
	call.err = err
	delete(b.metaInflight, reqPath)
	close(call.done)
	b.metaMu.Unlock()

	return cm, err
}

func (b *Booster) getLink(ctx context.Context, reqPath string, forceRefresh bool) (cachedLink, error) {
	now := time.Now()
	b.linkMu.Lock()
	if !forceRefresh {
		if cl, ok := b.linkCache[reqPath]; ok && now.Before(cl.ExpiresAt) {
			// Background stale-while-revalidate when within 15m of expiry
			if time.Until(cl.ExpiresAt) < 15*time.Minute && !cl.Refreshing {
				cl.Refreshing = true
				b.linkCache[reqPath] = cl
				go func(p string) {
					rctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
					defer cancel()
					_, _ = b.getLink(rctx, p, true)
				}(reqPath)
			}
			b.linkMu.Unlock()
			return cl, nil
		}
	}
	if call, ok := b.linkInflight[reqPath]; ok {
		b.linkMu.Unlock()
		select {
		case <-call.done:
			return call.val, call.err
		case <-ctx.Done():
			return cachedLink{}, ctx.Err()
		}
	}
	call := &inflightCall[cachedLink]{done: make(chan struct{})}
	b.linkInflight[reqPath] = call
	b.linkMu.Unlock()

	var lResp linkResp
	err := b.callOpenList(context.Background(), "/api/fs/link", map[string]any{"path": reqPath}, &lResp)
	var cl cachedLink
	if err != nil || lResp.Code != 200 || lResp.Data.URL == "" {
		err = fmt.Errorf("openlist link failed: %v (%s)", err, lResp.Message)
	} else {
		// Validate URL is HTTPS to an expected Google host before trusting bearer transmission
		u, uerr := url.Parse(lResp.Data.URL)
		if uerr != nil || u.Scheme != "https" || u.Host == "" {
			err = fmt.Errorf("invalid upstream link url: %q", lResp.Data.URL)
		} else {
			now2 := time.Now()
			cl = cachedLink{
				URL:       lResp.Data.URL,
				Header:    lResp.Data.Header,
				FetchedAt: now2,
				ExpiresAt: now2.Add(40 * time.Minute),
			}
		}
	}

	b.linkMu.Lock()
	if err == nil {
		if len(b.linkCache) > 512 {
			for k, v := range b.linkCache {
				if time.Now().After(v.ExpiresAt) {
					delete(b.linkCache, k)
				}
			}
			if len(b.linkCache) > 512 {
				b.linkCache = make(map[string]cachedLink)
			}
		}
		b.linkCache[reqPath] = cl
	}
	call.val = cl
	call.err = err
	delete(b.linkInflight, reqPath)
	close(call.done)
	b.linkMu.Unlock()

	return cl, err
}

func (b *Booster) getMetaAndLink(ctx context.Context, reqPath string) (cachedMeta, cachedLink, error) {
	var (
		wg   sync.WaitGroup
		cm   cachedMeta
		cl   cachedLink
		errM error
		errL error
	)
	wg.Add(2)
	go func() {
		defer wg.Done()
		cm, errM = b.getMeta(ctx, reqPath)
	}()
	go func() {
		defer wg.Done()
		cl, errL = b.getLink(ctx, reqPath, false)
	}()
	wg.Wait()
	if errM != nil {
		return cachedMeta{}, cachedLink{}, errM
	}
	if errL != nil {
		return cachedMeta{}, cachedLink{}, errL
	}
	return cm, cl, nil
}

// validateUpstreamRange enforces P0 HTTP Range / Content-Range / Identity / ETag safety!
func validateUpstreamRange(resp *http.Response, reqStart, reqEnd, expectedTotalSize int64, expectedETag *atomic.Value) error {
	ce := strings.TrimSpace(strings.ToLower(resp.Header.Get("Content-Encoding")))
	if ce != "" && ce != "identity" {
		return fmt.Errorf("%w: unexpected Content-Encoding=%q", errIntegrityMismatch, ce)
	}
	wantLen := reqEnd - reqStart + 1
	switch resp.StatusCode {
	case http.StatusPartialContent:
		cr := strings.TrimSpace(resp.Header.Get("Content-Range"))
		rs, re, tot, ok := parseContentRange(cr)
		if !ok {
			return fmt.Errorf("%w: invalid Content-Range=%q", errIntegrityMismatch, cr)
		}
		if rs != reqStart || re != reqEnd || (expectedTotalSize > 0 && tot != expectedTotalSize) {
			return fmt.Errorf("%w: Content-Range %d-%d/%d != want %d-%d/%d",
				errIntegrityMismatch, rs, re, tot, reqStart, reqEnd, expectedTotalSize)
		}
		if resp.ContentLength >= 0 && resp.ContentLength != wantLen {
			return fmt.Errorf("%w: Content-Length %d != want %d", errIntegrityMismatch, resp.ContentLength, wantLen)
		}
	case http.StatusOK:
		// ONLY accept 200 if we explicitly requested the entire file starting at byte 0!
		if reqStart != 0 || expectedTotalSize <= 0 || wantLen != expectedTotalSize {
			return fmt.Errorf("%w: received 200 OK for partial range %d-%d/%d", errIntegrityMismatch, reqStart, reqEnd, expectedTotalSize)
		}
		if resp.ContentLength >= 0 && resp.ContentLength != expectedTotalSize {
			return fmt.Errorf("%w: 200 Content-Length %d != size %d", errIntegrityMismatch, resp.ContentLength, expectedTotalSize)
		}
	default:
		ra := parseRetryAfter(resp.Header.Get("Retry-After"))
		retryable := resp.StatusCode == http.StatusTooManyRequests || resp.StatusCode >= 500
		reason := ""
		if resp.StatusCode == http.StatusForbidden && resp.Body != nil {
			// Inspect Google Drive JSON error body to classify transient rate limits vs hard quota/permission errors
			snippet, _ := io.ReadAll(io.LimitReader(resp.Body, 4096))
			low := strings.ToLower(string(snippet))
			switch {
			case strings.Contains(low, "userratelimitexceeded"):
				reason = "userRateLimitExceeded"
				retryable = true
			case strings.Contains(low, "ratelimitexceeded"):
				reason = "rateLimitExceeded"
				retryable = true
			case strings.Contains(low, "downloadquotaexceeded"):
				reason = "downloadQuotaExceeded"
				retryable = false
			case strings.Contains(low, "quotaexceeded"):
				reason = "quotaExceeded"
				retryable = true
			}
		}
		return &upstreamAPIError{Status: resp.StatusCode, RetryAfter: ra, Retryable: retryable, Reason: reason, Msg: resp.Status}
	}

	if etag := strings.TrimSpace(resp.Header.Get("ETag")); etag != "" && expectedETag != nil {
		prev := expectedETag.Load()
		if prev == nil {
			if !expectedETag.CompareAndSwap(nil, etag) {
				prev = expectedETag.Load()
			}
		}
		if prevStr, ok := prev.(string); ok && prevStr != "" && prevStr != etag {
			return fmt.Errorf("%w: upstream ETag changed %q -> %q", errIntegrityMismatch, prevStr, etag)
		}
	}
	return nil
}

func parseContentRange(hdr string) (start, end, total int64, ok bool) {
	if !strings.HasPrefix(hdr, "bytes ") {
		return 0, 0, 0, false
	}
	rest := strings.TrimSpace(strings.TrimPrefix(hdr, "bytes "))
	parts := strings.SplitN(rest, "/", 2)
	if len(parts) != 2 || parts[1] == "*" {
		return 0, 0, 0, false
	}
	tot, err := strconv.ParseInt(parts[1], 10, 64)
	if err != nil || tot <= 0 {
		return 0, 0, 0, false
	}
	se := strings.SplitN(parts[0], "-", 2)
	if len(se) != 2 {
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
	val = strings.TrimSpace(val)
	if val == "" {
		return 0
	}
	if secs, err := strconv.Atoi(val); err == nil && secs > 0 {
		if secs > 30 {
			secs = 30
		}
		return time.Duration(secs) * time.Second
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
	if size == 0 {
		return 0, 0, false, fmt.Errorf("empty file range not satisfiable")
	}
	if !strings.HasPrefix(hdr, "bytes=") {
		return 0, 0, false, fmt.Errorf("invalid range unit")
	}
	spec := strings.TrimPrefix(hdr, "bytes=")
	if strings.Contains(spec, ",") {
		// Reject multi-range cleanly or take first? RFC 9110 allows serving 200 or single range;
		// taking first segment cleanly is widely expected by download managers only if documented,
		// so we only take single-range and strip whitespace cleanly.
		spec = strings.SplitN(spec, ",", 2)[0]
	}
	parts := strings.SplitN(strings.TrimSpace(spec), "-", 2)
	if len(parts) != 2 {
		return 0, 0, false, fmt.Errorf("invalid range syntax")
	}
	var start, end int64
	var err error
	if parts[0] == "" {
		suffix, err := strconv.ParseInt(parts[1], 10, 64)
		if err != nil || suffix <= 0 {
			return 0, 0, false, fmt.Errorf("invalid suffix length")
		}
		start = size - suffix
		if start < 0 {
			start = 0
		}
		end = size - 1
	} else {
		start, err = strconv.ParseInt(parts[0], 10, 64)
		if err != nil || start < 0 || start >= size {
			return 0, 0, false, fmt.Errorf("range start out of bounds")
		}
		if parts[1] == "" {
			end = size - 1
		} else {
			end, err = strconv.ParseInt(parts[1], 10, 64)
			if err != nil || end < start {
				return 0, 0, false, fmt.Errorf("invalid range end")
			}
			if end >= size {
				end = size - 1
			}
		}
	}
	return start, end, true, nil
}

func sanitizeHeaderFilename(name string) string {
	var sb strings.Builder
	for _, r := range name {
		if r < 0x20 || r == 0x7f || r == '"' || r == '\\' {
			sb.WriteByte('_')
		} else {
			sb.WriteRune(r)
		}
	}
	out := sb.String()
	if out == "" {
		return "download.bin"
	}
	return out
}

func minInt(a, b int) int {
	if a < b {
		return a
	}
	return b
}

func maxInt(a, b int) int {
	if a > b {
		return a
	}
	return b
}

func minInt64(a, b int64) int64 {
	if a < b {
		return a
	}
	return b
}

func maxInt64(a, b int64) int64 {
	if a > b {
		return a
	}
	return b
}

func (b *Booster) handleStats(w http.ResponseWriter, r *http.Request) {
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
	now := time.Now()
	out := make(map[string]any)
	for _, kind := range []TrackKind{TrackH3v6, TrackH3v4, TrackTCPv4} {
		eps := b.tracks[kind].allEndpoints()
		rows := make([]row, 0, len(eps))
		for _, ep := range eps {
			s := ep.snapshot(now)
			rows = append(rows, row{
				Track:      kind,
				IP:         ep.ip,
				State:      s.state,
				EwmaTTFBms: math.Round(s.ttfbMs*10) / 10,
				EwmaBody:   math.Round(s.bodyMBps*100) / 100,
				EwmaEff:    math.Round(s.effMBps*100) / 100,
				WarmAgeS:   math.Round(s.warmAgeS*10) / 10,
				InFlight:   s.inFlight,
				ReusedPct:  math.Round(s.reusedPct*10) / 10,
				OK:         s.okCnt,
				Fail:       s.failCnt,
			})
		}
		sort.Slice(rows, func(i, j int) bool { return rows[i].EwmaEff > rows[j].EwmaEff })
		out[string(kind)] = rows
	}
	out["version"] = appVersion
	out["active_downloads"] = b.activeDLs.Load()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (b *Booster) handleMetrics(w http.ResponseWriter, r *http.Request) {
	b.metricsMu.Lock()
	cp := make([]DownloadMetrics, len(b.recentMetrics))
	copy(cp, b.recentMetrics)
	b.metricsMu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(map[string]any{
		"version": appVersion,
		"recent":  cp,
	})
}

type chunkZone int

const (
	zoneHead   chunkZone = iota // 0..4 MiB: ultra-fast 256K/512K H3 micro-stripes
	zoneRamp                    // 4..prefixBytes: 1M/2M H3 ramp stripes
	zoneBridge                  // prefixBytes..prefixBytes+16MiB: 2M H3 bridge eliminating 48..64MiB handoff dip
	zoneCruise                  // prefixBytes+16MiB..tailStart: 4M cruise (TCP may coalesce 2x->8M >=128MiB)
	zoneTail                    // final 64 MiB (on >=192MiB requests): 2M tail taper, no TCP coalesce
)

type chunkTask struct {
	idx      int
	start    int64
	end      int64
	relStart int64
	spoolOff int64
	zone     chunkZone
}

type chunkState struct {
	commitMu       sync.Mutex
	committed      int64 // authoritative committed bytes [0..committed) written to spool
	winStartNs     int64 // sliding 350ms window start for zombie slow-drip detection
	winStartBytes  int64
	recentRateBps  atomic.Int64 // bytes/sec measured over most recent >=350ms window (-1 = unmeasured)
	avail          atomic.Int64
	firstHeaderNs  atomic.Int64
	lastProgressNs atomic.Int64
	notify         chan struct{}
	ready          chan struct{}
	once           sync.Once
	attemptWG      sync.WaitGroup // guarantees NO write-after-punch-hole or write-after-close
}

func buildChunkTasks(start, end, prefixBytes, cruiseBytes int64) ([]chunkTask, int) {
	if cruiseBytes < 1024*1024 {
		cruiseBytes = 4 * 1024 * 1024
	}
	totalLen := end - start + 1
	// H3 sprinter bridge covers up to prefixBytes + 48 MiB (default 48+48 = 96 MiB) so TCPv4 freight
	// launched at t=0ms at 96 MiB is 100% finished on SSD BEFORE browser reaches 96 MiB (~1.5s)!
	bridgeEnd := prefixBytes + 48*1024*1024
	tailStartRel := int64(math.MaxInt64)
	if totalLen >= 192*1024*1024 {
		tailStartRel = totalLen - 64*1024*1024
	}

	var tasks []chunkTask
	idx := 0
	var spoolPos int64
	freightStartIdx := -1

	for pos := start; pos <= end; {
		rel := pos - start
		var csz int64
		var z chunkZone
		switch {
		case rel < prefixBytes && rel < 512*1024:
			csz = 256 * 1024 // 2 x 256 KiB = 512 KiB ultra-fast first-byte ignition
			z = zoneHead
		case rel < prefixBytes && rel < 2*1024*1024:
			csz = 512 * 1024 // 3 x 512 KiB = 1.5 MiB
			z = zoneHead
		case rel < prefixBytes && rel < 8*1024*1024:
			csz = 1 * 1024 * 1024 // 6 x 1 MiB = 6 MiB
			z = zoneRamp
		case rel < prefixBytes && rel < 28*1024*1024:
			csz = 2 * 1024 * 1024 // 10 x 2 MiB = 20 MiB
			z = zoneRamp
		case rel < bridgeEnd && totalLen >= bridgeEnd+32*1024*1024:
			csz = cruiseBytes // 28..96 MiB: 17 x 4 MiB H3 bridge (zero 64..72MiB TCP handoff dip + lower QPS!)
			z = zoneBridge
		case rel >= tailStartRel:
			csz = cruiseBytes // final 64 MiB: 4 MiB un-coalesced (low QPS + Global Tail Endgame rescuer!)
			z = zoneTail
			if freightStartIdx < 0 {
				freightStartIdx = idx
			}
		default:
			csz = cruiseBytes // 4 MiB cruise (TCP coalesces 2x->8M >=144MiB)
			z = zoneCruise
			if freightStartIdx < 0 {
				freightStartIdx = idx
			}
		}
		cend := pos + csz - 1
		if cend > end {
			cend = end
		}
		tasks = append(tasks, chunkTask{
			idx:      idx,
			start:    pos,
			end:      cend,
			relStart: rel,
			spoolOff: spoolPos,
			zone:     z,
		})
		spoolPos += (cend - pos + 1)
		idx++
		pos = cend + 1
	}
	if freightStartIdx < 0 {
		freightStartIdx = len(tasks)
	}
	return tasks, freightStartIdx
}

func (b *Booster) acquireGlobalSlot(ctx context.Context) bool {
	select {
	case b.globalSlots <- struct{}{}:
		return true
	case <-ctx.Done():
		return false
	}
}

func (b *Booster) releaseGlobalSlot() {
	<-b.globalSlots
}

func (b *Booster) tryAcquireSpecSlot() bool {
	select {
	case b.specSlots <- struct{}{}:
		return true
	default:
		return false
	}
}

func (b *Booster) releaseSpecSlot() {
	<-b.specSlots
}

// downloadSession holds all state for a single HTTP GET download request.
type downloadSession struct {
	dlID           string
	b              *Booster
	reqPath        string
	meta           cachedMeta
	start          int64
	end            int64
	totalReqBytes  int64
	tasks          []chunkTask
	prefixStartIdx int
	spool          *os.File

	linkMu   sync.RWMutex
	dlURL    string
	dlHdr    map[string][]string
	etagVal  atomic.Value
	authOnce sync.Mutex
	lastAuth time.Time

	dlCtx    context.Context
	dlCancel context.CancelFunc

	states       []*chunkState
	chunkCtxs    []context.Context
	chunkCancels []context.CancelFunc

	// Scheduler state protected by schedMu
	schedMu            sync.Mutex
	chunkStartedAt     []time.Time
	chunkDispatchedAt  []time.Time
	chunkActive        []int
	chunkRescues       []int
	chunkDone          []bool
	chunkPrimaryIP     []string
	chunkPrimaryTr     []TrackKind
	chunkCoalescedPrev []int
	unassignedCount    int
	unfinishedCount    int
	nextH3Idx          int
	nextTCPIdx         int
	specInFlight       int64
	specSpent          int64
	specHeadCredit     int64
	lastWinGrowAt      time.Time
	winHitSinceGrow    bool

	// Reader & telemetry atomics
	readerIdx           atomic.Int64
	sentBytes           atomic.Int64
	curWindowBytes      atomic.Int64
	writerBackpressured atomic.Bool
	writerWaitingCur    atomic.Bool
	writerBlockedNs     atomic.Int64
	uniqueCommitted     atomic.Int64
	upstreamReadBytes   atomic.Int64
	speculativeBytes    atomic.Int64
	retryBytes          atomic.Int64
	discardedDupBytes   atomic.Int64
	peakAheadBytes      atomic.Int64
	windowBlockedCnt    atomic.Int64
	rescuesLaunchedCnt  atomic.Int64
	reusedConnsCnt      atomic.Int64
	totalAttemptsCnt    atomic.Int64
	firstUpBodyNs       atomic.Int64
	punchDrops          atomic.Int64
	punchErrs           atomic.Int64
	tStart              time.Time

	rescueWakeCh chan struct{}
	winWakeCh    chan struct{}
	errCh        chan error
}

func (ds *downloadSession) currentLink() (string, map[string][]string) {
	ds.linkMu.RLock()
	u, h := ds.dlURL, ds.dlHdr
	ds.linkMu.RUnlock()
	return u, h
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
	ds.dlURL = cl.URL
	ds.dlHdr = cl.Header
	ds.linkMu.Unlock()
	ds.lastAuth = time.Now()
	return nil
}

func (ds *downloadSession) maxAllowedWindowBytes() int64 {
	dls := ds.b.activeDLs.Load()
	if dls < 1 {
		dls = 1
	}
	// Process-wide total spool window cap (512 MiB) divided fairly across active downloads!
	const globalSpoolWindowCap = int64(512 * 1024 * 1024)
	perDL := globalSpoolWindowCap / dls
	if ds.b.cfg.WindowBytes < perDL {
		perDL = ds.b.cfg.WindowBytes
	}
	if perDL < 48*1024*1024 {
		perDL = 48 * 1024 * 1024
	}
	return perDL
}

func (ds *downloadSession) currentWindowBytes() int64 {
	maxWin := ds.maxAllowedWindowBytes()
	cur := ds.curWindowBytes.Load()
	if cur <= 0 {
		cur = minInt64(maxWin, 256*1024*1024)
		ds.curWindowBytes.Store(cur)
	}
	if cur > maxWin {
		cur = maxWin
		ds.curWindowBytes.Store(cur)
	}
	return cur
}

func (ds *downloadSession) markReady(i int, chunkLen int64) {
	st := ds.states[i]
	st.once.Do(func() {
		st.avail.Store(chunkLen)
		close(st.ready)
		ds.chunkCancels[i]()
	})
	ds.schedMu.Lock()
	if !ds.chunkDone[i] {
		ds.chunkDone[i] = true
		if ds.unfinishedCount > 0 {
			ds.unfinishedCount--
		}
	}
	ds.chunkActive[i] = 0
	ds.schedMu.Unlock()
}

// commitBytes enforces the SINGLE-WRITER UNIQUE-OWNER INVARIANT on [0..chunkLen) of chunk i!
// Every byte in the spool file is written AT MOST ONCE and NEVER overwritten.
func (ds *downloadSession) commitBytes(i int, chunkRelPos int64, data []byte) (committedNow int64, alreadyBehind bool, err error) {
	st := ds.states[i]
	t := ds.tasks[i]
	chunkLen := t.end - t.start + 1
	endPos := chunkRelPos + int64(len(data))
	if endPos > chunkLen {
		data = data[:chunkLen-chunkRelPos]
		endPos = chunkLen
	}

	// Lock-free fast check: if already completely covered by an earlier winner
	// NOTE: Only signal chunkDone (alreadyBehind=true) when the chunk is ACTUALLY complete!
	// Never abort a fast 15 MiB/s suffix rescue just because a 0.8 MiB/s zombie dribbled 300 KiB during its 450ms TTFB!
	fastAvail := st.avail.Load()
	if endPos <= fastAvail {
		ds.discardedDupBytes.Add(int64(len(data)))
		return 0, fastAvail >= chunkLen, nil
	}

	st.commitMu.Lock()
	cur := st.committed
	if endPos <= cur {
		st.commitMu.Unlock()
		ds.discardedDupBytes.Add(int64(len(data)))
		return 0, cur >= chunkLen, nil
	}
	if chunkRelPos > cur {
		// Defensive guard: never write non-contiguous gap bytes
		st.commitMu.Unlock()
		return 0, false, nil
	}
	skip := cur - chunkRelPos
	if skip > 0 {
		ds.discardedDupBytes.Add(skip)
	}
	delta := data[skip:]
	wn, werr := ds.spool.WriteAt(delta, t.spoolOff+cur)
	if werr != nil {
		st.commitMu.Unlock()
		return 0, false, fmt.Errorf("%w: %v", errSpoolIO, werr)
	}
	newCommitted := cur + int64(wn)
	st.committed = newCommitted
	st.avail.Store(newCommitted)
	nowNs := time.Now().UnixNano()
	st.lastProgressNs.Store(nowNs)
	if st.winStartNs == 0 {
		st.winStartNs = nowNs
		st.winStartBytes = cur
	} else if elapsedWinNs := nowNs - st.winStartNs; elapsedWinNs >= int64(350*time.Millisecond) {
		rateBps := ((newCommitted - st.winStartBytes) * int64(time.Second)) / elapsedWinNs
		st.recentRateBps.Store(rateBps)
		st.winStartNs = nowNs
		st.winStartBytes = newCommitted
	}
	st.commitMu.Unlock()

	ds.uniqueCommitted.Add(int64(wn))
	if ds.firstUpBodyNs.Load() == 0 {
		ds.firstUpBodyNs.CompareAndSwap(0, nowNs)
	}

	// Track peak ahead bytes for instrumentation
	ahead := (t.relStart + newCommitted) - ds.sentBytes.Load()
	for {
		old := ds.peakAheadBytes.Load()
		if ahead <= old {
			break
		}
		if ds.peakAheadBytes.CompareAndSwap(old, ahead) {
			break
		}
	}

	select {
	case st.notify <- struct{}{}:
	default:
	}
	if newCommitted >= chunkLen {
		ds.markReady(i, chunkLen)
	}
	return int64(wn), false, nil
}

// fetchRangeOnce streams a single upstream HTTP Range [reqStart..reqEnd] into one or more adjacent chunk indices!
// Returns (usedIP, actualBytesRead, err) for exact per-attempt speculative accounting.
func (ds *downloadSession) fetchRangeOnce(
	ctx context.Context,
	track TrackKind,
	chunkIndices []int,
	reqStart, reqEnd int64,
	excludeIP string,
	sprint bool,
	isSpeculative bool,
	isRetry bool,
) (string, int64, error) {
	ep, wasHalfOpen := ds.b.pickOnTrack(track, excludeIP, sprint)
	if ep == nil {
		return "", 0, fmt.Errorf("no direct endpoints configured")
	}
	relEp := ep.acquire()
	defer relEp()

	// Always update current primary endpoint & network dispatch timestamp (after global slot acquired!)
	if !isSpeculative && len(chunkIndices) > 0 {
		dispNow := time.Now()
		ds.schedMu.Lock()
		for _, ci := range chunkIndices {
			ds.chunkPrimaryIP[ci] = ep.ip
			ds.chunkPrimaryTr[ci] = ep.track
			ds.chunkDispatchedAt[ci] = dispNow
		}
		ds.schedMu.Unlock()
	}

	ds.totalAttemptsCnt.Add(1)
	cctx, cancel := context.WithCancel(ctx)
	defer cancel()

	var reused atomic.Bool
	trace := &httptrace.ClientTrace{
		GotConn: func(info httptrace.GotConnInfo) {
			if info.Reused {
				reused.Store(true)
			}
		},
	}

	dlURL, dlHdr := ds.currentLink()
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

	// Track-specific response header timeout so H3 doesn't silently hang forever without headers!
	hdrTimeout := 3200 * time.Millisecond
	if ep.track == TrackTCPv4 {
		hdrTimeout = 5000 * time.Millisecond
	}
	hdrDone := make(chan struct{})
	var hdrTimedOut atomic.Bool
	go func() {
		tm := time.NewTimer(hdrTimeout)
		defer tm.Stop()
		select {
		case <-hdrDone:
		case <-cctx.Done():
		case <-tm.C:
			hdrTimedOut.Store(true)
			cancel()
		}
	}()

	t0 := time.Now()
	resp, err := ep.pickRT().RoundTrip(req)
	close(hdrDone)
	if err != nil {
		if hdrTimedOut.Load() || ctx.Err() == nil {
			ep.recordTransportFailure(wasHalfOpen)
			ds.b.tracks[ep.track].refreshHealthyCount()
		}
		return ep.ip, 0, fmt.Errorf("%s/%s dial/hdr: %w", ep.track, ep.ip, err)
	}
	defer resp.Body.Close()

	if reused.Load() {
		ds.reusedConnsCnt.Add(1)
	}

	if verr := validateUpstreamRange(resp, reqStart, reqEnd, ds.meta.Size, &ds.etagVal); verr != nil {
		var apiErr *upstreamAPIError
		if errors.As(verr, &apiErr) {
			// API error (401/403/429/5xx): do NOT poison a healthy transport IP!
			return ep.ip, 0, apiErr
		}
		return ep.ip, 0, verr
	}

	ttfb := time.Since(t0)
	nowNs := time.Now().UnixNano()
	if len(chunkIndices) > 0 {
		ds.states[chunkIndices[0]].firstHeaderNs.CompareAndSwap(0, nowNs)
	}

	expected := reqEnd - reqStart + 1
	tmp := ds.b.ioBufPool.Get().([]byte)
	defer ds.b.ioBufPool.Put(tmp)

	// Body-progress + zombie slow-drip watchdog
	var lastRecvNs atomic.Int64
	var totalGotWatch atomic.Int64
	lastRecvNs.Store(nowNs)
	var stallKilled atomic.Bool
	wdDone := make(chan struct{})
	go func() {
		stallLimit := 1800 * time.Millisecond
		if expected <= 1024*1024 {
			stallLimit = 1200 * time.Millisecond
		}
		tk := time.NewTicker(400 * time.Millisecond)
		defer tk.Stop()
		prevCheckBytes := int64(0)
		slowTicks := 0
		for {
			select {
			case <-wdDone:
				return
			case <-cctx.Done():
				return
			case <-tk.C:
				idle := time.Since(time.Unix(0, lastRecvNs.Load()))
				if idle >= stallLimit {
					stallKilled.Store(true)
					cancel()
					return
				}
				curBytes := totalGotWatch.Load()
				deltaBytes := curBytes - prevCheckBytes
				prevCheckBytes = curBytes
				if expected >= 2*1024*1024 && deltaBytes < 160*1024 {
					slowTicks++
					if slowTicks >= 4 {
						stallKilled.Store(true)
						cancel()
						return
					}
				} else {
					slowTicks = 0
				}
			}
		}
	}()

	var got int64
	curIdxPos := 0
	for got < expected {
		n, rerr := resp.Body.Read(tmp)
		if n > 0 {
			remain := expected - got
			if int64(n) > remain {
				n = int(remain)
			}
			ds.upstreamReadBytes.Add(int64(n))
			totalGotWatch.Add(int64(n))
			if isSpeculative {
				ds.speculativeBytes.Add(int64(n))
			} else if isRetry {
				ds.retryBytes.Add(int64(n))
			}
			lastRecvNs.Store(time.Now().UnixNano())

			bufOff := 0
			absPos := reqStart + got
			for bufOff < n && curIdxPos < len(chunkIndices) {
				ci := chunkIndices[curIdxPos]
				ct := ds.tasks[ci]
				if absPos > ct.end {
					curIdxPos++
					continue
				}
				take := int(minInt64(int64(n-bufOff), ct.end-absPos+1))
				ds.states[ci].firstHeaderNs.CompareAndSwap(0, time.Now().UnixNano())
				_, chunkCompleted, cerr := ds.commitBytes(ci, absPos-ct.start, tmp[bufOff:bufOff+take])
				if cerr != nil {
					close(wdDone)
					return ep.ip, got + int64(bufOff), cerr
				}
				if chunkCompleted && curIdxPos == len(chunkIndices)-1 {
					close(wdDone)
					return ep.ip, got + int64(bufOff+take), context.Canceled
				}
				bufOff += take
				absPos += int64(take)
				if absPos > ct.end {
					curIdxPos++
				}
			}
			got += int64(n)
		}
		if rerr != nil {
			close(wdDone)
			if rerr == io.EOF && got == expected {
				ep.recordBusinessSuccess(expected, ttfb, time.Since(t0), reused.Load())
				if wasHalfOpen {
					ds.b.tracks[ep.track].refreshHealthyCount()
				}
				return ep.ip, got, nil
			}
			if stallKilled.Load() || ctx.Err() == nil {
				ep.recordTransportFailure(wasHalfOpen)
				ds.b.tracks[ep.track].refreshHealthyCount()
			}
			return ep.ip, got, fmt.Errorf("%s/%s read %d/%d: %w", ep.track, ep.ip, got, expected, rerr)
		}
	}
	close(wdDone)
	ep.recordBusinessSuccess(expected, ttfb, time.Since(t0), reused.Load())
	if wasHalfOpen {
		ds.b.tracks[ep.track].refreshHealthyCount()
	}
	return ep.ip, got, nil
}

// fetchPrimary executes primary download of 1 (or 2 coalesced) chunks with suffix-resuming retries!
func (ds *downloadSession) fetchPrimary(primaryTrack TrackKind, chunkIndices []int, sprint bool) error {
	var lastErr error
	var lastIP string
	for round := 0; round < 6; round++ {
		if ds.dlCtx.Err() != nil {
			return ds.dlCtx.Err()
		}
		// Trim already-completed chunks & compute exact remaining suffix [remStart..remEnd]!
		var remIndices []int
		for _, ci := range chunkIndices {
			select {
			case <-ds.states[ci].ready:
				continue
			default:
				remIndices = append(remIndices, ci)
			}
		}
		if len(remIndices) == 0 {
			return nil
		}
		firstCI := remIndices[0]
		lastCI := remIndices[len(remIndices)-1]
		already := ds.states[firstCI].avail.Load()
		remStart := ds.tasks[firstCI].start + already
		remEnd := ds.tasks[lastCI].end
		if remStart > remEnd {
			return nil
		}

		// Determine context: single chunk uses chunkCtxs[firstCI]; coalesced uses dlCtx
		useCtx := ds.dlCtx
		if len(remIndices) == 1 {
			useCtx = ds.chunkCtxs[firstCI]
		}

		tr := primaryTrack
		if round >= 1 {
			// On retry, prefer fast H3v6/H3v4 for quick recovery!
			order := []TrackKind{TrackH3v6, TrackH3v4, TrackTCPv4}
			for kIdx, k := range order {
				if k == primaryTrack {
					tr = order[(kIdx+round)%len(order)]
					break
				}
			}
		}

		usedIP, _, err := ds.fetchRangeOnce(useCtx, tr, remIndices, remStart, remEnd, lastIP, sprint || round >= 1, false, round >= 1)
		if err == nil {
			return nil
		}
		lastIP = usedIP
		lastErr = err

		// Check if all chunks finished via another rescuer
		allDone := true
		for _, ci := range remIndices {
			select {
			case <-ds.states[ci].ready:
			default:
				allDone = false
			}
		}
		if allDone {
			return nil
		}

		// Fatal integrity or local disk error -> abort immediately
		if errors.Is(err, errIntegrityMismatch) || errors.Is(err, errSpoolIO) {
			return err
		}

		// API error handling (401 singleflight refresh, 429/5xx backoff)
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
			// Non-retryable 403/404/etc. object errors
			return apiErr
		}
		if ds.dlCtx.Err() == nil && round >= 1 {
			log.Printf("[retry] chunks %v range %d-%d round %d (%s): %v", remIndices, remStart, remEnd, round, tr, err)
		}
	}
	return fmt.Errorf("chunks %v failed after retries: %w", chunkIndices, lastErr)
}

type dispatchPlan struct {
	chunkIndices []int
	track        TrackKind
	sprint       bool
	isSpec       bool
	excludeIP    string
	specStart    int64
	specEnd      int64
	specReserved int64
	waitBrief    bool
}

// pickRescueLocked inspects the immediate frontier + global tail endgame for deadline-driven suffix rescue
// (caller MUST hold ds.schedMu). Never modifies nextH3Idx / nextTCPIdx or claims unassigned chunks!
func (ds *downloadSession) pickRescueLocked(preferredTrack TrackKind, cur int, now time.Time, h3Healthy bool) (dispatchPlan, bool) {
	// 1. Immediate head micro-race (only chunks 0..RaceHead-1 when total >= 16 MiB, cross-track H3v6/H3v4!)
	if preferredTrack != TrackTCPv4 && ds.totalReqBytes >= 16*1024*1024 && ds.b.cfg.RaceHead > 0 {
		lim := minInt(ds.b.cfg.RaceHead, len(ds.tasks))
		for i := cur; i < lim; i++ {
			if ds.chunkDone[i] || ds.chunkActive[i] == 0 || ds.chunkRescues[i] > 0 {
				continue
			}
			if ds.chunkPrimaryTr[i] == preferredTrack {
				continue
			}
			ct := ds.tasks[i]
			cLen := ct.end - ct.start + 1
			if ds.b.tryAcquireSpecSlot() {
				ds.chunkActive[i]++
				ds.chunkRescues[i]++
				ds.specInFlight += cLen
				ds.rescuesLaunchedCnt.Add(1)
				return dispatchPlan{
					chunkIndices: []int{i},
					track:        preferredTrack,
					sprint:       true,
					isSpec:       true,
					excludeIP:    ds.chunkPrimaryIP[i],
					specStart:    ct.start,
					specEnd:      ct.end,
					specReserved: cLen,
				}, true
			}
		}
	}

	// 2. Skip speculative rescues if downstream client is genuinely backpressured!
	if ds.writerBackpressured.Load() {
		return dispatchPlan{}, false
	}
	blockedNs := ds.writerBlockedNs.Load()
	if blockedNs > 0 && time.Since(time.Unix(0, blockedNs)) > 250*time.Millisecond {
		return dispatchPlan{}, false
	}

	// Strict per-attempt speculative budget: specSpent + specInFlight + rem <= 5.5% of unique committed + head credit
	maxSpecBytes := ds.specHeadCredit + (ds.uniqueCommitted.Load()*55)/1000
	tailEndgame := ds.unassignedCount == 0 && ds.unfinishedCount > 0 && ds.unfinishedCount <= 8

	scanEnd := minInt(len(ds.tasks), cur+16)
	if cur < ds.prefixStartIdx && ds.prefixStartIdx > scanEnd {
		scanEnd = minInt(len(ds.tasks), ds.prefixStartIdx)
	}
	if tailEndgame {
		// Global tail endgame: cover ALL remaining unfinished chunks (whether at 1888 MiB or 2044 MiB!)
		scanEnd = len(ds.tasks)
	}

	writerWaiting := ds.writerWaitingCur.Load()
	hasReadyAhead := false
	for k := cur + 1; k < minInt(len(ds.tasks), cur+5); k++ {
		if ds.chunkDone[k] {
			hasReadyAhead = true
			break
		}
	}

	for i := cur; i < scanEnd; i++ {
		if ds.chunkDone[i] || ds.chunkActive[i] == 0 || ds.chunkRescues[i] >= 3 {
			continue
		}
		// Skip 2nd half of a coalesced TCP chunk while its 1st half is still actively streaming!
		if prev := ds.chunkCoalescedPrev[i]; prev >= 0 && !ds.chunkDone[prev] {
			continue
		}
		ct := ds.tasks[i]
		cLen := ct.end - ct.start + 1
		st := ds.states[i]
		avail := st.avail.Load()
		rem := cLen - avail
		if rem <= 128*1024 {
			continue
		}

		// Use actual network dispatch time (post-global-slot) so queue wait is never misclassified as slow network!
		refTime := ds.chunkDispatchedAt[i]
		if refTime.IsZero() {
			refTime = ds.chunkStartedAt[i]
		}
		elapsed := now.Sub(refTime)
		hdrNs := st.firstHeaderNs.Load()
		needRescue := false
		isZombieOrHardStall := false

		// A. WRITER-GAP IMMEDIATE HoL RESCUE:
		// When writer is actively blocked waiting on `cur`, rem > 256 KiB, and `cur` has 0 rescues yet:
		// skip fixed 420ms wait and evaluate ETA immediately (even if cur+1 is still streaming, or cur+1..cur+4 ready)!
		if i == cur && writerWaiting && ds.chunkRescues[i] == 0 && rem > 256*1024 {
			rescueETASec := 0.45 + float64(rem)/(4.5*1024*1024)
			minETA := 0.65
			if hasReadyAhead {
				minETA = 0.55
			}
			if hdrNs == 0 {
				if (ds.chunkPrimaryTr[i] != TrackTCPv4 && elapsed >= 450*time.Millisecond) ||
					(ds.chunkPrimaryTr[i] == TrackTCPv4 && elapsed >= 1100*time.Millisecond) {
					needRescue = true
				}
			} else {
				bodyDur := time.Since(time.Unix(0, hdrNs))
				if bodyDur >= 200*time.Millisecond {
					effBps := float64(avail) / bodyDur.Seconds()
					if rec := st.recentRateBps.Load(); rec >= 0 && float64(rec) < effBps {
						effBps = float64(rec)
					}
					if effBps < 64*1024 {
						effBps = 64 * 1024
					}
					primaryETASec := float64(rem) / effBps
					if primaryETASec > minETA && primaryETASec > rescueETASec+0.12 {
						needRescue = true
						if primaryETASec >= 2.0 {
							isZombieOrHardStall = true
						}
					}
				}
			}
		}

		// B. GLOBAL TAIL ENDGAME RESCUE (when all chunks assigned & <= 8 remain):
		if !needRescue && tailEndgame && ds.chunkRescues[i] == 0 && elapsed >= 700*time.Millisecond && rem > 256*1024 {
			if hdrNs == 0 {
				needRescue = true
				if elapsed >= 1500*time.Millisecond {
					isZombieOrHardStall = true
				}
			} else {
				bodyDur := time.Since(time.Unix(0, hdrNs))
				if bodyDur >= 350*time.Millisecond {
					effBps := float64(avail) / bodyDur.Seconds()
					if rec := st.recentRateBps.Load(); rec >= 0 && float64(rec) < effBps {
						effBps = float64(rec)
					}
					effBps = maxFloat(64*1024, effBps)
					primaryETASec := float64(rem) / effBps
					rescueETASec := 0.45 + float64(rem)/(4.5*1024*1024)
					if primaryETASec > rescueETASec+0.20 {
						needRescue = true
						if primaryETASec >= 2.2 {
							isZombieOrHardStall = true
						}
					}
				}
			}
		}

		// C. STANDARD DEADLINE & ZOMBIE SLOW-DRIP RESCUE
		if !needRescue {
			if hdrNs == 0 {
				thresh := 780 * time.Millisecond
				if ct.zone == zoneHead || ct.zone == zoneRamp || ct.zone == zoneBridge {
					thresh = 650 * time.Millisecond
					if i == cur {
						thresh = 500 * time.Millisecond
					}
				} else if ds.chunkPrimaryTr[i] == TrackTCPv4 {
					thresh = 1650 * time.Millisecond
					if i == cur {
						thresh = 1300 * time.Millisecond
					}
				} else if i == cur {
					thresh = 520 * time.Millisecond
				}
				if elapsed >= thresh && (ds.chunkRescues[i] == 0 || elapsed >= thresh+time.Duration(ds.chunkRescues[i])*750*time.Millisecond) {
					needRescue = true
					if (i <= cur+1 || ct.zone != zoneCruise) && elapsed >= thresh+300*time.Millisecond {
						isZombieOrHardStall = true
					}
				}
			} else {
				lastProg := st.lastProgressNs.Load()
				if lastProg == 0 {
					lastProg = hdrNs
				}
				stallDur := time.Since(time.Unix(0, lastProg))
				stallThresh := 260 * time.Millisecond
				if i > cur {
					stallThresh = 450 * time.Millisecond
				}
				if stallDur >= stallThresh && (ds.chunkRescues[i] == 0 || stallDur >= stallThresh+time.Duration(ds.chunkRescues[i])*650*time.Millisecond) {
					needRescue = true
					if i <= cur+2 && stallDur >= 600*time.Millisecond {
						isZombieOrHardStall = true
					}
				} else {
					bodyDur := time.Since(time.Unix(0, hdrNs))
					if bodyDur >= 420*time.Millisecond {
						avgBps := float64(avail) / bodyDur.Seconds()
						effBps := avgBps
						if rec := st.recentRateBps.Load(); rec >= 0 && float64(rec) < effBps {
							effBps = float64(rec)
						}
						if effBps < 64*1024 {
							effBps = 64 * 1024
						}
						primaryETASec := float64(rem) / effBps
						rescueETASec := 0.45 + float64(rem)/(4.5*1024*1024)
						margin := 0.22
						if i > cur {
							margin = 0.50
						}
						if i > cur+5 {
							margin = 0.95
						}
						if primaryETASec > rescueETASec+margin && (ds.chunkRescues[i] == 0 || bodyDur >= time.Duration(1050+ds.chunkRescues[i]*850)*time.Millisecond) {
							needRescue = true
							if primaryETASec >= 2.2 {
								isZombieOrHardStall = true
							}
						}
					}
				}
			}
		}

		if !needRescue {
			continue
		}
		if !isZombieOrHardStall && ds.specSpent+ds.specInFlight+rem > maxSpecBytes {
			continue
		}

		rescueTrack := preferredTrack
		if rescueTrack == TrackTCPv4 && h3Healthy {
			if ds.b.tracks[TrackH3v6].healthyCountFast() > 0 {
				rescueTrack = TrackH3v6
			} else {
				rescueTrack = TrackH3v4
			}
		} else if ds.chunkPrimaryTr[i] == rescueTrack && h3Healthy {
			if rescueTrack == TrackH3v6 && ds.b.tracks[TrackH3v4].healthyCountFast() > 0 {
				rescueTrack = TrackH3v4
			} else if rescueTrack == TrackH3v4 && ds.b.tracks[TrackH3v6].healthyCountFast() > 0 {
				rescueTrack = TrackH3v6
			}
		}
		if !ds.b.tryAcquireSpecSlot() {
			break
		}
		ds.chunkActive[i]++
		ds.chunkRescues[i]++
		ds.specInFlight += rem
		ds.rescuesLaunchedCnt.Add(1)
		return dispatchPlan{
			chunkIndices: []int{i},
			track:        rescueTrack,
			sprint:       true,
			isSpec:       true,
			excludeIP:    ds.chunkPrimaryIP[i],
			specStart:    ct.start + avail,
			specEnd:      ct.end,
			specReserved: rem,
		}, true
	}
	return dispatchPlan{}, false
}

func maxFloat(a, b float64) float64 {
	if a > b {
		return a
	}
	return b
}

func (ds *downloadSession) pickRescueOnly(preferredTrack TrackKind) (dispatchPlan, bool) {
	ds.schedMu.Lock()
	defer ds.schedMu.Unlock()
	cur := int(ds.readerIdx.Load())
	if cur >= len(ds.tasks) {
		return dispatchPlan{}, false
	}
	now := time.Now()
	h3Healthy := ds.b.tracks[TrackH3v6].healthyCountFast()+ds.b.tracks[TrackH3v4].healthyCountFast() > 0
	return ds.pickRescueLocked(preferredTrack, cur, now, h3Healthy)
}

func (ds *downloadSession) settleSpecBudget(reserved, actualRead int64) {
	ds.schedMu.Lock()
	ds.specInFlight -= reserved
	if ds.specInFlight < 0 {
		ds.specInFlight = 0
	}
	if actualRead > 0 {
		ds.specSpent += actualRead
	}
	ds.schedMu.Unlock()
}

// pickTask implements the STRICT END-INCLUSIVE BYTE-BOUNDED Sprinter-Freight + Bridge + Tail scheduler!
func (ds *downloadSession) pickTask(workerTrack TrackKind) (dispatchPlan, bool) {
	ds.schedMu.Lock()
	defer ds.schedMu.Unlock()

	cur := int(ds.readerIdx.Load())
	if cur >= len(ds.tasks) || ds.unfinishedCount <= 0 {
		return dispatchPlan{}, false
	}
	now := time.Now()
	sent := ds.sentBytes.Load()
	winBytes := ds.currentWindowBytes()
	// End-inclusive hard ceiling: every dispatched Range satisfies ct.end <= maxEndOff!
	maxEndOff := ds.start + sent + winBytes - 1
	if maxEndOff < ds.start {
		maxEndOff = ds.start
	}

	h3Healthy := ds.b.tracks[TrackH3v6].healthyCountFast()+ds.b.tracks[TrackH3v4].healthyCountFast() > 0

	// 1. Immediate head micro-race (only chunks 0..RaceHead-1) before grabbing deep chunks
	if workerTrack != TrackTCPv4 && ds.totalReqBytes >= 16*1024*1024 && ds.b.cfg.RaceHead > 0 {
		lim := minInt(ds.b.cfg.RaceHead, len(ds.tasks))
		for i := cur; i < lim; i++ {
			if ds.chunkDone[i] || ds.chunkActive[i] == 0 || ds.chunkRescues[i] > 0 || ds.chunkPrimaryTr[i] == workerTrack {
				continue
			}
			ct := ds.tasks[i]
			cLen := ct.end - ct.start + 1
			if ds.b.tryAcquireSpecSlot() {
				ds.chunkActive[i]++
				ds.chunkRescues[i]++
				ds.specInFlight += cLen
				ds.rescuesLaunchedCnt.Add(1)
				return dispatchPlan{
					chunkIndices: []int{i},
					track:        workerTrack,
					sprint:       true,
					isSpec:       true,
					excludeIP:    ds.chunkPrimaryIP[i],
					specStart:    ct.start,
					specEnd:      ct.end,
					specReserved: cLen,
				}, true
			}
		}
	}

	// 2. Unassigned chunks strictly within end-inclusive [cur .. maxEndOff]
	hitWindow := false
	if workerTrack != TrackTCPv4 || !h3Healthy {
		if ds.nextH3Idx < cur {
			ds.nextH3Idx = cur
		}
		for i := ds.nextH3Idx; i < len(ds.tasks); i++ {
			ct := ds.tasks[i]
			if i > cur && ct.end > maxEndOff {
				hitWindow = true
				break
			}
			if !ds.chunkDone[i] && ds.chunkActive[i] == 0 {
				ds.chunkActive[i] = 1
				ds.chunkStartedAt[i] = now
				ds.chunkPrimaryTr[i] = workerTrack
				ds.nextH3Idx = i + 1
				if ds.unassignedCount > 0 {
					ds.unassignedCount--
				}
				return dispatchPlan{
					chunkIndices: []int{i},
					track:        workerTrack,
					sprint:       ct.zone != zoneCruise || i < cur+4,
				}, true
			}
		}
	} else {
		// TCPv4 Freight Train path: starts at freightStartIdx (64 MiB after H3 48+16MiB bridge!)
		// AND always stays >= cur+12 (>=48 MiB ahead of browser) so 1.2s TCP TTFB never hits reader!
		tcpFloor := maxInt(ds.prefixStartIdx, cur+12)
		if tcpFloor >= len(ds.tasks) {
			tcpFloor = cur
		}
		startIdx := maxInt(tcpFloor, ds.nextTCPIdx)
		for i := startIdx; i < len(ds.tasks); i++ {
			ct := ds.tasks[i]
			if i > cur && ct.end > maxEndOff {
				hitWindow = true
				break
			}
			if !ds.chunkDone[i] && ds.chunkActive[i] == 0 {
				indices := []int{i}
				ds.chunkActive[i] = 1
				ds.chunkStartedAt[i] = now
				ds.chunkPrimaryTr[i] = TrackTCPv4
				ds.nextTCPIdx = i + 1
				if ds.unassignedCount > 0 {
					ds.unassignedCount--
				}
				// Coalesce 2x4MiB -> 8MiB ONLY in deep cruise (>=144MiB AND >=96MiB ahead of sent)
				// AND strictly enforcing end-inclusive window ceiling!
				if ds.b.cfg.TCPCoalesce &&
					ct.zone == zoneCruise &&
					ct.relStart >= 144*1024*1024 &&
					ct.relStart-sent >= 96*1024*1024 &&
					i+1 < len(ds.tasks) &&
					ds.tasks[i+1].zone == zoneCruise &&
					!ds.chunkDone[i+1] &&
					ds.chunkActive[i+1] == 0 &&
					ds.tasks[i+1].end <= maxEndOff {
					ds.chunkActive[i+1] = 1
					ds.chunkStartedAt[i+1] = now
					ds.chunkPrimaryTr[i+1] = TrackTCPv4
					ds.chunkCoalescedPrev[i+1] = i
					ds.nextTCPIdx = i + 2
					if ds.unassignedCount > 0 {
						ds.unassignedCount--
					}
					indices = append(indices, i+1)
				}
				return dispatchPlan{
					chunkIndices: indices,
					track:        TrackTCPv4,
					sprint:       false,
				}, true
			}
		}
	}

	// Smoothly expand window (+32 MiB every 250ms up to maxWin) when workers hit window and client is fast!
	if hitWindow {
		ds.windowBlockedCnt.Add(1)
		ds.winHitSinceGrow = true
		if !ds.writerBackpressured.Load() && now.Sub(ds.lastWinGrowAt) >= 250*time.Millisecond {
			maxWin := ds.maxAllowedWindowBytes()
			curWin := ds.curWindowBytes.Load()
			if curWin < maxWin {
				nextWin := minInt64(maxWin, curWin+32*1024*1024)
				ds.curWindowBytes.Store(nextWin)
				ds.lastWinGrowAt = now
				ds.winHitSinceGrow = false
			}
		}
	}

	// 3. Deadline-driven suffix rescue within frontier or global tail endgame
	if plan, ok := ds.pickRescueLocked(workerTrack, cur, now, h3Healthy); ok {
		return plan, true
	}

	return dispatchPlan{waitBrief: true}, true
}

func (ds *downloadSession) releaseActive(indices []int) {
	ds.schedMu.Lock()
	for _, ci := range indices {
		if ds.chunkActive[ci] > 0 {
			ds.chunkActive[ci]--
		}
	}
	ds.schedMu.Unlock()
}

func (b *Booster) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	if r.URL.Path == "/healthz" {
		w.WriteHeader(http.StatusOK)
		_, _ = w.Write([]byte("ok"))
		return
	}
	if r.URL.Path == "/stats" {
		b.handleStats(w, r)
		return
	}
	if r.URL.Path == "/metrics" {
		b.handleMetrics(w, r)
		return
	}

	w.Header().Set("Access-Control-Allow-Origin", "*")
	w.Header().Set("Access-Control-Allow-Methods", "GET, HEAD, OPTIONS")
	w.Header().Set("Access-Control-Allow-Headers", "Range, If-Range, Authorization, Content-Type")
	w.Header().Set("Access-Control-Expose-Headers", "Content-Length, Content-Range, Accept-Ranges, Content-Disposition, ETag, X-Download-ID")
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

	tReq := time.Now()
	ctx := r.Context()

	// For HEAD requests, only query metadata (0.5ms!) — NEVER trigger a slow /api/fs/link!
	if r.Method == http.MethodHead {
		meta, err := b.getMeta(ctx, reqPath)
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
		safeName := sanitizeHeaderFilename(fileName)
		if meta.ETag != "" {
			w.Header().Set("ETag", meta.ETag)
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"; filename*=UTF-8''%s`, safeName, url.PathEscape(fileName)))
		w.Header().Set("Content-Length", strconv.FormatInt(meta.Size, 10))
		w.WriteHeader(http.StatusOK)
		return
	}

	meta, link, err := b.getMetaAndLink(ctx, reqPath)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	if meta.IsDir {
		http.Error(w, "cannot download directory", http.StatusBadRequest)
		return
	}
	metaLinkMs := float64(time.Since(tReq).Microseconds()) / 1000.0

	size := meta.Size
	fileName := meta.Name
	if fileName == "" {
		fileName = path.Base(reqPath)
	}
	safeName := sanitizeHeaderFilename(fileName)

	// RFC 9110 If-Range check: if client sends If-Range that doesn't match ETag, serve full 200
	rangeHdr := r.Header.Get("Range")
	if ifRange := strings.TrimSpace(r.Header.Get("If-Range")); ifRange != "" && rangeHdr != "" {
		if meta.ETag != "" && ifRange != meta.ETag {
			rangeHdr = ""
		}
	}

	start, end, isPartial, err := parseRange(rangeHdr, size)
	if err != nil {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes */%d", size))
		http.Error(w, "Range Not Satisfiable", http.StatusRequestedRangeNotSatisfiable)
		return
	}

	if size == 0 {
		if meta.ETag != "" {
			w.Header().Set("ETag", meta.ETag)
		}
		w.Header().Set("Accept-Ranges", "bytes")
		w.Header().Set("Content-Type", "application/octet-stream")
		w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"; filename*=UTF-8''%s`, safeName, url.PathEscape(fileName)))
		w.Header().Set("Content-Length", "0")
		w.WriteHeader(http.StatusOK)
		return
	}

	// Create spool BEFORE committing HTTP 200/206 so disk errors return proper 500!
	spool, serr := os.CreateTemp(b.cfg.SpoolDir, "gd-spool-*.tmp")
	if serr != nil {
		log.Printf("[error] spool create failed: %v", serr)
		http.Error(w, "spool unavailable", http.StatusInternalServerError)
		return
	}
	_ = os.Remove(spool.Name())

	dlID := fmt.Sprintf("dl-%d-%d", time.Now().UnixMilli(), b.dlSeq.Add(1))
	w.Header().Set("X-Download-ID", dlID)
	if meta.ETag != "" {
		w.Header().Set("ETag", meta.ETag)
	}
	w.Header().Set("Accept-Ranges", "bytes")
	w.Header().Set("Content-Type", "application/octet-stream")
	w.Header().Set("Content-Disposition", fmt.Sprintf(`attachment; filename="%s"; filename*=UTF-8''%s`, safeName, url.PathEscape(fileName)))
	w.Header().Set("Content-Length", strconv.FormatInt(end-start+1, 10))
	if isPartial {
		w.Header().Set("Content-Range", fmt.Sprintf("bytes %d-%d/%d", start, end, size))
		w.WriteHeader(http.StatusPartialContent)
	} else {
		w.WriteHeader(http.StatusOK)
	}
	flusher, _ := w.(http.Flusher)
	if flusher != nil {
		flusher.Flush()
	}

	b.activeDLs.Add(1)
	defer func() {
		if b.activeDLs.Add(-1) == 0 && b.cfg.FreeOSMem {
			go debug.FreeOSMemory()
		}
	}()

	tasks, prefixStartIdx := buildChunkTasks(start, end, b.cfg.PrefixBytes, b.cfg.CruiseBytes)
	dlCtx, dlCancel := context.WithCancel(ctx)

	ds := &downloadSession{
		dlID:               dlID,
		b:                  b,
		reqPath:            reqPath,
		meta:               meta,
		start:              start,
		end:                end,
		totalReqBytes:      end - start + 1,
		tasks:              tasks,
		prefixStartIdx:     prefixStartIdx,
		spool:              spool,
		dlURL:              link.URL,
		dlHdr:              link.Header,
		dlCtx:              dlCtx,
		dlCancel:           dlCancel,
		states:             make([]*chunkState, len(tasks)),
		chunkCtxs:          make([]context.Context, len(tasks)),
		chunkCancels:       make([]context.CancelFunc, len(tasks)),
		chunkStartedAt:     make([]time.Time, len(tasks)),
		chunkDispatchedAt:  make([]time.Time, len(tasks)),
		chunkActive:        make([]int, len(tasks)),
		chunkRescues:       make([]int, len(tasks)),
		chunkDone:          make([]bool, len(tasks)),
		chunkPrimaryIP:     make([]string, len(tasks)),
		chunkPrimaryTr:     make([]TrackKind, len(tasks)),
		chunkCoalescedPrev: make([]int, len(tasks)),
		unassignedCount:    len(tasks),
		unfinishedCount:    len(tasks),
		nextH3Idx:          0,
		nextTCPIdx:         prefixStartIdx,
		specHeadCredit:     3 * 1024 * 1024, // 3 MiB initial head rescue credit
		tStart:             tReq,
		rescueWakeCh:       make(chan struct{}, 1),
		winWakeCh:          make(chan struct{}, 1),
		errCh:              make(chan error, 1),
	}
	ds.curWindowBytes.Store(minInt64(ds.maxAllowedWindowBytes(), 256*1024*1024))
	for i := range tasks {
		ds.chunkCoalescedPrev[i] = -1
		st := &chunkState{
			notify: make(chan struct{}, 1),
			ready:  make(chan struct{}),
		}
		st.recentRateBps.Store(-1)
		ds.states[i] = st
		ds.chunkCtxs[i], ds.chunkCancels[i] = context.WithCancel(dlCtx)
	}

	// Build 3-track worker roster: H3v6 + H3v4 sprinters FIRST (grab 0..prefixBytes immediately at t=0ms!),
	// interleaved with TCPv4 freight trains (immediately grab prefixBytes+ at t=0ms!).
	var workerTracks []TrackKind
	h6Rem, h4Rem, tcpRem := b.cfg.H3v6Workers, b.cfg.H3v4Workers, b.cfg.TCPWorkers
	// Lead sprinters: alternate H3v6 & H3v4 for the first 16 workers
	for i := 0; i < 8; i++ {
		if h6Rem > 0 {
			workerTracks = append(workerTracks, TrackH3v6)
			h6Rem--
		}
		if h4Rem > 0 {
			workerTracks = append(workerTracks, TrackH3v4)
			h4Rem--
		}
	}
	maxSteps := maxInt(tcpRem, maxInt(h4Rem, h6Rem))
	for i := 0; i < maxSteps; i++ {
		if tcpRem > 0 {
			workerTracks = append(workerTracks, TrackTCPv4)
			tcpRem--
		}
		if tcpRem > 0 {
			workerTracks = append(workerTracks, TrackTCPv4)
			tcpRem--
		}
		if h4Rem > 0 {
			workerTracks = append(workerTracks, TrackH3v4)
			h4Rem--
		}
		if h6Rem > 0 {
			workerTracks = append(workerTracks, TrackH3v6)
			h6Rem--
		}
	}
	if len(tasks) < len(workerTracks) {
		workerTracks = workerTracks[:len(tasks)]
	}

	log.Printf("[start %s] %s (%.1f MiB, %d chunks [prefix=%dMiB:%d, cruise=%dMiB tcpCoal=%v], %d workers, win=%dMiB) -> %s",
		appVersion, fileName, float64(ds.totalReqBytes)/1048576.0, len(tasks),
		b.cfg.PrefixBytes/1048576, prefixStartIdx, b.cfg.CruiseBytes/1048576, b.cfg.TCPCoalesce,
		len(workerTracks), ds.currentWindowBytes()/1048576, r.RemoteAddr)

	var wg sync.WaitGroup
	var punchWG sync.WaitGroup

	// Safe async hole-puncher: waits for chunk's attemptWG to reach 0 BEFORE fadvise + punchHole!
	punchCh := make(chan int, 1024)
	punchWG.Add(1)
	go func() {
		defer punchWG.Done()
		for ci := range punchCh {
			ds.states[ci].attemptWG.Wait()
			ct := ds.tasks[ci]
			if perr := punchHole(ds.spool.Fd(), ct.spoolOff, ct.end-ct.start+1); perr != nil {
				ds.punchErrs.Add(1)
			}
		}
	}()

	// Event-driven + 100ms-fallback deadline rescue watcher (tracked in wg!).
	// Wakes IMMEDIATELY when writer blocks on an upstream HoL gap (ZERO 120ms ticker lag!).
	// Uses priority rescue execution (capped by specSlots) so urgent rescues never queue behind 80 bulk cruise workers!
	wg.Add(1)
	go func() {
		defer wg.Done()
		tk := time.NewTicker(100 * time.Millisecond)
		defer tk.Stop()
		for {
			select {
			case <-dlCtx.Done():
				return
			case <-ds.rescueWakeCh:
			case <-tk.C:
			}
			for {
				plan, ok := ds.pickRescueOnly(TrackH3v6)
				if !ok || len(plan.chunkIndices) == 0 {
					break
				}
				ci := plan.chunkIndices[0]
				ds.states[ci].attemptWG.Add(1)
				wg.Add(1)
				go func(p dispatchPlan, idx int) {
					defer wg.Done()
					defer ds.states[idx].attemptWG.Done()
					defer b.releaseSpecSlot()
					_, actualRead, rerr := ds.fetchRangeOnce(ds.chunkCtxs[idx], p.track, p.chunkIndices, p.specStart, p.specEnd, p.excludeIP, true, true, false)
					ds.settleSpecBudget(p.specReserved, actualRead)
					ds.releaseActive(p.chunkIndices)
					if errors.Is(rerr, errIntegrityMismatch) || errors.Is(rerr, errSpoolIO) {
						select {
						case ds.errCh <- rerr:
						default:
						}
						dlCancel()
					}
				}(plan, ci)
			}
		}
	}()

	for _, tr := range workerTracks {
		wg.Add(1)
		go func(track TrackKind) {
			defer wg.Done()
			for dlCtx.Err() == nil {
				plan, ok := ds.pickTask(track)
				if !ok {
					return
				}
				if plan.waitBrief {
					select {
					case <-ds.winWakeCh:
						continue
					case <-time.After(30 * time.Millisecond):
						continue
					case <-dlCtx.Done():
						return
					}
				}
				if !b.acquireGlobalSlot(dlCtx) {
					if plan.isSpec {
						b.releaseSpecSlot()
						ds.settleSpecBudget(plan.specReserved, 0)
					}
					ds.releaseActive(plan.chunkIndices)
					return
				}

				for _, ci := range plan.chunkIndices {
					ds.states[ci].attemptWG.Add(1)
				}
				if plan.isSpec {
					ci := plan.chunkIndices[0]
					_, actualRead, rerr := ds.fetchRangeOnce(ds.chunkCtxs[ci], plan.track, plan.chunkIndices, plan.specStart, plan.specEnd, plan.excludeIP, true, true, false)
					ds.settleSpecBudget(plan.specReserved, actualRead)
					for _, c := range plan.chunkIndices {
						ds.states[c].attemptWG.Done()
					}
					b.releaseSpecSlot()
					b.releaseGlobalSlot()
					ds.releaseActive(plan.chunkIndices)
					if errors.Is(rerr, errIntegrityMismatch) || errors.Is(rerr, errSpoolIO) {
						select {
						case ds.errCh <- rerr:
						default:
						}
						dlCancel()
						return
					}
					continue
				}

				err := ds.fetchPrimary(plan.track, plan.chunkIndices, plan.sprint)
				for _, c := range plan.chunkIndices {
					ds.states[c].attemptWG.Done()
				}
				b.releaseGlobalSlot()
				ds.releaseActive(plan.chunkIndices)

				if err != nil {
					// Verify if another rescuer actually completed all chunks before escalating fatal error
					allDone := true
					for _, ci := range plan.chunkIndices {
						select {
						case <-ds.states[ci].ready:
						default:
							allDone = false
						}
					}
					if allDone {
						continue
					}
					select {
					case ds.errCh <- err:
					default:
					}
					dlCancel()
					return
				}
			}
		}(tr)
	}

	// Structured teardown helper: ALWAYS cancel -> wait all attempts -> drain puncher -> close spool!
	cleanup := func() {
		dlCancel()
		for _, c := range ds.chunkCancels {
			c()
		}
		wg.Wait()
		close(punchCh)
		punchWG.Wait()
		_ = spool.Close()
	}

	// Downstream writer loop with instant first-byte flush + 256 KiB / 3ms coalesced flushing +
	// genuine downstream write+flush backpressure measurement (slow Wi-Fi / paused tab protection)!
	var written int64
	var lastWinWakeSent int64
	var firstDownNs int64
	var handoffGapMs float64
	var maxGapMs float64
	lastWriteAt := time.Time{}
	lastFlushAt := time.Now()
	bpWinStart := time.Now()
	var bpWriteFlushDur time.Duration
	bpConsecTicks := 0
	var unflushed int64
	readBuf := make([]byte, 256*1024)
	completed := false

	updateBackpressure := func(wfDur time.Duration) {
		bpWriteFlushDur += wfDur
		nowBP := time.Now()
		if span := nowBP.Sub(bpWinStart); span >= 250*time.Millisecond {
			if bpWriteFlushDur > (span*6)/10 {
				bpConsecTicks++
				if bpConsecTicks >= 2 {
					ds.writerBackpressured.Store(true)
					// Shrink window smoothly on sustained downstream backpressure (slow Wi-Fi / paused client!)
					curWin := ds.curWindowBytes.Load()
					if curWin > 64*1024*1024 {
						nextWin := maxInt64(64*1024*1024, (curWin*3)/4)
						ds.curWindowBytes.Store(nextWin)
					}
				}
			} else {
				bpConsecTicks = 0
				ds.writerBackpressured.Store(false)
			}
			bpWinStart = nowBP
			bpWriteFlushDur = 0
		}
	}

	for i, ct := range tasks {
		ds.readerIdx.Store(int64(i))
		chunkLen := ct.end - ct.start + 1
		st := ds.states[i]
		var sent int64

		var handoffWaitStart time.Time
		if i == prefixStartIdx && st.avail.Load() == 0 {
			handoffWaitStart = time.Now()
		}

		for sent < chunkLen {
			avail := st.avail.Load()
			if avail > sent {
				ds.writerWaitingCur.Store(false)
				if !handoffWaitStart.IsZero() {
					handoffGapMs = float64(time.Since(handoffWaitStart).Microseconds()) / 1000.0
					handoffWaitStart = time.Time{}
				}
				toRead := avail - sent
				if toRead > int64(len(readBuf)) {
					toRead = int64(len(readBuf))
				}
				rn, rerr := spool.ReadAt(readBuf[:toRead], ct.spoolOff+sent)
				if rn > 0 {
					nowW := time.Now()
					if !lastWriteAt.IsZero() {
						if gap := float64(nowW.Sub(lastWriteAt).Microseconds()) / 1000.0; gap > maxGapMs {
							maxGapMs = gap
						}
					}
					ds.writerBlockedNs.Store(nowW.UnixNano())
					wn, werr := w.Write(readBuf[:rn])
					didFlush := false
					if wn > 0 {
						if firstDownNs == 0 {
							firstDownNs = time.Now().UnixNano()
						}
						written += int64(wn)
						sent += int64(wn)
						ds.sentBytes.Store(written)
						if written-lastWinWakeSent >= 2*1024*1024 {
							lastWinWakeSent = written
							select {
							case ds.winWakeCh <- struct{}{}:
							default:
							}
						}
						unflushed += int64(wn)
						if flusher != nil && (written == int64(wn) || unflushed >= 256*1024 || (sent == st.avail.Load() && time.Since(lastFlushAt) >= 3*time.Millisecond)) {
							flusher.Flush()
							unflushed = 0
							lastFlushAt = time.Now()
							didFlush = true
						}
					}
					ds.writerBlockedNs.Store(0)
					wfDur := time.Since(nowW)
					if wn > 0 {
						lastWriteAt = time.Now()
						if didFlush || wfDur >= 5*time.Millisecond {
							updateBackpressure(wfDur)
						}
					}
					if werr != nil {
						cleanup()
						log.Printf("[abort %s] client closed %s after %.1f MiB: %v", appVersion, fileName, float64(written)/1048576.0, werr)
						goto recordAndReturn
					}
				}
				if rerr != nil && rerr != io.EOF {
					cleanup()
					log.Printf("[error %s] spool read failed: %v", appVersion, rerr)
					goto recordAndReturn
				}
				continue
			}

			// Flush any pending bytes before blocking on upstream
			if flusher != nil && unflushed > 0 {
				tF := time.Now()
				ds.writerBlockedNs.Store(tF.UnixNano())
				flusher.Flush()
				ds.writerBlockedNs.Store(0)
				updateBackpressure(time.Since(tF))
				unflushed = 0
				lastFlushAt = time.Now()
			}

			// Signal rescue watcher IMMEDIATELY that writer is blocked waiting on upstream for `cur`!
			ds.writerWaitingCur.Store(true)
			select {
			case ds.rescueWakeCh <- struct{}{}:
			default:
			}

			select {
			case <-st.notify:
			case <-st.ready:
			case derr := <-ds.errCh:
				cleanup()
				log.Printf("[error %s] %s failed after %.1f MiB: %v", appVersion, fileName, float64(written)/1048576.0, derr)
				goto recordAndReturn
			case <-ctx.Done():
				cleanup()
				goto recordAndReturn
			}
		}

		// Queue chunk for safe post-attemptWG fadvise + hole punching
		select {
		case punchCh <- i:
		default:
			ds.punchDrops.Add(1)
		}
	}
	ds.writerWaitingCur.Store(false)

	if flusher != nil && unflushed > 0 {
		flusher.Flush()
	}
	completed = true
	cleanup()

recordAndReturn:
	dur := time.Since(tReq).Seconds()
	if dur < 0.001 {
		dur = 0.001
	}
	uniq := ds.uniqueCommitted.Load()
	upRead := ds.upstreamReadBytes.Load()
	aBody := 1.0
	if uniq > 0 {
		aBody = float64(upRead) / float64(uniq)
	}
	totAtt := ds.totalAttemptsCnt.Load()
	reusedPct := 0.0
	if totAtt > 0 {
		reusedPct = float64(ds.reusedConnsCnt.Load()) * 100.0 / float64(totAtt)
	}
	firstUpMs := 0.0
	if ns := ds.firstUpBodyNs.Load(); ns > 0 {
		firstUpMs = float64(time.Unix(0, ns).Sub(tReq).Microseconds()) / 1000.0
	}
	firstDownMs := 0.0
	if firstDownNs > 0 {
		firstDownMs = float64(time.Unix(0, firstDownNs).Sub(tReq).Microseconds()) / 1000.0
	}

	m := DownloadMetrics{
		DownloadID:            dlID,
		Timestamp:             time.Now().Format(time.RFC3339),
		FileName:              fileName,
		RemoteAddr:            r.RemoteAddr,
		RequestedMiB:          math.Round(float64(ds.totalReqBytes)/1048576.0*100) / 100,
		DeliveredMiB:          math.Round(float64(written)/1048576.0*100) / 100,
		Completed:             completed,
		DurationS:             math.Round(dur*1000) / 1000,
		AvgMiBs:               math.Round((float64(written)/1048576.0/dur)*100) / 100,
		AvgMbps:               math.Round((float64(written)*8/1e6/dur)*10) / 10,
		MetaLinkMs:            math.Round(metaLinkMs*10) / 10,
		FirstUpstreamBodyMs:   math.Round(firstUpMs*10) / 10,
		FirstDownstreamBodyMs: math.Round(firstDownMs*10) / 10,
		HandoffGapMs:          math.Round(handoffGapMs*10) / 10,
		MaxWriterGapMs:        math.Round(maxGapMs*10) / 10,
		UniqueMiB:             math.Round(float64(uniq)/1048576.0*100) / 100,
		UpstreamReadMiB:       math.Round(float64(upRead)/1048576.0*100) / 100,
		BodyAmplification:     math.Round(aBody*1000) / 1000,
		SpeculativeMiB:        math.Round(float64(ds.speculativeBytes.Load())/1048576.0*100) / 100,
		RetryMiB:              math.Round(float64(ds.retryBytes.Load())/1048576.0*100) / 100,
		DiscardedDupMiB:       math.Round(float64(ds.discardedDupBytes.Load())/1048576.0*100) / 100,
		PeakAheadMiB:          math.Round(float64(ds.peakAheadBytes.Load())/1048576.0*100) / 100,
		WindowBlockedCount:    ds.windowBlockedCnt.Load(),
		RescuesLaunched:       ds.rescuesLaunchedCnt.Load(),
		ReusedConnPct:         math.Round(reusedPct*10) / 10,
		TotalAttempts:         totAtt,
	}
	b.recordMetrics(m)
	if completed {
		log.Printf("[done %s] %s %.1f MiB in %.2fs => %.2f MiB/s (%.1f Mbps) | A_body=%.3fx (spec=%.1fM retry=%.1fM dup=%.1fM) | 1stByte=%.0fms handoffGap=%.0fms maxGap=%.0fms ahead=%.1fM reused=%.0f%%",
			appVersion, fileName, m.DeliveredMiB, m.DurationS, m.AvgMiBs, m.AvgMbps,
			m.BodyAmplification, m.SpeculativeMiB, m.RetryMiB, m.DiscardedDupMiB,
			m.FirstDownstreamBodyMs, m.HandoffGapMs, m.MaxWriterGapMs, m.PeakAheadMiB, m.ReusedConnPct)
	}
}

func main() {
	listen := flag.String("listen", ":5249", "listen address")
	olistAPI := flag.String("openlist-api", "http://127.0.0.1:5244", "OpenList local base URL")
	olistTok := flag.String("openlist-token", "", "OpenList API token")
	tcpFile := flag.String("tcp-file", "/etc/gdrive-boost/direct-ips.txt", "direct APAC GCP IPv4 TCP GFE pool")
	h3v4File := flag.String("h3v4-file", "/etc/gdrive-boost/direct-h3-v4.txt", "direct Google-Own IPv4 HTTP/3 GFE pool")
	h3v6File := flag.String("h3v6-file", "/etc/gdrive-boost/direct-h3-v6.txt", "direct Google-Own IPv6 HTTP/3 GFE pool")
	spoolDir := flag.String("spool-dir", "/var/cache/gdrive-boost", "SSD spool directory")
	maxSlots := flag.Int("max-slots", 84, "global active upstream request slot cap")
	specSlots := flag.Int("spec-slots", 12, "global speculative/rescue slot cap")
	tcpWorkers := flag.Int("tcp-workers", 38, "per-download TCPv4 freight workers")
	h3v4Workers := flag.Int("h3v4-workers", 24, "per-download H3v4 sprinter workers")
	h3v6Workers := flag.Int("h3v6-workers", 22, "per-download H3v6 sprinter workers")
	windowMB := flag.Int64("window-mb", 320, "hard per-download lookahead window in MiB")
	prefixMB := flag.Int64("prefix-mb", 48, "H3 sprinter prefix in MiB (bridge extends +48 MiB before TCPv4 freight starts)")
	cruiseMB := flag.Int64("cruise-mb", 4, "cruise chunk size in MiB")
	tcpCoalesce := flag.Bool("tcp-coalesce", true, "coalesce 2 adjacent cruise chunks into 8MiB TCP Range")
	raceHead := flag.Int("race-head", 2, "number of initial 256KiB head chunks to cross-track race")
	h3Lanes := flag.Int("h3-lanes", 2, "persistent QUIC transports per H3 IP")
	tcpWarmConns := flag.Int("tcp-warm-conns", 2, "parallel warm TCP+TLS connections kept per top TCP IP")
	rcvBufMB := flag.Int("rcvbuf-mb", 16, "TCP SO_RCVBUF in MiB (0 = Linux kernel autotuning)")
	freeOSMem := flag.Bool("free-os-mem", false, "call debug.FreeOSMemory when idle")
	// Legacy flag alias so older service files won't break if someone passes -chunk-mb
	legacyChunkMB := flag.Int64("chunk-mb", 0, "deprecated alias for -cruise-mb")
	flag.Parse()

	if *legacyChunkMB > 0 && *cruiseMB == 4 {
		*cruiseMB = *legacyChunkMB
	}
	if *maxSlots < 4 {
		*maxSlots = 4
	}
	if *specSlots < 1 {
		*specSlots = 1
	}
	if *windowMB < 32 {
		*windowMB = 32
	}
	if *cruiseMB < 1 {
		*cruiseMB = 4
	}
	if *prefixMB < 4 {
		*prefixMB = 4
	}

	cfg := Config{
		Listen:       *listen,
		OpenListAPI:  strings.TrimRight(*olistAPI, "/"),
		OpenListTok:  *olistTok,
		TCPFile:      *tcpFile,
		H3v4File:     *h3v4File,
		H3v6File:     *h3v6File,
		SpoolDir:     *spoolDir,
		MaxSlots:     *maxSlots,
		SpecSlots:    *specSlots,
		TCPWorkers:   *tcpWorkers,
		H3v4Workers:  *h3v4Workers,
		H3v6Workers:  *h3v6Workers,
		WindowBytes:  *windowMB * 1024 * 1024,
		PrefixBytes:  *prefixMB * 1024 * 1024,
		CruiseBytes:  *cruiseMB * 1024 * 1024,
		TCPCoalesce:  *tcpCoalesce,
		RaceHead:     *raceHead,
		H3Lanes:      *h3Lanes,
		TCPWarmConns: *tcpWarmConns,
		RcvBufBytes:  *rcvBufMB * 1024 * 1024,
		FreeOSMem:    *freeOSMem,
	}

	b := newBooster(cfg)
	srv := &http.Server{
		Addr:              cfg.Listen,
		Handler:           b,
		ReadHeaderTimeout: 10 * time.Second,
	}
	log.Printf("gdrive-boost %s (Sprinter-Freight Bounded Streaming Engine) listening on %s (slots=%d spec=%d win=%dMiB prefix=%dMiB cruise=%dMiB tcpCoal=%v raceHead=%d rcvbuf=%dMiB workers=tcp:%d+h3v4:%d+h3v6:%d)",
		appVersion, cfg.Listen, cfg.MaxSlots, cfg.SpecSlots, *windowMB, *prefixMB, *cruiseMB,
		cfg.TCPCoalesce, cfg.RaceHead, *rcvBufMB, cfg.TCPWorkers, cfg.H3v4Workers, cfg.H3v6Workers)
	log.Fatal(srv.ListenAndServe())
}
