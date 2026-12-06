package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"github.com/quic-go/quic-go"
	"log"
	"math"
	"net"
	"net/http"
	"os"
	ossignal "os/signal"
	"runtime"
	"runtime/debug"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const appVersion = "v10.3"

type (
	TrackKind     string
	EndpointState string
)

const (
	TrackTCPv4 TrackKind = "tcp4"
	TrackH3v4  TrackKind = "h3v4"
	TrackH3v6  TrackKind = "h3v6"

	StateCandidate   EndpointState = "candidate"
	StateHealthy     EndpointState = "healthy"
	StateQuarantined EndpointState = "quarantined"
	StateHalfOpen    EndpointState = "half_open"
)

type Config struct {
	NodeMemory                                   string
	WarmFor, TailDelay                           time.Duration
	RequestBurst                                 int
	H3WarmBytes                                  int64
	Listen, OpenListAPI, OpenListTok, CORSOrigin string
	TCPFile, H3v4File, H3v6File                  string
	MaxSlots, SpecSlots                          int
	TCPWorkers, H3v4Workers, H3v6Workers         int
	WindowBytes, ResidentBytes, GlobalResCap     int64
	H3Lanes, TCPWarmConns                        int
	RequestRate                                  float64
	StallAbort                                   time.Duration
	PerfLog                                      PerfLogConfig
}

type upstreamAPIError struct {
	QuotaUntil  time.Time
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

func hostPortOr443(addr string) string {
	if _, port, err := net.SplitHostPort(addr); err == nil {
		return port
	}
	return "443"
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
	MaxWriterGapMs        float64 `json:"max_writer_gap_ms"`
	UniqueMiB             float64 `json:"unique_mib"`
	UpstreamReadMiB       float64 `json:"upstream_read_mib"`
	BodyAmplification     float64 `json:"a_body"`
	SpeculativeMiB        float64 `json:"speculative_mib"`
	RetryMiB              float64 `json:"retry_mib"`
	DiscardedDupMiB       float64 `json:"discarded_dup_mib"`
	PeakAheadMiB          float64 `json:"peak_ahead_mib"`
	PeakStagingMiB        float64 `json:"peak_staging_mib"`
	PeakResidentMiB       float64 `json:"peak_resident_mib"`
	H3BodySharePct        float64 `json:"h3_body_share_pct"`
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

func (b *Booster) recordMetrics(m DownloadMetrics) {
	b.metricsMu.Lock()
	b.recentMetrics = append(b.recentMetrics, m)
	if len(b.recentMetrics) > 20 {
		b.recentMetrics = b.recentMetrics[len(b.recentMetrics)-20:]
	}
	b.metricsMu.Unlock()
}

func round1(v float64) float64 { return math.Round(v*10) / 10 }
func round2(v float64) float64 { return math.Round(v*100) / 100 }
func round3(v float64) float64 { return math.Round(v*1000) / 1000 }

type Booster struct {
	cfg                  Config
	tun                  Tunables
	apiClient            *http.Client
	buses                map[TrackKind]*sharedUDPBus
	metaCache            sfCache[cachedMeta]
	linkCache            sfCache[cachedLink]
	spool                spoolFactory
	sched                *schedulerRuntime
	ctx                  context.Context
	cancel               context.CancelFunc
	closeOnce            sync.Once
	handlers, background sync.WaitGroup
	gate                 sync.Mutex
	closing              bool
	oldDrivePath         atomic.Bool
	headPrefetchMu    sync.Mutex
	headPrefetchAt    time.Time
	headPrefetched    map[string]time.Time
	dirPrefetchMu     sync.Mutex
	dirPrefetched     map[string]time.Time
	keepaliveMu       sync.Mutex
	lastKnownLinkPath string
	lastOpenListLink  time.Time
	lastClientAccess  time.Time
	keepaliveNext     time.Time
	keepaliveFails    int
	activeDLs         atomic.Int64
	dlEpoch           atomic.Uint64
	idleFreeMu        sync.Mutex
	idleTimer         *time.Timer
	dlSeq             atomic.Uint64
	metricsMu            sync.Mutex
	recentMetrics        []DownloadMetrics
	perf                 *PerfLogger
}

func newBooster(cfg Config) *Booster { return makeBooster(cfg, true) }

func makeBooster(cfg Config, reload bool) *Booster {
	t := defaults()
	t.WarmFor, t.TailDelay = cfg.WarmFor, cfg.TailDelay
	t.H3WarmBytes = cfg.H3WarmBytes
	if cfg.RequestBurst > 0 {
		t.RequestBurst = cfg.RequestBurst
	}
	if mem := memoryLimit(); mem > 0 && mem <= SmallHost {
		t.H3WarmBytes = 0
		t.H2Floor = max(MiB, t.H2Floor/2)
		t.H2Stream = max(MiB, t.H2Stream/2)
		t.TCPClamp = max(MiB, t.TCPClamp/2)
		t.Resident = SmallResident
		t.GlobalResident = SmallGlobal
		t.StartupSlots = SmallStartup
		t.GlobalResident = min(t.GlobalResident, max(2*spoolBlock, mem/5))
		t.Resident = min(t.Resident, t.GlobalResident)
		t.QUICStream = max(uint64(MiB), t.QUICStream/2)
		t.QUICConn = max(uint64(2*MiB), t.QUICConn/2)
		if cfg.MaxSlots <= 0 {
			cfg.MaxSlots = 112
		}
		cfg.MaxSlots = min(max(4, cfg.MaxSlots), 2*SmallStartup)
		if cfg.SpecSlots <= 0 {
			cfg.SpecSlots = 24
		}
		cfg.SpecSlots = min(max(1, cfg.SpecSlots), max(1, SmallStartup/3))
		t.StartupH3 = min(t.StartupH3, max(1, SmallStartup/2))
	}
	if runtime.GOMAXPROCS(0) <= 2 {
		t.StartupSlots = min(t.StartupSlots, SmallStartup)
	}
	if cfg.ResidentBytes > 0 {
		t.Resident = cfg.ResidentBytes
	}
	if cfg.GlobalResCap > 0 {
		t.GlobalResident = cfg.GlobalResCap
	}
	if cfg.WindowBytes > 0 {
		t.Window = cfg.WindowBytes
	}
	t.Resident = max(spoolBlock, t.Resident)
	t.GlobalResident = max(spoolBlock, t.GlobalResident)
	t.Window = max(spoolBlock, t.Window)
	cfg.ResidentBytes, cfg.GlobalResCap, cfg.WindowBytes = t.Resident, t.GlobalResident, t.Window
	if cfg.RequestRate > 0 {
		t.ReqRate = cfg.RequestRate
		t.MinReqRate = min(t.MinReqRate, t.ReqRate)
	}
	if cfg.StallAbort > 0 {
		t.StallAbort = cfg.StallAbort
	}
	if cfg.MaxSlots < 1 {
		cfg.MaxSlots = 112
	}
	if cfg.SpecSlots < 1 {
		cfg.SpecSlots = 24
	}
	cfg.SpecSlots = min(cfg.SpecSlots, cfg.MaxSlots-1)
	if cfg.TCPWarmConns < 1 {
		cfg.TCPWarmConns = 5
	}
	if cfg.H3Lanes < 1 {
		cfg.H3Lanes = 2
	}
	ctx, cancel := context.WithCancel(context.Background())
	b := &Booster{cfg: cfg, tun: t, ctx: ctx, cancel: cancel, apiClient: &http.Client{Timeout: 15 * time.Second, Transport: &http.Transport{MaxIdleConns: 32, MaxIdleConnsPerHost: 16, IdleConnTimeout: 90 * time.Second}},
		buses:     map[TrackKind]*sharedUDPBus{TrackH3v4: {proto: "udp4", bind: &net.UDPAddr{IP: net.IPv4zero}}, TrackH3v6: {proto: "udp6", bind: &net.UDPAddr{IP: net.IPv6zero}}},
		metaCache: newSFCache(func(m cachedMeta) time.Time { return m.ExpiresAt }), linkCache: newSFCache(func(l cachedLink) time.Time { return l.ExpiresAt }), spool: detectSpool(), perf: newPerfLogger(cfg.PerfLog)}
	b.sched = startScheduler(t, schedLimits{slots: cfg.MaxSlots, specs: cfg.SpecSlots, softTCP: cfg.TCPWorkers, softH4: cfg.H3v4Workers, softH6: cfg.H3v6Workers})
	if reload {
		b.background.Go(b.reloadLoop)
	}
	return b
}

// Gate Add and Wait so shutdown cannot pass an in-flight handler or SWR.
func (b *Booster) enter() bool {
	b.gate.Lock()
	defer b.gate.Unlock()
	if b.closing {
		return false
	}
	b.handlers.Add(1)
	return true
}
func (b *Booster) runBackground(f func()) bool {
	b.gate.Lock()
	defer b.gate.Unlock()
	if b.closing {
		return false
	}
	b.background.Go(f)
	return true
}
func (b *Booster) Close() {
	b.closeOnce.Do(func() {
		b.gate.Lock()
		b.closing = true
		b.cancel()
		b.gate.Unlock()
		b.handlers.Wait()
		b.idleFreeMu.Lock()
		if b.idleTimer != nil {
			b.idleTimer.Stop()
			b.idleTimer = nil
		}
		b.idleFreeMu.Unlock()
		b.background.Wait()
		b.sched.close()
		b.saveMemory()
		for _, bus := range b.buses {
			bus.close()
		}
		b.apiClient.CloseIdleConnections()
		b.perf.Close()
	})
}

func (b *Booster) setLanes(lanes []*wireLane) {
	b.sched.post(runtimeMessage{event: Event{Kind: evRoster}, lanes: lanes})
}
func (b *Booster) saveMemory() {
	if nodes := b.sched.memoryView.Load(); nodes != nil && b.cfg.NodeMemory != "" {
		if err := saveNodeMemory(b.cfg.NodeMemory, *nodes, time.Now()); err != nil {
			log.Printf("[node-memory] save: %v", err)
		}
	}
}
func (b *Booster) reloadLoop() {
	files := map[TrackKind]string{TrackTCPv4: b.cfg.TCPFile, TrackH3v4: b.cfg.H3v4File, TrackH3v6: b.cfg.H3v6File}
	lists := make(map[TrackKind][]string)
	mods := make(map[TrackKind]time.Time)
	var lanes []*wireLane
	var seq uint64
	tick := time.NewTicker(Reload)
	defer tick.Stop()
	for {
		changed := false
		for _, tr := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
			file := files[tr]
			if file == "" {
				continue
			}
			stat, err := os.Stat(file)
			if err != nil || stat.ModTime().Equal(mods[tr]) {
				continue
			}
			ips, mt, err := parseIPListFile(file, tr == TrackH3v6)
			if err != nil {
				continue
			}
			lists[tr], mods[tr] = ips, mt
			changed = true
			log.Printf("[pool:%s] loaded %d direct endpoints from %s", tr, len(ips), file)
		}
		if changed {
			hints := loadNodeMemory(b.cfg.NodeMemory, time.Now())
			lastID := seq
			lanes = laneRoster(b.cfg, b.tun, lists, b.buses, lanes, &seq)
			for _, l := range lanes {
				if l.ID > lastID {
					hint := hints[nodeKey{l.Track, l.IP}]
					l.Hint, l.HintAt = hint.Rate, hint.At
				}
			}
			b.setLanes(lanes)
		}
		select {
		case <-b.ctx.Done():
			return
		case <-tick.C:
			now := time.Now()
			b.saveMemory()
			b.refreshRecentLinks(now)
			b.keepaliveOpenList(now)
		}
	}
}

func (b *Booster) handleStats(w http.ResponseWriter, _ *http.Request) {
	out := map[string]any{"version": appVersion, "active_downloads": b.activeDLs.Load(), "spool": b.spool.Mode, "h3_warm_attempts": b.sched.probeCount.Load(), "h3_warm_bytes": b.sched.probeBytes.Load()}
	out["upstream_request_starts"], out["warm_request_starts"], out["peak_request_window"] = b.sched.wireBudget.counts()
	out["drive_request_starts"] = out["upstream_request_starts"].(int64) - out["warm_request_starts"].(int64)
	out["peak_requests_60s"] = b.sched.wireBudget.minuteHighWater()
	rows := b.sched.statsView.Load()
	for _, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		if rows == nil {
			out[string(k)] = []endpointView{}
		} else {
			out[string(k)] = (*rows)[string(k)]
		}
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func main() {
	tun := defaults()
	warmSeconds := flag.Int("h3-warm-seconds", 300, "idle body warming after last download in seconds (0 off, -1 always)")
	tailDelay := flag.Duration("opening-tail-delay", 0, "delay requests starting at or after 64 MiB from session open (experiment: 150ms)")
	memory := flag.String("node-memory", "/var/lib/gdrive-boost/node-memory.json", "persist TCP body-rate hints (empty disables)")
	warmKiB := flag.Int64("h3-warm-kib", 512, "maximum public discovery bytes per idle H3 connection probe (0 disables)")
	burst := flag.Int("req-burst", tun.RequestBurst, "maximum accumulated request credits shared by all downloads")
	rate := flag.Float64("req-rate", tun.ReqRate, "sustained Drive media requests per second (all attempts, global 1350/minute ceiling)")
	stall := flag.Duration("stall-abort", tun.StallAbort, "abort if a demanding client sees no new prefix bytes")
	listen := flag.String("listen", ":5249", "listen address")
	olistAPI := flag.String("openlist-api", "http://127.0.0.1:5244", "OpenList local base URL")
	olistTok := flag.String("openlist-token", "", "OpenList API token (or OPENLIST_TOKEN env)")
	corsOrigin := flag.String("cors-origin", "*", "Access-Control-Allow-Origin header value")
	tcpFile := flag.String("tcp-file", "/etc/gdrive-boost/direct-ips.txt", "direct APAC GCP IPv4 TCP GFE pool")
	h3v4File := flag.String("h3v4-file", "/etc/gdrive-boost/direct-h3-v4.txt", "direct Google IPv4 HTTP/3 GFE pool")
	h3v6File := flag.String("h3v6-file", "/etc/gdrive-boost/direct-h3-v6.txt", "direct Google IPv6 HTTP/3 GFE pool")
	maxSlots := flag.Int("max-slots", 112, "global active upstream request slot cap")
	specSlots := flag.Int("spec-slots", 24, "global speculative/rescue slot cap")
	tcpWorkers := flag.Int("tcp-workers", 64, "per-download TCPv4 freight workers")
	h3v4Workers := flag.Int("h3v4-workers", 16, "per-download H3v4 sprinter workers")
	h3v6Workers := flag.Int("h3v6-workers", 16, "per-download H3v6 sprinter workers")
	windowMB := flag.Int64("window-mb", tun.Window/MiB, "logical dispatch lookahead window in MiB")
	residentMB := flag.Int64("resident-mb", 0, "per-download Tier-1 memfd residency cap in MiB")
	globalResMB := flag.Int64("global-resident-mb", 0, "process-wide Tier-1 memfd residency cap in MiB")
	h3Lanes := flag.Int("h3-lanes", 2, "HTTP/3 client lanes per H3 IP on shared UDP transport")
	tcpWarmConns := flag.Int("tcp-warm-conns", 5, "warm TCP+TLS connections per top TCP IP")
	perfCref := flag.Float64("perf-cref-mibs", 0, "independently measured line rate in MiB/s for sustained T90")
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
	cfg := Config{
		NodeMemory: *memory, WarmFor: time.Duration(*warmSeconds) * time.Second, TailDelay: *tailDelay, H3WarmBytes: *warmKiB << 10, Listen: *listen, OpenListAPI: strings.TrimRight(*olistAPI, "/"), OpenListTok: *olistTok, CORSOrigin: *corsOrigin,
		TCPFile: *tcpFile, H3v4File: *h3v4File, H3v6File: *h3v6File,
		MaxSlots: max(4, *maxSlots), SpecSlots: max(1, *specSlots),
		TCPWorkers: *tcpWorkers, H3v4Workers: *h3v4Workers, H3v6Workers: *h3v6Workers,
		WindowBytes: max(int64(32), *windowMB) * 1048576, ResidentBytes: max(int64(0), *residentMB) * 1048576,
		GlobalResCap: max(int64(0), *globalResMB) * 1048576,
		H3Lanes:      max(1, *h3Lanes),
		TCPWarmConns: max(1, *tcpWarmConns),
		RequestBurst: *burst, RequestRate: *rate, StallAbort: *stall,
		PerfLog: PerfLogConfig{
			Enabled: *perfLogEnabled,

			CrefMiBs:    *perfCref,
			Dir:         *perfLogDir,
			Interval:    *perfLogInterval,
			Stdout:      *perfLogStdout,
			MaxFiles:    *perfLogMaxFiles,
			MaxTotalMB:  *perfLogMaxMB,
			MaxRotateMB: *perfLogRotateMB,
			KeepRecent:  *perfLogKeepRecent,
		},
	}
	if *warmSeconds < -1 || *tailDelay < 0 {
		log.Fatal("invalid idle warm seconds or tail delay")
	}
	if *burst < 1 {
		log.Fatal("-req-burst must be positive")
	}
	if *warmKiB < 0 || *warmKiB > 512 {
		log.Fatal("-h3-warm-kib must be in the range 0..512")
	}
	if *rate <= 0 || math.IsNaN(*rate) || math.IsInf(*rate, 0) || *stall <= 0 || math.IsNaN(*perfCref) || math.IsInf(*perfCref, 0) || *perfCref < 0 {
		log.Fatal("invalid -req-rate, -stall-abort or -perf-cref-mibs")
	}
	booster := newBooster(cfg)
	// Apply a host/cgroup-aware ceiling even when the example unit is
	// installed unchanged on a small machine. Respect a lower operator limit.
	// Skip the 144 MiB cap when falling back to heap-backed spools.
	if booster.spool.Mode != "heap-blocks" {
		heapLimit := int64(144 * MiB)
		if m := memoryLimit(); m > 0 {
			heapLimit = min(heapLimit, m/4)
		}
		debug.SetMemoryLimit(min(heapLimit, debug.SetMemoryLimit(-1)))
	}
	srv := &http.Server{Addr: cfg.Listen, Handler: booster, ReadHeaderTimeout: 10 * time.Second,
		ConnContext: func(ctx context.Context, conn net.Conn) context.Context {
			setUnsentLimit(conn, int(WriteBatch))
			return ctx
		},
	}
	ctx, stop := ossignal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	done := make(chan error, 1)
	go func() { done <- srv.ListenAndServe() }()
	log.Printf("[gdrive-boost %s] listening on %s (spool=%s window=%d MiB resident=%d/%d MiB)", appVersion, cfg.Listen, booster.spool.Mode, booster.cfg.WindowBytes/MiB, booster.cfg.ResidentBytes/MiB, booster.cfg.GlobalResCap/MiB)
	select {
	case err := <-done:
		booster.Close()
		if !errors.Is(err, http.ErrServerClosed) {
			log.Fatal(err)
		}
	case <-ctx.Done():
		// Closing client sockets interrupts any blocked sendfile before joining.
		_ = srv.Close()
		booster.Close()
		<-done
	}
}
