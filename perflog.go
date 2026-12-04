package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"math"
	"net/http"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"sort"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
	defaultPerfLogDir     = "/var/log/gdrive-boost"
	defaultPerfInterval   = time.Second
	defaultPerfMaxFiles   = 30
	defaultPerfMaxTotalMB = 256
	defaultPerfRotateMB   = 64
	defaultPerfKeepRecent = 20
	maxInMemSamples       = 3600
	maxEventsPerDownload  = 256
	maxTTFBReservoir      = 1024
)

type PerfLogConfig struct {
	Enabled     bool
	Dir         string
	Interval    time.Duration
	Stdout      bool
	MaxFiles    int
	MaxTotalMB  int64
	MaxRotateMB int64
	KeepRecent  int
}

func normalizePerfLogConfig(cfg PerfLogConfig, fallbackDir string) PerfLogConfig {
	if cfg.Interval <= 0 {
		cfg.Interval = defaultPerfInterval
	}
	if cfg.Interval < 100*time.Millisecond {
		cfg.Interval = 100 * time.Millisecond
	} else if cfg.Interval > 60*time.Second {
		cfg.Interval = 60 * time.Second
	}
	if cfg.MaxFiles <= 0 {
		cfg.MaxFiles = defaultPerfMaxFiles
	}
	if cfg.MaxTotalMB <= 0 {
		cfg.MaxTotalMB = defaultPerfMaxTotalMB
	}
	if cfg.MaxRotateMB <= 0 {
		cfg.MaxRotateMB = defaultPerfRotateMB
	}
	if cfg.KeepRecent <= 0 {
		cfg.KeepRecent = defaultPerfKeepRecent
	}
	if cfg.Dir != "" {
		if err := os.MkdirAll(cfg.Dir, 0755); err != nil {
			if fallbackDir != "" {
				fb := filepath.Join(fallbackDir, "perf-logs")
				if fbErr := os.MkdirAll(fb, 0755); fbErr == nil {
					log.Printf("[perflog] cannot create %s (%v), falling back to %s", cfg.Dir, err, fb)
					cfg.Dir = fb
				} else {
					log.Printf("[perflog] cannot create %s (%v), disabling file persistence", cfg.Dir, err)
					cfg.Dir = ""
				}
			} else {
				log.Printf("[perflog] cannot create %s (%v), disabling file persistence", cfg.Dir, err)
				cfg.Dir = ""
			}
		}
	}
	return cfg
}

type procSnapshot struct {
	at        time.Time
	os        osProcMetrics
	heapInuse uint64
	heapStack uint64
	heapLive  uint64
	goSys     uint64
	allocByte uint64
	allocObj  uint64
	gcCycles  uint64
	gcCPUS    float64
	gcAssistS float64
	gcPauseS  float64
	gorout    uint64
	runnable  uint64
	threads   uint64
	mutexWait float64
}

var rtMetricNames = []string{
	"/memory/classes/heap/objects:bytes",
	"/memory/classes/heap/stacks:bytes",
	"/memory/classes/total:bytes",
	"/gc/heap/allocs:bytes",
	"/gc/heap/allocs:objects",
	"/gc/heap/live:bytes",
	"/gc/cycles/total:gc-cycles",
	"/cpu/classes/gc/total:cpu-seconds",
	"/cpu/classes/gc/mark/assist:cpu-seconds",
	"/cpu/classes/gc/pause:cpu-seconds",
	"/sched/goroutines:goroutines",
	"/sched/goroutines/runnable:goroutines",
	"/sched/threads/total:threads",
	"/sync/mutex/wait/total:seconds",
}

func captureProcSnapshot() procSnapshot {
	snap := procSnapshot{
		at: time.Now(),
		os: readOSProcMetrics(),
	}
	samples := make([]metrics.Sample, len(rtMetricNames))
	for i, name := range rtMetricNames {
		samples[i].Name = name
	}
	metrics.Read(samples)
	getU64 := func(idx int) uint64 {
		if samples[idx].Value.Kind() == metrics.KindUint64 {
			return samples[idx].Value.Uint64()
		}
		return 0
	}
	getF64 := func(idx int) float64 {
		if samples[idx].Value.Kind() == metrics.KindFloat64 {
			return samples[idx].Value.Float64()
		}
		return 0
	}
	snap.heapInuse = getU64(0)
	snap.heapStack = getU64(1)
	snap.goSys = getU64(2)
	snap.allocByte = getU64(3)
	snap.allocObj = getU64(4)
	snap.heapLive = getU64(5)
	snap.gcCycles = getU64(6)
	snap.gcCPUS = getF64(7)
	snap.gcAssistS = getF64(8)
	snap.gcPauseS = getF64(9)
	snap.gorout = getU64(10)
	snap.runnable = getU64(11)
	snap.threads = getU64(12)
	snap.mutexWait = getF64(13)
	if snap.gorout == 0 {
		snap.gorout = uint64(runtime.NumGoroutine())
	}
	return snap
}

type PerfConfigSnapshot struct {
	WindowMiB      int64 `json:"window_mib"`
	ResidentCapMiB int64 `json:"resident_cap_mib"`
	GlobalResMiB   int64 `json:"global_resident_cap_mib"`
	PrefixMiB      int64 `json:"prefix_mib"`
	CruiseMiB      int64 `json:"cruise_mib"`
	MaxSlots       int   `json:"max_slots"`
	SpecSlots      int   `json:"spec_slots"`
	TCPWorkers     int   `json:"tcp_workers"`
	H3v4Workers    int   `json:"h3v4_workers"`
	H3v6Workers    int   `json:"h3v6_workers"`
	TCPCoalesceMax int   `json:"tcp_coalesce_max"`
	H3CruiseCap    int   `json:"h3_cruise_cap"`
	RaceHead       int   `json:"race_head"`
	RcvBufKiB      int   `json:"rcvbuf_kib"`
	GOMAXPROCS     int   `json:"gomaxprocs"`
}

type PerfPoolTrackCount struct {
	Healthy     int `json:"healthy"`
	Candidate   int `json:"candidate"`
	Quarantined int `json:"quarantined"`
	HalfOpen    int `json:"half_open"`
	Total       int `json:"total"`
}

type PerfWorkersSpawned struct {
	Total int `json:"total"`
	TCP4  int `json:"tcp4"`
	H3v4  int `json:"h3v4"`
	H3v6  int `json:"h3v6"`
}

type PerfRequestInfo struct {
	DownloadID     string
	Method         string
	ReqPath        string
	FileName       string
	RemoteAddr     string
	UserAgent      string
	RangeHeader    string
	IsPartial      bool
	RangeStart     int64
	RangeEnd       int64
	FileTotalBytes int64
	RequestedBytes int64
	MetaMs         float64
	MetaCacheHit   bool
	LinkMs         float64
	LinkCacheHit   bool
	MetaLinkMs     float64
	RespHeaderMs   float64
	StartTime      time.Time
	StartProc      procSnapshot
}

type PerfLatencies struct {
	MetaMs          float64 `json:"meta_ms"`
	MetaCacheHit    bool    `json:"meta_cache_hit"`
	LinkMs          float64 `json:"link_ms"`
	LinkCacheHit    bool    `json:"link_cache_hit"`
	MetaLinkMs      float64 `json:"meta_link_ms"`
	RespHeaderMs    float64 `json:"resp_header_ms"`
	FirstDispatchMs float64 `json:"first_dispatch_ms"`
	FirstUpHeaderMs float64 `json:"first_upstream_header_ms"`
	FirstUpBodyMs   float64 `json:"first_upstream_body_ms"`
	FirstDownBodyMs float64 `json:"first_downstream_body_ms"`
	HandoffGapMs    float64 `json:"handoff_gap_ms"`
	MaxWriterGapMs  float64 `json:"max_writer_gap_ms"`
}

// PerfSample captures a complete 1-second (or configured interval) performance & throughput slice.
type PerfSample struct {
	Sec         int     `json:"sec"`
	ElapsedS    float64 `json:"elapsed_s"`
	DtS         float64 `json:"dt_s"`
	Timestamp   string  `json:"timestamp"`
	Final       bool    `json:"final,omitempty"`
	ProgressPct float64 `json:"progress_pct"`

	// Cumulative progress
	DeliveredBytes    int64   `json:"delivered_bytes"`
	DeliveredMiB      float64 `json:"delivered_mib"`
	UpstreamReadBytes int64   `json:"upstream_read_bytes"`
	UpstreamReadMiB   float64 `json:"upstream_read_mib"`
	UniqueBytes       int64   `json:"unique_bytes"`
	UniqueMiB         float64 `json:"unique_mib"`

	// Speeds during this interval & cumulative average
	DownMiBs    float64 `json:"down_mib_s"`
	DownMbps    float64 `json:"down_mbps"`
	AvgDownMiBs float64 `json:"avg_down_mib_s"`
	AvgDownMbps float64 `json:"avg_down_mbps"`
	UpMiBs      float64 `json:"up_mib_s"`
	UpMbps      float64 `json:"up_mbps"`
	UniqueMbps  float64 `json:"unique_mbps"`
	TCPMbps     float64 `json:"tcp_mbps"`
	H3v4Mbps    float64 `json:"h3v4_mbps"`
	H3v6Mbps    float64 `json:"h3v6_mbps"`
	H3Mbps      float64 `json:"h3_mbps"`

	// Amplification & waste
	BodyAmpCum    float64 `json:"a_body_cum"`
	DeltaSpecKiB  float64 `json:"delta_spec_kib"`
	DeltaRetryKiB float64 `json:"delta_retry_kib"`
	DeltaDupKiB   float64 `json:"delta_dup_kib"`

	// Scheduler, window, buffer & pipeline state
	ReaderIdx           int     `json:"reader_idx"`
	ChunksDone          int     `json:"chunks_done"`
	ChunksUnfinished    int     `json:"chunks_unfinished"`
	AheadMiB            float64 `json:"ahead_mib"`
	ContiguousReadyMiB  float64 `json:"contiguous_ready_mib"`
	WindowMiB           float64 `json:"window_mib"`
	ResidentMiB         float64 `json:"resident_mib"`
	GlobalResidentMiB   float64 `json:"global_resident_mib"`
	ActiveDirectChunks  int64   `json:"active_direct_chunks"`
	ActiveTCPWorkers    int     `json:"active_tcp_workers"`
	TCPTarget           int     `json:"tcp_target"`
	ActiveH3Workers     int     `json:"active_h3_workers"`
	H3Target            int     `json:"h3_target"`
	H3AssistOpen        bool    `json:"h3_assist_open"`
	ActiveAttempts      int     `json:"active_attempts"`
	GlobalSlotsUsed     int     `json:"global_slots_used"`
	SpecSlotsUsed       int     `json:"spec_slots_used"`
	WriterWaiting       bool    `json:"writer_waiting"`
	WriterBackpressured bool    `json:"writer_backpressured"`
	WriterWaitMs        float64 `json:"writer_wait_ms"`
	WriterWriteMs       float64 `json:"writer_write_ms"`
	MaxGapMs            float64 `json:"max_gap_ms"`
	QuotaWaitMs         float64 `json:"quota_wait_ms"`
	DeltaWindowBlocked  int64   `json:"delta_window_blocked"`
	DeltaRescues        int64   `json:"delta_rescues"`
	DeltaSplits         int64   `json:"delta_splits"`
	DeltaSteals         int64   `json:"delta_steals"`
	DeltaAttempts       int64   `json:"delta_attempts"`
	DeltaFailures       int64   `json:"delta_failures"`
	DeltaTimeouts       int64   `json:"delta_timeouts"`
	DeltaSlowKills      int64   `json:"delta_slow_kills"`

	// System & Go runtime overhead
	CPUPct             float64 `json:"cpu_pct"`
	CPUUserPct         float64 `json:"cpu_user_pct"`
	CPUSysPct          float64 `json:"cpu_sys_pct"`
	CPUTotalS          float64 `json:"cpu_total_s"`
	GCCPUPct           float64 `json:"gc_cpu_pct"`
	GCAssistCPUPct     float64 `json:"gc_assist_cpu_pct"`
	GCCyclesDelta      uint64  `json:"gc_cycles_delta"`
	RSSMiB             float64 `json:"rss_mib"`
	HWMMiB             float64 `json:"hwm_mib"`
	RSSAnonMiB         float64 `json:"rss_anon_mib"`
	RSSShmemMiB        float64 `json:"rss_shmem_mib"`
	HeapInuseMiB       float64 `json:"heap_inuse_mib"`
	HeapLiveMiB        float64 `json:"heap_live_mib"`
	GoSysMiB           float64 `json:"go_sys_mib"`
	AllocMiBs          float64 `json:"alloc_mib_s"`
	Goroutines         uint64  `json:"goroutines"`
	RunnableGoroutines uint64  `json:"runnable_goroutines"`
	Threads            int64   `json:"threads"`
	OpenFDs            int     `json:"open_fds"`
	VolCtxSw           int64   `json:"vol_ctx_sw"`
	InvolCtxSw         int64   `json:"invol_ctx_sw"`
	MutexWaitMs        float64 `json:"mutex_wait_ms"`
	DiskReadMiBs       float64 `json:"disk_read_mib_s"`
	DiskWriteMiBs      float64 `json:"disk_write_mib_s"`
	ActiveDownloads    int64   `json:"active_downloads"`
}

type PerfEvent struct {
	ElapsedS  float64 `json:"elapsed_s"`
	Timestamp string  `json:"timestamp"`
	Kind      string  `json:"kind"`
	Detail    string  `json:"detail"`
}

type AttemptOutcome string

const (
	OutcomeOK           AttemptOutcome = "ok"
	OutcomeTimeoutHdr   AttemptOutcome = "timeout_hdr"
	OutcomeTimeoutStall AttemptOutcome = "timeout_stall"
	OutcomeSlowKill     AttemptOutcome = "slow_kill"
	OutcomeStolen       AttemptOutcome = "stolen"
	OutcomeCanceled     AttemptOutcome = "canceled"
	OutcomeUpstreamErr  AttemptOutcome = "upstream_err"
	OutcomeError        AttemptOutcome = "error"
)

type AttemptRecord struct {
	Track         TrackKind
	IP            string
	Outcome       AttemptOutcome
	Reused        bool
	BytesRead     int64
	TTFBMs        float64
	BodyDurS      float64
	TotalDurS     float64
	HTTPStatus    int
	IsSpeculative bool
	IsRetry       bool
	IsSplit       bool
}

type trackAgg struct {
	attempts     int64
	succeeded    int64
	failed       int64
	timeoutHdr   int64
	timeoutStall int64
	slowKilled   int64
	stolen       int64
	canceled     int64
	reused       int64
	bytesRead    int64
	bodyBytesOK  int64
	bodyDurOKS   float64
	ttfbSumMs    float64
	ttfbCount    int64
	ttfbMaxMs    float64
	ttfbSamples  []float64
}

type epAgg struct {
	ip          string
	track       TrackKind
	attempts    int64
	succeeded   int64
	failed      int64
	timeouts    int64
	slowKilled  int64
	reused      int64
	bytesRead   int64
	bodyBytesOK int64
	bodyDurOKS  float64
	ttfbSumMs   float64
	ttfbCount   int64
}

type PerfTrackSummary struct {
	Track        TrackKind `json:"track"`
	Attempts     int64     `json:"attempts"`
	Succeeded    int64     `json:"succeeded"`
	Failed       int64     `json:"failed"`
	TimeoutHdr   int64     `json:"timeout_hdr"`
	TimeoutStall int64     `json:"timeout_stall"`
	SlowKilled   int64     `json:"slow_killed"`
	Stolen       int64     `json:"stolen"`
	Canceled     int64     `json:"canceled"`
	ReusedConns  int64     `json:"reused_conns"`
	ReusedPct    float64   `json:"reused_pct"`
	BytesReadMiB float64   `json:"bytes_read_mib"`
	AvgTTFBms    float64   `json:"avg_ttfb_ms"`
	P50TTFBms    float64   `json:"p50_ttfb_ms"`
	P95TTFBms    float64   `json:"p95_ttfb_ms"`
	MaxTTFBms    float64   `json:"max_ttfb_ms"`
	AvgBodyMiBs  float64   `json:"avg_body_mib_s"`
}

type PerfEndpointSummary struct {
	IP           string        `json:"ip"`
	Track        TrackKind     `json:"track"`
	Attempts     int64         `json:"attempts"`
	Succeeded    int64         `json:"succeeded"`
	Failed       int64         `json:"failed"`
	Timeouts     int64         `json:"timeouts"`
	SlowKilled   int64         `json:"slow_killed"`
	ReusedConns  int64         `json:"reused_conns"`
	BytesReadMiB float64       `json:"bytes_read_mib"`
	AvgTTFBms    float64       `json:"avg_ttfb_ms"`
	AvgBodyMiBs  float64       `json:"avg_body_mib_s"`
	EwmaBodyMiBs float64       `json:"ewma_body_mib_s,omitempty"`
	State        EndpointState `json:"state,omitempty"`
}

type PerfSpeedSummary struct {
	AvgMiBs         float64            `json:"avg_mib_s"`
	AvgMbps         float64            `json:"avg_mbps"`
	PeakSecMbps     float64            `json:"peak_sec_mbps"`
	MinSecMbps      float64            `json:"min_sec_mbps"`
	P50SecMbps      float64            `json:"p50_sec_mbps"`
	P95SecMbps      float64            `json:"p95_sec_mbps"`
	SpeedCV         float64            `json:"speed_cv"`
	ZeroSpeedSecs   int                `json:"zero_speed_secs"`
	MaxWriterGapMs  float64            `json:"max_writer_gap_ms"`
	HandoffGapMs    float64            `json:"handoff_gap_ms"`
	RampMilestonesS map[string]float64 `json:"ramp_milestones_s,omitempty"`
}

type PerfSchedulerSummary struct {
	TotalAttempts          int64   `json:"total_attempts"`
	SucceededAttempts      int64   `json:"succeeded_attempts"`
	FailedAttempts         int64   `json:"failed_attempts"`
	ReusedConns            int64   `json:"reused_conns"`
	ReusedConnPct          float64 `json:"reused_conn_pct"`
	RescuesLaunched        int64   `json:"rescues_launched"`
	HeadBackstops          int64   `json:"head_backstops"`
	HeadRaces              int64   `json:"head_races"`
	TCPHedges              int64   `json:"tcp_hedges"`
	SplitSuffixes          int64   `json:"split_suffixes"`
	TrailingSteals         int64   `json:"trailing_steals"`
	HdrRescues             int64   `json:"hdr_rescues"`
	StallRescues           int64   `json:"stall_rescues"`
	SlowRescues            int64   `json:"slow_rescues"`
	TimeoutHdr             int64   `json:"timeout_hdr"`
	TimeoutStall           int64   `json:"timeout_stall"`
	SlowKills              int64   `json:"slow_kills"`
	StolenStreams          int64   `json:"stolen_streams"`
	ECMPEvictions          int64   `json:"ecmp_evictions"`
	AuthRefreshes          int64   `json:"auth_refreshes"`
	Upstream429_5xx        int64   `json:"upstream_429_5xx"`
	Upstream403Rate        int64   `json:"upstream_403_ratelimit"`
	WindowBlockedCount     int64   `json:"window_blocked_count"`
	QuotaWaitCount         int64   `json:"quota_wait_count"`
	TotalQuotaWaitMs       float64 `json:"total_quota_wait_ms"`
	MemfdChunks            int64   `json:"memfd_chunks"`
	DirectChunks           int64   `json:"direct_chunks"`
	MemfdMiB               float64 `json:"memfd_mib"`
	DirectMiB              float64 `json:"direct_mib"`
	SendfileMiB            float64 `json:"sendfile_mib"`
	BufferedWriteMiB       float64 `json:"buffered_write_mib"`
	PeakAheadMiB           float64 `json:"peak_ahead_mib"`
	PeakResidentMiB        float64 `json:"peak_resident_mib"`
	TotalWriterWaitMs      float64 `json:"total_writer_wait_ms"`
	TotalWriterWriteMs     float64 `json:"total_writer_write_ms"`
	WriterBackpressureSecs int     `json:"writer_backpressure_secs"`
}

type PerfOverheadSummary struct {
	CPUUserS               float64 `json:"cpu_user_s"`
	CPUSysS                float64 `json:"cpu_sys_s"`
	CPUTotalS              float64 `json:"cpu_total_s"`
	CPUsPerGiB             float64 `json:"cpu_s_per_gib"`
	AvgCPUPct              float64 `json:"avg_cpu_pct"`
	PeakCPUPct             float64 `json:"peak_cpu_pct"`
	GCCPUS                 float64 `json:"gc_cpu_s"`
	GCAssistCPUS           float64 `json:"gc_assist_cpu_s"`
	GCPauseCPUS            float64 `json:"gc_pause_cpu_s"`
	GCCycles               uint64  `json:"gc_cycles"`
	TotalAllocMiB          float64 `json:"total_alloc_mib"`
	AllocMiBPerGiB         float64 `json:"alloc_mib_per_gib"`
	StartRSSMiB            float64 `json:"start_rss_mib"`
	PeakRSSMiB             float64 `json:"peak_rss_mib"`
	EndRSSMiB              float64 `json:"end_rss_mib"`
	PeakHWMMiB             float64 `json:"peak_hwm_mib"`
	PeakRSSShmemMiB        float64 `json:"peak_rss_shmem_mib"`
	PeakHeapInuseMiB       float64 `json:"peak_heap_inuse_mib"`
	PeakGoroutines         uint64  `json:"peak_goroutines"`
	PeakRunnableGoroutines uint64  `json:"peak_runnable_goroutines"`
	PeakFDs                int     `json:"peak_fds"`
	VolCtxSw               int64   `json:"vol_ctx_sw"`
	InvolCtxSw             int64   `json:"invol_ctx_sw"`
	MinorFaults            int64   `json:"minor_faults"`
	MajorFaults            int64   `json:"major_faults"`
	MutexWaitMs            float64 `json:"mutex_wait_ms"`
	DiskReadMiB            float64 `json:"disk_read_mib"`
	DiskWriteMiB           float64 `json:"disk_write_mib"`
}

type PerfDownloadReport struct {
	DownloadID            string                        `json:"download_id"`
	Version               string                        `json:"version"`
	Status                string                        `json:"status"`
	Error                 string                        `json:"error,omitempty"`
	StartedAt             string                        `json:"started_at"`
	FinishedAt            string                        `json:"finished_at,omitempty"`
	DurationS             float64                       `json:"duration_s"`
	Method                string                        `json:"method"`
	Path                  string                        `json:"path"`
	FileName              string                        `json:"file_name"`
	RemoteAddr            string                        `json:"remote_addr"`
	UserAgent             string                        `json:"user_agent,omitempty"`
	IsPartial             bool                          `json:"is_partial"`
	RangeHeader           string                        `json:"range_header,omitempty"`
	RangeStart            int64                         `json:"range_start"`
	RangeEnd              int64                         `json:"range_end"`
	FileTotalBytes        int64                         `json:"file_total_bytes"`
	RequestedMiB          float64                       `json:"requested_mib"`
	DeliveredMiB          float64                       `json:"delivered_mib"`
	UniqueMiB             float64                       `json:"unique_mib"`
	UpstreamReadMiB       float64                       `json:"upstream_read_mib"`
	BodyAmplification     float64                       `json:"a_body"`
	SpeculativeMiB        float64                       `json:"speculative_mib"`
	RetryMiB              float64                       `json:"retry_mib"`
	DiscardedDupMiB       float64                       `json:"discarded_dup_mib"`
	H3BodySharePct        float64                       `json:"h3_body_share_pct"`
	H3v4MiB               float64                       `json:"h3v4_mib"`
	H3v6MiB               float64                       `json:"h3v6_mib"`
	TCP4MiB               float64                       `json:"tcp4_mib"`
	ChunksTotal           int                           `json:"chunks_total"`
	PrefixStartIdx        int                           `json:"prefix_start_idx"`
	WorkersSpawned        PerfWorkersSpawned            `json:"workers_spawned"`
	Config                PerfConfigSnapshot            `json:"config"`
	PoolStart             map[string]PerfPoolTrackCount `json:"pool_start,omitempty"`
	Latencies             PerfLatencies                 `json:"latencies"`
	Speed                 PerfSpeedSummary              `json:"speed"`
	Scheduler             PerfSchedulerSummary          `json:"scheduler"`
	Overhead              PerfOverheadSummary           `json:"overhead"`
	Tracks                map[string]PerfTrackSummary   `json:"tracks,omitempty"`
	Endpoints             []PerfEndpointSummary         `json:"endpoints,omitempty"`
	Events                []PerfEvent                   `json:"events,omitempty"`
	SampleIntervalMs      int64                         `json:"sample_interval_ms"`
	SamplesCount          int                           `json:"samples_count"`
	SamplesTruncatedInMem bool                          `json:"samples_truncated_in_mem,omitempty"`
	Samples               []PerfSample                  `json:"samples,omitempty"`
}

type perfLogEnvelope struct {
	Type       string              `json:"type"`
	Version    string              `json:"version"`
	Timestamp  string              `json:"timestamp"`
	DownloadID string              `json:"download_id"`
	Start      *perfStartRecord    `json:"start,omitempty"`
	Sample     *PerfSample         `json:"sample,omitempty"`
	Report     *PerfDownloadReport `json:"report,omitempty"`
}

type perfStartRecord struct {
	StartedAt        string                        `json:"started_at"`
	Method           string                        `json:"method"`
	Path             string                        `json:"path"`
	FileName         string                        `json:"file_name"`
	RemoteAddr       string                        `json:"remote_addr"`
	UserAgent        string                        `json:"user_agent,omitempty"`
	IsPartial        bool                          `json:"is_partial"`
	RangeHeader      string                        `json:"range_header,omitempty"`
	RangeStart       int64                         `json:"range_start"`
	RangeEnd         int64                         `json:"range_end"`
	FileTotalBytes   int64                         `json:"file_total_bytes"`
	RequestedMiB     float64                       `json:"requested_mib"`
	ChunksTotal      int                           `json:"chunks_total"`
	PrefixStartIdx   int                           `json:"prefix_start_idx"`
	WorkersSpawned   PerfWorkersSpawned            `json:"workers_spawned"`
	MetaMs           float64                       `json:"meta_ms"`
	MetaCacheHit     bool                          `json:"meta_cache_hit"`
	LinkMs           float64                       `json:"link_ms"`
	LinkCacheHit     bool                          `json:"link_cache_hit"`
	MetaLinkMs       float64                       `json:"meta_link_ms"`
	RespHeaderMs     float64                       `json:"resp_header_ms"`
	Config           PerfConfigSnapshot            `json:"config"`
	PoolStart        map[string]PerfPoolTrackCount `json:"pool_start,omitempty"`
	SampleIntervalMs int64                         `json:"sample_interval_ms"`
	StartRSSMiB      float64                       `json:"start_rss_mib"`
	StartHeapInuseM  float64                       `json:"start_heap_inuse_mib"`
	StartGoroutines  uint64                        `json:"start_goroutines"`
}

type rampMilestoneDef struct {
	label string
	bytes int64
}

var rampMilestones = []rampMilestoneDef{
	{"1M", 1 * 1048576},
	{"4M", 4 * 1048576},
	{"8M", 8 * 1048576},
	{"16M", 16 * 1048576},
	{"24M", 24 * 1048576},
	{"32M", 32 * 1048576},
	{"64M", 64 * 1048576},
	{"128M", 128 * 1048576},
	{"256M", 256 * 1048576},
	{"512M", 512 * 1048576},
	{"1024M", 1024 * 1048576},
	{"2048M", 2048 * 1048576},
}

// PerfLogger manages structured JSONL persistence, log rotation, and in-memory live/recent download reports.
type PerfLogger struct {
	cfg PerfLogConfig

	mu     sync.RWMutex
	active map[string]*PerfSession
	recent []*PerfDownloadReport
	index  map[string]*PerfDownloadReport

	writeCh      chan []byte
	writerDone   chan struct{}
	closeOnce    sync.Once
	closed       atomic.Bool
	droppedLines atomic.Int64
	writtenLines atomic.Int64
	currentFile  atomic.Value // string
}

func newPerfLogger(cfg PerfLogConfig, fallbackDir string) *PerfLogger {
	cfg = normalizePerfLogConfig(cfg, fallbackDir)
	pl := &PerfLogger{
		cfg:    cfg,
		active: make(map[string]*PerfSession),
		index:  make(map[string]*PerfDownloadReport),
	}
	if cfg.Enabled && cfg.Dir != "" {
		pl.writeCh = make(chan []byte, 2048)
		pl.writerDone = make(chan struct{})
		go pl.fileWriterLoop()
	}
	return pl
}

func (pl *PerfLogger) Close() {
	if pl == nil {
		return
	}
	pl.closeOnce.Do(func() {
		pl.closed.Store(true)
		if pl.writeCh != nil {
			close(pl.writeCh)
			<-pl.writerDone
		}
	})
}

func (pl *PerfLogger) enqueueJSONL(env perfLogEnvelope) {
	if pl == nil || !pl.cfg.Enabled || pl.writeCh == nil || pl.closed.Load() {
		return
	}
	raw, err := json.Marshal(env)
	if err != nil {
		return
	}
	raw = append(raw, '\n')
	select {
	case pl.writeCh <- raw:
	default:
		pl.droppedLines.Add(1)
	}
}

func (pl *PerfLogger) fileWriterLoop() {
	defer close(pl.writerDone)
	var (
		f         *os.File
		bw        *bufio.Writer
		curDate   string
		curSize   int64
		curSeq    int
		rotateLim = pl.cfg.MaxRotateMB * 1048576
	)
	closeFile := func() {
		if bw != nil {
			_ = bw.Flush()
			bw = nil
		}
		if f != nil {
			_ = f.Close()
			f = nil
		}
	}
	defer closeFile()

	openForDate := func(dateStr string, forceNextSeq bool) error {
		closeFile()
		if dateStr != curDate {
			curDate = dateStr
			curSeq = 0
		} else if forceNextSeq {
			curSeq++
		}
		for {
			name := fmt.Sprintf("perf-%s.jsonl", curDate)
			if curSeq > 0 {
				name = fmt.Sprintf("perf-%s.%d.jsonl", curDate, curSeq)
			}
			full := filepath.Join(pl.cfg.Dir, name)
			st, serr := os.Stat(full)
			if serr == nil && st.Size() >= rotateLim {
				curSeq++
				continue
			}
			nf, err := os.OpenFile(full, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0644)
			if err != nil {
				return err
			}
			var sz int64
			if st != nil {
				sz = st.Size()
			}
			f = nf
			bw = bufio.NewWriterSize(f, 32*1024)
			curSize = sz
			pl.currentFile.Store(full)
			pl.pruneOldFiles(full)
			return nil
		}
	}

	writeOne := func(line []byte) {
		today := time.Now().Format("2006-01-02")
		if f == nil || today != curDate || (curSize > 0 && curSize+int64(len(line)) > rotateLim) {
			if err := openForDate(today, today == curDate && f != nil); err != nil {
				pl.droppedLines.Add(1)
				return
			}
		}
		n, err := bw.Write(line)
		if err != nil {
			closeFile()
			pl.droppedLines.Add(1)
			return
		}
		curSize += int64(n)
		pl.writtenLines.Add(1)
	}

	for line := range pl.writeCh {
		writeOne(line)
		// Drain any queued lines before flushing once for low syscall overhead.
		for draining := true; draining; {
			select {
			case more, ok := <-pl.writeCh:
				if !ok {
					if bw != nil {
						_ = bw.Flush()
					}
					return
				}
				writeOne(more)
			default:
				draining = false
			}
		}
		if bw != nil {
			_ = bw.Flush()
		}
	}
}

func (pl *PerfLogger) pruneOldFiles(keepPath string) {
	entries, err := os.ReadDir(pl.cfg.Dir)
	if err != nil {
		return
	}
	type logFile struct {
		path    string
		modTime time.Time
		size    int64
	}
	var files []logFile
	var totalBytes int64
	for _, ent := range entries {
		if ent.IsDir() {
			continue
		}
		name := ent.Name()
		if !strings.HasPrefix(name, "perf-") || !strings.HasSuffix(name, ".jsonl") {
			continue
		}
		info, ierr := ent.Info()
		if ierr != nil {
			continue
		}
		full := filepath.Join(pl.cfg.Dir, name)
		files = append(files, logFile{path: full, modTime: info.ModTime(), size: info.Size()})
		totalBytes += info.Size()
	}
	sort.Slice(files, func(i, j int) bool {
		if files[i].modTime.Equal(files[j].modTime) {
			return files[i].path < files[j].path
		}
		return files[i].modTime.Before(files[j].modTime)
	})
	maxBytes := pl.cfg.MaxTotalMB * 1048576
	remCount := len(files)
	for _, lf := range files {
		if remCount <= pl.cfg.MaxFiles && totalBytes <= maxBytes {
			break
		}
		if lf.path == keepPath {
			continue
		}
		if err := os.Remove(lf.path); err == nil {
			totalBytes -= lf.size
			remCount--
		}
	}
}

func (pl *PerfLogger) registerActive(ps *PerfSession) {
	if pl == nil || ps == nil {
		return
	}
	pl.mu.Lock()
	pl.active[ps.req.DownloadID] = ps
	pl.mu.Unlock()
}

func (pl *PerfLogger) finalizeReport(ps *PerfSession, rep *PerfDownloadReport) {
	if pl == nil || ps == nil || rep == nil {
		return
	}
	pl.mu.Lock()
	delete(pl.active, ps.req.DownloadID)
	pl.recent = append(pl.recent, rep)
	pl.index[rep.DownloadID] = rep
	for len(pl.recent) > pl.cfg.KeepRecent {
		evicted := pl.recent[0]
		pl.recent = pl.recent[1:]
		delete(pl.index, evicted.DownloadID)
	}
	pl.mu.Unlock()
}

func (pl *PerfLogger) HandlePerfList(w http.ResponseWriter, r *http.Request) {
	if pl == nil {
		http.Error(w, "perf logger disabled", http.StatusNotFound)
		return
	}
	includeSamples := r.URL.Query().Get("include_samples") == "1" || r.URL.Query().Get("include_samples") == "true"
	limit := pl.cfg.KeepRecent
	if ls := r.URL.Query().Get("limit"); ls != "" {
		if n, err := strconv.Atoi(ls); err == nil && n > 0 {
			limit = n
		}
	}

	pl.mu.RLock()
	activeSessions := make([]*PerfSession, 0, len(pl.active))
	for _, ps := range pl.active {
		activeSessions = append(activeSessions, ps)
	}
	recentCopy := make([]*PerfDownloadReport, 0, len(pl.recent))
	for i := len(pl.recent) - 1; i >= 0 && len(recentCopy) < limit; i-- {
		cp := *pl.recent[i]
		if !includeSamples {
			cp.Samples = nil
		}
		recentCopy = append(recentCopy, &cp)
	}
	pl.mu.RUnlock()

	activeReps := make([]*PerfDownloadReport, 0, len(activeSessions))
	for _, ps := range activeSessions {
		rep := ps.liveSnapshot(includeSamples)
		activeReps = append(activeReps, rep)
	}
	sort.Slice(activeReps, func(i, j int) bool { return activeReps[i].StartedAt > activeReps[j].StartedAt })

	curFile, _ := pl.currentFile.Load().(string)
	out := map[string]any{
		"version":            appVersion,
		"enabled":            pl.cfg.Enabled,
		"log_dir":            pl.cfg.Dir,
		"current_log_file":   curFile,
		"sample_interval_ms": pl.cfg.Interval.Milliseconds(),
		"written_lines":      pl.writtenLines.Load(),
		"dropped_lines":      pl.droppedLines.Load(),
		"active_count":       len(activeReps),
		"recent_count":       len(recentCopy),
		"active":             activeReps,
		"recent":             recentCopy,
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(out)
}

func (pl *PerfLogger) HandlePerfDetail(w http.ResponseWriter, r *http.Request) {
	if pl == nil {
		http.Error(w, "perf logger disabled", http.StatusNotFound)
		return
	}
	key := strings.TrimPrefix(r.URL.Path, "/perf/")
	if key == "" {
		pl.HandlePerfList(w, r)
		return
	}

	var rep *PerfDownloadReport
	if key == "latest" {
		pl.mu.RLock()
		if len(pl.recent) > 0 {
			cp := *pl.recent[len(pl.recent)-1]
			rep = &cp
		} else if len(pl.active) > 0 {
			var latest *PerfSession
			for _, ps := range pl.active {
				if latest == nil || ps.req.StartTime.After(latest.req.StartTime) {
					latest = ps
				}
			}
			pl.mu.RUnlock()
			if latest != nil {
				rep = latest.liveSnapshot(true)
			}
			goto respond
		}
		pl.mu.RUnlock()
	} else {
		pl.mu.RLock()
		if ps, ok := pl.active[key]; ok {
			pl.mu.RUnlock()
			rep = ps.liveSnapshot(true)
			goto respond
		}
		if found, ok := pl.index[key]; ok {
			cp := *found
			rep = &cp
		}
		pl.mu.RUnlock()
	}

respond:
	if rep == nil {
		http.Error(w, "download performance report not found", http.StatusNotFound)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_ = json.NewEncoder(w).Encode(rep)
}

// PerfSession tracks every aspect of one download from initiation to completion.
type PerfSession struct {
	logger *PerfLogger
	ds     *downloadSession
	req    PerfRequestInfo
	cfg    PerfConfigSnapshot
	pool0  map[string]PerfPoolTrackCount
	wrks   PerfWorkersSpawned
	chunks int
	pIdx   int

	// Hot-path lock-free atomic counters (zero allocations)
	firstDispatchNs    atomic.Int64
	firstDownNs        atomic.Int64
	quotaWaitCnt       atomic.Int64
	quotaWaitNs        atomic.Int64
	writerWaitCnt      atomic.Int64
	writerWaitNs       atomic.Int64
	writerWriteNs      atomic.Int64
	sendfileBytes      atomic.Int64
	bufferedWriteBytes atomic.Int64
	secMaxGapNs        atomic.Int64
	maxGapNs           atomic.Int64
	activeDirectChunks atomic.Int64
	memfdChunks        atomic.Int64
	directChunks       atomic.Int64
	memfdBytes         atomic.Int64
	directBytes        atomic.Int64

	headBackstops   atomic.Int64
	headRaces       atomic.Int64
	tcpHedges       atomic.Int64
	splitSuffixes   atomic.Int64
	trailingSteals  atomic.Int64
	hdrRescues      atomic.Int64
	stallRescues    atomic.Int64
	slowRescues     atomic.Int64
	ecmpEvictions   atomic.Int64
	authRefreshes   atomic.Int64
	upstream429_5xx atomic.Int64
	upstream403Rate atomic.Int64
	failedAttempts  atomic.Int64
	timeoutAttempts atomic.Int64
	slowKillCnt     atomic.Int64
	nextMilestone   atomic.Int32

	// Cold-path mutex-protected structured state
	mu                    sync.Mutex
	milestones            map[string]float64
	trackAggs             map[TrackKind]*trackAgg
	epAggs                map[string]*epAgg
	events                []PerfEvent
	samples               []PerfSample
	samplesTotal          int
	samplesTruncatedInMem bool
	backpressureSecs      int

	// Sampler state (owned exclusively by sampler goroutine while running)
	prevProc       procSnapshot
	prevDelivered  int64
	prevUpRead     int64
	prevUnique     int64
	prevTCPBytes   int64
	prevH3v4Bytes  int64
	prevH3v6Bytes  int64
	prevSpecBytes  int64
	prevRetryBytes int64
	prevDupBytes   int64
	prevWinBlk     int64
	prevRescues    int64
	prevSplits     int64
	prevSteals     int64
	prevAttempts   int64
	prevFailures   int64
	prevTimeouts   int64
	prevSlowKills  int64
	prevQuotaNs    int64
	prevWrWaitNs   int64
	prevWrWriteNs  int64
	peakCPUPct     float64
	peakRSSKiB     int64
	peakHWMKiB     int64
	peakShmemKiB   int64
	peakHeapInuse  uint64
	peakGorout     uint64
	peakRunnable   uint64
	peakFDs        int

	stopCh      chan struct{}
	samplerDone chan struct{}
	stopOnce    sync.Once
}

func snapshotBoosterConfig(cfg Config) PerfConfigSnapshot {
	return PerfConfigSnapshot{
		WindowMiB:      cfg.WindowBytes / 1048576,
		ResidentCapMiB: cfg.ResidentBytes / 1048576,
		GlobalResMiB:   cfg.GlobalResCap / 1048576,
		PrefixMiB:      cfg.PrefixBytes / 1048576,
		CruiseMiB:      cfg.CruiseBytes / 1048576,
		MaxSlots:       cfg.MaxSlots,
		SpecSlots:      cfg.SpecSlots,
		TCPWorkers:     cfg.TCPWorkers,
		H3v4Workers:    cfg.H3v4Workers,
		H3v6Workers:    cfg.H3v6Workers,
		TCPCoalesceMax: cfg.TCPCoalesceMax,
		H3CruiseCap:    cfg.H3CruiseCap,
		RaceHead:       cfg.RaceHead,
		RcvBufKiB:      cfg.RcvBufBytes / 1024,
		GOMAXPROCS:     runtime.GOMAXPROCS(0),
	}
}

func snapshotPoolCounts(b *Booster) map[string]PerfPoolTrackCount {
	if b == nil {
		return nil
	}
	now := time.Now()
	out := make(map[string]PerfPoolTrackCount, 3)
	for _, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		tp := b.tracks[k]
		if tp == nil {
			continue
		}
		var c PerfPoolTrackCount
		for _, ep := range tp.allEndpoints() {
			c.Total++
			switch ep.snapshot(now).state {
			case StateHealthy:
				c.Healthy++
			case StateCandidate:
				c.Candidate++
			case StateQuarantined:
				c.Quarantined++
			case StateHalfOpen:
				c.HalfOpen++
			}
		}
		out[string(k)] = c
	}
	return out
}

func newPerfSession(logger *PerfLogger, ds *downloadSession, req PerfRequestInfo, roster []TrackKind) *PerfSession {
	if logger == nil || !logger.cfg.Enabled {
		return nil
	}
	if req.StartTime.IsZero() {
		req.StartTime = time.Now()
	}
	if req.StartProc.at.IsZero() {
		req.StartProc = captureProcSnapshot()
	}
	var wrks PerfWorkersSpawned
	wrks.Total = len(roster)
	for _, tr := range roster {
		switch tr {
		case TrackTCPv4:
			wrks.TCP4++
		case TrackH3v4:
			wrks.H3v4++
		case TrackH3v6:
			wrks.H3v6++
		}
	}
	ps := &PerfSession{
		logger:        logger,
		ds:            ds,
		req:           req,
		cfg:           snapshotBoosterConfig(ds.b.cfg),
		pool0:         snapshotPoolCounts(ds.b),
		wrks:          wrks,
		chunks:        len(ds.slots),
		pIdx:          ds.prefixStartIdx,
		milestones:    make(map[string]float64, len(rampMilestones)),
		trackAggs:     make(map[TrackKind]*trackAgg, 3),
		epAggs:        make(map[string]*epAgg, 32),
		prevProc:      req.StartProc,
		peakRSSKiB:    req.StartProc.os.VmRSSKiB,
		peakHWMKiB:    max(req.StartProc.os.VmHWMKiB, req.StartProc.os.MaxRSSKiB),
		peakShmemKiB:  req.StartProc.os.RssShmemKiB,
		peakHeapInuse: req.StartProc.heapInuse,
		peakGorout:    req.StartProc.gorout,
		peakRunnable:  req.StartProc.runnable,
		peakFDs:       req.StartProc.os.OpenFDs,
		stopCh:        make(chan struct{}),
		samplerDone:   make(chan struct{}),
	}
	// Skip milestones larger than the requested byte length right away? No, check in RecordWriterWrite.
	ps.RecordEvent("start", fmt.Sprintf("req=%.2fMiB chunks=%d workers=%d(T:%d/H4:%d/H6:%d) meta_link=%.1fms",
		float64(req.RequestedBytes)/1048576.0, ps.chunks, wrks.Total, wrks.TCP4, wrks.H3v4, wrks.H3v6, req.MetaLinkMs))

	logger.registerActive(ps)
	logger.enqueueJSONL(perfLogEnvelope{
		Type:       "start",
		Version:    appVersion,
		Timestamp:  req.StartTime.Format(time.RFC3339Nano),
		DownloadID: req.DownloadID,
		Start: &perfStartRecord{
			StartedAt:        req.StartTime.Format(time.RFC3339Nano),
			Method:           req.Method,
			Path:             req.ReqPath,
			FileName:         req.FileName,
			RemoteAddr:       req.RemoteAddr,
			UserAgent:        req.UserAgent,
			IsPartial:        req.IsPartial,
			RangeHeader:      req.RangeHeader,
			RangeStart:       req.RangeStart,
			RangeEnd:         req.RangeEnd,
			FileTotalBytes:   req.FileTotalBytes,
			RequestedMiB:     round2(float64(req.RequestedBytes) / 1048576.0),
			ChunksTotal:      ps.chunks,
			PrefixStartIdx:   ps.pIdx,
			WorkersSpawned:   wrks,
			MetaMs:           round1(req.MetaMs),
			MetaCacheHit:     req.MetaCacheHit,
			LinkMs:           round1(req.LinkMs),
			LinkCacheHit:     req.LinkCacheHit,
			MetaLinkMs:       round1(req.MetaLinkMs),
			RespHeaderMs:     round1(req.RespHeaderMs),
			Config:           ps.cfg,
			PoolStart:        ps.pool0,
			SampleIntervalMs: logger.cfg.Interval.Milliseconds(),
			StartRSSMiB:      round2(float64(req.StartProc.os.VmRSSKiB) / 1024.0),
			StartHeapInuseM:  round2(float64(req.StartProc.heapInuse) / 1048576.0),
			StartGoroutines:  req.StartProc.gorout,
		},
	})
	go ps.samplerLoop()
	return ps
}

func (ps *PerfSession) samplerLoop() {
	defer close(ps.samplerDone)
	interval := ps.logger.cfg.Interval
	// Align first tick to exact interval after request start (or fire immediately if meta+link exceeded interval).
	nextTick := ps.req.StartTime.Add(interval)
	now := time.Now()
	firstDelay := nextTick.Sub(now)
	if firstDelay < 10*time.Millisecond {
		firstDelay = 10 * time.Millisecond
	}
	timer := time.NewTimer(firstDelay)
	defer timer.Stop()

	for {
		select {
		case <-ps.stopCh:
			return
		case <-timer.C:
			ps.collectSample(false)
			nextTick = nextTick.Add(interval)
			wait := time.Until(nextTick)
			if wait < 20*time.Millisecond {
				nextTick = time.Now().Add(interval)
				wait = interval
			}
			timer.Reset(wait)
		}
	}
}

func (ps *PerfSession) collectSample(isFinal bool) PerfSample {
	proc := captureProcSnapshot()
	ds := ps.ds
	now := proc.at

	dt := now.Sub(ps.prevProc.at).Seconds()
	if dt < 0.001 {
		dt = 0.001
	}
	elapsed := max(0.001, now.Sub(ps.req.StartTime).Seconds())

	// Read lock-free download counters
	delivered := ds.sentBytes.Load()
	upRead := ds.upstreamReadBytes.Load()
	uniq := ds.uniqueCommitted.Load()
	tcpB := ds.tcpCommittedBytes.Load()
	h3v4B := ds.h3v4BodyBytes.Load()
	h3v6B := ds.h3v6BodyBytes.Load()
	specB := ds.speculativeBytes.Load()
	retryB := ds.retryBytes.Load()
	dupB := ds.discardedDupBytes.Load()
	winBlk := ds.windowBlockedCnt.Load()
	rescues := ds.rescuesLaunchedCnt.Load()
	splits := ps.splitSuffixes.Load()
	steals := ps.trailingSteals.Load()
	attempts := ds.totalAttemptsCnt.Load()
	failures := ps.failedAttempts.Load()
	timeouts := ps.timeoutAttempts.Load()
	slowKills := ps.slowKillCnt.Load()
	quotaNs := ps.quotaWaitNs.Load()
	wrWaitNs := ps.writerWaitNs.Load()
	wrWriteNs := ps.writerWriteNs.Load()
	secGapNs := ps.secMaxGapNs.Swap(0)
	resUsed := ds.resUsed.Load()
	winBytes := ds.currentWindowBytes()
	readerIdx := int(ds.readerIdx.Load())
	wrWaiting := ds.writerWaitingCur.Load()
	wrBP := ds.writerBackpressured.Load()
	activeDirect := ps.activeDirectChunks.Load()

	var globalRes int64
	if ds.b != nil && ds.b.resPool != nil {
		ds.b.resPool.mu.Lock()
		globalRes = ds.b.resPool.used
		ds.b.resPool.mu.Unlock()
	}

	// Brief scheduler state read (once per second)
	ds.schedMu.Lock()
	actTCPW := ds.activeTCPWorkers
	tcpTgt := ds.tcpTarget
	actH3 := ds.activeH3
	h3Tgt := ds.h3Target
	h3Assist := ds.h3AssistOpen
	unfinished := ds.unfinishedCount
	contigReady := ds.contiguousReadyBytesLocked(readerIdx, delivered)
	ds.schedMu.Unlock()

	ds.attMu.Lock()
	actAtt := len(ds.attempts)
	ds.attMu.Unlock()

	var globalSlotsUsed, specSlotsUsed int
	var activeDLs int64
	if ds.b != nil {
		globalSlotsUsed = len(ds.b.globalSlots)
		specSlotsUsed = len(ds.b.specSlots)
		activeDLs = ds.b.activeDLs.Load()
	}

	// Deltas since previous sample
	dDeliv := max(int64(0), delivered-ps.prevDelivered)
	dUp := max(int64(0), upRead-ps.prevUpRead)
	dUniq := max(int64(0), uniq-ps.prevUnique)
	dTCP := max(int64(0), tcpB-ps.prevTCPBytes)
	dH3v4 := max(int64(0), h3v4B-ps.prevH3v4Bytes)
	dH3v6 := max(int64(0), h3v6B-ps.prevH3v6Bytes)
	dSpec := max(int64(0), specB-ps.prevSpecBytes)
	dRetry := max(int64(0), retryB-ps.prevRetryBytes)
	dDup := max(int64(0), dupB-ps.prevDupBytes)
	dWinBlk := max(int64(0), winBlk-ps.prevWinBlk)
	dResc := max(int64(0), rescues-ps.prevRescues)
	dSplits := max(int64(0), splits-ps.prevSplits)
	dSteals := max(int64(0), steals-ps.prevSteals)
	dAtt := max(int64(0), attempts-ps.prevAttempts)
	dFail := max(int64(0), failures-ps.prevFailures)
	dTO := max(int64(0), timeouts-ps.prevTimeouts)
	dSlowK := max(int64(0), slowKills-ps.prevSlowKills)
	dQuotaNs := max(int64(0), quotaNs-ps.prevQuotaNs)
	dWrWaitNs := max(int64(0), wrWaitNs-ps.prevWrWaitNs)
	dWrWriteNs := max(int64(0), wrWriteNs-ps.prevWrWriteNs)

	// OS CPU & runtime deltas
	dUser := max(0.0, proc.os.UserSec-ps.prevProc.os.UserSec)
	dSys := max(0.0, proc.os.SysSec-ps.prevProc.os.SysSec)
	cpuUserPct := (dUser / dt) * 100.0
	cpuSysPct := (dSys / dt) * 100.0
	cpuPct := cpuUserPct + cpuSysPct
	cpuTotalS := max(0.0, (proc.os.UserSec-ps.req.StartProc.os.UserSec)+(proc.os.SysSec-ps.req.StartProc.os.SysSec))

	dGCCPU := max(0.0, proc.gcCPUS-ps.prevProc.gcCPUS)
	dGCAssist := max(0.0, proc.gcAssistS-ps.prevProc.gcAssistS)
	var dGCCyc uint64
	if proc.gcCycles >= ps.prevProc.gcCycles {
		dGCCyc = proc.gcCycles - ps.prevProc.gcCycles
	}
	var dAlloc uint64
	if proc.allocByte >= ps.prevProc.allocByte {
		dAlloc = proc.allocByte - ps.prevProc.allocByte
	}
	dMutexMs := max(0.0, proc.mutexWait-ps.prevProc.mutexWait) * 1000.0
	dVolCtx := max(int64(0), proc.os.VolCtxSw-ps.prevProc.os.VolCtxSw)
	dInvolCtx := max(int64(0), proc.os.InvolCtxSw-ps.prevProc.os.InvolCtxSw)
	dDiskR := max(int64(0), proc.os.DiskReadBytes-ps.prevProc.os.DiskReadBytes)
	dDiskW := max(int64(0), proc.os.DiskWriteBytes-ps.prevProc.os.DiskWriteBytes)

	hwmKiB := max(proc.os.VmHWMKiB, proc.os.MaxRSSKiB)

	// Advance previous state (sampler goroutine owns prev* exclusively)
	ps.prevProc = proc
	ps.prevDelivered = delivered
	ps.prevUpRead = upRead
	ps.prevUnique = uniq
	ps.prevTCPBytes = tcpB
	ps.prevH3v4Bytes = h3v4B
	ps.prevH3v6Bytes = h3v6B
	ps.prevSpecBytes = specB
	ps.prevRetryBytes = retryB
	ps.prevDupBytes = dupB
	ps.prevWinBlk = winBlk
	ps.prevRescues = rescues
	ps.prevSplits = splits
	ps.prevSteals = steals
	ps.prevAttempts = attempts
	ps.prevFailures = failures
	ps.prevTimeouts = timeouts
	ps.prevSlowKills = slowKills
	ps.prevQuotaNs = quotaNs
	ps.prevWrWaitNs = wrWaitNs
	ps.prevWrWriteNs = wrWriteNs

	progressPct := 0.0
	if ps.req.RequestedBytes > 0 {
		progressPct = min(100.0, float64(delivered)*100.0/float64(ps.req.RequestedBytes))
	}
	aBodyCum := 1.0
	if uniq > 0 {
		aBodyCum = float64(upRead) / float64(uniq)
	}
	threads := proc.os.Threads
	if threads == 0 {
		threads = int64(proc.threads)
	}

	ps.mu.Lock()
	if cpuPct > ps.peakCPUPct {
		ps.peakCPUPct = cpuPct
	}
	if proc.os.VmRSSKiB > ps.peakRSSKiB {
		ps.peakRSSKiB = proc.os.VmRSSKiB
	}
	if hwmKiB > ps.peakHWMKiB {
		ps.peakHWMKiB = hwmKiB
	}
	if proc.os.RssShmemKiB > ps.peakShmemKiB {
		ps.peakShmemKiB = proc.os.RssShmemKiB
	}
	if proc.heapInuse > ps.peakHeapInuse {
		ps.peakHeapInuse = proc.heapInuse
	}
	if proc.gorout > ps.peakGorout {
		ps.peakGorout = proc.gorout
	}
	if proc.runnable > ps.peakRunnable {
		ps.peakRunnable = proc.runnable
	}
	if proc.os.OpenFDs > ps.peakFDs {
		ps.peakFDs = proc.os.OpenFDs
	}
	ps.samplesTotal++
	secIdx := ps.samplesTotal
	if wrBP && !isFinal {
		ps.backpressureSecs++
	}
	sample := PerfSample{
		Sec:                 secIdx,
		ElapsedS:            round3(elapsed),
		DtS:                 round3(dt),
		Timestamp:           now.Format(time.RFC3339Nano),
		Final:               isFinal,
		ProgressPct:         round2(progressPct),
		DeliveredBytes:      delivered,
		DeliveredMiB:        round2(float64(delivered) / 1048576.0),
		UpstreamReadBytes:   upRead,
		UpstreamReadMiB:     round2(float64(upRead) / 1048576.0),
		UniqueBytes:         uniq,
		UniqueMiB:           round2(float64(uniq) / 1048576.0),
		DownMiBs:            round2(float64(dDeliv) / 1048576.0 / dt),
		DownMbps:            round1(float64(dDeliv) * 8.0 / 1e6 / dt),
		AvgDownMiBs:         round2(float64(delivered) / 1048576.0 / elapsed),
		AvgDownMbps:         round1(float64(delivered) * 8.0 / 1e6 / elapsed),
		UpMiBs:              round2(float64(dUp) / 1048576.0 / dt),
		UpMbps:              round1(float64(dUp) * 8.0 / 1e6 / dt),
		UniqueMbps:          round1(float64(dUniq) * 8.0 / 1e6 / dt),
		TCPMbps:             round1(float64(dTCP) * 8.0 / 1e6 / dt),
		H3v4Mbps:            round1(float64(dH3v4) * 8.0 / 1e6 / dt),
		H3v6Mbps:            round1(float64(dH3v6) * 8.0 / 1e6 / dt),
		H3Mbps:              round1(float64(dH3v4+dH3v6) * 8.0 / 1e6 / dt),
		BodyAmpCum:          round3(aBodyCum),
		DeltaSpecKiB:        round1(float64(dSpec) / 1024.0),
		DeltaRetryKiB:       round1(float64(dRetry) / 1024.0),
		DeltaDupKiB:         round1(float64(dDup) / 1024.0),
		ReaderIdx:           readerIdx,
		ChunksDone:          max(0, ps.chunks-unfinished),
		ChunksUnfinished:    unfinished,
		AheadMiB:            round2(float64(max(int64(0), uniq-delivered)) / 1048576.0),
		ContiguousReadyMiB:  round2(float64(contigReady) / 1048576.0),
		WindowMiB:           round1(float64(winBytes) / 1048576.0),
		ResidentMiB:         round2(float64(resUsed) / 1048576.0),
		GlobalResidentMiB:   round2(float64(globalRes) / 1048576.0),
		ActiveDirectChunks:  activeDirect,
		ActiveTCPWorkers:    actTCPW,
		TCPTarget:           tcpTgt,
		ActiveH3Workers:     actH3,
		H3Target:            h3Tgt,
		H3AssistOpen:        h3Assist,
		ActiveAttempts:      actAtt,
		GlobalSlotsUsed:     globalSlotsUsed,
		SpecSlotsUsed:       specSlotsUsed,
		WriterWaiting:       wrWaiting,
		WriterBackpressured: wrBP,
		WriterWaitMs:        round1(float64(dWrWaitNs) / 1e6),
		WriterWriteMs:       round1(float64(dWrWriteNs) / 1e6),
		MaxGapMs:            round1(float64(secGapNs) / 1e6),
		QuotaWaitMs:         round1(float64(dQuotaNs) / 1e6),
		DeltaWindowBlocked:  dWinBlk,
		DeltaRescues:        dResc,
		DeltaSplits:         dSplits,
		DeltaSteals:         dSteals,
		DeltaAttempts:       dAtt,
		DeltaFailures:       dFail,
		DeltaTimeouts:       dTO,
		DeltaSlowKills:      dSlowK,
		CPUPct:              round1(cpuPct),
		CPUUserPct:          round1(cpuUserPct),
		CPUSysPct:           round1(cpuSysPct),
		CPUTotalS:           round3(cpuTotalS),
		GCCPUPct:            round1((dGCCPU / dt) * 100.0),
		GCAssistCPUPct:      round1((dGCAssist / dt) * 100.0),
		GCCyclesDelta:       dGCCyc,
		RSSMiB:              round2(float64(proc.os.VmRSSKiB) / 1024.0),
		HWMMiB:              round2(float64(hwmKiB) / 1024.0),
		RSSAnonMiB:          round2(float64(proc.os.RssAnonKiB) / 1024.0),
		RSSShmemMiB:         round2(float64(proc.os.RssShmemKiB) / 1024.0),
		HeapInuseMiB:        round2(float64(proc.heapInuse) / 1048576.0),
		HeapLiveMiB:         round2(float64(proc.heapLive) / 1048576.0),
		GoSysMiB:            round2(float64(proc.goSys) / 1048576.0),
		AllocMiBs:           round2(float64(dAlloc) / 1048576.0 / dt),
		Goroutines:          proc.gorout,
		RunnableGoroutines:  proc.runnable,
		Threads:             threads,
		OpenFDs:             proc.os.OpenFDs,
		VolCtxSw:            dVolCtx,
		InvolCtxSw:          dInvolCtx,
		MutexWaitMs:         round2(dMutexMs),
		DiskReadMiBs:        round2(float64(dDiskR) / 1048576.0 / dt),
		DiskWriteMiBs:       round2(float64(dDiskW) / 1048576.0 / dt),
		ActiveDownloads:     activeDLs,
	}
	if len(ps.samples) >= maxInMemSamples {
		// Keep sliding tail in memory while disk JSONL retains every single second without loss.
		ps.samples = append(ps.samples[1:], sample)
		ps.samplesTruncatedInMem = true
	} else {
		ps.samples = append(ps.samples, sample)
	}
	ps.mu.Unlock()

	ps.logger.enqueueJSONL(perfLogEnvelope{
		Type:       "tick",
		Version:    appVersion,
		Timestamp:  sample.Timestamp,
		DownloadID: ps.req.DownloadID,
		Sample:     &sample,
	})
	if ps.logger.cfg.Stdout && !isFinal {
		log.Printf("[perf %s t=%.1fs] %.1f/%.1fMiB (%.1f%%) | down=%.1fMbps (%.1fMiB/s) avg=%.1fMbps | up=%.1fMbps (tcp=%.1f h3=%.1f) a=%.3fx | ahead=%.1fM contig=%.1fM res=%.1fM dir=%d win=%.0fM | w=%dT/%dH att=%d resc=+%d | cpu=%.1f%%(u=%.1f/s=%.1f) rss=%.1fM shmem=%.1fM heap=%.1fM alloc=%.1fM/s gc=+%d gr=%d/%d | wait=%.0fms gap=%.0fms",
			ps.req.DownloadID, sample.ElapsedS, sample.DeliveredMiB, float64(ps.req.RequestedBytes)/1048576.0, sample.ProgressPct,
			sample.DownMbps, sample.DownMiBs, sample.AvgDownMbps,
			sample.UpMbps, sample.TCPMbps, sample.H3Mbps, sample.BodyAmpCum,
			sample.AheadMiB, sample.ContiguousReadyMiB, sample.ResidentMiB, sample.ActiveDirectChunks, sample.WindowMiB,
			sample.ActiveTCPWorkers, sample.ActiveH3Workers, sample.ActiveAttempts, sample.DeltaRescues,
			sample.CPUPct, sample.CPUUserPct, sample.CPUSysPct, sample.RSSMiB, sample.RSSShmemMiB, sample.HeapInuseMiB, sample.AllocMiBs,
			sample.GCCyclesDelta, sample.Goroutines, sample.RunnableGoroutines, sample.WriterWaitMs, sample.MaxGapMs)
	}
	return sample
}

// Hot-path recording hooks (all nil-safe).

func (ps *PerfSession) RecordDispatch(isSplit, isSteal bool) {
	if ps == nil {
		return
	}
	if ps.firstDispatchNs.Load() == 0 {
		ps.firstDispatchNs.CompareAndSwap(0, time.Now().UnixNano())
	}
	if isSplit {
		ps.splitSuffixes.Add(1)
	}
	if isSteal {
		ps.trailingSteals.Add(1)
	}
}

func (ps *PerfSession) RecordRescueKind(kind string) {
	if ps == nil {
		return
	}
	switch kind {
	case "head_backstop":
		ps.headBackstops.Add(1)
	case "head_race":
		ps.headRaces.Add(1)
	case "tcp_hedge":
		ps.tcpHedges.Add(1)
	case "split_suffix":
		ps.splitSuffixes.Add(1)
	case "hdr_rescue":
		ps.hdrRescues.Add(1)
	case "stall_rescue":
		ps.stallRescues.Add(1)
	case "slow_rescue":
		ps.slowRescues.Add(1)
	}
}

func (ps *PerfSession) RecordSpoolAlloc(isDirect bool, chunkBytes int64) {
	if ps == nil {
		return
	}
	if isDirect {
		ps.directChunks.Add(1)
		ps.directBytes.Add(chunkBytes)
		ps.activeDirectChunks.Add(1)
	} else {
		ps.memfdChunks.Add(1)
		ps.memfdBytes.Add(chunkBytes)
	}
}

func (ps *PerfSession) RecordSpoolRelease(isDirect bool) {
	if ps == nil {
		return
	}
	if isDirect {
		ps.activeDirectChunks.Add(-1)
	}
}

func (ps *PerfSession) RecordQuotaWait(dur time.Duration) {
	if ps == nil || dur <= 0 {
		return
	}
	ps.quotaWaitCnt.Add(1)
	ps.quotaWaitNs.Add(dur.Nanoseconds())
}

func (ps *PerfSession) RecordWriterWait(dur time.Duration) {
	if ps == nil || dur <= 0 {
		return
	}
	ps.writerWaitCnt.Add(1)
	ps.writerWaitNs.Add(dur.Nanoseconds())
}

func (ps *PerfSession) RecordWriterWrite(totalDelivered, deltaBytes int64, writeDur time.Duration, usedSendfile bool, gapDur time.Duration) {
	if ps == nil {
		return
	}
	if deltaBytes > 0 {
		if ps.firstDownNs.Load() == 0 {
			ps.firstDownNs.CompareAndSwap(0, time.Now().UnixNano())
		}
		if usedSendfile {
			ps.sendfileBytes.Add(deltaBytes)
		} else {
			ps.bufferedWriteBytes.Add(deltaBytes)
		}
		if writeDur > 0 {
			ps.writerWriteNs.Add(writeDur.Nanoseconds())
		}
		// Lock-free milestone check (at most 12 mutex acquisitions per download).
		for {
			idx := int(ps.nextMilestone.Load())
			if idx >= len(rampMilestones) {
				break
			}
			ms := rampMilestones[idx]
			if totalDelivered < ms.bytes {
				break
			}
			if ps.nextMilestone.CompareAndSwap(int32(idx), int32(idx+1)) {
				el := round3(time.Since(ps.req.StartTime).Seconds())
				ps.mu.Lock()
				ps.milestones[ms.label] = el
				ps.mu.Unlock()
			}
		}
	}
	if gapNs := gapDur.Nanoseconds(); gapNs > 0 {
		updateAtomicMax(&ps.secMaxGapNs, gapNs)
		updateAtomicMax(&ps.maxGapNs, gapNs)
		if gapDur >= 500*time.Millisecond {
			ps.RecordEvent("stall_gap", fmt.Sprintf("gap=%.0fms delivered=%.1fMiB", float64(gapNs)/1e6, float64(totalDelivered)/1048576.0))
		}
	}
}

func (ps *PerfSession) RecordECMPEvict(ip string, bodyMBps float64) {
	if ps == nil {
		return
	}
	ps.ecmpEvictions.Add(1)
	ps.RecordEvent("ecmp_evict", fmt.Sprintf("ip=%s body=%.2fMiB/s", ip, bodyMBps))
}

func (ps *PerfSession) RecordAuthRefresh() {
	if ps == nil {
		return
	}
	ps.authRefreshes.Add(1)
	ps.RecordEvent("auth_refresh", "refreshed OpenList upstream link after 401")
}

func (ps *PerfSession) RecordUpstreamError(status int, reason string) {
	if ps == nil {
		return
	}
	if status == http.StatusTooManyRequests || status >= 500 {
		ps.upstream429_5xx.Add(1)
	} else if status == http.StatusForbidden && reason != "" {
		ps.upstream403Rate.Add(1)
	}
	ps.RecordEvent("upstream_err", fmt.Sprintf("status=%d reason=%s", status, reason))
}

func (ps *PerfSession) RecordEvent(kind, detail string) {
	if ps == nil {
		return
	}
	now := time.Now()
	el := round3(now.Sub(ps.req.StartTime).Seconds())
	ps.mu.Lock()
	if len(ps.events) < maxEventsPerDownload {
		ps.events = append(ps.events, PerfEvent{
			ElapsedS:  el,
			Timestamp: now.Format(time.RFC3339Nano),
			Kind:      kind,
			Detail:    detail,
		})
	}
	ps.mu.Unlock()
}

func (ps *PerfSession) RecordAttemptResult(rec AttemptRecord) {
	if ps == nil {
		return
	}
	switch rec.Outcome {
	case OutcomeTimeoutHdr, OutcomeTimeoutStall:
		ps.timeoutAttempts.Add(1)
		ps.failedAttempts.Add(1)
	case OutcomeSlowKill:
		ps.slowKillCnt.Add(1)
		ps.failedAttempts.Add(1)
	case OutcomeUpstreamErr, OutcomeError:
		ps.failedAttempts.Add(1)
	}

	ps.mu.Lock()
	ta := ps.trackAggs[rec.Track]
	if ta == nil {
		ta = &trackAgg{}
		ps.trackAggs[rec.Track] = ta
	}
	ta.attempts++
	ta.bytesRead += rec.BytesRead
	if rec.Reused {
		ta.reused++
	}
	if rec.TTFBMs > 0 {
		ta.ttfbSumMs += rec.TTFBMs
		ta.ttfbCount++
		if rec.TTFBMs > ta.ttfbMaxMs {
			ta.ttfbMaxMs = rec.TTFBMs
		}
		if len(ta.ttfbSamples) < maxTTFBReservoir {
			ta.ttfbSamples = append(ta.ttfbSamples, rec.TTFBMs)
		}
	}
	switch rec.Outcome {
	case OutcomeOK:
		ta.succeeded++
		if rec.BodyDurS > 0 && rec.BytesRead > 0 {
			ta.bodyBytesOK += rec.BytesRead
			ta.bodyDurOKS += rec.BodyDurS
		}
	case OutcomeTimeoutHdr:
		ta.timeoutHdr++
		ta.failed++
	case OutcomeTimeoutStall:
		ta.timeoutStall++
		ta.failed++
	case OutcomeSlowKill:
		ta.slowKilled++
		ta.failed++
	case OutcomeStolen:
		ta.stolen++
	case OutcomeCanceled:
		ta.canceled++
	default:
		ta.failed++
	}

	if rec.IP != "" {
		epKey := string(rec.Track) + "/" + rec.IP
		ea := ps.epAggs[epKey]
		if ea == nil {
			ea = &epAgg{ip: rec.IP, track: rec.Track}
			ps.epAggs[epKey] = ea
		}
		ea.attempts++
		ea.bytesRead += rec.BytesRead
		if rec.Reused {
			ea.reused++
		}
		if rec.TTFBMs > 0 {
			ea.ttfbSumMs += rec.TTFBMs
			ea.ttfbCount++
		}
		switch rec.Outcome {
		case OutcomeOK:
			ea.succeeded++
			if rec.BodyDurS > 0 && rec.BytesRead > 0 {
				ea.bodyBytesOK += rec.BytesRead
				ea.bodyDurOKS += rec.BodyDurS
			}
		case OutcomeTimeoutHdr, OutcomeTimeoutStall:
			ea.timeouts++
			ea.failed++
		case OutcomeSlowKill:
			ea.slowKilled++
			ea.failed++
		case OutcomeUpstreamErr, OutcomeError:
			ea.failed++
		}
	}
	ps.mu.Unlock()
}

func (ps *PerfSession) Finish(status, errMsg string, written, firstDownNs int64, handoffGapMs, maxGapMs float64) *PerfDownloadReport {
	if ps == nil {
		return nil
	}
	ps.stopOnce.Do(func() {
		close(ps.stopCh)
	})
	<-ps.samplerDone

	// Ensure final fractional second (or sub-second download) is captured accurately.
	ps.mu.Lock()
	haveSamples := len(ps.samples) > 0
	ps.mu.Unlock()
	if !haveSamples || time.Since(ps.prevProc.at) >= 20*time.Millisecond {
		ps.collectSample(true)
	}
	ps.RecordEvent(status, fmt.Sprintf("delivered=%.2fMiB err=%s", float64(written)/1048576.0, errMsg))

	rep := ps.buildReport(status, errMsg, written, firstDownNs, handoffGapMs, maxGapMs, true, true)
	ps.logger.finalizeReport(ps, rep)

	// Write summary envelope without duplicating the full samples slice already streamed tick-by-tick.
	summaryForDisk := *rep
	summaryForDisk.Samples = nil
	ps.logger.enqueueJSONL(perfLogEnvelope{
		Type:       "summary",
		Version:    appVersion,
		Timestamp:  rep.FinishedAt,
		DownloadID: rep.DownloadID,
		Report:     &summaryForDisk,
	})
	return rep
}

func (ps *PerfSession) liveSnapshot(includeSamples bool) *PerfDownloadReport {
	ds := ps.ds
	written := ds.sentBytes.Load()
	firstDownNs := ps.firstDownNs.Load()
	maxGapMs := float64(ps.maxGapNs.Load()) / 1e6
	return ps.buildReport("running", "", written, firstDownNs, 0, maxGapMs, false, includeSamples)
}

func (ps *PerfSession) buildReport(status, errMsg string, written, firstDownNs int64, handoffGapMs, maxGapMs float64, finished, includeSamples bool) *PerfDownloadReport {
	ds := ps.ds
	now := time.Now()
	endProc := captureProcSnapshot()

	dur := max(0.001, now.Sub(ps.req.StartTime).Seconds())
	uniq := ds.uniqueCommitted.Load()
	upRead := ds.upstreamReadBytes.Load()
	h3Bytes := ds.h3BodyBytes.Load()
	h3v4Bytes := ds.h3v4BodyBytes.Load()
	h3v6Bytes := ds.h3v6BodyBytes.Load()
	tcpBytes := ds.tcpCommittedBytes.Load()
	totAtt := ds.totalAttemptsCnt.Load()
	reusedCnt := ds.reusedConnsCnt.Load()

	aBody := 1.0
	if uniq > 0 {
		aBody = float64(upRead) / float64(uniq)
	}
	h3Share := 0.0
	if upRead > 0 {
		h3Share = float64(h3Bytes) * 100.0 / float64(upRead)
	}
	reusedPct := 0.0
	if totAtt > 0 {
		reusedPct = float64(reusedCnt) * 100.0 / float64(totAtt)
	}

	relMs := func(ns int64) float64 {
		if ns <= 0 {
			return 0
		}
		return round1(max(0.0, float64(time.Unix(0, ns).Sub(ps.req.StartTime).Microseconds())/1000.0))
	}
	if firstDownNs == 0 {
		firstDownNs = ps.firstDownNs.Load()
	}
	if g := float64(ps.maxGapNs.Load()) / 1e6; g > maxGapMs {
		maxGapMs = g
	}

	// Copy mutex-protected aggregates
	ps.mu.Lock()
	if finished {
		if endProc.os.VmRSSKiB > ps.peakRSSKiB {
			ps.peakRSSKiB = endProc.os.VmRSSKiB
		}
		if h := max(endProc.os.VmHWMKiB, endProc.os.MaxRSSKiB); h > ps.peakHWMKiB {
			ps.peakHWMKiB = h
		}
		if endProc.os.RssShmemKiB > ps.peakShmemKiB {
			ps.peakShmemKiB = endProc.os.RssShmemKiB
		}
		if endProc.heapInuse > ps.peakHeapInuse {
			ps.peakHeapInuse = endProc.heapInuse
		}
		if endProc.gorout > ps.peakGorout {
			ps.peakGorout = endProc.gorout
		}
		if endProc.runnable > ps.peakRunnable {
			ps.peakRunnable = endProc.runnable
		}
		if endProc.os.OpenFDs > ps.peakFDs {
			ps.peakFDs = endProc.os.OpenFDs
		}
	}
	peakCPUPct := ps.peakCPUPct
	peakRSSKiB := ps.peakRSSKiB
	peakHWMKiB := ps.peakHWMKiB
	peakShmemKiB := ps.peakShmemKiB
	peakHeapInuse := ps.peakHeapInuse
	peakGorout := ps.peakGorout
	peakRunnable := ps.peakRunnable
	peakFDs := ps.peakFDs

	samplesCopy := make([]PerfSample, len(ps.samples))
	copy(samplesCopy, ps.samples)
	samplesTotal := ps.samplesTotal
	truncInMem := ps.samplesTruncatedInMem
	bpSecs := ps.backpressureSecs

	msCopy := make(map[string]float64, len(ps.milestones))
	for k, v := range ps.milestones {
		msCopy[k] = v
	}

	eventsCopy := make([]PerfEvent, len(ps.events))
	copy(eventsCopy, ps.events)

	tracksOut := make(map[string]PerfTrackSummary, len(ps.trackAggs))
	var succAtt, failAtt, toHdr, toStall, slowK, stolenCnt int64
	for k, ta := range ps.trackAggs {
		succAtt += ta.succeeded
		failAtt += ta.failed
		toHdr += ta.timeoutHdr
		toStall += ta.timeoutStall
		slowK += ta.slowKilled
		stolenCnt += ta.stolen
		avgTTFB := 0.0
		if ta.ttfbCount > 0 {
			avgTTFB = ta.ttfbSumMs / float64(ta.ttfbCount)
		}
		avgBody := 0.0
		if ta.bodyDurOKS > 0 {
			avgBody = (float64(ta.bodyBytesOK) / 1048576.0) / ta.bodyDurOKS
		}
		rPct := 0.0
		if ta.attempts > 0 {
			rPct = float64(ta.reused) * 100.0 / float64(ta.attempts)
		}
		p50, p95 := percentilesFloat64(ta.ttfbSamples)
		tracksOut[string(k)] = PerfTrackSummary{
			Track:        k,
			Attempts:     ta.attempts,
			Succeeded:    ta.succeeded,
			Failed:       ta.failed,
			TimeoutHdr:   ta.timeoutHdr,
			TimeoutStall: ta.timeoutStall,
			SlowKilled:   ta.slowKilled,
			Stolen:       ta.stolen,
			Canceled:     ta.canceled,
			ReusedConns:  ta.reused,
			ReusedPct:    round1(rPct),
			BytesReadMiB: round2(float64(ta.bytesRead) / 1048576.0),
			AvgTTFBms:    round1(avgTTFB),
			P50TTFBms:    round1(p50),
			P95TTFBms:    round1(p95),
			MaxTTFBms:    round1(ta.ttfbMaxMs),
			AvgBodyMiBs:  round2(avgBody),
		}
	}

	// Build endpoint summary table with live EWMA state from Booster
	epStateMap := make(map[string]epSnapshot)
	if ds.b != nil {
		for _, k := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
			if tp := ds.b.tracks[k]; tp != nil {
				for _, ep := range tp.allEndpoints() {
					epStateMap[string(k)+"/"+ep.ip] = ep.snapshot(now)
				}
			}
		}
	}
	epsOut := make([]PerfEndpointSummary, 0, len(ps.epAggs))
	for key, ea := range ps.epAggs {
		avgTTFB := 0.0
		if ea.ttfbCount > 0 {
			avgTTFB = ea.ttfbSumMs / float64(ea.ttfbCount)
		}
		avgBody := 0.0
		if ea.bodyDurOKS > 0 {
			avgBody = (float64(ea.bodyBytesOK) / 1048576.0) / ea.bodyDurOKS
		}
		row := PerfEndpointSummary{
			IP:           ea.ip,
			Track:        ea.track,
			Attempts:     ea.attempts,
			Succeeded:    ea.succeeded,
			Failed:       ea.failed,
			Timeouts:     ea.timeouts,
			SlowKilled:   ea.slowKilled,
			ReusedConns:  ea.reused,
			BytesReadMiB: round2(float64(ea.bytesRead) / 1048576.0),
			AvgTTFBms:    round1(avgTTFB),
			AvgBodyMiBs:  round2(avgBody),
		}
		if snap, ok := epStateMap[key]; ok {
			row.EwmaBodyMiBs = round2(snap.bodyMBps)
			row.State = snap.state
		}
		epsOut = append(epsOut, row)
	}
	ps.mu.Unlock()

	sort.Slice(epsOut, func(i, j int) bool {
		if epsOut[i].BytesReadMiB == epsOut[j].BytesReadMiB {
			return epsOut[i].Attempts > epsOut[j].Attempts
		}
		return epsOut[i].BytesReadMiB > epsOut[j].BytesReadMiB
	})

	// Per-second speed statistics (exclude tiny <100ms final flush sample when full samples exist)
	var fullSpeeds []float64
	zeroSecs := 0
	for _, s := range samplesCopy {
		if s.Final && s.DtS < 0.10 && len(samplesCopy) > 1 {
			continue
		}
		fullSpeeds = append(fullSpeeds, s.DownMbps)
		if s.DownMbps < 1.0 {
			zeroSecs++
		}
	}
	var peakMbps, minMbps, p50Mbps, p95Mbps, speedCV float64
	if len(fullSpeeds) > 0 {
		minMbps = fullSpeeds[0]
		var sum float64
		for _, v := range fullSpeeds {
			if v > peakMbps {
				peakMbps = v
			}
			if v < minMbps {
				minMbps = v
			}
			sum += v
		}
		mean := sum / float64(len(fullSpeeds))
		if mean > 0 && len(fullSpeeds) > 1 {
			var sq float64
			for _, v := range fullSpeeds {
				d := v - mean
				sq += d * d
			}
			speedCV = math.Sqrt(sq/float64(len(fullSpeeds))) / mean
		}
		p50Mbps, p95Mbps = percentilesFloat64(fullSpeeds)
	}

	// Process & runtime resource overhead over the whole download
	userS := max(0.0, endProc.os.UserSec-ps.req.StartProc.os.UserSec)
	sysS := max(0.0, endProc.os.SysSec-ps.req.StartProc.os.SysSec)
	cpuTotS := userS + sysS
	avgCPUPct := (cpuTotS / dur) * 100.0
	if avgCPUPct > peakCPUPct {
		peakCPUPct = avgCPUPct
	}
	gibDelivered := float64(written) / 1073741824.0
	cpuPerGiB := 0.0
	if gibDelivered > 0 {
		cpuPerGiB = cpuTotS / gibDelivered
	}
	var totalAllocBytes uint64
	if endProc.allocByte >= ps.req.StartProc.allocByte {
		totalAllocBytes = endProc.allocByte - ps.req.StartProc.allocByte
	}
	totalAllocMiB := float64(totalAllocBytes) / 1048576.0
	allocPerGiB := 0.0
	if gibDelivered > 0 {
		allocPerGiB = totalAllocMiB / gibDelivered
	}
	var gcCycles uint64
	if endProc.gcCycles >= ps.req.StartProc.gcCycles {
		gcCycles = endProc.gcCycles - ps.req.StartProc.gcCycles
	}

	toMiB := func(n int64) float64 { return round2(float64(n) / 1048576.0) }
	rep := &PerfDownloadReport{
		DownloadID:            ps.req.DownloadID,
		Version:               appVersion,
		Status:                status,
		Error:                 errMsg,
		StartedAt:             ps.req.StartTime.Format(time.RFC3339Nano),
		DurationS:             round3(dur),
		Method:                ps.req.Method,
		Path:                  ps.req.ReqPath,
		FileName:              ps.req.FileName,
		RemoteAddr:            ps.req.RemoteAddr,
		UserAgent:             ps.req.UserAgent,
		IsPartial:             ps.req.IsPartial,
		RangeHeader:           ps.req.RangeHeader,
		RangeStart:            ps.req.RangeStart,
		RangeEnd:              ps.req.RangeEnd,
		FileTotalBytes:        ps.req.FileTotalBytes,
		RequestedMiB:          toMiB(ps.req.RequestedBytes),
		DeliveredMiB:          toMiB(written),
		UniqueMiB:             toMiB(uniq),
		UpstreamReadMiB:       toMiB(upRead),
		BodyAmplification:     round3(aBody),
		SpeculativeMiB:        toMiB(ds.speculativeBytes.Load()),
		RetryMiB:              toMiB(ds.retryBytes.Load()),
		DiscardedDupMiB:       toMiB(ds.discardedDupBytes.Load()),
		H3BodySharePct:        round1(h3Share),
		H3v4MiB:               toMiB(h3v4Bytes),
		H3v6MiB:               toMiB(h3v6Bytes),
		TCP4MiB:               toMiB(tcpBytes),
		ChunksTotal:           ps.chunks,
		PrefixStartIdx:        ps.pIdx,
		WorkersSpawned:        ps.wrks,
		Config:                ps.cfg,
		PoolStart:             ps.pool0,
		SampleIntervalMs:      ps.logger.cfg.Interval.Milliseconds(),
		SamplesCount:          samplesTotal,
		SamplesTruncatedInMem: truncInMem,
		Latencies: PerfLatencies{
			MetaMs:          round1(ps.req.MetaMs),
			MetaCacheHit:    ps.req.MetaCacheHit,
			LinkMs:          round1(ps.req.LinkMs),
			LinkCacheHit:    ps.req.LinkCacheHit,
			MetaLinkMs:      round1(ps.req.MetaLinkMs),
			RespHeaderMs:    round1(ps.req.RespHeaderMs),
			FirstDispatchMs: relMs(ps.firstDispatchNs.Load()),
			FirstUpHeaderMs: relMs(ds.firstUpHeaderNs.Load()),
			FirstUpBodyMs:   relMs(ds.firstUpBodyNs.Load()),
			FirstDownBodyMs: relMs(firstDownNs),
			HandoffGapMs:    round1(handoffGapMs),
			MaxWriterGapMs:  round1(maxGapMs),
		},
		Speed: PerfSpeedSummary{
			AvgMiBs:         round2(float64(written) / 1048576.0 / dur),
			AvgMbps:         round1(float64(written) * 8.0 / 1e6 / dur),
			PeakSecMbps:     round1(peakMbps),
			MinSecMbps:      round1(minMbps),
			P50SecMbps:      round1(p50Mbps),
			P95SecMbps:      round1(p95Mbps),
			SpeedCV:         round3(speedCV),
			ZeroSpeedSecs:   zeroSecs,
			MaxWriterGapMs:  round1(maxGapMs),
			HandoffGapMs:    round1(handoffGapMs),
			RampMilestonesS: msCopy,
		},
		Scheduler: PerfSchedulerSummary{
			TotalAttempts:          totAtt,
			SucceededAttempts:      succAtt,
			FailedAttempts:         failAtt,
			ReusedConns:            reusedCnt,
			ReusedConnPct:          round1(reusedPct),
			RescuesLaunched:        ds.rescuesLaunchedCnt.Load(),
			HeadBackstops:          ps.headBackstops.Load(),
			HeadRaces:              ps.headRaces.Load(),
			TCPHedges:              ps.tcpHedges.Load(),
			SplitSuffixes:          ps.splitSuffixes.Load(),
			TrailingSteals:         ps.trailingSteals.Load(),
			HdrRescues:             ps.hdrRescues.Load(),
			StallRescues:           ps.stallRescues.Load(),
			SlowRescues:            ps.slowRescues.Load(),
			TimeoutHdr:             toHdr,
			TimeoutStall:           toStall,
			SlowKills:              slowK,
			StolenStreams:          stolenCnt,
			ECMPEvictions:          ps.ecmpEvictions.Load(),
			AuthRefreshes:          ps.authRefreshes.Load(),
			Upstream429_5xx:        ps.upstream429_5xx.Load(),
			Upstream403Rate:        ps.upstream403Rate.Load(),
			WindowBlockedCount:     ds.windowBlockedCnt.Load(),
			QuotaWaitCount:         ps.quotaWaitCnt.Load(),
			TotalQuotaWaitMs:       round1(float64(ps.quotaWaitNs.Load()) / 1e6),
			MemfdChunks:            ps.memfdChunks.Load(),
			DirectChunks:           ps.directChunks.Load(),
			MemfdMiB:               toMiB(ps.memfdBytes.Load()),
			DirectMiB:              toMiB(ps.directBytes.Load()),
			SendfileMiB:            toMiB(ps.sendfileBytes.Load()),
			BufferedWriteMiB:       toMiB(ps.bufferedWriteBytes.Load()),
			PeakAheadMiB:           toMiB(ds.peakAheadBytes.Load()),
			PeakResidentMiB:        toMiB(ds.peakResBytes.Load()),
			TotalWriterWaitMs:      round1(float64(ps.writerWaitNs.Load()) / 1e6),
			TotalWriterWriteMs:     round1(float64(ps.writerWriteNs.Load()) / 1e6),
			WriterBackpressureSecs: bpSecs,
		},
		Overhead: PerfOverheadSummary{
			CPUUserS:               round3(userS),
			CPUSysS:                round3(sysS),
			CPUTotalS:              round3(cpuTotS),
			CPUsPerGiB:             round2(cpuPerGiB),
			AvgCPUPct:              round1(avgCPUPct),
			PeakCPUPct:             round1(peakCPUPct),
			GCCPUS:                 round3(max(0.0, endProc.gcCPUS-ps.req.StartProc.gcCPUS)),
			GCAssistCPUS:           round3(max(0.0, endProc.gcAssistS-ps.req.StartProc.gcAssistS)),
			GCPauseCPUS:            round3(max(0.0, endProc.gcPauseS-ps.req.StartProc.gcPauseS)),
			GCCycles:               gcCycles,
			TotalAllocMiB:          round2(totalAllocMiB),
			AllocMiBPerGiB:         round2(allocPerGiB),
			StartRSSMiB:            round2(float64(ps.req.StartProc.os.VmRSSKiB) / 1024.0),
			PeakRSSMiB:             round2(float64(peakRSSKiB) / 1024.0),
			EndRSSMiB:              round2(float64(endProc.os.VmRSSKiB) / 1024.0),
			PeakHWMMiB:             round2(float64(peakHWMKiB) / 1024.0),
			PeakRSSShmemMiB:        round2(float64(peakShmemKiB) / 1024.0),
			PeakHeapInuseMiB:       round2(float64(peakHeapInuse) / 1048576.0),
			PeakGoroutines:         peakGorout,
			PeakRunnableGoroutines: peakRunnable,
			PeakFDs:                peakFDs,
			VolCtxSw:               max(int64(0), endProc.os.VolCtxSw-ps.req.StartProc.os.VolCtxSw),
			InvolCtxSw:             max(int64(0), endProc.os.InvolCtxSw-ps.req.StartProc.os.InvolCtxSw),
			MinorFaults:            max(int64(0), endProc.os.MinFlt-ps.req.StartProc.os.MinFlt),
			MajorFaults:            max(int64(0), endProc.os.MajFlt-ps.req.StartProc.os.MajFlt),
			MutexWaitMs:            round2(max(0.0, endProc.mutexWait-ps.req.StartProc.mutexWait) * 1000.0),
			DiskReadMiB:            toMiB(max(int64(0), endProc.os.DiskReadBytes-ps.req.StartProc.os.DiskReadBytes)),
			DiskWriteMiB:           toMiB(max(int64(0), endProc.os.DiskWriteBytes-ps.req.StartProc.os.DiskWriteBytes)),
		},
		Tracks:    tracksOut,
		Endpoints: epsOut,
		Events:    eventsCopy,
	}
	if finished {
		rep.FinishedAt = now.Format(time.RFC3339Nano)
	}
	if includeSamples {
		rep.Samples = samplesCopy
	}
	return rep
}

func percentilesFloat64(vals []float64) (p50, p95 float64) {
	if len(vals) == 0 {
		return 0, 0
	}
	cp := append([]float64(nil), vals...)
	sort.Float64s(cp)
	at := func(q float64) float64 {
		idx := int(math.Ceil(q*float64(len(cp)))) - 1
		if idx < 0 {
			idx = 0
		} else if idx >= len(cp) {
			idx = len(cp) - 1
		}
		return cp[idx]
	}
	return at(0.50), at(0.95)
}
