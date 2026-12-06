package main

import "time"

const MiB = 1 << 20
const spoolBlock = 2 * MiB // Reclaim unit, not a scheduling quantum.

const (
	RescueLanes               int           = 4
	ProbeStep                 int           = 4
	PermitLead                time.Duration = 500 * time.Millisecond
	PermitRefill              time.Duration = 200 * time.Millisecond
	LearnPeriod               time.Duration = 2 * time.Second
	AuthLimit                 time.Duration = 25 * time.Second
	OpenListKeepaliveInterval time.Duration = 90 * time.Second
	ProactiveRefreshLead      time.Duration = 10 * time.Minute
	ProactiveRefreshCooldown  time.Duration = 30 * time.Second
	BearerUnknownAgeTTL       time.Duration = 15 * time.Minute
	BearerFreshTTL            time.Duration = 50 * time.Minute
	DefaultLinkTTL            time.Duration = 40 * time.Minute
	HeadPrefetchInterval      time.Duration = 250 * time.Millisecond
	HeadPrefetchDedup         time.Duration = 5 * time.Second
	ReadyHorizon              time.Duration = time.Second
	SmallResident             int64         = 80 * MiB
	SmallGlobal               int64         = 96 * MiB
	SmallHost                 int64         = 512 * MiB
	SmallStartup              int           = 12
	Check                     time.Duration = 25 * time.Millisecond
	Notify                    time.Duration = 2 * time.Millisecond
	DialTimeout               time.Duration = 4 * time.Second
	TCPRate                   float64       = 5 * MiB
	H3Rate                    float64       = 3 * MiB
	MinSize                   int64         = 256 << 10
	MaxSize                   int64         = 32 * MiB
	SmallFile                 int64         = 16 * MiB
	SmallSingle               int64         = 512 << 10
	MinChunk                  int64         = MiB
	TCPColdRamp               time.Duration = 600 * time.Millisecond
	H3ColdRamp                time.Duration = 1500 * time.Millisecond
	RepairSlack               time.Duration = time.Second
	DefaultDuration           float64       = 1.55
	LowWater                  float64       = .70
	HeadReserve               float64       = .12
	SeekInitial               int64         = 16 * MiB
	SeekFactor                int64         = 8
	FirstReserve              int64         = 2 * spoolBlock
	RetryBase                 time.Duration = 250 * time.Millisecond
	RetryMax                  time.Duration = 4 * time.Second
	Isolation                 time.Duration = 45 * time.Second
	MaxIsolation              time.Duration = 10 * time.Minute
	Recover                   time.Duration = 2 * time.Second
	WriterSlow                time.Duration = 30 * time.Millisecond
	WriterPause               time.Duration = 250 * time.Millisecond
	ClientHorizon             time.Duration = 1500 * time.Millisecond
	Keepalive                 time.Duration = 25 * time.Second
	LongIdleH3PerTrack        int           = 4
	LongIdleWarmPeriod        time.Duration = 3 * Keepalive
	LongIdleWarmTTL           time.Duration = 3*Keepalive + 15*time.Second
	Shrink                    time.Duration = 15 * time.Minute
	Reload                    time.Duration = 15 * time.Second
	HeadSeed                  int64         = 256 << 10
	NearSize                  int64         = 2 * MiB
	TailPad                   int64         = 128 << 10
	DrainMax                  int64         = 256 << 10
	DupFloor                  int64         = 8 * MiB
	WriteBatch                int64         = 512 << 10
	DupFraction               float64       = .03
	SlowRatio                 float64       = .25
	Gain                      float64       = .05
	SampleWeight              float64       = .25
	RateSample                time.Duration = 200 * time.Millisecond
	MinSilence                time.Duration = 100 * time.Millisecond
	DrainTimeout              time.Duration = 250 * time.Millisecond
	ReadBuffer                int           = 64 << 10
)

type Tunables struct {
	WarmFor        time.Duration
	TailDelay      time.Duration
	RequestBurst   int
	H3WarmBytes    int64
	Window         int64
	Resident       int64
	GlobalResident int64
	StartupSlots   int
	StartupH3      int
	ReqRate        float64
	MinReqRate     float64
	StallAbort     time.Duration
	TCPHeader      time.Duration
	H3Header       time.Duration
	AdmitMin       int
	PrefixMax      int64
	TCPClamp       int
	H2Stream       int
	H2Floor        int
	QUICStream     uint64
	QUICConn       uint64
}

func defaults() Tunables {
	return Tunables{
		WarmFor:        5 * time.Minute,
		RequestBurst:   150,
		Window:         1536 * MiB,
		Resident:       768 * MiB,
		GlobalResident: 1024 * MiB,
		StartupSlots:   56,
		StartupH3:      32,
		ReqRate:        20,
		MinReqRate:     1,
		StallAbort:     30 * time.Second,
		TCPHeader:      1100 * time.Millisecond,
		H3Header:       450 * time.Millisecond,
		AdmitMin:       4,
		PrefixMax:      32 * MiB,
		TCPClamp:       2 * MiB,
		H2Stream:       2 * MiB,
		H2Floor:        512 << 10,
		QUICStream:     1536 << 10,
		QUICConn:       3 * MiB,
	}
}

func retryDelay(count int, key uint64) time.Duration {
	d := min(RetryMax, RetryBase*time.Duration(1<<min(15, max(0, count-1))))
	// Deterministic jitter: state replay needs neither a clock nor a PRNG.
	return d - d/8 + time.Duration((key*0x9e3779b97f4a7c15)%256)*d/1024
}
