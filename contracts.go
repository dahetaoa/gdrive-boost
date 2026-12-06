package main

import (
	"io"
	"time"
)

// Span is a half-open, response-relative byte interval. Attempt spans are
// immutable HTTP request ranges; the scheduler may shorten their write lease.
type Span struct{ Lo, Hi int64 }

func (s Span) Len() int64 { return s.Hi - s.Lo }

type Lease struct {
	ID, Session, Lane      uint64
	Span                   Span
	Generation             uint64
	Rate                   float64
	Hedge, Retry, Prefetch bool
	BodyProbe              int64 // published to the scheduler only after these bytes arrive
}

// Spool supports concurrent writes to disjoint offsets and one sequential
// reader. Only the owner of the completed prefix may reclaim it. All users
// must relinquish their references before the owner calls Close.
type Spool interface {
	io.WriterAt
	Send(io.Writer, Span) (n int64, filePath bool, err error)
	Reclaim(Span) error // whole, aligned blocks strictly behind the reader
	Close() error
}

type eventKind uint8

const (
	evTick eventKind = iota
	evOpen
	evHeader
	evProgress
	evTerminal
	evConsumer
	evDetach
	evDisposed
	evLink
	evRoster
	evWarmDone
	evDemand
	evShutdown
)

type resultKind uint8

const (
	resultOK resultKind = iota
	resultCanceled
	resultTransport
	resultIntegrity
	resultLocal
	resultAuth
	resultRate
	resultBusiness
	resultServer
	resultPath
)

type attemptResult struct {
	QuotaUntil  time.Time
	BodyTime    time.Duration
	Kind        resultKind
	Status      int
	Message     string
	Reason      string
	RetryAfter  time.Duration
	Read, Drain int64
	Dial        bool
	Connection  bool // identifiable connection failure
}

type progressMark struct {
	ID uint64
	At time.Time
	To int64
}

type laneSpec struct {
	Hint        float64
	HintAt      time.Time
	ID          uint64
	IP          string
	Track       TrackKind
	InitiallyUp bool // callers may already have validated this lane
}

type Event struct {
	Kind          eventKind
	At            time.Time
	Session, ID   uint64
	Size          int64
	OpenRange     bool
	Progress      []progressMark
	To, Reclaimed int64 // terminal commit offset, or downstream delivered/reclaimed prefix
	WritingSince  time.Time
	Waiting       bool
	TTFB          time.Duration
	Reused, H1    bool
	Result        attemptResult
	LinkChanged   bool
	Lanes         []laneSpec
}

type effectKind uint8

const (
	efStart effectKind = iota
	efPermit
	efStopAt
	efCancel
	efPublish
	efDispose
	efRefresh
	efWarm
	efDropLane
)

type Effect struct {
	WarmBytes   int64
	SingleProbe bool
	Kind        effectKind
	Lease       Lease
	ID, Session uint64
	To, Skip    int64
	Rate        float64
	Reset       bool
	Snapshot    sessionSnapshot
}

type sessionSnapshot struct {
	SendLimit                                              int64
	Ready, Sent, Logical, Permit, Resident, GlobalResident int64
	Window, Unique, OutOfOrder, Backed, GlobalBacked       int64
	PeakResident, PeakAhead                                int64
	Attempts, Hedges, Splits, Takeovers, Drained           int64
	Active, ActiveTCP, ActiveH3, Slots, Specs              int
	Chunks, Finished, Target                               int
	Waiting, Backpressured, Header, Closed                 bool
	Status                                                 int
	Message                                                string
}
