package main

import (
	"encoding/json"
	"os"
)

// Diagnostic-only scheduler trace (diag-astra). Enabled by GDB_SCHED_TRACE=<file>.
type rescueEval struct {
	Reason                                   string
	Frontier                                 bool
	ID                                       uint64
	Eta, Deadline, Slack, Observed, Rem      float64
	OtherIP                                  string
	OtherTrack                               TrackKind
	OtherDelay, Replacement, Margin, QuietMS float64
}

type diagTrace struct {
	f       *os.File
	enc     *json.Encoder
	n       int
	far     map[string]int64
	lastEv  *rescueEval
	dispWhy map[string]int64
}

var dtrace *diagTrace

func init() {
	if p := os.Getenv("GDB_SCHED_TRACE"); p != "" {
		f, err := os.OpenFile(p, os.O_CREATE|os.O_WRONLY|os.O_APPEND, 0o644)
		if err == nil {
			dtrace = &diagTrace{f: f, enc: json.NewEncoder(f), far: map[string]int64{}, dispWhy: map[string]int64{}}
		}
	}
}

func dnote(frontier bool, reason string, ev *rescueEval) {
	if dtrace == nil {
		return
	}
	if frontier {
		if ev != nil {
			ev.Reason = reason
			ev.Frontier = true
			dtrace.lastEv = ev
		} else {
			dtrace.lastEv = &rescueEval{Reason: reason, Frontier: true}
		}
		return
	}
	dtrace.far[reason]++
}

func dwhy(reason string) {
	if dtrace != nil {
		dtrace.dispWhy[reason]++
	}
}

type partRow struct {
	Lo, Len, Com      float64 // MiB: offset from ready, length, committed within part
	St                string  // H=waiting header, R=reading, P=permit-paused, D=done, U=unowned, X=canceled
	Lane              uint64
	Tr                string
	IP                string
	Rate, NodeRate    float64 // MiB/s
	Credit            float64 // grant-commit MiB
	Age, Quiet, HdrMS int64
	Slot              int
	Shadow            bool
}

type traceRow struct {
	Readers, ReaderTarget                                int
	OpeningRepairMiB                                     float64
	TrainedPrefix, SpeculationClosed                     bool
	OpeningMiB                                           float64
	FreshH3                                              int
	WarmRequests                                         int64
	WarmMiB, StagingPeakMiB                              float64
	ReqRate                                              float64
	T                                                    int64
	Sess                                                 uint64
	Sent, Ready, Unique, Next                            float64
	Resident, Backed, Permit, Window                     float64
	Tokens                                               float64
	Active, Specs, Target, LearnedSlots                  int
	LearnedRate, Egress, Cap, K                          float64
	IdleTCP, IdleH3, IdleReserved, BusyLanes, Warm, Cold int
	Degraded, Quarantined                                int
	Waiting, Backpressure                                bool
	Rescue                                               [rescueReasonCount]int64
	Far                                                  map[string]int64
	Disp                                                 map[string]int64
	LastEv                                               *rescueEval
	Attempts, Splits, Takeovers, Hedges                  int64
	Parts                                                []partRow
}

func (d *schedulerRuntime) traceTick() {
	if dtrace == nil {
		return
	}
	dtrace.n++
	if dtrace.n%4 != 0 {
		return
	}
	st := d.st
	mib := func(v int64) float64 { return float64(v*100/MiB) / 100 }
	for _, s := range st.live {
		if s.detached {
			continue
		}
		row := traceRow{T: st.now.Sub(s.opened).Milliseconds(), Sess: s.id, Sent: mib(s.sent), Ready: mib(s.ready), Unique: mib(s.unique), Next: mib(s.next),
			Resident: mib(s.resident), Backed: mib(s.backed), Permit: mib(s.permit), Window: mib(s.window), Tokens: st.tokens, Active: st.active, Specs: st.specs, Target: s.target, LearnedSlots: st.learnedSlots,
			LearnedRate: st.learnedRate / MiB, Cap: st.capRate / MiB, K: st.readScale, Egress: s.egressRate / MiB, Waiting: s.waiting, Backpressure: s.backpressure, Rescue: s.rescue, Attempts: s.attempts, Splits: s.splits, Takeovers: s.takeovers, Hedges: s.hedges}
		row.ReqRate = st.reqRate
		row.Readers, row.ReaderTarget, row.OpeningRepairMiB = st.readers, st.readerTarget, mib(s.openingRepairBytes)
		row.WarmRequests, row.WarmMiB = d.probeCount.Load(), mib(d.probeBytes.Load())
		row.TrainedPrefix, row.SpeculationClosed, row.OpeningMiB = s.trainedPrefix, st.specClosed, mib(s.prefixBytes)
		row.StagingPeakMiB = mib(d.sessions[s.id].stagingPeak.Load())
		row.Far = map[string]int64{}
		for k, v := range dtrace.far {
			row.Far[k] = v
		}
		row.Disp = map[string]int64{}
		for k, v := range dtrace.dispWhy {
			row.Disp[k] = v
		}
		row.LastEv = dtrace.lastEv
		seen := map[*nodeScore]bool{}
		for _, l := range st.lanes {
			if l.retired {
				continue
			}
			if l.Track != TrackTCPv4 && st.freshBody(l) && l.openingRate >= H3Rate {
				row.FreshH3++
			}
			if !seen[l.node] {
				seen[l.node] = true
				switch l.node.state {
				case StateDegraded, StateHalfOpen:
					row.Degraded++
				case StateQuarantined:
					row.Quarantined++
				}
			}
			switch {
			case l.warmBusy:
				row.Warm++
			case l.busy():
				row.BusyLanes++
			case l.invalid || !l.ready:
				row.Cold++
			case l.node.state == StateQuarantined:
			case l.reserved:
				row.IdleReserved++
			case l.Track == TrackTCPv4:
				row.IdleTCP++
			default:
				row.IdleH3++
			}
		}
		for _, p := range s.parts {
			if p.span.Hi <= s.ready {
				continue
			}
			pr := partRow{Lo: mib(p.span.Lo - s.ready), Len: mib(p.span.Len()), Com: mib(p.committed - p.span.Lo), Shadow: p.shadow != 0}
			a := st.attempts[p.owner]
			switch {
			case p.committed >= p.span.Hi:
				pr.St = "D"
			case a == nil:
				pr.St = "U"
			default:
				pr.Lane, pr.Tr, pr.IP = a.lane.ID, string(a.lane.Track), a.lane.IP
				pr.Rate, pr.NodeRate = a.rate/MiB, a.lane.node.rate(st.tun)/MiB
				pr.Credit = mib(a.grant - a.commit)
				pr.Age = st.now.Sub(a.started).Milliseconds()
				pr.Quiet = st.now.Sub(a.lastProgress).Milliseconds()
				if a.lane.active[1] == a {
					pr.Slot = 1
				}
				switch {
				case a.canceled:
					pr.St = "X"
				case a.awaitingWire:
					pr.St = "Q" // scheduled, waiting for release, dial or wire admission
					pr.Quiet = 0
				case a.header.IsZero():
					pr.St = "H"
					pr.Quiet = 0
				case a.grant == a.commit:
					pr.St = "P"
					pr.HdrMS = a.header.Sub(a.started).Milliseconds()
				default:
					pr.St = "R"
					pr.HdrMS = a.header.Sub(a.started).Milliseconds()
				}
			}
			row.Parts = append(row.Parts, pr)
		}
		_ = dtrace.enc.Encode(row)
	}
}

type rescueReason int

const (
	rescueNotEligible rescueReason = iota
	rescueNoSlotOrToken
	rescueNoLane
	rescueHeaderETA
	rescueNoPermit
	rescueYoung
	rescueNoGain
	rescueDupBudget
	rescueStarted
	rescueReasonCount
)

var rescueLabels = [...]string{"ineligible", "no_slot_or_token", "no_lane", "header_eta", "no_permit", "young_body", "no_gain", "duplicate_budget", "started"}
