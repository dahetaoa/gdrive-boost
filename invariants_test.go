package main

import (
	"testing"
	"time"
)

func TestSplitHonorsIrrevocableCredit(t *testing.T) {
	// The fast lane could finish the first two MiB earlier, but these bytes
	// are already permitted on the old lane. Only the suffix can move.
	cut := splitPoint(0, 4*MiB, 8*MiB, MiB, 8*MiB, .25, 256<<10)
	if cut < 4*MiB || cut >= 8*MiB {
		t.Fatalf("cut outside writable suffix: %d", cut)
	}
	if cut := splitPoint(0, 8*MiB, 8*MiB, MiB, 8*MiB, .25, 256<<10); cut != 0 {
		t.Fatalf("cut into fully permitted range: %d", cut)
	}
}

func TestTakeoverWaitsForTerminalAcknowledgement(t *testing.T) {
	tun := defaults()
	tun.StartupSlots = 2
	s := newSim(t, tun, simLanes(2, 1))
	s.open(1, 256<<10, false)
	primary, shadow := s.attempts[1], s.attempts[2]
	if primary == nil || shadow == nil || !shadow.lease.Hedge {
		t.Fatal("expected initial head race")
	}
	// Turn this race into a controlled preflight. Issue primary's header
	// first, then report new committed bytes after its cancellation.
	a := s.state.attempts[primary.lease.ID]
	b := s.state.attempts[shadow.lease.ID]
	b.preflight = true
	primary.opened = true
	a.part.shadow = 0
	s.event(Event{Kind: evHeader, ID: primary.lease.ID, TTFB: time.Millisecond})
	a.part.shadow = shadow.lease.ID
	shadow.opened = true
	s.event(Event{Kind: evHeader, ID: shadow.lease.ID, TTFB: time.Millisecond})
	if !primary.canceled || shadow.grant != shadow.lease.Span.Lo {
		t.Fatal("shadow received credit before the old writer acknowledged")
	}
	const inflight = 4096
	s.sessions[1].writes = append(s.sessions[1].writes, Span{0, inflight})
	delete(s.attempts, primary.lease.ID)
	s.event(Event{Kind: evTerminal, ID: primary.lease.ID, To: inflight,
		Result: attemptResult{Kind: resultCanceled, Read: inflight}})
	if shadow.skip != inflight || a.part.owner != shadow.lease.ID {
		t.Fatalf("takeover lost a committed offset: skip=%d owner=%d", shadow.skip, a.part.owner)
	}
	s.run(time.Second)
}

func TestSlowEndpointCannotWinFrontierOnLatencyAlone(t *testing.T) {
	s := newSim(t, defaults(), simLanes(2, 0))
	slow := s.state.laneByID[1].node
	fast := s.state.laneByID[2].node
	slow.hot.add(time.Millisecond)
	fast.hot.add(170 * time.Millisecond)
	slow.state, slow.speed = StateDegraded, .05*MiB
	fast.state, fast.speed = StateHealthy, 6*MiB
	s.open(1, 4*MiB, false)
	if first := s.startLog[0].lease; first.Lane != 2 || first.Span.Lo != 0 {
		t.Fatalf("frontier assigned to unqualified slow lane: %+v", first)
	}
	s.run(5 * time.Second)
}

func TestThreeLedgersDoNotReleaseOnDeliveryAlone(t *testing.T) {
	b := balance{charged: make(map[int64]struct{})}
	if to := b.reserve(0, 3*spoolBlock, 2*spoolBlock); to != 2*spoolBlock || b.backed != 2*spoolBlock {
		t.Fatalf("reservation exceeded cap: grant=%d backing=%d", to, b.backed)
	}
	if to := b.reserve(2*spoolBlock, 3*spoolBlock, 0); to != 2*spoolBlock {
		t.Fatalf("grant extended before reclaim: %d", to)
	}
	if n := b.reclaim(0, spoolBlock); n != spoolBlock || b.backed != spoolBlock {
		t.Fatalf("reclaim did not return exactly one block: freed=%d backing=%d", n, b.backed)
	}
}

func TestUnifiedT90RequiresThreeFullWindows(t *testing.T) {
	var buckets throughputBuckets
	for i := range 19 {
		if i < 2 || i >= 12 && i < 14 {
			continue
		}
		buckets.add(time.Duration(i)*perfBucket, 3*MiB)
	}
	out := buckets.summary(19*perfBucket, 30)
	if out.SustainedT90S == nil || *out.SustainedT90S != .7 {
		t.Fatalf("wrong end time for the first qualifying window: %+v", out)
	}
	if out.SteadyZeroFraction == nil || *out.SteadyZeroFraction != 2.0/12.0 {
		t.Fatalf("wrong full steady-bucket denominator: %+v", out)
	}
	if out := buckets.summary(19*perfBucket, 60); out.SustainedT90S != nil {
		t.Fatal("one transient rate peak satisfied sustained T90")
	}
}
