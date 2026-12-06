package main

import (
	"context"
	"errors"
	"testing"
	"time"
)

func TestSharedRequestWindow(t *testing.T) {
	b := requestBudget{rate: 20, burst: 150}
	now := time.Unix(100, 0)
	for range 150 {
		if wait, err := b.admitLocked(now, wireNormal); wait != 0 || err != nil {
			t.Fatal(wait, err)
		}
	}
	if wait, _ := b.admitLocked(now, wireHead); wait != 50*time.Millisecond {
		t.Fatal(wait)
	}
	for i := 1; i < 1200; i++ {
		if wait, _ := b.admitLocked(now.Add(time.Duration(i)*50*time.Millisecond), wireNormal); wait != 0 {
			t.Fatal(i, wait)
		}
	}
	if b.minutePeak != 1349 {
		t.Fatal(b.minutePeak)
	}
	// A higher configured rate/burst still cannot exceed the hard ceiling.
	b = requestBudget{rate: 2000, burst: 2000}
	for range minuteLimit {
		if wait, _ := b.admitLocked(now, wireNormal); wait != 0 {
			t.Fatal(wait)
		}
	}
	if wait, _ := b.admitLocked(now.Add(time.Minute-time.Millisecond), wireHead); wait != time.Millisecond {
		t.Fatal(wait)
	}
	if wait, _ := b.admitLocked(now.Add(time.Minute), wireNormal); wait != 0 {
		t.Fatal(wait)
	}

}

func TestRequestBudgetCanceledWait(t *testing.T) {
	b := requestBudget{rate: .5, burst: 1}
	if err := b.waitFor(context.Background(), 1, 0, nil); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Millisecond)
	defer cancel()
	if err := b.waitFor(ctx, 0, 0, nil); err != context.DeadlineExceeded {
		t.Fatalf("wait returned %v", err)
	}
	if total, warm, peak := b.counts(); total != 1 || warm != 0 || peak != 1 {
		t.Fatalf("canceled waiter consumed a permit %d/%d/%d", total, warm, peak)
	}
}

func TestWireQueueRotatesAndServesPrefix(t *testing.T) {
	b := &requestBudget{lastSession: 2}
	for _, s := range []uint64{0, 3, 1, 2, 4, 3} {
		b.queue = append(b.queue, &wireTicket{session: s, offset: 8 * MiB})
	}
	b.queue[5].offset = MiB
	for _, i := range []int{5, 4, 2, 3, 1, 0} {
		want := b.queue[i]
		if got := b.first(); got != want {
			t.Fatalf("selected %+v, want %+v", got, want)
		}
		b.lastSession = want.session
		// Remove without disturbing the test's original indices.
		if len(b.queue) > 1 {
			b.queue[i] = &wireTicket{session: 0, offset: 1 << 60}
		}
	}
}

func TestSpeculativeCutoff(t *testing.T) {
	b := requestBudget{rate: 2000, burst: 2000}
	now := time.Now()
	for range minuteLimit * 7 / 10 {
		if _, err := b.admitLocked(now, wireSpec); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := b.admitLocked(now, wireSpec); !errors.Is(err, errSpecSuppressed) {
		t.Fatal(err)
	}
	if wait, err := b.admitLocked(now, wireHead); wait != 0 || err != nil {
		t.Fatal(wait, err)
	}
	if closed, _, _ := b.pressure(now.Add(time.Minute), time.Time{}); closed {
		t.Fatal("expired quota still closes speculation")
	}
}

func TestFourClientsSurviveAccountRetryAfter(t *testing.T) {
	tun := defaults()
	tun.StallAbort = time.Second
	s := newSim(t, tun, simLanes(20, 8))
	header := s.header
	s.header = func(s *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		if a.start.Equal(s.epoch) {
			return Check, resultRate, 2 * time.Second
		}
		return header(s, a)
	}
	for id := uint64(1); id <= 4; id++ {
		s.open(id, 16*MiB, false)
	}
	s.run(30 * time.Second)
}
