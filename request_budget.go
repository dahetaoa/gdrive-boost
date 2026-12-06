package main

import (
	"context"
	"errors"
	"slices"
	"sync"
	"time"
)

// Only media RoundTrips enter this queue. Failed and canceled requests keep their charge.
const minuteLimit = 1350
const rescueMinuteLimit = 1280
const lifelineInterval = 10 * time.Second

var errSpecSuppressed = errors.New("low remaining Drive quota")

type wirePriority uint8

const (
	wireHead wirePriority = iota
	wireRescue
	wireNormal
	wireSpec
)

type wireTicket struct {
	priority func() wirePriority
	session  uint64
	offset   int64
	changed  chan struct{}
}

type requestBudget struct {
	queue              []*wireTicket
	lastSession        uint64
	mu                 sync.Mutex
	rate               float64
	next, blockedUntil time.Time
	burst              int
	lifelineNext       time.Time
	times              []time.Time
	total, warm, peak  int64
	minutePeak         int
	quotaEpoch         time.Time
	fallbackDelay      time.Duration
	exactQuotaUntil    bool
}

func (b *requestBudget) expire(now time.Time) {
	i := 0
	for i < len(b.times) && !b.times[i].After(now.Add(-time.Minute)) {
		i++
	}
	b.times = b.times[i:]
}
func (b *requestBudget) pressure(now, hold time.Time) (bool, bool, time.Time) {
	b.mu.Lock()
	defer b.mu.Unlock()
	b.expire(now)
	cooling := now.Before(b.blockedUntil)
	return cooling || len(b.times)*10 >= minuteLimit*7, cooling || len(b.times) >= rescueMinuteLimit, maxTime(hold, b.blockedUntil)
}

// Sample time under mu so starts stay in chronological order.
func (b *requestBudget) admitLocked(now time.Time, priority wirePriority) (time.Duration, error) {
	b.expire(now)
	if priority == wireSpec && (now.Before(b.blockedUntil) || len(b.times)*10 >= minuteLimit*7) {
		return 0, errSpecSuppressed
	}
	if priority == wireRescue && (now.Before(b.blockedUntil) || len(b.times) >= rescueMinuteLimit) {
		return 0, errSpecSuppressed
	}
	if len(b.times) >= minuteLimit {
		return b.times[0].Add(time.Minute).Sub(now), nil
	}
	step := time.Duration(float64(time.Second) / b.rate)
	if now.Before(b.blockedUntil) {
		if priority != wireHead || (b.exactQuotaUntil && b.blockedUntil.Sub(now) <= 70*time.Second) {
			return b.blockedUntil.Sub(now), nil
		}
		if now.Before(b.lifelineNext) {
			return min(b.blockedUntil.Sub(now), b.lifelineNext.Sub(now)), nil
		}
		b.lifelineNext = now.Add(max(step, lifelineInterval))
	} else {
		b.exactQuotaUntil = false
		first := b.next.Add(-time.Duration(max(1, b.burst)-1) * step)
		if now.Before(first) {
			return first.Sub(now), nil
		}
		b.next = maxTime(now, b.next).Add(step)
	}
	b.times = append(b.times, now)
	b.total++
	i, _ := slices.BinarySearchFunc(b.times, now.Add(-time.Second), func(a, b time.Time) int { return a.Compare(b) })
	for i < len(b.times) && !b.times[i].After(now.Add(-time.Second)) {
		i++
	}
	b.peak = max(b.peak, int64(len(b.times)-i))
	b.minutePeak = max(b.minutePeak, len(b.times))
	return 0, nil
}

// Rotate service between waiting downloads. Within a download the next
// missing offset wins. Background probes run only if no download is queued.
func (b *requestBudget) first() *wireTicket {
	var pick *wireTicket
	for _, w := range b.queue {
		if pick == nil {
			pick = w
			continue
		}
		if w.class() != pick.class() {
			if w.class() < pick.class() {
				pick = w
			}
			continue
		}
		if w.session == pick.session {
			if w.offset < pick.offset {
				pick = w
			}
			continue
		}
		if w.session == 0 {
			continue
		}
		if pick.session == 0 || w.session > b.lastSession && pick.session <= b.lastSession ||
			(w.session > b.lastSession) == (pick.session > b.lastSession) && w.session < pick.session {
			pick = w
		}
	}
	return pick
}

func (w *wireTicket) class() wirePriority {
	if w.priority != nil {
		return w.priority()
	}
	return wireNormal
}

func (b *requestBudget) wakeNext() {
	if w := b.first(); w != nil {
		select {
		case w.changed <- struct{}{}:
		default:
		}
	}
}

func (b *requestBudget) waitFor(ctx context.Context, session uint64, offset int64, priority func() wirePriority) error {
	if b == nil {
		return nil
	}
	w := &wireTicket{priority: priority, session: session, offset: offset, changed: make(chan struct{}, 1)}
	b.mu.Lock()
	b.queue = append(b.queue, w)
	defer func() {
		i := slices.Index(b.queue, w)
		b.queue = slices.Delete(b.queue, i, i+1)
		b.wakeNext()
		b.mu.Unlock()
	}()
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		var timer *time.Timer
		var clock <-chan time.Time
		now := time.Now()
		if cls := w.class(); cls == wireSpec || cls == wireRescue {
			b.expire(now)
			if now.Before(b.blockedUntil) || (cls == wireSpec && len(b.times)*10 >= minuteLimit*7) || (cls == wireRescue && len(b.times) >= rescueMinuteLimit) {
				return errSpecSuppressed
			}
		}
		if b.first() == w {
			delay, err := b.admitLocked(time.Now(), w.class())
			if err != nil {
				return err
			}
			if delay == 0 {
				if session != 0 {
					b.lastSession = session
				}
				return nil
			}
			timer = time.NewTimer(delay)
			clock = timer.C
		} else {
			b.wakeNext()
		}
		b.mu.Unlock()
		select {
		case <-ctx.Done():
		case <-w.changed:
		case <-clock:
		}
		if timer != nil {
			timer.Stop()
		}
		b.mu.Lock()
	}
}

// Re-evaluate priorities when an already queued range becomes the first hole.
func (b *requestBudget) frontierAdvanced() {
	b.mu.Lock()
	if len(b.queue) > 0 {
		b.wakeNext()
	}
	b.mu.Unlock()
}

// Public Discovery is visible in upstream counters but never enters admission.
func (b *requestBudget) notePublic() {
	if b != nil {
		b.mu.Lock()
		b.warm++
		b.mu.Unlock()
	}
}
func (b *requestBudget) counts() (int64, int64, int64) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.total + b.warm, b.warm, b.peak
}

// A rejection from a newly issued request starts a new backoff episode.
// Later replies to requests already in flight share that episode.
func (b *requestBudget) quotaRejected(sent time.Time, retry time.Duration, until time.Time) time.Duration {
	b.mu.Lock()
	defer b.mu.Unlock()
	now := time.Now()
	exact := !until.IsZero() && until.After(now) && until.Sub(now) >= retry
	if exact {
		retry = until.Sub(now)
	}
	if b.quotaEpoch.IsZero() || !sent.Before(b.blockedUntil) {
		b.lifelineNext = now.Add(lifelineInterval)
		if now.Sub(b.blockedUntil) > time.Minute {
			b.fallbackDelay = 0
		}
		b.fallbackDelay = min(time.Minute, max(5*time.Second, 2*b.fallbackDelay))
		b.quotaEpoch = now
		if retry <= 0 {
			retry = b.fallbackDelay
		}
		b.exactQuotaUntil = false
	}
	if retry > 0 {
		if !now.Add(retry).Before(b.blockedUntil) {
			b.exactQuotaUntil = exact
		}
		b.holdLocked(now, retry)
	}
	return max(0, b.blockedUntil.Sub(now))
}

// Apply Retry-After to requests waiting between dial completion and the wire.

func (b *requestBudget) holdLocked(now time.Time, d time.Duration) {
	b.wakeNext()
	b.blockedUntil = maxTime(b.blockedUntil, now.Add(d))
	// Previously queued leases must not discharge accumulated burst credit
	// at the first instant the server allows traffic again.
	if b.burst > 0 {
		step := time.Duration(float64(time.Second) / b.rate)
		b.next = maxTime(b.next, b.blockedUntil.Add(time.Duration(b.burst-1)*step))
	}
}

func (b *requestBudget) minuteHighWater() int { b.mu.Lock(); defer b.mu.Unlock(); return b.minutePeak }
