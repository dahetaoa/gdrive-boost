package main

import "sync"

// Staging is a separate, nonblocking quota. It cannot consume the spool
// reserve needed by the only writer able to extend the client's prefix.
type stagingBudget struct {
	mu   sync.Mutex
	used int64
}

type stagingCharge struct {
	budget  *stagingBudget
	session *downloadSession
	bytes   int64
}

func (d *schedulerRuntime) chargeStaging(s *downloadSession, n int64) *stagingCharge {
	b := &d.staging
	b.mu.Lock()
	defer b.mu.Unlock()
	t := d.st.tun
	if n <= 0 || n > min(48*MiB, t.GlobalResident/8)-b.used ||
		n > min(24*MiB, t.Resident/8)-s.stagingUsed {
		return nil
	}
	b.used += n
	s.stagingUsed += n
	updateAtomicMax(&s.stagingPeak, s.stagingUsed)
	return &stagingCharge{b, s, n}
}

func (c *stagingCharge) release() {
	if c == nil {
		return
	}
	c.budget.mu.Lock()
	c.budget.used -= c.bytes
	c.session.stagingUsed -= c.bytes
	c.budget.mu.Unlock()
}
