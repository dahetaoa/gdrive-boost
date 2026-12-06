package main

import (
	"slices"
	"time"
)

func differentFamily(a, b TrackKind) bool { return (a == TrackTCPv4) != (b == TrackTCPv4) }

// An attempt without headers has no write credit, and an attempt stopped at
// its permit boundary is not observed for slow-flow decisions.
func (st *schedState) watchAttempts(out *[]Effect) {
	for _, s := range st.live {
		if s.detached || s.errStatus != 0 || s.authBlocked {
			continue
		}
		for _, p := range s.parts {
			for _, id := range []uint64{p.owner, p.shadow, p.shadow2} {
				a := st.attempts[id]
				if a == nil || a.canceled || a.awaitingWire {
					continue
				}
				delay := a.lane.node.delay(st.tun, a.lane.ready, 90)
				timedOut := a.header.IsZero() && st.now.Sub(a.started) > max(DialTimeout, 3*delay)
				// A body with irrevocable credit may hang even when there
				// is no eligible shadow. Cancel that individual attempt
				// to allow another one to resume at the acknowledged offset.
				timedOut = timedOut || !a.header.IsZero() && a.part.owner == a.lease.ID && a.grant > a.commit && st.now.Sub(a.lastProgress) > max(DialTimeout, 3*delay)
				if timedOut {
					a.phaseTimeout = true
					st.stop(a, out)
				}
			}
			a := st.attempts[p.owner]
			frontier := p.committed <= s.ready && p.span.Hi > s.ready
			var ev *rescueEval
			mark := func(reason rescueReason) {
				if frontier && dtrace != nil {
					s.rescue[reason]++
				}
				dnote(frontier, rescueLabels[reason], ev)
			}
			if openingProtected(s, p) {
				for _, sid := range []uint64{p.shadow, p.shadow2} {
					if sh := st.attempts[sid]; sh != nil && !sh.canceled && sh.lane.Track != TrackTCPv4 && sh.header.IsZero() && sh.lease.BodyProbe > 0 && st.now.Sub(sh.started) >= st.trackP90(TrackTCPv4)+TCPColdRamp {
						st.stop(sh, out)
					}
				}
			}
			if a == nil || a.canceled || p.hasShadow() || p.committed == p.span.Hi || !st.canWork(s) {
				mark(rescueNotEligible)
				continue
			}
			if a.awaitingWire || st.now.Before(st.coolUntil) || (st.specClosed && (!frontier || st.rescueClosed)) {
				if !a.awaitingWire {
					mark(rescueNoSlotOrToken)
				}
				continue
			}
			if openingProtected(s, p) && st.hasTrack(TrackTCPv4) {
				st.repairOpening(s, a, out)
				continue
			}
			// Every range has a deadline: the moment the client reaches its last
			// byte at the planned delivery rate. A range that is going to miss
			// it stalls the response for the difference no matter how large the
			// buffer is, so it is repaired while the client is still far away
			// and the replacement's header delay is hidden.
			target := st.sessionRate(s, st.participantCount(), max(1, s.target))
			arrive := float64(max(s.ready, p.committed)-s.sent) / target
			deadline := float64(p.span.Hi-s.sent) / target
			oldNode := a.lane.node
			oldHeader := oldNode.delay(st.tun, a.lane.ready, 90).Seconds()
			remaining := float64(p.span.Hi - p.committed)
			// Credit-paused lanes have no observable delivery rate while paused.
			if !a.header.IsZero() && a.grant == a.commit {
				mark(rescueNoPermit)
				continue
			}
			observed := a.rate
			if observed <= 0 {
				observed = st.laneRate(a.lane)
			}
			if !a.measuredAt.IsZero() && st.now.Sub(a.measuredAt) >= RateSample {
				// The running sample also sees a body that has just gone quiet.
				inst := float64(a.commit-a.measuredAtPos) / st.now.Sub(a.measuredAt).Seconds()
				if a.rate <= 0 || inst < observed {
					observed = inst
				}
			}
			eta := remaining / max(1, observed)
			age := st.now.Sub(a.started).Seconds()
			badPath := oldNode.state == StateDegraded || oldNode.state == StateQuarantined || oldNode.state == StateHalfOpen
			headerLate := a.header.IsZero() && age >= 1.2*oldHeader
			if a.header.IsZero() {
				wait := max(oldHeader/4, oldHeader-age)
				if headerLate {
					wait = max(oldHeader, age-oldHeader)
				}
				eta += wait
			}
			ev = &rescueEval{ID: a.lease.ID, Eta: eta, Deadline: deadline, Slack: arrive, Observed: observed / MiB, Rem: remaining / MiB, QuietMS: float64(st.now.Sub(a.lastProgress).Milliseconds())}
			if frontier && !a.header.IsZero() && a.rate > 0 && a.commit < a.grant &&
				st.now.Sub(a.header)-a.paused > time.Duration(oldHeader*float64(time.Second)) &&
				eta > oldHeader/2 && s.unique-s.ready > max(NearSize, p.span.Len()*3) {
				oldNode.drainUntil = st.now.Add(oldNode.delay(st.tun, true, 90))
			}

			if eta <= deadline && !badPath && !headerLate {
				if !frontier {
					dnote(false, "on_time", nil)
				} else {
					mark(rescueNoGain)
				}
				continue
			}
			needTokens := st.repairTokens()
			if frontier {
				needTokens = 1
			}
			if st.active >= st.lim.slots || st.tokens < needTokens {
				mark(rescueNoSlotOrToken)
				continue
			}
			// Inside one header delay of the client only an idle connection can
			// still help; farther out a lagged stream on a busy one will do.
			urgent := frontier || arrive <= st.trackP90(TrackTCPv4).Seconds()
			quiet := st.now.Sub(a.lastProgress)
			stall := !a.header.IsZero() && a.grant > a.commit && quiet >= max(MinSilence, 2*RateSample)
			// A replacement is trusted to be faster only if it has recently
			// carried a body itself. An unproven one is a last resort for a
			// header that never came or a body that went silent.
			other := st.rescueLane(s, a, urgent, true, remaining)
			// A full reorder queue and a trickling frontier can monopolize every
			// proven connection. Once several header delays of service are at risk,
			// try an idle alternative even before it carries its first hot body.
			trapped := frontier && eta > 2*oldHeader && float64(s.unique-s.ready) > target*oldHeader/2
			if other == nil && (a.header.IsZero() || stall && urgent || trapped) {
				other = st.rescueLane(s, a, urgent, false, remaining)
			}
			if other == nil {
				if frontier && s.ready == s.sent && st.rescueUrgent(a) {
					st.preemptDistant(s, a, out)
				}
				mark(rescueNoLane)
				continue
			}
			delay := st.rescueDelay(other)
			replacement := st.laneRate(other)
			margin := st.rescueMargin(other)
			ev.OtherIP, ev.OtherTrack, ev.OtherDelay, ev.Replacement, ev.Margin = other.IP, other.Track, delay, replacement/MiB, margin
			if a.header.IsZero() {
				elapsed := st.now.Sub(a.started).Seconds()
				p50 := oldNode.delay(st.tun, a.lane.ready, 50).Seconds()
				altETA := delay + remaining/max(1, replacement)
				// Once a header is late, subtracting its age from the original
				// prediction makes its remaining ETA permanently too optimistic.
				late := (headerLate || badPath) && (frontier || arrive <= altETA+margin)
				if !p.hedged && st.specs < st.lim.specs && elapsed >= p50 && (late || eta > deadline+margin && altETA+margin < eta) {
					p.hedged = true
					st.start(s, p, other, true, false, out)
					mark(rescueStarted)
				} else {
					mark(rescueHeaderETA)
				}
				continue
			}
			// The first moments of a body measure the congestion window opening,
			// not the connection; a cold one needs its ramp before it is judged.
			ramp := 2 * RateSample
			if !st.hot(a.lane) {
				ramp = TCPColdRamp
				if a.lane.Track != TrackTCPv4 {
					ramp = H3ColdRamp
				}
			}
			if !badPath && !stall && (a.measuredAt.IsZero() || a.rate == 0 && st.now.Sub(a.measuredAt) < RateSample || st.now.Sub(a.header)-a.paused < ramp) {
				mark(rescueYoung)
				continue
			}
			if oldNode.state == StateHalfOpen && !stall && (a.measuredAt.IsZero() || st.now.Sub(a.header)-a.paused < RateSample) {
				mark(rescueYoung)
				continue
			}
			slow := eta > deadline+margin && delay+remaining/max(1, replacement)+margin < eta
			if !stall && !slow {
				mark(rescueNoGain)
				continue
			}
			if !p.rescued && (badPath || stall) && arrive > 2*(delay+margin) && st.active-st.specs < st.normalLimit() {
				// Hand the suffix the old connection cannot deliver in time to a
				// faster one. No byte is read twice.
				if cut := splitPoint(a.commit, a.grant, a.stop, max(1, observed), replacement, delay, MinSize); cut > 0 {
					p.rescued = true
					st.split(s, a, other, cut, out)
					mark(rescueStarted)
					continue
				}
			}
			// What remains is inside the old writer's credit. Replace the writer
			// when the client would otherwise arrive before a replacement could.
			need := delay + margin + remaining/max(1, replacement)
			if arrive > need+RepairSlack.Seconds()/2 || st.specs >= st.lim.specs {
				if !frontier {
					dnote(false, "far_wait", nil)
				}
				mark(rescueNoSlotOrToken)
				continue
			}
			// Worst case the old writer consumes all outstanding credit while the
			// new header is in flight. Reserve that exact duplicate-read bound.
			reserved := a.grant - a.commit
			limit := max(DupFloor, int64(float64(s.sent)*DupFraction)) / 2
			if !frontier && s.dupBytes+s.dupReserved+reserved > limit {
				mark(rescueDupBudget)
				continue
			}
			p.rescued = true
			shadow := st.start(s, p, other, true, true, out)
			shadow.skipBudget = reserved
			s.dupReserved += reserved
			mark(rescueStarted)
		}
	}
}

// A rescue candidate may use an available successor stream before the range
// becomes urgent. Keep explicitly reserved lanes for an urgent frontier.
func (st *schedState) rescueLane(s *schedSession, a *schedAttempt, urgent, proven bool, remaining float64) *schedLane {
	var best *schedLane
	bestETA := 1e30
	for _, l := range st.lanes {
		if l.IP == a.lane.IP || l.retired || l.invalid || l.warmBusy || l.node.state == StateQuarantined || l.node.state == StateHalfOpen || l.node.state == StateDegraded || l.reserved && !urgent {
			continue
		}

		parked := false
		if l.busy() {
			first := l.active[0]
			if l.h1 || first == nil || l.active[1] != nil || first.canceled || first.lease.Session != s.id {
				continue
			}
			parked = !first.header.IsZero() && first.grant == first.commit && first.part.span.Lo > a.part.span.Lo
			if !parked && (urgent || !st.overlapDue(first) || first.part.span.Lo > a.part.span.Lo) {
				continue
			}
		}
		if proven && (l.rate <= 0 || !st.hot(l)) {
			continue
		}
		if !st.underTrackCap(s, l.Track) && !urgent {
			continue
		}
		eta := st.rescueDelay(l) + remaining/max(1, st.laneRate(l))
		if l.busy() && !parked {
			// A lagged stream starts its body only after the current one.
			eta += float64(l.active[0].stop-l.active[0].commit) / max(1, l.active[0].rate)
		}
		if eta < bestETA {
			best, bestETA = l, eta
		}
	}
	return best
}

// rescueDelay is the time before a replacement connection delivers at its
// planning rate: header delay, plus a connect for a cold socket, plus the
// congestion-window ramp of a connection that has not carried a body lately.
func (st *schedState) rescueDelay(l *schedLane) float64 {
	d := l.node.delay(st.tun, l.ready, 50).Seconds()
	if !st.hot(l) {
		ramp := H3ColdRamp.Seconds()
		if l.Track == TrackTCPv4 {
			ramp = TCPColdRamp.Seconds()
		} else if st.warmPrimed(l) {
			ramp = TCPColdRamp.Seconds()
			if l.warmRate >= H3Rate {
				ramp = RateSample.Seconds()
			}
		}
		rate := st.laneRate(l)
		if l.rate <= 0 && st.capFill > 0 && st.readers > 0 {
			rate = min(rate, max(1, st.capRate/float64(st.readers+1)))
		}
		if rate < TCPRate {
			ramp *= max(0, rate-float64(MinChunk)) / (TCPRate - float64(MinChunk))
		}
		d += ramp
	}
	return d
}

func (st *schedState) rescueMargin(l *schedLane) float64 {
	return max(Check, l.node.delay(st.tun, l.ready, 90)-l.node.delay(st.tun, l.ready, 50)).Seconds()
}

func splitPoint(committed, permitted, stop int64, rate, replacement, delay float64, minimum int64) int64 {
	// Solve front/rate = delay + (remaining-front)/replacement, then
	// constrain the cut to remain at or beyond the irrevocable permit.
	remaining := stop - committed
	front := (delay + float64(remaining)/replacement) / (1/rate + 1/replacement)
	if front >= float64(remaining-minimum) {
		return 0
	}
	cut := committed + int64(front)
	cut = max(cut, permitted, committed+minimum)
	if cut >= stop || stop-cut < minimum {
		return 0
	}
	return cut
}

func (st *schedState) split(s *schedSession, a *schedAttempt, other *schedLane, cut int64, out *[]Effect) {
	p := a.part
	suffix := &interval{span: Span{cut, p.span.Hi}, committed: cut}
	p.span.Hi = cut
	a.stop = cut
	s.parts = slices.Insert(s.parts, slices.Index(s.parts, p)+1, suffix)
	s.chunks++
	s.splits++
	*out = append(*out, Effect{Kind: efStopAt, ID: a.lease.ID, To: cut})
	st.start(s, suffix, other, false, false, out)
}

func (st *schedState) rescueUrgent(a *schedAttempt) bool {
	if a.header.IsZero() {
		return st.now.Sub(a.started) >= a.lane.node.delay(st.tun, a.lane.ready, 90)
	}
	return a.grant > a.commit && st.now.Sub(a.lastProgress) >= max(MinSilence, RateSample) || a.rate > 0 && a.rate < a.lane.node.rate(st.tun)*SlowRatio
}

// Only reset an open h2/H3 stream that has exhausted its permit at a far
// offset. The terminal event retires the old lease before that lane is used.
func (st *schedState) preemptDistant(s *schedSession, frontier *schedAttempt, out *[]Effect) {
	var victim *schedAttempt
	for i := len(s.parts) - 1; i >= 0; i-- {
		p := s.parts[i]
		if p.span.Lo <= s.ready+NearSize {
			break
		}
		a := st.attempts[p.owner]
		if a == nil || a.lane.h1 || a.lane.IP == frontier.lane.IP || a.canceled || a.lane.active[1] != nil || a.header.IsZero() || a.grant != a.commit || a.commit >= a.stop {
			continue
		}
		victim = a
		break
	}
	if victim != nil && (s.preemptAt.IsZero() || st.now.Sub(s.preemptAt) >= MinSilence) {
		victim.lane.reserved = true
		victim.lane.reservedUntil = st.now.Add(max(time.Second, st.trackHeader(victim.lane.Track)))
		s.preemptAt = st.now
		st.stop(victim, out)
	}
}
