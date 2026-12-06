package main

import (
	"math"
	"slices"
	"time"
)

func (st *schedState) normalLimit() int { return max(1, st.lim.slots-st.lim.specs) }
func (st *schedState) laneLimit() int {
	n := st.learnedSlots
	if n == 0 {
		n = st.tun.StartupSlots
	}
	return min(st.normalLimit(), n)
}

func (st *schedState) hasPrimedOrHotH3() bool {
	for _, l := range st.lanes {
		if l.Track != TrackTCPv4 && !l.retired && !l.invalid && !l.reserved && l.node.state != StateQuarantined && l.ready && (st.hot(l) || st.warmPrimed(l)) {
			return true
		}
	}
	return false
}

func (st *schedState) choose(s *schedSession, p *interval, pos int64, hedge, backup bool, exclude string) *schedLane {
	var best *schedLane
	bestScore := 1e30
	head := pos <= s.ready
	nearReady := pos-s.ready < openingFront
	prefix := st.prefixFor(s)
	initial := pos < prefix && s.sent < prefix
	tcpFree := st.hasAvailableTCP(s, pos)
	tcpPresent := st.hasTrack(TrackTCPv4)
	for _, l := range st.lanes {
		n := l.node
		if l.retired || l.IP == exclude || !hedge && l.reserved && !head {
			continue
		}
		if pos < openingFront && s.slowPrefix[l.IP] && st.hasOtherPrefixTCP(s, hedge || head) {
			continue
		}
		if p == nil && pos >= openingFront && st.tooSlow(l) {
			continue
		}
		if n.state == StateQuarantined {
			if hedge || n.inflight > 0 || st.now.Before(s.borrowAt) || !st.allIsolated() {
				continue
			}
		}
		if l.warmBusy || l.invalid && (l.node.state != StateQuarantined || st.now.Before(l.nextWarm)) || (n.state == StateDegraded || n.state == StateHalfOpen) && n.inflight > 0 {
			continue
		}
		if nearReady && (n.state == StateHalfOpen || n.state == StateDegraded || (l.Track == TrackTCPv4 && st.slowPrefixMemo(n))) {
			if (p == nil || p.retries <= 1) && !hedge && st.hasHealthyNearPool(l) {
				continue
			}
		}
		if p != nil && p.business.Kind == resultBusiness {
			if st.otherTrack(p.businessTrack) && !differentFamily(l.Track, p.businessTrack) {
				continue
			}
			if l.IP == p.businessIP && !st.onlyNode(n) {
				continue
			}
		}
		if backup && l.Track != TrackTCPv4 {
			continue
		}
		if initial && !hedge && s.activeH3 >= st.tun.StartupH3 && l.Track != TrackTCPv4 && tcpFree {
			continue
		}
		if !hedge && !(head && p != nil) && !st.underTrackCap(s, l.Track) {
			continue
		}
		if l.reserved && !hedge && p == nil {
			continue
		}
		if l.busy() {
			if hedge || l.h1 || l.active[0] == nil || l.active[1] != nil {
				continue
			}
			a := l.active[0]
			if st.specClosed || l.Track != TrackTCPv4 && s.sent == 0 {
				continue
			}
			nearRetry := head && p != nil && p.retries > 0 && a.lease.Session == s.id && a.part.span.Lo > pos
			if !nearRetry && (a.lease.Session != s.id || a.part.span.Hi > pos || !st.overlapDue(a) || l.Track == TrackTCPv4 && tcpFree) {
				continue
			}
		}
		delay := n.delay(st.tun, l.ready, 50).Seconds()
		rate := st.laneRate(l)
		compareBytes := float64(NearSize)
		if initial && pos < st.tun.PrefixMax {
			compareBytes = float64(max(HeadSeed, pos/2))
		}
		score := delay + compareBytes/max(1, rate)
		// Reserve the first offsets for the transport with the measured
		// header head-start. The parallel TCP wave starts after that prefix.
		if !hedge && p == nil && pos < openingFront && l.Track != TrackTCPv4 && tcpPresent && st.hasUsableTCP() {
			continue
		}
		if hedge && l.reserved {
			score *= .85
		}
		h3Ready := l.ready && (st.hot(l) || !l.busy() && st.warmPrimed(l)) && (l.rate == 0 || l.rate >= st.peerTCPRate()*SlowRatio)
		needH3 := !st.pipeSaturated && (st.freightFloor == 0 || st.readers < st.readerTarget)
		if !initial && !hedge && (p == nil || p.retries == 0) && l.Track != TrackTCPv4 && tcpPresent && (tcpFree || !h3Ready || !needH3) {
			// A QUIC connection that has not carried a body or been primed lately
			// stays out unless TCP lanes are full and the line still has headroom.
			continue
		}
		if (!initial || pos >= st.tun.PrefixMax) && !hedge && l.Track != TrackTCPv4 && (p == nil || p.retries == 0) {
			// Charge the extra cost only when a TCP lane can actually cover the work.
			score += 2 * st.trackHeader(TrackTCPv4).Seconds()
		}
		if p != nil && p.retries > 0 && p.lastFailedTrack != "" && l.Track == p.lastFailedTrack {
			score += float64(p.retries) * delay * 2
		}
		if p != nil && l.IP == p.lastIP {
			score += n.delay(st.tun, l.ready, 90).Seconds() * 2
		}
		if !l.ready {
			score += delay / 3
		}
		if !l.busy() {
			score += delay * float64(n.inflight) / 8
			if !initial && l.served {
				score -= delay / 4
			}
		}
		if n.state == StateDegraded || n.state == StateHalfOpen {
			score *= 3
		}
		if head && n.state != StateHealthy {
			score *= 1.25
			if n.state == StateDegraded || n.state == StateHalfOpen {
				score += st.tun.StallAbort.Seconds()
			}
		}
		if l.Track == TrackTCPv4 && (pos < openingFront || l.rate == 0) && st.slowPrefixMemo(n) {
			if (p == nil || p.retries <= 1) && !hedge && st.hasHealthyPrefixTCP(l, pos >= openingFront) {
				continue
			}
			score += st.tun.StallAbort.Seconds()
		}
		if score < bestScore {
			best, bestScore = l, score
		}
	}
	return best
}

func (st *schedState) chooseOverlap(s *schedSession, pos int64) *schedLane {
	tcpFree := st.hasAvailableTCP(s, pos)
	tcpPresent := st.hasTrack(TrackTCPv4)
	needH3 := !st.pipeSaturated && (st.freightFloor == 0 || st.readers < st.readerTarget)
	var best *schedLane
	bestETA := 1e30
	for _, l := range st.lanes {
		a := l.active[0]
		if pos >= openingFront && st.tooSlow(l) {
			continue
		}
		if pos < openingFront && s.slowPrefix[l.IP] && st.hasOtherPrefixTCP(s, false) {
			continue
		}
		if st.specClosed || (l.Track != TrackTCPv4 && s.sent == 0) || a == nil || l.active[1] != nil || l.h1 || l.retired || l.invalid || l.reserved || a.lease.Session != s.id || !st.overlapDue(a) {
			continue
		}
		if l.Track != TrackTCPv4 && tcpPresent && (tcpFree || !needH3) {
			continue
		}
		if !st.underTrackCap(s, l.Track) || a.part.span.Hi > pos || l.node.state != StateHealthy && l.node.state != StateCandidate {
			continue
		}
		rate := max(1, a.rate)
		eta := float64(a.stop-a.commit) / max(1, rate)
		if eta < bestETA || best == nil {
			best, bestETA = l, eta
		}
	}
	return best
}

func (st *schedState) overlapDue(a *schedAttempt) bool {
	// Preflight is useful after a real body sample. An unsampled short body
	// is allowed to finish rather than borrowing the connection's bandwidth.
	if a.canceled || a.header.IsZero() || a.grant == a.commit || a.lease.Hedge {
		return false
	}
	delay := a.lane.node.delay(st.tun, true, 90).Seconds()
	rate := a.rate
	if rate <= 0 && a.commit > a.lease.Span.Lo && st.now.Sub(a.measuredAt) >= Check {
		rate = float64(a.commit-a.measuredAtPos) / st.now.Sub(a.measuredAt).Seconds()
	}
	return rate > 0 && float64(a.stop-a.commit)/rate <= delay
}

func (st *schedState) hasAvailableTCP(s *schedSession, pos int64) bool {
	if s.activeTCP >= st.lim.softTCP {
		return false
	}
	head := pos <= s.ready
	nearReady := pos-s.ready < openingFront
	for _, l := range st.lanes {
		n := l.node
		if l.Track != TrackTCPv4 || l.retired || l.invalid || l.reserved || l.warmBusy || l.busy() || n.state == StateQuarantined {
			continue
		}
		if (n.state == StateDegraded || n.state == StateHalfOpen) && n.inflight > 0 {
			continue
		}
		if nearReady && (n.state == StateDegraded || n.state == StateHalfOpen || st.slowPrefixMemo(n)) && st.hasHealthyNearPool(l) {
			continue
		}
		if pos >= openingFront && st.tooSlow(l) {
			continue
		}
		if pos < openingFront && s.slowPrefix[l.IP] && st.hasOtherPrefixTCP(s, head) {
			continue
		}
		if (pos < openingFront || l.rate == 0) && st.slowPrefixMemo(n) && st.hasHealthyPrefixTCP(l, pos >= openingFront) {
			continue
		}
		return true
	}
	return false
}

func (st *schedState) hasHealthyNearPool(skip *schedLane) bool {
	if st.freightFloor > 0 && (skip.Track == TrackTCPv4) == st.hasTrack(TrackTCPv4) {
		return true
	}
	healthy := 0
	for _, l := range st.lanes {
		if l.node == skip.node || (l.Track == TrackTCPv4) != (skip.Track == TrackTCPv4) || l.retired || l.invalid || l.reserved {
			continue
		}
		if l.node.state != StateHealthy && l.node.state != StateCandidate {
			continue
		}
		if l.Track == TrackTCPv4 && st.slowPrefixMemo(l.node) {
			continue
		}
		if !l.busy() && !l.warmBusy {
			return true
		}
		healthy++
	}
	return healthy >= st.tun.AdmitMin
}
func (st *schedState) underTrackCap(s *schedSession, tr TrackKind) bool {
	if tr == TrackTCPv4 {
		return s.activeTCP < st.lim.softTCP
	}
	if tr == TrackH3v4 {
		return s.activeH4 < st.lim.softH4
	}
	return s.activeH3-s.activeH4 < st.lim.softH6
}

func (st *schedState) participantCount() int {
	n := 0
	for _, s := range st.live {
		if st.canWork(s) {
			n++
		}
	}
	return max(1, n)
}
func (st *schedState) canWork(s *schedSession) bool {
	return !s.detached && s.errStatus == 0 && !s.authBlocked && s.sent < s.size && (s.writing.IsZero() || st.now.Sub(s.writing) < WriterPause)
}

func (st *schedState) canGrant(s *schedSession) bool {
	return !s.detached && s.errStatus == 0 && s.sent < s.size && (s.writing.IsZero() || st.now.Sub(s.writing) < WriterPause)
}

func (st *schedState) dispatch(out *[]Effect) {
	if st.now.Before(st.coolUntil) {
		st.dispatchLifeline(out)
		return
	}
	if st.tokens < 1 || len(st.live) == 0 {
		if len(st.live) > 0 {
			dwhy("no_token")
		}
		return
	}
	// Rotate across sessions after each allocation. Sessions that need fewer
	// slots (including the final wave) lend their share without a reservation.
	users := st.participantCount()
	for st.tokens >= 1 && st.active < st.lim.slots {
		allocated := false
		for i := range st.live {
			index := (st.cursor + i) % len(st.live)
			s := st.live[index]
			if !st.canWork(s) {
				continue
			}
			if st.dispatchOne(s, users, out) {
				st.cursor = (index + 1) % len(st.live)
				allocated = true
				break
			}
		}
		if !allocated {
			break
		}
	}
	if st.active >= st.lim.slots && st.tokens >= 1 {
		for i := range st.live {
			s := st.live[(st.cursor+i)%len(st.live)]
			if st.canWork(s) && st.ownerlessHead(s) != nil {
				st.reclaimForHead(s, out)
				return
			}
		}
	}
}

func (st *schedState) ownerlessHead(s *schedSession) *interval {
	for _, p := range s.parts {
		if p.span.Lo > s.ready {
			break
		}
		if p.owner == 0 && !p.hasShadow() && p.committed < p.span.Hi && p.committed <= s.ready && !st.now.Before(p.retryAt) {
			return p
		}
	}
	return nil
}

func (st *schedState) reclaimForHead(s *schedSession, out *[]Effect) {
	if !s.preemptAt.IsZero() && st.now.Sub(s.preemptAt) < MinSilence {
		return
	}
	var victim *schedAttempt
	var bestDist int64
	victimUnconsumed := false
	scan := func(sess *schedSession) {
		for i := len(sess.parts) - 1; i >= 0; i-- {
			p := sess.parts[i]
			dist := p.span.Lo - sess.ready
			if dist <= NearSize {
				break
			}
			a := st.attempts[p.owner]
			if a == nil || a.canceled || a.lane.h1 || a.lane.active[1] != nil || a.commit >= a.stop {
				continue
			}
			unconsumed := a.commit == a.lease.Span.Lo
			paused := !a.header.IsZero() && a.grant == a.commit
			if !unconsumed && !paused {
				continue
			}
			if victim == nil || (unconsumed && !victimUnconsumed) || (unconsumed == victimUnconsumed && dist > bestDist) {
				victim, bestDist, victimUnconsumed = a, dist, unconsumed
			}
		}
	}
	scan(s)
	if victim == nil {
		for _, other := range st.live {
			if other != s {
				scan(other)
			}
		}
	}
	if victim != nil {
		victim.lane.reserved = true
		victim.lane.reservedUntil = st.now.Add(max(time.Second, st.trackHeader(victim.lane.Track)))
		s.preemptAt = st.now
		st.stop(victim, out)
	}
}

func (st *schedState) dispatchOne(s *schedSession, users int, out *[]Effect) bool {
	if p := st.ownerlessHead(s); p != nil {
		if l := st.choose(s, p, p.committed, false, false, ""); l != nil {
			st.start(s, p, l, false, false, out)
			return true
		}
	}
	if s.next > 0 && st.reqRate >= 2 && st.reqRate == st.tun.ReqRate && st.tokens < 2 {
		return false
	}
	if st.active-st.specs >= st.normalLimit() {
		dwhy("normal_limit_or_threat")
		return false
	}
	maxPrimary := st.sessionSlots(s, users)
	if s.backpressure && s.consumerRate > 0 && st.readyFor(s) {
		rate := TCPRate
		if sample := st.medianRate(TrackTCPv4, nil); sample > 0 {
			rate = sample
		}
		maxPrimary = min(maxPrimary, max(2, int(s.consumerRate/rate)+2))
	}
	// One extra lagged header per lane may overlap a body. It is still
	// bounded by the process request-slot cap and the request token bucket.
	s.target = maxPrimary
	for _, p := range s.parts {
		if p.owner == 0 && !p.hasShadow() && p.committed < p.span.Hi && !st.now.Before(p.retryAt) {
			l := st.choose(s, p, p.committed, false, false, "")
			if l != nil {
				st.start(s, p, l, false, false, out)
				return true
			}
		}
	}
	if s.next >= s.size || s.active >= 2*maxPrimary || st.tooMuchAhead(s) {
		if s.next < s.size {
			if st.tooMuchAhead(s) {
				dwhy("too_much_ahead")
			} else {
				dwhy("active_2x")
			}
		}
		return false
	}
	l := st.choose(s, nil, s.next, false, false, "")
	if l == nil {
		dwhy("no_lane")
		return false
	}
	if s.next >= openingFront && st.now.Before(s.opened.Add(st.tun.TailDelay)) {
		return false
	}
	// First try to occupy distinct lanes. A second stream does not let us
	// exceed the per-session body concurrency target.
	idleCount := 0
	for _, lane := range st.lanes {
		for _, a := range lane.active {
			if a != nil && a.lease.Session == s.id && !a.lease.Hedge {
				idleCount++
				break
			}
		}
	}
	if !l.busy() && idleCount >= maxPrimary {
		l = st.chooseOverlap(s, s.next)
		if l == nil {
			dwhy("no_overlap_due")
			return false
		}
	}
	perSession := min(st.tun.Resident, st.tun.GlobalResident/int64(users))
	rate := st.sessionRate(s, users, maxPrimary)
	baseWindow := min(st.tun.Window, max(int64(2*spoolBlock), int64(rate*st.repairHorizon().Seconds())))
	if s.backpressure {
		baseWindow = min(baseWindow, max(int64(spoolBlock), int64(rate*ClientHorizon.Seconds())))
	}
	if s.openRange && s.sent < (s.size-SeekInitial)/SeekFactor {
		baseWindow = min(baseWindow, SeekInitial+(SeekFactor-1)*s.sent)
	}
	// The lookahead is counted beyond what is already buffered, so a paused
	// client prefix does not drain the request pipeline; the buffer itself
	// is bounded by read credit, and waiting headers occupy none of it.
	window := baseWindow + max(0, s.unique-s.sent)
	s.window = min(st.tun.Window, window, max(2*spoolBlock, perSession+int64(rate*st.trackHeader(TrackTCPv4).Seconds())))
	if s.openRange || s.backpressure {
		s.window = baseWindow
	}
	if !s.openRange && !s.backpressure && s.sent > 0 && s.sent < 64*MiB && s.slowWrites > 0 {
		s.window = min(s.window, 64*MiB+s.sent)
	}
	endLimit := s.sent + min(s.window, s.size-s.sent)
	size := min(s.size, HeadSeed)
	if s.size <= SmallFile && s.size > SmallSingle && s.next > 0 {
		// Leave room in the opening request burst for hedges and for peers.
		width := min(maxPrimary, max(2, st.tun.AdmitMin*2))
		size = max(HeadSeed, min(NearSize, (s.size+int64(width)-1)/int64(width)))
	}
	if s.next == 0 && l.Track != TrackTCPv4 && st.hasTrack(TrackTCPv4) {
		size = min(s.size, st.prefixFor(s))
	}
	if s.next > 0 && s.next < st.prefixFor(s) && !s.startupDone && l.Track != TrackTCPv4 && s.size > SmallFile {
		if st.hot(l) {
			size = max(size, min(NearSize, s.next/4, st.prefixFor(s)/int64(max(1, st.tun.StartupH3))))
		} else {
			size = min(max(size, min(s.next/2, NearSize/2)), NearSize/2)
		}
	}
	if s.next >= st.prefixFor(s) && !s.startupDone {
		s.startupDone = true
	}
	steady := s.next >= st.prefixFor(s) && s.size > SmallFile
	if steady {
		size = st.cruiseSize(l, s)
		if st.ramping(s) {
			// Before anything is delivered every range starts at once, so the
			// ones the client reaches first must also be the first to finish.

			fanout := int64(max(2, min(len(st.lanes)/4, st.tun.StartupSlots/4)))
			size = min(size, max(MinChunk, s.next/min(6, fanout)))
		}
		if s.next >= openingFront && s.next < seamEnd && s.sent < openingFront {
			size = min(size, 4*MiB)
		}
		if s.backpressure {
			size = min(size, max(MinChunk, s.window/2))
		}

		size = max(MinSize, size/MinSize*MinSize)
		// With little backing, keep enough ranges in flight to cover the
		// header delay without leaving each connection a whole spool block.
		if perSession <= SmallResident {
			size = min(size, max(int64(spoolBlock), perSession/int64(max(1, maxPrimary/2))))
		}
		if !l.lastRedial.IsZero() && l.rate == 0 || l.Track != TrackTCPv4 && st.hasTrack(TrackTCPv4) && (l.rate == 0 || !st.hot(l)) {
			size = min(size, NearSize)
		}
	}
	staircase := s.next < openingFront && l.Track == TrackTCPv4 && s.size > SmallSingle
	if staircase {
		if s.next == 0 {
			size = HeadSeed
		} else {
			size = coldPiece(s.coldTCP)
			known := l.rate
			if known <= 0 {
				known = st.knownRate(l.node)
			}
			if known > 0 && known < 0.6*st.peerTCPRate() {
				size = min(size, MinChunk)
			}
		}
	}
	if s.next < openingFront && openingFront-s.next >= MinSize {
		size = min(size, openingFront-s.next)
	}
	room := max(0, endLimit-s.next)
	if steady && room < size && s.next+room < s.size && room < max(size/2, min(size, s.window/8)) {
		// Never spend a request and a header delay on the sliver that a
		// slowly advancing window edge happens to expose.
		dwhy("window_full")
		return false
	}
	end := s.next + min(size, room)
	alignmentFloor := max(int64(spoolBlock), size*7/8)
	if !staircase && s.next >= st.prefixFor(s) && end < s.size && blockStart(end)-s.next >= alignmentFloor {
		end = blockStart(end)
	}
	if end <= s.next || end-s.next < MinSize && end < s.size {
		dwhy("window_full")
		return false
	}
	if l.node.state == StateHalfOpen {
		end = s.next + min(end-s.next, NearSize)
	} else if l.node.state == StateDegraded || st.now.Before(l.node.drainUntil) {
		probe := max(MinSize, min(NearSize, int64(rate/max(1, st.reqRate)))/MinSize*MinSize)
		end = s.next + min(end-s.next, probe)
	}
	p := &interval{span: Span{s.next, end}, committed: s.next}
	s.parts = append(s.parts, p)
	s.chunks++
	s.next = end
	if staircase && p.span.Lo != 0 {
		s.coldTCP++
	}
	st.start(s, p, l, false, false, out)
	if l.Track == TrackTCPv4 && p.span.Lo < openingH3Cap {
		st.openingCopy(s, p, out)
	}
	return true
}

func (st *schedState) start(s *schedSession, p *interval, l *schedLane, hedge, preflight bool, out *[]Effect) *schedAttempt {
	if l.node.state == StateQuarantined {
		s.borrowCount++
		s.borrowAt = st.now.Add(retryDelay(s.borrowCount, s.id))
	}
	st.seq++
	lease := Lease{Prefetch: l.busy() && !hedge && p.retries == 0, ID: st.seq, Session: s.id, Lane: l.ID, Span: Span{p.committed, p.span.Hi}, Generation: s.generation, Rate: l.node.rate(st.tun), Hedge: hedge, Retry: p.retries > 0}
	if preflight {
		// Keep the current writer until its substitute has useful body bytes
		// in hand. Capped across all speculative slots on small machines.
		probeCap := MinSize
		if p.span.Lo < SmallFile && s.sent == 0 {
			probeCap = NearSize
		}
		// On a slow shared line, staging a large duplicate prefix can cost
		// several seconds. Require a body sample that a healthy reader can
		// actually produce in one sampling interval.
		if openingProtected(s, p) && st.capFill > 0 && st.readers > 0 {
			share := st.capRate / float64(st.readers)
			probeCap = min(probeCap, max(int64(ReadBuffer), int64(share*RateSample.Seconds())))
		}
		probeCap = min(probeCap, st.tun.GlobalResident/int64(max(1, st.lim.specs))/8)
		lease.BodyProbe = min(lease.Span.Len(), probeCap)
		if l.Track != TrackTCPv4 && p.span.Lo == 0 {
			// Micro-chunk streaming takeover on the head piece for any ready H3
			// lane not recently measured slow: 64 KiB proves a live body while
			// keeping fb_ms low after any idle duration; scheduler.go's slow-probe
			// guard still protects TCP if a cold H3 crawls during the probe.
			if st.freshBody(l) || st.fastPrimed(l) || (l.ready && !l.invalid && (l.openingRate == 0 || l.openingRate >= H3Rate/2)) {
				lease.BodyProbe = min(lease.Span.Len(), int64(ReadBuffer))
			} else {
				lease.BodyProbe = lease.Span.Len()
			}
		} else if l.Track != TrackTCPv4 && p.span.Hi <= SmallFile && s.sent == 0 && p.hedged && !p.rescued {
			lease.BodyProbe = lease.Span.Len()
		} else if l.Track != TrackTCPv4 && openingProtected(s, p) && p.rescued && st.freshBody(l) && l.openingRate >= H3Rate/2 {
			// Already-hot H3 rescuing a stalled opening/seam piece needs only 64 KiB
			// to confirm live delivery before taking over.
			lease.BodyProbe = min(lease.Span.Len(), int64(ReadBuffer))
		}
	}
	a := &schedAttempt{dialed: l.ready, lease: lease, part: p, lane: l, started: st.now, commit: p.committed, grant: p.committed, stop: p.span.Hi, preflight: preflight}
	if hedge {
		p.addShadow(lease.ID)
		st.specs++
		if !preflight {
			s.hedges++
		}
	} else {
		p.owner = lease.ID
	}
	if l.busy() {
		l.active[1] = a
	} else {
		l.active[0] = a
	}
	l.node.inflight++
	st.attempts[lease.ID] = a
	st.active++
	s.active++
	s.attempts++
	if l.Track == TrackTCPv4 {
		s.activeTCP++
	} else {
		s.activeH3++
		if l.Track == TrackH3v4 {
			s.activeH4++
		}
	}
	st.tokens--
	st.dirtyStats = true
	*out = append(*out, Effect{Kind: efStart, Lease: lease})
	return a
}

// sessionRate is the delivery rate one session plans for.
func (st *schedState) sessionRate(s *schedSession, users, lanes int) float64 {
	rate := float64(lanes) * TCPRate
	if st.capRate > 0 {
		// Until the first full wave has had time to return bodies the
		// measurement is only a lower bound of the line.
		if st.ramping(s) {
			rate = max(rate, st.capRate/float64(users))
		} else {
			rate = st.capRate / float64(users)
		}
	}
	if s.backpressure && s.consumerRate > 0 {
		rate = min(rate, s.consumerRate)
	}
	return max(rate, float64(MinSize))
}

func (st *schedState) ramping(s *schedSession) bool {
	return st.now.Sub(s.opened) < 2*st.trackP90(TrackTCPv4)+RepairSlack
}

// readAhead is how far ahead of the client bodies may be read, in bytes; 0
// means no limit. It covers the time a connection running alone needs for
// one full range, with half as much again, at the planned delivery rate.
func (st *schedState) readAhead(s *schedSession, users int) int64 {
	header := st.trackHeader(TrackTCPv4)
	if s.activeTCP == 0 && s.activeH3 > 0 {
		header = st.trackHeader(TrackH3v4)
		if s.activeH4 == 0 {
			header = st.trackHeader(TrackH3v6)
		}
	}
	seconds := header.Seconds()
	if s.activeTCP > 0 && !st.hasTrack(TrackH3v4) && !st.hasTrack(TrackH3v6) {
		seconds += st.trackP90(TrackTCPv4).Seconds()
	}
	return int64(st.sessionRate(s, users, max(1, s.target)) * seconds * max(1, st.readScale))
}

// repairHorizon is how long before the client arrives a range must already
// be requested so that a late header or a slow body can still be noticed
// and replaced through one more request.
func (st *schedState) repairHorizon() time.Duration {
	h := st.trackP90(TrackTCPv4)
	if !st.hasTrack(TrackTCPv4) {
		h = st.trackP90(TrackH3v6)
	}
	return 2*h + time.Duration(DefaultDuration*float64(time.Second)) + RepairSlack
}

func (st *schedState) hasTrack(track TrackKind) bool {
	for _, l := range st.lanes {
		if !l.retired && l.Track == track && l.node.state != StateQuarantined {
			return true
		}
	}
	return false
}

func (st *schedState) trackP90(track TrackKind) time.Duration {
	var ds []time.Duration
	for _, n := range st.nodes {
		if (n.key.Track == TrackTCPv4) == (track == TrackTCPv4) && n.state != StateQuarantined && n.hot.count+n.cold.count > 0 {
			ds = append(ds, n.delay(st.tun, true, 90))
		}
	}
	if len(ds) == 0 {
		return st.trackHeader(track) * 5 / 4
	}
	slices.Sort(ds)
	return ds[len(ds)/2]
}

func (st *schedState) tooMuchAhead(s *schedSession) bool {
	// Preserve space for the ranges that can extend the response prefix.
	// New distant headers are not productive while reorder backing is full.
	return s.sent > 0 && s.backed >= st.backingShare(s, st.participantCount())-spoolBlock && s.next-s.ready >= s.backed
}

func (st *schedState) prefixFor(s *schedSession) int64 {
	if s.prefixBytes == 0 && len(st.lanes) > 0 {
		s.prefixBytes = st.startupPrefix()
	}
	return s.prefixBytes
}
func (st *schedState) startupPrefix() int64 {
	if st.hasTrack(TrackTCPv4) {
		return HeadSeed
	}
	return min(st.tun.PrefixMax, 8*MiB)
}
func (st *schedState) hasUsableTCP() bool {
	for _, l := range st.lanes {
		if l.Track == TrackTCPv4 && !l.retired && !l.invalid && l.node.state != StateQuarantined {
			return true
		}
	}
	return false
}
func (st *schedState) hasHealthyPrefixTCP(slow *schedLane, needPool bool) bool {
	need := 1
	if needPool {
		need = st.tun.AdmitMin
	}
	count := 0
	for _, l := range st.lanes {
		if l.node != slow.node && l.Track == TrackTCPv4 && !l.retired && !l.invalid && !l.reserved && l.node.state != StateQuarantined && !st.slowPrefixMemo(l.node) {
			count++
			if count >= need {
				return true
			}
		}
	}
	return false
}

// The common service time pays for the process-wide number of active
// bodies and observed extra requests. Each connection supplies its own rate.
func (st *schedState) cruiseSize(l *schedLane, s *schedSession) int64 {
	amp := max(1.0, float64(s.attempts)/float64(max(1, int64(s.chunks)-s.splits)))
	activeReaders := st.readers
	if !st.hasTrack(TrackTCPv4) {
		activeReaders = max(st.readers, st.readerTarget)
	}
	seconds := max(DefaultDuration, float64(activeReaders)*amp/st.reqRate)
	size := int64(st.laneRate(l) * seconds)
	if !st.hasTrack(TrackTCPv4) && l.rate > 0 && s.size > SmallFile {
		size = max(size, NearSize*2)
	}
	return max(MinChunk, min(MaxSize, size))
}

// Ignore the slow tail for freight when enough measured healthy peers can
// carry the observed line with headroom. Old samples expire after idle periods.
func (st *schedState) tooSlow(l *schedLane) bool {
	if st.freightFloor <= 0 || l.rate <= 0 {
		return false
	}
	if !l.lastBody.IsZero() && st.now.Sub(l.lastBody) >= 2*Keepalive {
		return false
	}
	return l.rate < st.freightFloor
}
func (st *schedState) measureFreight() {
	tcpPresent := st.hasTrack(TrackTCPv4)
	var rates []float64
	usable, usableH3 := 0, 0
	for _, l := range st.lanes {
		if l.retired || l.invalid || l.node.state == StateQuarantined {
			continue
		}
		if (l.Track == TrackTCPv4) != tcpPresent {
			if !l.reserved && l.ready && (st.hot(l) || st.warmPrimed(l)) {
				usableH3++
			}
			continue
		}
		if !l.reserved && ((l.node.state != StateDegraded && l.node.state != StateHalfOpen) || l.node.inflight == 0) {
			usable++
		}
		if l.rate > 0 {
			rates = append(rates, l.rate)
		}
	}
	st.freightFloor = 0
	st.readerTarget = 0
	if len(rates) < st.tun.AdmitMin {
		return
	}
	slices.Sort(rates)
	median := rates[len(rates)/2]
	floor := median / 2
	target := int(math.Ceil(st.capRate / median))
	tcpTarget := min(max(len(rates), usable), target)
	var fastCap float64
	fast := 0
	for _, l := range st.lanes {
		if l.retired || l.invalid || l.reserved || (l.Track == TrackTCPv4) != tcpPresent || l.node.state == StateQuarantined {
			continue
		}
		if l.rate >= floor {
			fastCap += l.rate
			fast++
		}
	}
	if st.capRate > 0 && tcpTarget > 0 && fastCap >= st.capRate && fast >= tcpTarget && tcpTarget*5 <= usable*4 {
		st.freightFloor = floor
		st.readerTarget = tcpTarget
		return
	}
	full := max(len(rates), usable)
	if !st.pipeSaturated {
		full += usableH3
		target = max(target, min(full, st.laneLimit()))
	}
	st.readerTarget = min(full, target)
}

// During account backoff only a missing owner at a session's current head is
// eligible. Rotate the single process-wide lifeline between demanding sessions.
func (st *schedState) dispatchLifeline(out *[]Effect) {
	if st.now.Before(st.nextLifeline) || st.active >= st.lim.slots {
		return
	}
	for i := range st.live {
		idx := (st.cursor + i) % len(st.live)
		s := st.live[idx]
		if !st.canWork(s) {
			continue
		}
		var p *interval
		for _, part := range s.parts {
			if part.committed == s.ready && part.span.Hi > s.ready {
				p = part
				break
			}
		}
		if p != nil && (p.owner != 0 || p.hasShadow() || st.now.Before(p.retryAt)) {
			continue
		}
		if p == nil && s.next != s.ready {
			continue
		}
		l := st.choose(s, p, s.ready, false, false, "")
		if l == nil {
			continue
		}
		if p == nil {
			p = &interval{span: Span{s.next, min(s.size, s.next+HeadSeed)}, committed: s.next}
			s.parts = append(s.parts, p)
			s.chunks++
			s.next = p.span.Hi
		}
		st.start(s, p, l, false, false, out)
		st.tokens = max(0, st.tokens)
		st.cursor = (idx + 1) % len(st.live)
		st.nextLifeline = st.now.Add(lifelineInterval)
		return
	}
}

func (st *schedState) trackHeader(track TrackKind) time.Duration {
	// One deterministic median per statistical sampling period.
	if d := st.headers[trackIndex(track)]; d > 0 {
		return d
	}
	if track == TrackTCPv4 {
		return st.tun.TCPHeader
	}
	return st.tun.H3Header
}

func trackIndex(track TrackKind) int {
	switch track {
	case TrackH3v4:
		return 1
	case TrackH3v6:
		return 2
	}
	return 0
}

func (st *schedState) sessionSlots(s *schedSession, users int) int {
	total := min(st.normalLimit(), st.laneLimit()+max(0, users-1)*SmallStartup)
	spare := total
	demanding := 0
	for _, other := range st.live {
		if !st.canWork(other) {
			continue
		}
		if other.backpressure && other.consumerRate > 0 && st.readyFor(other) {
			if other == s {
				return min(total, max(2, int(other.consumerRate/TCPRate)+2))
			}
			spare -= max(2, int(other.consumerRate/TCPRate)+2)
		} else {
			demanding++
		}
	}
	return max(1, spare/max(1, demanding))
}

func (st *schedState) readyFor(s *schedSession) bool {
	return s.ready-s.sent >= int64(s.consumerRate*ReadyHorizon.Seconds())
}

func (st *schedState) backingShare(s *schedSession, users int) int64 {
	hard := min(st.tun.Resident, st.tun.GlobalResident)
	if users == 1 {
		return hard
	}
	room := st.tun.GlobalResident
	count := 1
	for _, other := range st.live {
		if other == s || other.detached || other.errStatus != 0 {
			continue
		}
		demand := min(hard, other.size-other.reclaimed)
		if other.backpressure && other.consumerRate > 0 {
			demand = min(demand, max(FirstReserve, int64(other.consumerRate*ClientHorizon.Seconds())))
		}
		if demand < st.tun.GlobalResident/int64(users) {
			room -= max(other.backed, demand)
		} else {
			count++
		}
	}
	return min(hard, max(int64(spoolBlock), room/int64(count)))
}

// Reserve bootstrap credit only for runnable peers. Leave half the free
// workspace for already validated ranges, even during a wave of new GETs.
func (st *schedState) startReserve(s *schedSession, cap int64) int64 {
	limit := max(0, cap-st.backed) / 2
	var need int64
	for _, peer := range st.live {
		if peer != s && peer.sent == 0 && st.canWork(peer) {
			need += max(0, min(peer.size, FirstReserve)-peer.backed)
			if need >= limit {
				return limit
			}
		}
	}
	return need
}

func (st *schedState) grant(out *[]Effect) {
	readers := 0
	users := st.participantCount()
	for i := range st.live {
		s := st.live[(st.cursor+i)%len(st.live)]
		if !st.canGrant(s) {
			continue
		}
		fair := st.backingShare(s, users)
		var reorderBudget int64
		if s.backpressure {
			track := TrackTCPv4
			if s.activeTCP == 0 {
				track = TrackH3v4
				if s.activeH4 == 0 {
					track = TrackH3v6
				}
			}
			service := max(RateSample, st.trackHeader(track)+st.trackP90(track))
			reorderBudget = max(FirstReserve, int64(max(float64(MinChunk), s.consumerRate)*service.Seconds()))
		}
		clientBudget := SeekInitial + 2*min(s.sent, fair)
		if !s.openRange && !s.backpressure {
			if s.sent > 0 && s.slowWrites > 0 {
				clientBudget = min(fair, 24*MiB+s.sent/3)
			} else {
				pad := min(128*MiB, fair/4)
				if st.freightFloor == 0 && st.capFill > 0 {
					pad = fair / 4
				}
				clientBudget = SeekInitial + 3*min(s.sent, fair) + pad
			}
		}
		prefix := s.ready
		near := max(NearSize, int64(st.learnedRate*PermitLead.Seconds()))
		// Body admission: the line is given to the bodies nearest the client.
		// Farther responses keep their headers and wait without reading, so
		// a body runs at its connection's own speed instead of a 1/N share,
		// and starts without a header delay when its turn comes.
		admitted := 0
		var missing int64

		readerTarget := st.tun.AdmitMin
		if !s.backpressure && !s.openRange {
			readerTarget = max(readerTarget, st.readerTarget/users)
		}
		horizon := st.readAhead(s, users)
		for _, p := range s.parts {
			if prefix < SmallFile && p.span.Lo >= openingFront && s.trainedPrefix {
				break
			}
			if p.span.Hi <= prefix {
				continue
			}
			// A distant range behind an almost complete prefix can become the
			// next hole in one tick. Keep this small amount of missing work
			// eligible even across a fully buffered island.
			workBefore := missing
			missing += p.span.Hi - p.committed
			a := st.attempts[p.owner]
			if a == nil || a.canceled || a.header.IsZero() {
				continue
			}
			if a.grant >= a.stop {
				if a.grant > a.commit {
					admitted++
				}
				continue
			}

			// The writer keeps its credit while a replacement's header is in
			// flight: pausing it would turn every takeover into a stall of one
			// header delay. The replacement skips whatever was committed.

			head := p.committed == prefix
			// A lagged stream waits for the body ahead of it on the same
			// connection only while that body is nearer the client and is
			// actually being read. The client-facing range never waits.
			predecessor := a.lane.active[0]
			if a.lane.active[1] == a && predecessor != nil && predecessor.commit < predecessor.stop && !head &&
				predecessor.part.span.Lo < p.span.Lo && (predecessor.header.IsZero() || predecessor.grant > predecessor.commit) {
				continue
			}
			if a.commit < a.stop {
				bodyHorizon := horizon
				// The cold dispatch prior assumes every TCP lane can use its nominal
				// rate. Once TCP has returned bodies, protect the opening on a slow
				// line by funding the nearest missing work at measured aggregate speed.
				// Outstanding grants remain irrevocable. Cruise uses its normal horizon.
				if p.span.Lo < openingFront && !s.trainedPrefix && s.activeTCP > 0 && st.capFill > 0 && st.now.Sub(s.opened) > st.trackHeader(TrackTCPv4)+TCPColdRamp && horizon > 0 {
					bodyHorizon = min(horizon, max(FirstReserve, int64(st.capRate*st.repairHorizon().Seconds()/float64(users))))
				}
				over := bodyHorizon > 0 && !head && workBefore > bodyHorizon && admitted >= readerTarget

				if a.grant > a.commit || !over {
					admitted++
				}
				if over {
					st.admitBlocked = true
					continue
				}
			}
			closeToHead := p.span.Lo-prefix <= near
			sessionCap, globalCap := fair, st.tun.GlobalResident
			if !head {
				reserve := max(int64(spoolBlock), int64(float64(fair)*HeadReserve)/spoolBlock*spoolBlock)
				if closeToHead {
					reserve = max(int64(spoolBlock), reserve/2)
				}
				sessionCap = max(0, fair-reserve)
				globalCap = max(0, globalCap-reserve)
				globalCap -= st.startReserve(s, globalCap)
			}
			rate := a.rate
			if rate <= 0 {
				rate = a.lane.node.rate(st.tun)
			}
			ahead := max(MinSize, int64(rate*PermitLead.Seconds()))
			if s.resident < int64(float64(fair)*LowWater) && !closeToHead {
				ahead = max(ahead, spoolBlock)
			}
			refill := max(MinSize/2, int64(rate*PermitRefill.Seconds()))
			if !head && a.grant-a.commit > refill {
				continue
			}
			wanted := a.commit + min(a.stop-a.commit, ahead)
			if head {
				wanted = a.commit + min(a.stop-a.commit, max(ahead, spoolBlock))
			}
			if s.backpressure && s.consumerRate > 0 {
				horizon := max(FirstReserve, int64(s.consumerRate*ClientHorizon.Seconds()))
				wanted = min(wanted, s.sent+min(s.size-s.sent, horizon))
			}
			if !head {
				available := clientBudget - (s.unique - s.sent) - s.permit
				// Keep the next part of the prefix funded when a distant island
				// consumes the reorder allowance. Only its completion releases
				// that island; gating every reader at the same water mark stalls it.
				if s.backpressure && p.span.Lo-s.ready > reorderBudget {
					available = min(available, reorderBudget-(s.unique-s.ready)-s.permit)
				}
				wanted = min(wanted, a.grant+max(0, available))
			}
			room := max(0, min(sessionCap-s.backed, globalCap-st.backed))
			old := s.backed
			to := s.reserve(a.grant, wanted, room)
			st.backed += s.backed - old
			if to <= a.grant {
				continue
			}
			n := to - a.grant
			a.grant = to
			s.permit += n
			st.permits += n
			if a.measuredAt.IsZero() || !a.pauseStarted.IsZero() {
				if !a.pauseStarted.IsZero() {
					a.paused += st.now.Sub(a.pauseStarted)
				}
				a.measuredAt = st.now
				a.measuredAtPos = a.commit
				a.lastProgress = st.now
				a.pauseStarted = time.Time{}
			}
			*out = append(*out, Effect{Kind: efPermit, ID: a.lease.ID, To: to, Skip: a.skipUntil})
		}
		readers += admitted
	}
	st.readers = readers
}

func (st *schedState) learnCapacity() {
	if st.rateAt.IsZero() {
		st.rateAt = st.now
		st.learnAt = st.now
		return
	}
	gap := st.now.Sub(st.rateAt)
	if gap < RateSample {
		return
	}
	sample := float64(st.rateBytes) / gap.Seconds()
	st.rateAt = st.now
	st.rateBytes = 0
	if len(st.live) == 0 {
		return
	}
	demanding, lanes := 0, 0
	for _, s := range st.live {
		if st.canWork(s) && !s.backpressure {
			demanding++
		}
	}
	for _, l := range st.lanes {
		if l.busy() {
			lanes++
		}
	}
	if demanding == 0 {
		return
	}
	if sample > 0 {
		st.learnedRate = blend(st.learnedRate, sample, SampleWeight)
	}
	// Line capacity is what the pipeline has recently proven it can carry, not
	// the long-run average that includes our own head-of-line pauses.
	// Bursts of bytes that waited in socket buffers are not capacity either:
	// take the upper quartile of the recent one-second buckets.
	assigning := false
	for _, s := range st.live {
		if st.canWork(s) && !s.backpressure && s.next < s.size {
			assigning = true
			break
		}
	}
	if assigning || st.readers >= max(st.tun.AdmitMin, st.readerTarget/2) {
		st.capBytes += sample * gap.Seconds()
		st.capSpan += gap
		if st.capSpan >= time.Second {
			st.capRing[st.capN%len(st.capRing)] = st.capBytes / st.capSpan.Seconds()
			st.capN++
			st.capFill = min(len(st.capRing), st.capFill+1)
			st.capBytes, st.capSpan = 0, 0
			tmp := append([]float64(nil), st.capRing[:st.capFill]...)
			slices.Sort(tmp)
			est := tmp[len(tmp)-1]
			if len(tmp) >= 4 {
				est = tmp[(len(tmp)-1)*3/4]
			}
			st.capRate = max(st.capRate*(1-1.0/30), est)
		} else if st.capFill < 4 {
			st.capRate = max(st.capRate, st.learnedRate)
		}
	}
	// Read-ahead: bodies are read only within a time horizon ahead of the
	// client, so the line goes to the ranges the client needs next. The
	// horizon is widened when it is what holds the line below its proven
	// rate, and relaxes back otherwise.
	st.measureFreight()
	st.steerReadAhead(demanding)

	st.admitBlocked = false
	if sample > st.probePeak {
		st.probePeak = sample
	}
	if st.now.Sub(st.learnAt) < LearnPeriod {
		return
	}
	st.learnAt = st.now
	for _, track := range []TrackKind{TrackTCPv4, TrackH3v4, TrackH3v6} {
		var ds []time.Duration
		for _, n := range st.nodes {
			if n.key.Track == track && n.state == StateHealthy {
				ds = append(ds, n.delay(st.tun, true, 50))
			}
		}
		slices.Sort(ds)
		if len(ds) > 0 {
			st.headers[trackIndex(track)] = ds[len(ds)/2]
		}
	}
	curr := st.laneLimit()
	rampingAny := false
	for _, s := range st.live {
		if st.canWork(s) && st.ramping(s) {
			rampingAny = true
			break
		}
	}
	// Learn only with enough independent lanes allocated to test the target.
	// A sharp loss resets the reference so a later probe can expand again.
	if st.slotTrial > 0 && !rampingAny {
		if !st.trialArmed {
			st.trialArmed = true
			st.probePeak = 0
			return
		}
		if curr > st.slotTrial && lanes > st.slotTrial && st.probePeak > 0 && max(st.probePeak, st.capRate) <= st.probeBase*(1+Gain) {
			st.learnedSlots = max(st.tun.StartupSlots, st.slotTrial)
			st.slotTrial = 0
			st.trialArmed = false
			st.pipeSaturated = true
			st.probePeak = 0
			return
		}
	}
	if lanes >= min(curr*3/4, max(1, int(st.reqRate)-1)) && st.probePeak > 0 && st.permits >= st.resident/4 {
		if rampingAny && st.hasPrimedOrHotH3() {
			st.probePeak = 0
			return
		}
		step := ProbeStep
		if st.probeBase == 0 || st.probePeak > st.probeBase*(1+Gain) || st.probePeak < st.probeBase/2 {
			if st.probeBase > 0 && st.probePeak > st.probeBase*(1+Gain) && st.freightFloor == 0 && !st.pipeSaturated && st.hasPrimedOrHotH3() {
				step = max(step, st.tun.StartupH3)
			}
			if st.probePeak < st.probeBase/2 {
				st.pipeSaturated = false
				st.slotTrial = 0
				st.trialArmed = false
			} else if curr < st.normalLimit() {
				st.slotTrial = curr
				st.trialArmed = true
			} else {
				st.slotTrial = 0
				st.trialArmed = false
			}
			st.learnedSlots = min(st.normalLimit(), curr+step)
			st.probeBase = st.probePeak
		} else if curr > st.tun.StartupSlots && st.probePeak < st.probeBase*(1-Gain) {
			st.pipeSaturated = false
			st.slotTrial = 0
			st.trialArmed = false
			st.learnedSlots = max(st.tun.StartupSlots, curr-ProbeStep)
			st.probeBase = st.probePeak
		} else {
			st.slotTrial = 0
			st.trialArmed = false
			st.probeBase = st.probePeak
		}
	}
	st.probePeak = 0
}

// Increase the read horizon only for as long as opening extra bodies
// improves aggregate upstream service. A steady, self-limited line may
// test a larger horizon even when its capacity estimate has converged to
// the limited rate. Memory pressure and consumer backpressure invalidate a trial.
func (st *schedState) steerReadAhead(demanding int) {
	if st.readScale == 0 {
		st.readScale = 1
	}
	if st.probeMembers != demanding || st.resident > st.tun.GlobalResident*3/4 {
		if st.probeScale > 0 {
			st.readScale = st.probeScale
		}
		st.probeScale = 0
		st.probeMembers = demanding
		st.nextReadProbe = st.now.Add(RateSample)
		return
	}
	if st.probeScale > 0 {
		if st.now.Sub(st.probeStarted) < LearnPeriod {
			return
		}
		if st.learnedRate < st.probeUpstream*(1+Gain/2) {
			st.readScale = st.probeScale
		}
		st.probeScale = 0
		st.nextReadProbe = st.now.Add(LearnPeriod)
	}
	if !st.admitBlocked {
		st.readScale = max(1, .95*st.readScale)
		return
	}
	if st.learnedRate > 0 && st.readScale < 6 && !st.now.Before(st.nextReadProbe) {
		st.probeScale, st.probeUpstream, st.probeStarted = st.readScale, st.learnedRate, st.now
		st.readScale = min(6, st.readScale*1.5)
	}
}

func (st *schedState) allIsolated() bool {
	for _, l := range st.lanes {
		if !l.retired && l.node.state != StateQuarantined && !l.invalid {
			return false
		}
	}
	return true
}

func (st *schedState) reserveRescueLanes() {
	if len(st.lanes) <= SmallStartup {
		return
	}
	for _, l := range st.lanes {
		if l.reservedUntil.IsZero() || !st.now.Before(l.reservedUntil) {
			l.reserved = false
		}
	}
	seen := make(map[string]bool)
	for _, track := range []TrackKind{TrackH3v6, TrackH3v4, TrackTCPv4} {
		limit := max(1, RescueLanes/2)
		for _, l := range st.lanes {
			if l.Track != track || l.retired || l.invalid || l.node.state == StateQuarantined || l.busy() || seen[l.IP] {
				continue
			}
			l.reserved = true
			seen[l.IP] = true
			limit--
			if limit == 0 {
				break
			}
		}
	}
}

func (st *schedState) laneWarmScore(l *schedLane) float64 {
	if l.retired || l.invalid || l.node.state == StateQuarantined {
		return -1
	}
	rate := l.node.rate(st.tun)
	if !l.served {
		rate *= .85
	}
	if l.reserved {
		rate *= 2
	}
	return rate / max(.001, l.node.delay(st.tun, l.ready, 50).Seconds())
}

// Body probes are optional, bounded public traffic. Limit each wave
// by the measured line budget and never start one during a download.
func (st *schedState) warmBytes(l *schedLane) int64 {
	if st.tun.H3WarmBytes <= 0 || l.Track == TrackTCPv4 || len(st.live) > 0 || st.now.Before(st.coolUntil) || st.tun.WarmFor == 0 ||
		st.tun.WarmFor > 0 && st.now.Sub(maxTime(st.started, st.idleSince)) >= st.tun.WarmFor {
		return 0
	}
	if !l.lastBody.IsZero() && st.now.Sub(l.lastBody) < Keepalive {
		return 0
	}
	n := st.tun.H3WarmBytes
	if st.capFill >= 3 {
		n = min(n, int64(st.capRate*RateSample.Seconds())/int64(max(1, st.lim.softH4+st.lim.softH6)))
	}
	if n < int64(ReadBuffer) {
		return 0
	}
	return n
}

func (st *schedState) warm(out *[]Effect) {
	if st.shutdown || st.now.Before(st.coolUntil) {
		return
	}
	targetTCP, targetH3 := st.laneLimit(), min(st.lim.softH4+st.lim.softH6, 2*st.tun.StartupH3)
	if len(st.live) == 0 && !st.lastDemand.IsZero() && st.now.Sub(st.lastDemand) >= Shrink {
		targetTCP /= 4
		targetH3 /= 4
	}
	ranked := append([]*schedLane(nil), st.lanes...)
	slices.SortStableFunc(ranked, func(a, b *schedLane) int {
		x, y := st.laneWarmScore(a), st.laneWarmScore(b)
		if x > y {
			return -1
		}
		if x < y {
			return 1
		}
		return 0
	})
	for _, l := range ranked {
		if l.retired || l.node.state == StateQuarantined {
			continue
		}
		if l.Track == TrackTCPv4 {
			targetTCP--
			if targetTCP < 0 && !l.invalid {
				continue
			}
		} else {
			targetH3--
			if targetH3 < 0 && !l.invalid {
				continue
			}
		}
		if l.busy() || l.warmBusy || st.now.Before(l.nextWarm) {
			continue
		}
		if len(st.live) > 0 && !l.invalid {
			continue
		}
		n := st.warmBytes(l)
		if n > 0 {
			training := 0
			for _, peer := range st.lanes {
				if peer.warmBusy && peer.probing {
					training++
				}
			}
			if training >= 4 && l.ready {
				continue
			}
			if training >= 4 {
				n = 0
			}
		}
		reset := l.reopen
		l.reopen = false
		l.probing = n > 0
		l.warmBusy = true
		l.invalid = false
		*out = append(*out, Effect{Kind: efWarm, ID: l.ID, Rate: l.node.rate(st.tun), WarmBytes: n, Reset: reset})
	}
}
