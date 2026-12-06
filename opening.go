package main

import (
	"slices"
	"time"
)

const openingFront = 64 * MiB
const seamMid = openingFront + 16*MiB
const seamEnd = openingFront + 48*MiB
const seamSent = 96 * MiB
const openingFocusWindow = 1200 * time.Millisecond
const openingQuiet = 250 * time.Millisecond
const bodyFresh = 30 * time.Second

func openingProtected(s *schedSession, p *interval) bool {
	return p.span.Lo < openingFront || (s.sent < seamSent && p.span.Lo < seamEnd)
}

// Fine-grained prefix chunks: 0..2 MiB (0.25 + 0.5 + 0.5 + 0.75 = 4 pieces),
// 2..16 MiB (14 x 1.0 MiB), 16..64 MiB (32 x 1.5 MiB) = 50 pieces total.
func coldPiece(index int) int64 {
	switch {
	case index < 2:
		return 512 << 10
	case index == 2:
		return 768 << 10
	case index < 17:
		return MiB
	default:
		return 3 * MiB / 2
	}
}

// TCP owns every prefix byte from dispatch. QUIC may win a short range only
// after staging real body bytes. Headers alone never revoke the TCP writer.
func (st *schedState) freshBody(l *schedLane) bool {
	return l.ready && !l.invalid && !l.lastBody.IsZero() && st.now.Sub(l.lastBody) < bodyFresh
}
func (st *schedState) warmPrimed(l *schedLane) bool {
	ttl := 2 * Keepalive
	if st.longIdle() || l.warmLongIdle {
		ttl = LongIdleWarmTTL
	}
	return l.ready && !l.invalid && !l.warmPrimedAt.IsZero() && st.now.Sub(l.warmPrimedAt) < ttl
}
func (st *schedState) fastPrimed(l *schedLane) bool {
	return st.warmPrimed(l) && (l.warmRate == 0 || l.warmRate >= H3Rate/2) && (l.openingRate == 0 || l.openingRate >= H3Rate/2)
}

func (st *schedState) pickOpeningH3(p *interval, h3Cap int64, excludeIP string, preferTrack TrackKind) *schedLane {
	var best *schedLane
	bestRank := -1
	bestScore := -1.0
	for _, l := range st.lanes {
		if l.Track == TrackTCPv4 || l.retired || l.invalid || l.busy() || l.warmBusy || l.node.state == StateQuarantined || l.node.state == StateDegraded || l.node.state == StateHalfOpen {
			continue
		}
		if excludeIP != "" && l.IP == excludeIP {
			continue
		}
		if l.openingRate > 0 && l.openingRate < H3Rate/2 && st.freshBody(l) {
			continue
		}
		if p.span.Lo > 0 && l.reserved {
			continue
		}
		trained := st.freshBody(l) && l.openingRate >= H3Rate
		primed := st.fastPrimed(l) && p.span.Hi <= h3Cap
		if !trained && !primed && p.span.Lo != 0 {
			continue
		}
		if p.span.Lo > 0 && p.span.Hi > h3Cap {
			continue
		}
		rank := 0
		switch {
		case trained:
			rank = 3
		case primed:
			rank = 2
		case l.ready && (l.openingRate == 0 || l.openingRate >= H3Rate/2):
			rank = 1
		}
		if preferTrack != "" && l.Track == preferTrack && rank >= 1 {
			rank += 4
		}
		score := l.openingRate
		if score <= 0 {
			score = l.warmRate
		}
		if score <= 0 {
			score = l.rate
		}
		if score <= 0 {
			score = l.node.rate(st.tun)
		}
		if l.reserved {
			score -= 1
		}
		if l.Track == TrackH3v4 {
			score += 1
		}
		if best == nil || rank > bestRank || rank == bestRank && score > bestScore {
			best, bestRank, bestScore = l, rank, score
		}
	}
	return best
}

func (st *schedState) openingCopy(s *schedSession, p *interval, out *[]Effect) {
	if st.specClosed || st.specs >= st.lim.specs || st.active >= st.lim.slots || st.tokens < 1 || p.span.Hi > SmallFile || !st.hasTrack(TrackH3v4) {
		return
	}
	h3Cap := SmallFile
	if st.tokens <= 80 || st.tun.Resident <= SmallResident || st.lim.specs < 16 {
		h3Cap = 4 * MiB
	}
	if st.tokens < 30 {
		h3Cap = HeadSeed
	}
	specLimit := max(1, st.lim.specs-min(4, st.lim.specs/4))
	if p.span.Lo > 0 && (p.span.Hi > h3Cap || st.specs >= specLimit) {
		return
	}
	best := st.pickOpeningH3(p, h3Cap, "", "")
	if best == nil {
		return
	}
	s.trainedPrefix = s.trainedPrefix || st.freshBody(best) && best.openingRate >= H3Rate
	p.hedged = true
	st.start(s, p, best, true, true, out)
	// Race a second H3 connection on a distinct IP (preferring the other H3 IP family)
	// for the 0..256 KiB head piece so a single slow QUIC stream never stalls fb_ms.
	if p.span.Lo == 0 && !st.specClosed && st.specs < st.lim.specs && st.active < st.lim.slots && st.tokens >= 1 {
		otherTrack := TrackH3v6
		if best.Track == TrackH3v6 {
			otherTrack = TrackH3v4
		}
		if second := st.pickOpeningH3(p, h3Cap, best.IP, otherTrack); second != nil && second.ready {
			s.trainedPrefix = s.trainedPrefix || st.freshBody(second) && second.openingRate >= H3Rate
			st.start(s, p, second, true, true, out)
		}
	}
}

func (s *schedSession) markSlowPrefix(ip string) {
	if ip == "" {
		return
	}
	if s.slowPrefix == nil {
		s.slowPrefix = make(map[string]bool)
	}
	s.slowPrefix[ip] = true
}

func (st *schedState) knownRate(n *nodeScore) float64 {
	if n.speed > 0 {
		return n.speed
	}
	if n.hint > 0 && (st.now.IsZero() || n.hintAt.IsZero() || st.now.Sub(n.hintAt) < nodeMemoryAge) {
		return n.hint
	}
	return 0
}

func (st *schedState) slowPrefixMemo(n *nodeScore) bool {
	r := st.knownRate(n)
	if r <= 0 {
		return false
	}
	if n.speed > 0 && n.successes == 0 {
		return true
	}
	var buf [64]float64
	rates := buf[:0]
	for _, o := range st.nodes {
		if o == n || o.key.Track != n.key.Track || o.speed > 0 && o.successes == 0 {
			continue
		}
		if v := st.knownRate(o); v > 0 {
			rates = append(rates, v)
		}
	}
	if len(rates) == 0 {
		return r < SlowRatio*TCPRate
	}
	slices.Sort(rates)
	return r < SlowRatio*rates[len(rates)/2]
}

func (st *schedState) peerTCPRate() float64 {
	var rates []float64
	for _, l := range st.lanes {
		if !l.retired && !l.invalid && l.Track == TrackTCPv4 && l.rate > 0 && l.node.state != StateQuarantined {
			rates = append(rates, l.rate)
		}
	}
	if len(rates) > 0 {
		slices.Sort(rates)
		return rates[len(rates)/2]
	}
	for _, n := range st.nodes {
		if n.key.Track == TrackTCPv4 && n.state != StateQuarantined && !(n.speed > 0 && n.successes == 0) {
			if r := st.knownRate(n); r > 0 {
				rates = append(rates, r)
			}
		}
	}
	if len(rates) >= 2 {
		slices.Sort(rates)
		return rates[len(rates)/2]
	}
	if st.capFill > 0 && st.readers > 0 {
		return min(TCPRate, max(1, st.capRate/float64(st.readers)))
	}
	return TCPRate
}

func (st *schedState) hasOtherPrefixTCP(s *schedSession, allowReserved bool) bool {
	for _, l := range st.lanes {
		if l.Track == TrackTCPv4 && !s.slowPrefix[l.IP] && !l.retired && !l.invalid && (allowReserved || !l.reserved) && l.node.state != StateQuarantined && !st.slowPrefixMemo(l.node) {
			return true
		}
	}
	return false
}

// A short body probe must arrive before the alternate can displace the writer.
// Discount credit pauses and also catch a body that stalls after a fast start.
func (st *schedState) repairOpening(s *schedSession, a *schedAttempt, out *[]Effect) bool {
	p := a.part
	frontier := p.committed <= s.ready && p.span.Hi > s.ready
	var ev *rescueEval
	mark := func(reason rescueReason) {
		if frontier && dtrace != nil {
			s.rescue[reason]++
		}
		dnote(frontier, rescueLabels[reason], ev)
	}
	if !openingProtected(s, p) || s.backpressure {
		mark(rescueNotEligible)
		return false
	}
	pausedBad := !a.header.IsZero() && a.grant <= a.commit && a.commit == a.lease.Span.Lo && s.slowPrefix[a.lane.IP]
	if !a.header.IsZero() && a.grant <= a.commit && !pausedBad {
		mark(rescueNoPermit)
		return false
	}
	if st.specClosed || st.now.Before(st.coolUntil) || st.specs >= st.lim.specs || st.active >= st.lim.slots || st.tokens < 1 {
		mark(rescueNoSlotOrToken)
		return false
	}
	if !frontier && (st.tokens < 40 || st.specs >= max(1, st.lim.specs-2)) {
		mark(rescueNoSlotOrToken)
		return false
	}
	remaining := float64(p.span.Hi - p.committed)
	quiet := st.now.Sub(a.lastProgress)
	var observed float64
	var elapsed time.Duration
	if a.header.IsZero() {
		hdrLimit := max(st.trackP90(a.lane.Track), a.lane.node.delay(st.tun, a.lane.ready, 90))
		if a.lane.node.hot.count+a.lane.node.cold.count < 3 {
			hdrLimit += RateSample / 2
		}
		if !frontier && !s.slowPrefix[a.lane.IP] {
			hdrLimit = hdrLimit * 6 / 5
		}
		if s.slowPrefix[a.lane.IP] {
			hdrLimit = st.trackHeader(a.lane.Track)
		}
		if st.now.Sub(a.started) < hdrLimit {
			mark(rescueHeaderETA)
			return false
		}
	} else if !pausedBad {
		elapsed = st.now.Sub(a.header) - a.paused
		if elapsed < RateSample && quiet < RateSample {
			mark(rescueYoung)
			return false
		}
		if s.unique-s.ready < MinSize && quiet < RateSample && elapsed < TCPColdRamp {
			mark(rescueYoung)
			return false
		}
		if elapsed > 0 {
			observed = float64(a.commit-a.lease.Span.Lo) / elapsed.Seconds()
		}
		if a.rate > 0 && (observed <= 0 || a.rate < observed) {
			observed = a.rate
		}
		if !a.measuredAt.IsZero() && st.now.Sub(a.measuredAt) >= RateSample {
			inst := float64(a.commit-a.measuredAtPos) / st.now.Sub(a.measuredAt).Seconds()
			if observed <= 0 || inst < observed {
				observed = inst
			}
		}
		if observed >= TCPRate && quiet < RateSample {
			mark(rescueNoGain)
			return false
		}
	}
	ev = &rescueEval{ID: a.lease.ID, Observed: observed / MiB, Rem: remaining / MiB, QuietMS: float64(quiet.Milliseconds())}
	peerRef := st.peerTCPRate()
	stall := !a.header.IsZero() && quiet >= openingQuiet
	crawling := !a.header.IsZero() && observed < peerRef*SlowRatio
	slowOpening := (p.span.Lo < openingFront || frontier) && !a.header.IsZero() && observed < peerRef*0.6
	if !pausedBad && !a.header.IsZero() && !stall && !crawling && !slowOpening {
		mark(rescueNoGain)
		return false
	}
	best, bestETA := st.openingRescueLane(s, a, true)
	if best == nil && !pausedBad && (a.header.IsZero() || stall || (crawling || slowOpening) && (frontier || observed < peerRef*0.5) && (s.unique-s.ready >= NearSize || elapsed >= TCPColdRamp || p.span.Hi == s.size || s.openRange)) {
		best, bestETA = st.openingRescueLane(s, a, false)
	}
	if best == nil {
		if frontier && s.ready == s.sent && st.rescueUrgent(a) {
			st.preemptDistant(s, a, out)
		}
		mark(rescueNoLane)
		return false
	}
	ev.OtherIP, ev.OtherTrack, ev.OtherDelay, ev.Replacement = best.IP, best.Track, st.rescueDelay(best), st.openingRescueRate(best)/MiB
	// An observed slow-but-progressing writer can still finish before a fresh
	// request on a bandwidth-limited line. Compare its remaining time with
	// the qualified copy, including the copy's header delay.
	if !pausedBad && !a.header.IsZero() && a.commit > a.lease.Span.Lo && observed > 0 && quiet < RateSample {
		ownETA := remaining / observed
		users := st.participantCount()
		target := st.sessionRate(s, users, max(1, s.target))
		if st.capFill > 0 && st.capRate > 0 {
			target = max(float64(MinSize), st.capRate/float64(users))
		}
		deadline := float64(p.span.Hi-s.sent) / target
		ev.Eta, ev.Deadline = ownETA, deadline
		if (!frontier && ownETA <= deadline) || bestETA >= ownETA {
			mark(rescueNoGain)
			return false
		}
	}
	if !pausedBad && !a.header.IsZero() && !p.rescued && a.grant < a.stop && st.active-st.specs < st.normalLimit() && (stall || crawling || slowOpening) && !(frontier && (stall || crawling)) {
		if cut := splitPoint(a.commit, a.grant, a.stop, max(1, observed), max(1, st.openingRescueRate(best)), st.rescueDelay(best), MinSize); cut > 0 {
			p.rescued = true
			if stall || crawling {
				s.markSlowPrefix(a.lane.IP)
			}
			st.split(s, a, best, cut, out)
			mark(rescueStarted)
			return true
		}
	}
	// Reserve the entire suffix once per rescue (never refund on cancel).
	// No number of failed/canceled copies can exceed this session allowance.
	remBytes := p.span.Hi - p.committed
	if !frontier && remBytes > openingFront-s.openingRepairBytes {
		mark(rescueDupBudget)
		return false
	}
	s.openingRepairBytes += remBytes
	if stall || crawling {
		s.markSlowPrefix(a.lane.IP)
	}
	p.rescued = true
	copy := st.start(s, p, best, true, true, out)
	copy.skipBudget = a.grant - a.commit
	s.dupReserved += copy.skipBudget
	mark(rescueStarted)
	return true
}

func (st *schedState) openingRescueRate(l *schedLane) float64 {
	rate := st.laneRate(l)
	if l.Track != TrackTCPv4 {
		if l.openingRate > 0 {
			rate = l.openingRate
		} else if l.warmRate > 0 {
			rate = min(l.warmRate, 2*H3Rate)
		}
	}
	if l.rate <= 0 && st.capFill > 0 && st.readers > 0 {
		rate = min(rate, max(1, st.capRate/float64(st.readers+1)))
	}
	return max(1, rate)
}

func (st *schedState) openingRescueLane(s *schedSession, a *schedAttempt, proven bool) (*schedLane, float64) {
	p := a.part
	remaining := float64(p.span.Hi - p.committed)
	var best *schedLane
	bestETA := 1e30
	for _, track := range []TrackKind{TrackH3v4, TrackH3v6, TrackTCPv4} {
		for _, l := range st.lanes {
			if l.Track != track || l == a.lane || l.IP == a.lane.IP || s.slowPrefix[l.IP] || l.retired || l.invalid || l.warmBusy {
				continue
			}
			if l.node.state == StateQuarantined || l.node.state == StateDegraded || l.node.state == StateHalfOpen || proven && st.tooSlow(l) {
				continue
			}
			if l.Track == TrackTCPv4 && l.rate == 0 && st.slowPrefixMemo(l.node) {
				continue
			}
			parked := false
			if l.busy() {
				first := l.active[0]
				if l.h1 || first == nil || l.active[1] != nil || first.canceled || first.lease.Session != s.id {
					continue
				}
				parked = !first.header.IsZero() && first.grant == first.commit && first.part.span.Lo > p.span.Lo
				if !parked {
					continue
				}
			}
			if l.Track != TrackTCPv4 {
				if proven {
					hotH3 := st.freshBody(l) && (l.openingRate >= H3Rate/2 || l.openingRate == 0 && l.rate >= H3Rate/2)
					fastWarm := st.warmPrimed(l) && l.warmRate >= H3Rate && (l.openingRate == 0 || l.openingRate >= H3Rate/2)
					if !hotH3 && !fastWarm {
						continue
					}
				} else {
					hotH3 := st.freshBody(l) && (l.openingRate >= H3Rate/2 || l.openingRate == 0)
					if !hotH3 && !st.fastPrimed(l) {
						continue
					}
				}
			} else if proven {
				if l.rate <= 0 || !st.freshBody(l) {
					continue
				}
			}
			rate := st.openingRescueRate(l)
			eta := st.rescueDelay(l) + remaining/rate
			if parked {
				eta += Check.Seconds()
			}
			if eta < bestETA {
				best, bestETA = l, eta
			}
		}
	}
	return best, bestETA
}

// A header may still arrive on a healthy lane while a rescue is using its
// peer. Reserve new request starts for unassigned work, especially for
// other sessions sharing the same quota.
func (st *schedState) repairTokens() float64 {
	if st.reqRate < 2 {
		return 1
	}
	return min(st.reqRate/2, max(2, st.reqRate*RateSample.Seconds()))
}
