package main

import (
	"slices"
	"time"
)

const StateDegraded EndpointState = "degraded"

type nodeKey struct {
	Track TrackKind
	IP    string
}
type timings struct {
	ordered [32]time.Duration
	values  [32]time.Duration
	count   int
}

func (v *timings) add(d time.Duration) {
	if d <= 0 {
		return
	}
	v.values[v.count%len(v.values)] = d
	v.count++
	v.ordered = v.values
	slices.Sort(v.ordered[:min(len(v.ordered), v.count)])
}
func (v *timings) quantile(q int, prior time.Duration) time.Duration {
	if v.count == 0 {
		return prior
	}
	base := v.ordered[:min(v.count, len(v.ordered))]
	return base[(len(base)-1)*q/100]
}

type nodeScore struct {
	hint                                              float64
	hintAt                                            time.Time
	drainUntil                                        time.Time
	key                                               nodeKey
	hot, cold                                         timings
	state                                             EndpointState
	until, last                                       time.Time
	speed, eff                                        float64
	successes, failures, reused                       uint64
	strikes, isolations, connectionFailures, inflight int
}

func (n *nodeScore) prior(t Tunables) (time.Duration, float64) {
	if n.key.Track == TrackTCPv4 {
		return t.TCPHeader, TCPRate
	}
	return t.H3Header, H3Rate
}
func (n *nodeScore) delay(t Tunables, hot bool, q int) time.Duration {
	prior, _ := n.prior(t)
	if hot {
		return n.hot.quantile(q, n.cold.quantile(q, prior))
	}
	return n.cold.quantile(q, n.hot.quantile(q, prior))
}
func (n *nodeScore) rate(t Tunables) float64 {
	if n.speed > 0 {
		return n.speed
	}
	if n.hint > 0 {
		return n.hint
	}
	_, r := n.prior(t)
	return r
}
func (n *nodeScore) observeHeader(now time.Time, d time.Duration, hot bool) {
	n.last = now
	if hot {
		n.hot.add(d)
		n.reused++
	} else {
		n.cold.add(d)
	}
}
func (n *nodeScore) advance(now time.Time) {
	if n.state == StateQuarantined && !now.Before(n.until) {
		n.state = StateHalfOpen
	}
	if n.hint > 0 && !n.hintAt.IsZero() && now.Sub(n.hintAt) >= nodeMemoryAge {
		n.hint, n.hintAt = 0, time.Time{}
	}
}
func (n *nodeScore) strike(now time.Time) {
	if n.state == StateQuarantined {
		return
	}
	n.strikes++
	if n.strikes >= 2 || n.state == StateHalfOpen {
		n.state = StateQuarantined
		n.until = now.Add(min(MaxIsolation, Isolation*time.Duration(1<<min(15, n.isolations))))
		n.isolations++
	} else {
		n.state = StateDegraded
	}
}
func (n *nodeScore) penalizeHeader(now time.Time) {
	n.failures++
	n.last = now
	if n.successes == 0 && n.speed <= 0 {
		n.speed = float64(ReadBuffer)
	}
	n.strike(now)
}

func (st *schedState) roster(rows []laneSpec) {
	for _, l := range st.lanes {
		l.retired = true
	}
	for _, v := range rows {
		if l := st.laneByID[v.ID]; l != nil {
			l.retired = false
			continue
		}
		k := nodeKey{v.Track, v.IP}
		n := st.nodes[k]
		validHint := v.Hint > 0 && (st.now.IsZero() || v.HintAt.IsZero() || st.now.Sub(v.HintAt) < nodeMemoryAge)
		if n == nil {
			n = &nodeScore{key: k, state: StateCandidate}
			if validHint {
				n.hint, n.hintAt = v.Hint, v.HintAt
			}
			st.nodes[k] = n
		} else if n.speed == 0 && validHint && v.HintAt.After(n.hintAt) {
			n.hint, n.hintAt = v.Hint, v.HintAt
		}
		l := &schedLane{laneSpec: v, node: n, ready: v.InitiallyUp}
		if v.InitiallyUp {
			l.nextWarm = st.now.Add(Keepalive)
		}
		st.lanes = append(st.lanes, l)
		st.laneByID[v.ID] = l
	}
	st.dirtyStats = true
}

// laneRate is the planning rate for one connection. Same-IP connections differ
// several-fold on a saturated line, so the connection's own history wins.
func (st *schedState) laneRate(l *schedLane) float64 {
	if l.rate > 0 {
		return l.rate
	}
	return l.node.rate(st.tun)
}

func (st *schedState) hot(l *schedLane) bool {
	return !l.lastBody.IsZero() && st.now.Sub(l.lastBody) < Keepalive
}

// observeLane feeds every body observation (also slow, split and canceled
// ones) into the connection estimate, and bad news into the node estimate.
func (st *schedState) observeLane(a *schedAttempt, r attemptResult) {
	if a.header.IsZero() && r.Read == 0 {
		return
	}
	got := a.commit - max(a.lease.Span.Lo, a.skipUntil)
	elapsed := st.now.Sub(a.header) - a.paused
	if !a.pauseStarted.IsZero() {
		elapsed -= st.now.Sub(a.pauseStarted)
	}
	if r.BodyTime > 0 {
		got, elapsed = r.Read-r.Drain, r.BodyTime
	}
	if elapsed > 0 && got > 0 {
		a.lane.lastBody = st.now
		if a.lane.Track != TrackTCPv4 {
			a.lane.openingRate = float64(got) / elapsed.Seconds()
		}
	}
	if elapsed < RateSample {
		return
	}
	observed := float64(got) / elapsed.Seconds()
	if r.BodyTime == 0 && a.rate > 0 && got >= MinSize {
		observed = min(observed, a.rate)
	}
	if got < MinSize && elapsed < 2*RateSample {
		return
	}
	l := a.lane
	l.rate = blend(l.rate, max(1, observed), 2*SampleWeight)
	if n := l.node; n.speed > 0 && observed < n.speed && (a.slow || a.canceled || a.phaseTimeout) {
		n.speed = blend(n.speed, max(1, observed), SampleWeight)
	}
}

func (st *schedState) strikeNode(n *nodeScore) {
	wasHalfOpen := n.state == StateHalfOpen
	n.strike(st.now)
	if n.state == StateQuarantined && st.slowPrefixMemo(n) && (wasHalfOpen || n.isolations >= 2) {
		n.until = st.now.Add(min(MaxIsolation, Isolation*time.Duration(1<<min(15, n.isolations))))
	}
}

func (st *schedState) recordBody(a *schedAttempt, r attemptResult, redialed bool) {
	n := a.lane.node
	n.successes++
	n.connectionFailures = 0
	observed := a.rate
	elapsed := st.now.Sub(a.header) - a.paused
	if !a.pauseStarted.IsZero() {
		elapsed -= st.now.Sub(a.pauseStarted)
	}
	bytes := a.commit - max(a.lease.Span.Lo, a.skipUntil)
	if r.BodyTime > 0 {
		bytes, elapsed = r.Read-r.Drain, r.BodyTime
	}
	if bytes >= MinSize && elapsed >= RateSample/2 {
		observed = float64(bytes) / elapsed.Seconds()
	}
	if bytes < MinSize || (bytes < NearSize && elapsed < RateSample) {
		observed = 0
	}

	if observed > 0 {
		n.speed = blend(n.speed, observed, SampleWeight)
		if dt := st.now.Sub(a.started); dt > 0 {
			n.eff = blend(n.eff, float64(a.commit-a.lease.Span.Lo)/dt.Seconds(), SampleWeight)
		}
		ref := st.medianRate(n.key.Track, n)
		if !redialed && a.lane.Track == TrackTCPv4 && ref > 0 && observed < SlowRatio*ref && n.speed < ref/2 && (n.state == StateHalfOpen || n.state == StateDegraded || elapsed > 2*n.delay(st.tun, true, 90)) {
			st.strikeNode(n)
			return
		}
	}
	// A sub-sample crumb proves reachability only; it must not rehabilitate
	// a node that was demoted for throughput.
	if observed > 0 || n.state == StateCandidate {
		n.state = StateHealthy
		n.strikes = 0
		n.isolations = 0
	}
}

func (st *schedState) medianRate(tr TrackKind, skip *nodeScore) float64 {
	var rates []float64
	for _, n := range st.nodes {
		if n != skip && n.speed > 0 && n.state == StateHealthy && n.key.Track == tr {
			rates = append(rates, n.speed)
		}
	}
	if len(rates) == 0 {
		return 0
	}
	slices.Sort(rates)
	return rates[len(rates)/2]
}

func (st *schedState) otherTrack(track TrackKind) bool {
	for _, l := range st.lanes {
		if !l.retired && (track == TrackTCPv4) != (l.Track == TrackTCPv4) {
			return true
		}
	}
	return false
}
func (st *schedState) onlyNode(node *nodeScore) bool {
	for _, l := range st.lanes {
		if !l.retired && l.node != node {
			return false
		}
	}
	return true
}

type endpointView struct {
	IP       string        `json:"ip"`
	Track    TrackKind     `json:"track"`
	State    EndpointState `json:"state"`
	TTFB     float64       `json:"ewma_ttfb_ms"`
	Body     float64       `json:"ewma_body_mib_s"`
	Eff      float64       `json:"ewma_eff_mib_s"`
	WarmAge  float64       `json:"warm_age_s"`
	InFlight int           `json:"in_flight"`
	Reused   float64       `json:"reused_pct"`
	OK       uint64        `json:"ok_chunks"`
	Fail     uint64        `json:"fail_chunks"`
}

func (st *schedState) stats() map[string][]endpointView {
	out := map[string][]endpointView{string(TrackTCPv4): {}, string(TrackH3v4): {}, string(TrackH3v6): {}}
	seen := make(map[*nodeScore]bool)
	for _, l := range st.lanes {
		n := l.node
		if l.retired || seen[n] {
			continue
		}
		seen[n] = true
		age := 9999.0
		if !n.last.IsZero() {
			age = st.now.Sub(n.last).Seconds()
		}
		total := n.hot.count + n.cold.count
		reused := 0.0
		if total > 0 {
			reused = 100 * float64(n.reused) / float64(total)
		}
		out[string(l.Track)] = append(out[string(l.Track)], endpointView{IP: l.IP, Track: l.Track, State: n.state, TTFB: round1(float64(n.delay(st.tun, true, 50)) / float64(time.Millisecond)), Body: round2(n.speed / MiB), Eff: round2(n.eff / MiB), WarmAge: round1(age), InFlight: n.inflight, Reused: round1(reused), OK: n.successes, Fail: n.failures})
	}
	for _, rows := range out {
		slices.SortStableFunc(rows, func(a, b endpointView) int {
			if a.Eff > b.Eff {
				return -1
			}
			if a.Eff < b.Eff {
				return 1
			}
			return 0
		})
	}
	return out
}
