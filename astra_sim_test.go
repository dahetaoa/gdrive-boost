package main

import (
	"testing"
	"time"
)

// Heterogeneous-lane model: persistent per-lane weights spanning ~20x, one
// poison IP, weighted share of a saturated line, TTFB tail. Reports only.
func astraSim(t *testing.T, tun Tunables, tcp, h3 int, capacity float64, size int64, mutate func(*sim)) (rate, zero float64, longest time.Duration, reqs float64, d *fakeSession) {
	tun.TCPHeader = 1150 * time.Millisecond
	tun.H3Header = 450 * time.Millisecond
	roster := simLanes(tcp, h3)
	for i := 0; i < tcp; i++ {
		roster[i].IP = roster[i%15].IP
	}
	s := newSim(t, tun, roster)
	s.state.lim = schedLimits{slots: 112, specs: 24, softTCP: 64, softH4: 16, softH6: 16}
	s.capacity = capacity
	weight := func(lane uint64) float64 {
		if lane <= uint64(tcp) && lane%15 == 1 {
			return .02 // poison IP
		}
		if lane <= uint64(tcp) && (lane%15 == 7 || lane%15 == 11) {
			return .15 // weak IPs
		}
		// persistent per-connection spread ~7x inside one IP
		return []float64{2.2, 1.4, 1, .7, .3}[(lane*7+lane/15)%5]
	}
	s.header = func(_ *sim, a *fakeAttempt) (time.Duration, resultKind, time.Duration) {
		d := tun.TCPHeader
		if a.track != TrackTCPv4 {
			d = tun.H3Header
		}
		d += time.Millisecond * time.Duration(a.lease.ID*37%250)
		if a.lease.ID%23 == 22 {
			d += 700 * time.Millisecond
		}
		return d, resultOK, 0
	}
	s.exact = true
	solo := func(a *fakeAttempt) float64 {
		w := weight(a.lease.Lane)
		if a.track != TrackTCPv4 {
			return 8 * MiB * w
		}
		return 24 * MiB * w
	}
	var lamAt time.Time
	var lam float64
	s.speed = func(s *sim, a *fakeAttempt) float64 {
		// Weighted water-filling: rate_i = min(solo_i, lam*w_i), sum = capacity.
		if !lamAt.Equal(s.now) {
			lamAt = s.now
			var ws, ss []float64
			for _, o := range s.attempts {
				if o.needsNetwork() {
					ws = append(ws, weight(o.lease.Lane))
					ss = append(ss, solo(o))
				}
			}
			lo, hi := 0.0, 1e12
			for range 60 {
				lam = (lo + hi) / 2
				var sum float64
				for i := range ws {
					sum += min(ss[i], lam*ws[i])
				}
				if sum > s.capacity {
					hi = lam
				} else {
					lo = lam
				}
			}
		}
		return min(solo(a), lam*weight(a.lease.Lane))
	}
	if mutate != nil {
		mutate(s)
	}
	s.open(1, size, false)
	for s.now.Sub(s.epoch) < 3*time.Second {
		s.tick()
	}
	start, startBytes, startReq := s.now, s.sessions[1].sent, len(s.startLog)
	var bins, empty int
	var gap time.Duration
	for s.now.Sub(start) < 120*time.Second && !s.sessions[1].closed {
		before := s.sessions[1].sent
		for range int((100 * time.Millisecond) / Check) {
			s.tick()
			if s.sessions[1].closed {
				break
			}
		}
		if s.sessions[1].closed {
			break
		}
		bins++
		if s.sessions[1].sent == before {
			empty++
			gap += 100 * time.Millisecond
			longest = max(longest, gap)
		} else {
			gap = 0
		}
	}
	d = s.sessions[1]
	el := s.now.Sub(start).Seconds()
	rate = float64(d.sent-startBytes) / MiB / el
	zero = 100 * float64(empty) / float64(max(1, bins))
	reqs = float64(len(s.startLog)-startReq) / el
	if !d.closed {
		t.Fatalf("did not finish: %+v", d.snapshot)
	}
	s.run(2 * time.Second)
	return
}

func TestAstraHeterogeneous(t *testing.T) {
	cases := []struct {
		name     string
		tcp, h3  int
		capacity float64
		size     int64
		mutate   func(*sim)
	}{
		{"line150", 60, 12, 150 * MiB, 2048 * MiB, nil},
		{"line150_tcp_only", 60, 0, 150 * MiB, 2048 * MiB, nil},
		{"line150_h3_only", 0, 32, 150 * MiB, 1024 * MiB, nil},
		{"line20", 60, 12, 20 * MiB, 256 * MiB, nil},
		{"line5", 60, 12, 5 * MiB, 64 * MiB, nil},
		{"client10", 60, 12, 150 * MiB, 256 * MiB, func(s *sim) {
			s.read = func(s *sim, _ uint64, d *fakeSession) int64 {
				return max(0, int64(s.now.Sub(s.epoch).Seconds()*10*MiB)-d.sent)
			}
		}},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			tun := defaults()
			rate, zero, longest, reqs, d := astraSim(t, tun, c.tcp, c.h3, c.capacity, c.size, c.mutate)
			t.Logf("%-18s rate %.1f MiB/s (cap %.0f) zero %.1f%% longest %s req/s %.1f splits %d takeovers %d hedges %d peakRes %d MiB", c.name, rate, c.capacity/MiB, zero, longest, reqs, d.snapshot.Splits, d.snapshot.Takeovers, d.snapshot.Hedges, d.snapshot.PeakResident/MiB)
		})
	}
	t.Run("conn_limited", func(t *testing.T) {
		rate, fb, idleTCP0, idleH30, peakReaders, maxPaused, reqRate := runConnectionLimitedSim(t)
		t.Logf("%-18s rate %.1f MiB/s (cap 150) fb %s req/s %.1f idleTCP0 %d idleH30 %d peakReaders %d maxPausedLt64 %d", "conn_limited", rate, fb, reqRate, idleTCP0, idleH30, peakReaders, maxPaused)
		if fb >= 550*time.Millisecond || idleTCP0 > 5 || idleH30 != 0 || maxPaused > 3 || peakReaders < 75 || rate < 95.0 {
			t.Fatalf("conn_limited regression: rate=%.2f fb=%s idleTCP@t0=%d idleH3@t0=%d peakReaders=%d maxPaused(<64M)=%d", rate, fb, idleTCP0, idleH30, peakReaders, maxPaused)
		}
	})
}
