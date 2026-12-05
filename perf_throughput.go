package main

import (
	"math"
	"slices"
	"sync"
	"time"
)

const perfBucket = 100 * time.Millisecond

// Retain one hour for ramp and steady-state analysis. Report truncation explicitly.
const maxPerfBuckets = 36000

type throughputBuckets struct {
	mu    sync.Mutex
	bytes []int64
}

func (b *throughputBuckets) add(at time.Duration, n int64) {
	i := int(at / perfBucket)
	if i < 0 || i >= maxPerfBuckets {
		return
	}
	b.mu.Lock()
	if missing := i + 1 - len(b.bytes); missing > 0 {
		b.bytes = append(b.bytes, make([]int64, missing)...)
	}
	b.bytes[i] += n
	b.mu.Unlock()
}

type perfThroughput struct {
	CrefMiBs           float64  `json:"cref_mib_s"`
	CrefSource         string   `json:"cref_source"`
	SustainedT90S      *float64 `json:"sustained_t90_s"`
	SteadyZeroFraction *float64 `json:"steady_zero_fraction"`
	SteadyCV           *float64 `json:"steady_1s_cv"`
	FullBuckets        int      `json:"full_buckets"`
	SteadyBuckets      int      `json:"steady_buckets"`
	Truncated          bool     `json:"truncated,omitempty"`
}

func perfQuantile(vals []float64, q float64) float64 {
	if len(vals) == 0 {
		return 0
	}
	sorted := slices.Clone(vals)
	slices.Sort(sorted)
	return sorted[max(0, int(math.Ceil(q*float64(len(sorted))))-1)]
}

func (b *throughputBuckets) summary(elapsed time.Duration, cref float64) perfThroughput {
	n := min(int(elapsed/perfBucket), maxPerfBuckets)
	bytes := make([]int64, n)
	b.mu.Lock()
	copy(bytes, b.bytes)
	b.mu.Unlock()
	out := perfThroughput{FullBuckets: n, Truncated: elapsed >= (maxPerfBuckets+1)*perfBucket}
	secs := func(start, end int) []float64 {
		var rates []float64
		for i := start; i+10 <= end; i += 10 {
			var bytesPerSec int64
			for _, v := range bytes[i : i+10] {
				bytesPerSec += v
			}
			rates = append(rates, float64(bytesPerSec)/1048576)
		}
		return rates
	}
	t90 := func(ref float64) int {
		if ref <= 0 {
			return -1
		}
		var sum int64
		consecutive := 0
		for i, v := range bytes {
			sum += v
			if i >= 5 {
				sum -= bytes[i-5]
			}
			if i >= 4 && float64(sum)/(MiB/2) >= .9*ref {
				consecutive++
				if consecutive == 3 {
					return i - 1
				} // End of the first window of three.
			} else {
				consecutive = 0
			}
		}
		return -1
	}
	if cref > 0 {
		out.CrefSource = "configured_line_rate"
	} else {
		out.CrefSource = "download_steady_median"
		all := secs(0, n)
		cref = perfQuantile(all[len(all)/2:], .5)
		for range 6 {
			start := t90(cref)
			if start < 0 {
				break
			}
			ref := perfQuantile(secs(start, n), .5)
			if ref <= 0 {
				break
			}
			diff := math.Abs(ref-cref) / cref
			cref = ref
			if diff < .005 {
				break
			}
		}
	}
	out.CrefMiBs = round3(cref)
	start := t90(cref)
	if start < 0 {
		return out
	}
	t := float64(start) / 10
	out.SustainedT90S = &t
	out.SteadyBuckets = n - start
	if out.SteadyBuckets > 0 {
		zero := 0
		for _, v := range bytes[start:] {
			if v == 0 {
				zero++
			}
		}
		fraction := float64(zero) / float64(out.SteadyBuckets)
		out.SteadyZeroFraction = &fraction
	}
	rates := secs(start, n)
	if len(rates) >= 2 {
		var sum, variance float64
		for _, r := range rates {
			sum += r
		}
		mean := sum / float64(len(rates))
		if mean > 0 {
			for _, r := range rates {
				variance += (r - mean) * (r - mean)
			}
			cv := math.Sqrt(variance/float64(len(rates))) / mean
			out.SteadyCV = &cv
		}
	}
	return out
}
