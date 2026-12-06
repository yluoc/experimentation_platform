// Package hist is a fixed log-bucket histogram for latency percentiles.
// Bucket i covers [Min·Growth^i, Min·Growth^(i+1)); values below Min go to
// bucket 0 and above the top to the last bucket. With Growth 1.04 a quantile
// is reported to within ±2% (the bucket's geometric midpoint). Histograms
// with the same layout merge by adding counts, so per-minute windows and
// cumulative state are exact sums of each other (unlike a t-digest).
package hist

import "math"

// Bucket layout: bucket i covers [Min·Growth^i, Min·Growth^(i+1)).
const (
	Min     = 0.1                 // ms
	Growth  = 1.04                // bucket width ratio
	Buckets = 400                 // 0.1 ms .. 0.1·1.04^400 ≈ 6.5e5 s
	logG    = 0.03922071315328133 // math.Log(Growth)
)

// H is a histogram. The zero value is empty and ready to use.
type H struct {
	Counts map[int16]int64 // sparse: latencies cluster in a few dozen buckets
	N      int64
}

func index(v float64) int16 {
	if !(v > Min) {
		return 0
	}
	i := int(math.Log(v/Min) / logG)
	if i >= Buckets {
		i = Buckets - 1
	}
	return int16(i)
}

// Add records value v (ms) n times.
func (h *H) Add(v float64, n int64) {
	if h.Counts == nil {
		h.Counts = make(map[int16]int64, 16)
	}
	h.Counts[index(v)] += n
	h.N += n
}

// Merge adds o into h.
func (h *H) Merge(o *H) {
	if o == nil || o.N == 0 {
		return
	}
	if h.Counts == nil {
		h.Counts = make(map[int16]int64, len(o.Counts))
	}
	for k, c := range o.Counts {
		h.Counts[k] += c
	}
	h.N += o.N
}

// Quantile returns the q-quantile (nearest rank) as its bucket's geometric
// midpoint; NaN if empty.
func (h *H) Quantile(q float64) float64 {
	if h == nil || h.N == 0 {
		return math.NaN()
	}
	rank := int64(math.Ceil(q * float64(h.N)))
	if rank < 1 {
		rank = 1
	}
	var cum int64
	for i := int16(0); i < Buckets; i++ {
		cum += h.Counts[i]
		if cum >= rank {
			return Min * math.Exp((float64(i)+0.5)*logG)
		}
	}
	return math.NaN()
}
