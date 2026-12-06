package hist

import (
	"math"
	"math/rand/v2"
	"slices"
	"testing"
)

func TestQuantileWithinTwoPercent(t *testing.T) {
	if math.Abs(logG-math.Log(Growth)) > 1e-15 {
		t.Fatal("logG constant")
	}
	r := rand.New(rand.NewPCG(1, 2))
	var h H
	xs := make([]float64, 100000)
	for i := range xs {
		xs[i] = math.Exp(4 + 0.6*r.NormFloat64()) // lognormal, median ~55 ms
		h.Add(xs[i], 1)
	}
	slices.Sort(xs)
	for _, q := range []float64{0.5, 0.9, 0.99, 0.999} {
		want := xs[int(math.Ceil(q*float64(len(xs))))-1]
		if got := h.Quantile(q); math.Abs(got/want-1) > 0.021 {
			t.Fatalf("q%.3f: got %.2f want %.2f", q, got, want)
		}
	}
}

func TestMergeIsSum(t *testing.T) {
	var a, b, all H
	for i := range 1000 {
		v := float64(i%300) + 0.5
		all.Add(v, 1)
		if i%2 == 0 {
			a.Add(v, 1)
		} else {
			b.Add(v, 1)
		}
	}
	a.Merge(&b)
	a.Merge(nil)
	if a.N != all.N || a.Quantile(0.99) != all.Quantile(0.99) {
		t.Fatal("merge")
	}
	var e H
	if !math.IsNaN(e.Quantile(0.5)) {
		t.Fatal("empty")
	}
	e.Add(-3, 1)
	e.Add(1e12, 1)
	if e.N != 2 || e.Counts[0] != 1 || e.Counts[Buckets-1] != 1 {
		t.Fatal("clamping")
	}
}
