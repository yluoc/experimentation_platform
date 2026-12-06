package main

import (
	"math"
	"math/rand/v2"
	"testing"
)

func TestBinomialMoments(t *testing.T) {
	r := rand.New(rand.NewPCG(1, 1))
	for _, c := range []struct {
		n int64
		p float64
	}{{3000, 0.01}, {400, 0.5}, {3000, 0.0005}, {50, 0.9}} {
		const k = 20000
		s, s2 := 0.0, 0.0
		for range k {
			x := float64(binomial(r, c.n, c.p))
			s += x
			s2 += x * x
		}
		m, v := s/k, s2/k-(s/k)*(s/k)
		em, ev := float64(c.n)*c.p, float64(c.n)*c.p*(1-c.p)
		if math.Abs(m-em) > 4*math.Sqrt(ev/k) || math.Abs(v/ev-1) > 0.05 {
			t.Fatalf("n=%d p=%v: mean %v (want %v) var %v (want %v)", c.n, c.p, m, em, v, ev)
		}
	}
}

func TestPoissonCI(t *testing.T) {
	// Garwood intervals: k=0 -> [0, 3.689]; k=10 -> [4.795, 18.39].
	lo, hi := poissonCI(0)
	if lo != 0 || math.Abs(hi-3.6889) > 1e-3 {
		t.Fatal(lo, hi)
	}
	lo, hi = poissonCI(10)
	if math.Abs(lo-4.7954) > 1e-3 || math.Abs(hi-18.3904) > 1e-3 {
		t.Fatal(lo, hi)
	}
}
