// Package stattest holds the small amount of statistics the Go tests need
// (chi-square p-values). It is checked against scipy.stats.chi2.sf in
// chi2_test.go, using values from testdata/chi2_sf_reference.json.
package stattest

import "math"

// ChiSquareSF returns P(X > x) for X ~ chi-square(df), i.e. the p-value of a
// chi-square statistic x with df degrees of freedom.
func ChiSquareSF(x float64, df int) float64 {
	if x <= 0 {
		return 1
	}
	return gammaQ(float64(df)/2, x/2)
}

// ChiSquareGOF returns the chi-square goodness-of-fit statistic of observed
// counts against expected counts, and its p-value with len(obs)-1 df.
func ChiSquareGOF(obs []int, expected []float64) (stat, p float64) {
	for i, o := range obs {
		d := float64(o) - expected[i]
		stat += d * d / expected[i]
	}
	return stat, ChiSquareSF(stat, len(obs)-1)
}

// ChiSquareIndependence2x2 tests independence in a 2x2 contingency table
// (no continuity correction), returning the statistic and p-value (df = 1).
func ChiSquareIndependence2x2(t [2][2]int) (stat, p float64) {
	var rows, cols [2]float64
	n := 0.0
	for i := 0; i < 2; i++ {
		for j := 0; j < 2; j++ {
			v := float64(t[i][j])
			rows[i] += v
			cols[j] += v
			n += v
		}
	}
	for i := 0; i < 2; i++ {
		for j := 0; j < 2; j++ {
			e := rows[i] * cols[j] / n
			d := float64(t[i][j]) - e
			stat += d * d / e
		}
	}
	return stat, ChiSquareSF(stat, 1)
}

// gammaQ is the regularized upper incomplete gamma function Q(a, x)
// (Numerical Recipes 3rd ed. §6.2: series for x < a+1, else continued fraction).
func gammaQ(a, x float64) float64 {
	lg, _ := math.Lgamma(a)
	if x < a+1 {
		// P(a,x) by series; Q = 1 - P.
		sum, del, ap := 1/a, 1/a, a
		for i := 0; i < 1_000_000; i++ {
			ap++
			del *= x / ap
			sum += del
			if math.Abs(del) < math.Abs(sum)*1e-16 {
				break
			}
		}
		return 1 - sum*math.Exp(-x+a*math.Log(x)-lg)
	}
	// Q(a,x) by modified Lentz continued fraction.
	const tiny = 1e-300
	b := x + 1 - a
	c := 1 / tiny
	d := 1 / b
	h := d
	for i := 1; i < 1_000_000; i++ {
		an := -float64(i) * (float64(i) - a)
		b += 2
		d = an*d + b
		if math.Abs(d) < tiny {
			d = tiny
		}
		c = b + an/c
		if math.Abs(c) < tiny {
			c = tiny
		}
		d = 1 / d
		del := d * c
		h *= del
		if math.Abs(del-1) < 1e-16 {
			break
		}
	}
	return math.Exp(-x+a*math.Log(x)-lg) * h
}
