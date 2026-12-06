// Package detect holds the pure detection rules of the guardrail job. It is
// a port of analysis/stats/sequential.py (the reference); TestGoldenVectors
// checks it against testdata/guardrail_vectors.json generated from Python.
// See that module's docstring for the statistics.
package detect

import "math"

const (
	// RateTauFactor sets τ: τ for rate checks is RateTauFactor × threshold (D54).
	RateTauFactor = 5.0
	// DefaultRateTau is τ when a rate check has threshold 0.
	DefaultRateTau = 0.01
	// SRMConcentration is the prior strength: Dirichlet prior α_k = SRMConcentration · θ0_k (D54).
	SRMConcentration = 1000.0
)

// ProportionDiff returns Δ̂ = x_t/n_t − x_c/n_c and its pooled variance
// p̂(1−p̂)(1/n_t + 1/n_c); NaN when undefined.
func ProportionDiff(xt, nt, xc, nc float64) (delta, variance float64) {
	if nt <= 0 || nc <= 0 {
		return math.NaN(), math.NaN()
	}
	p := (xt + xc) / (nt + nc)
	return xt/nt - xc/nc, p * (1 - p) * (1/nt + 1/nc)
}

// LogMixtureLR is the normal-mixture mSPRT log likelihood ratio
// ½ log(V/(V+τ²)) + τ²Δ̂²/(2V(V+τ²)) (analysis/stats/msprt.py).
func LogMixtureLR(delta, v, tau2 float64) float64 {
	if !(v > 0) || !(tau2 > 0) || math.IsNaN(delta) || math.IsInf(delta, 0) {
		return math.NaN()
	}
	return 0.5*math.Log(v/(v+tau2)) + tau2*delta*delta/(2*v*(v+tau2))
}

// RateLogLR is the mSPRT log LR on a difference in proportions.
func RateLogLR(xt, nt, xc, nc, tau float64) float64 {
	d, v := ProportionDiff(xt, nt, xc, nc)
	if math.IsNaN(d) {
		return math.NaN()
	}
	return LogMixtureLR(d, v, tau*tau)
}

// RateTau is τ for a rate check with the given threshold.
func RateTau(threshold float64) float64 {
	if threshold > 0 {
		return RateTauFactor * threshold
	}
	return DefaultRateTau
}

// UpdateP is the always-valid p-value update p_t = min(p_{t−1}, 1, 1/Λ_t);
// a NaN look keeps p_{t−1}.
func UpdateP(prev, logLR float64) float64 {
	if math.IsNaN(logLR) {
		return prev
	}
	p := 0.0
	if logLR < 700 {
		p = math.Exp(-logLR)
	}
	return min(prev, 1, p)
}

// RateTriggered reports always-valid p < α, effect > threshold, ≥ minSample requests per arm.
func RateTriggered(pAV, delta, nt, nc, alpha, threshold, minSample float64) bool {
	return nt >= minSample && nc >= minSample && pAV < alpha && delta > threshold
}

func lgamma(x float64) float64 {
	v, _ := math.Lgamma(x)
	return v
}

// DMLogBF is the log Bayes factor of the Dirichlet-multinomial SRM test
// (Lindon & Malek, NeurIPS 2022) of counts against split weights, with prior
// α_k = concentration · θ0_k. It returns NaN for fewer than two variants.
func DMLogBF(counts, weights []float64, concentration float64) float64 {
	if len(counts) != len(weights) || len(counts) < 2 {
		return math.NaN()
	}
	tw := 0.0
	for _, w := range weights {
		tw += w
	}
	sa, n := 0.0, 0.0
	for i := range counts {
		sa += concentration * weights[i] / tw
		n += counts[i]
	}
	out := lgamma(sa) - lgamma(sa+n)
	for i, x := range counts {
		th := weights[i] / tw
		a := concentration * th
		out += lgamma(a+x) - lgamma(a)
		if x > 0 {
			out -= x * math.Log(th)
		}
	}
	return out
}

// PersistentRatio reports that the last `windows` ratios all exist (ok) and exceed threshold.
func PersistentRatio(ratios []float64, ok []bool, threshold float64, windows int) bool {
	if windows < 1 || len(ratios) < windows {
		return false
	}
	for i := len(ratios) - windows; i < len(ratios); i++ {
		if !ok[i] || !(ratios[i] > threshold) {
			return false
		}
	}
	return true
}

// AbsoluteMax reports errors/requests > threshold with ≥ max(minSample, 1) requests.
func AbsoluteMax(errors, requests, threshold, minSample float64) bool {
	return requests >= max(minSample, 1) && errors/requests > threshold
}

// IncidentParams configures ControlDegraded.
type IncidentParams struct {
	Factor      float64 // 2
	MinIncrease float64 // 0.01
	MinSample   float64 // 500
	Ceiling     float64 // +Inf, or the absolute-max threshold
}

// DefaultIncident are the incident-guard defaults.
var DefaultIncident = IncidentParams{Factor: 2, MinIncrease: 0.01, MinSample: 500, Ceiling: math.Inf(1)}

// ControlDegraded is the incident guard: control's recent rate is well above
// its own trailing baseline, or above the hard ceiling itself.
func ControlDegraded(recentX, recentN, baseX, baseN float64, p IncidentParams) bool {
	if recentN < p.MinSample {
		return false
	}
	r := recentX / recentN
	if r > p.Ceiling {
		return true
	}
	if baseN < p.MinSample {
		return false
	}
	b := baseX / baseN
	return r > p.Factor*b && r-b > p.MinIncrease
}
