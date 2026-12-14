package main

import (
	"math"
	"testing"
)

func TestParseRuleFallsBack(t *testing.T) {
	for _, p := range []string{"", "{}", "not json", `{"schema_version": 2, "rule": "x"}`,
		`{"schema_version": 1, "rule": "x", "uplift": 5}`, `{"schema_version": 1, "rule": "x", "surge_cap": 0.5}`} {
		if r, err := ParseRule(p); err == nil || r != DefaultRule {
			t.Errorf("payload %q: got %+v, %v; want the default rule and an error", p, r, err)
		}
	}
	r, err := ParseRule(`{"schema_version": 1, "rule": "demand_scaled", "uplift": 1.08}`)
	if err != nil || r.Uplift != 1.08 || r.BaseFare != DefaultRule.BaseFare || r.SurgeCap != DefaultRule.SurgeCap {
		t.Fatalf("valid payload: %+v %v (missing fields keep the defaults)", r, err)
	}
}

func TestPrice(t *testing.T) {
	r := DefaultRule
	if got := r.Price(10, 1.5); got != (3+16)*1.5 {
		t.Errorf("Price(10 km, 1.5) = %v", got)
	}
	if got := r.Price(10, 3); got != (3+16)*2 {
		t.Errorf("surge capped at 2: %v", got)
	}
	r.Uplift = 1.08
	if got := r.Price(10, 1.5); got != math.Round(19*1.5*1.08*100)/100 {
		t.Errorf("uplift: %v", got)
	}
}

// The demand model's population moments match TrueEffects (Monte Carlo with
// many riders; tolerances are several standard errors).
func TestTrueEffectsMatchSimulation(t *testing.T) {
	treat := DefaultRule
	treat.Rule, treat.Uplift = "demand_scaled", 1.08
	d := DefaultDemand
	type agg struct{ quotes, book, cancel, trips, fare float64 }
	sim := func(rule SurgeRule) agg {
		var a agg
		for i := 0; i < 400000; i++ {
			for _, q := range d.Rider(RiderRNG(99, i), rule) {
				a.quotes++
				if q.Booked {
					a.book++
					if q.Cancelled {
						a.cancel++
					} else {
						a.trips++
						a.fare += q.Fare
					}
				}
			}
		}
		return a
	}
	c, tr := sim(DefaultRule), sim(treat)
	want := d.TrueEffects(treat)
	n := 400000.0
	checks := []struct {
		name      string
		got, want float64
		tol       float64
	}{
		{"conversion abs", tr.book/tr.quotes - c.book/c.quotes, want.BookingConversionAbs, 0.002},
		{"fare per trip rel", (tr.fare/tr.trips)/(c.fare/c.trips) - 1, want.FarePerTripRel, 0.004},
		{"revenue per rider rel", (tr.fare/n)/(c.fare/n) - 1, want.RevenuePerRiderRel, 0.008},
		{"cancellation abs", tr.cancel/tr.book - c.cancel/c.book, want.CancellationRateAbs, 0.003},
		{"control conversion", c.book / c.quotes, baseConvMean, 0.002},
	}
	for _, k := range checks {
		if math.Abs(k.got-k.want) > k.tol {
			t.Errorf("%s: simulated %.5f, true %.5f (tol %.3f)", k.name, k.got, k.want, k.tol)
		}
	}
}
