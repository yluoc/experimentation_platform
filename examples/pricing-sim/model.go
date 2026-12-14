package main

import (
	"encoding/json"
	"fmt"
	"math"
	"math/rand/v2"
)

// SurgeRule is the variant payload of surge_rule_v1 (payload_json, schema
// version 1; docs/INTEGRATION_PRICING.md). The fare service prices a trip as
//
//	fare = (base_fare + per_km * km) * min(surge, surge_cap) * uplift
//
// where surge is the demand/supply multiplier the marketplace computes for the
// rider's area at quote time.
type SurgeRule struct {
	SchemaVersion int     `json:"schema_version"`
	Rule          string  `json:"rule"`
	BaseFare      float64 `json:"base_fare"`
	PerKm         float64 `json:"per_km"`
	SurgeCap      float64 `json:"surge_cap"`
	Uplift        float64 `json:"uplift"`
}

// DefaultRule is what the fare service charges when it has no config, the
// rider is not in the experiment, or the payload is unusable: today's
// production rule. No exposure is logged in those cases.
var DefaultRule = SurgeRule{SchemaVersion: 1, Rule: "baseline", BaseFare: 3.0, PerKm: 1.6, SurgeCap: 2.0, Uplift: 1.0}

// ParseRule reads a variant payload. Unknown schema versions and invalid
// values fall back to the default rule (reported as an error so the caller
// can count it); a pricing service must never fail a quote over config.
func ParseRule(payload string) (SurgeRule, error) {
	if payload == "" || payload == "{}" {
		return DefaultRule, fmt.Errorf("empty payload")
	}
	r := DefaultRule
	if err := json.Unmarshal([]byte(payload), &r); err != nil {
		return DefaultRule, err
	}
	switch {
	case r.SchemaVersion != 1:
		return DefaultRule, fmt.Errorf("schema_version %d not supported", r.SchemaVersion)
	case r.BaseFare < 0 || r.PerKm < 0 || r.SurgeCap < 1 || r.Uplift <= 0 || r.Uplift > 2:
		return DefaultRule, fmt.Errorf("rule %q: values out of range", r.Rule)
	}
	return r, nil
}

// Price is the fare for a trip of km kilometres at surge multiplier surge.
func (r SurgeRule) Price(km, surge float64) float64 {
	return math.Round((r.BaseFare+r.PerKm*km)*math.Min(surge, r.SurgeCap)*r.Uplift*100) / 100
}

// Demand is the simulated riders' behaviour: the ground truth the analysis
// must recover. It is part of the simulation, not of the config.
type Demand struct {
	// ConvShift is added to a rider's booking probability when the quote was
	// priced by a non-default rule (the true conversion effect, e.g. -0.02).
	ConvShift float64
	// CancelProb is the probability that a booking is cancelled (both arms).
	CancelProb float64
	// MeanQuotesMinus1 is the Poisson mean of a rider's quotes beyond the first.
	MeanQuotesMinus1 float64
}

// DefaultDemand: 30% mean booking conversion, -2 pp under the treatment rule,
// 8% cancellations, 2.5 quotes per rider on average.
var DefaultDemand = Demand{ConvShift: -0.02, CancelProb: 0.08, MeanQuotesMinus1: 1.5}

// baseConvMean is E[p] for p = 0.06 + 0.48 * Beta(4, 4): 0.30. p >= 0.06, so a
// shift down to -0.06 never clips at 0 and the true effect is exact.
const baseConvMean = 0.30

// Quote is one fare quote and what the rider did with it.
type Quote struct {
	Fare      float64
	Booked    bool
	Cancelled bool
}

// Rider draws one rider's quotes. rng is the rider's own stream, so a rider's
// draws do not depend on the order riders are simulated in. Every random
// number is drawn whether or not it is used, so both arms see the same draws.
func (d Demand) Rider(rng *rand.Rand, rule SurgeRule) []Quote {
	p := 0.06 + 0.48*beta44(rng)
	if rule.Rule != DefaultRule.Rule {
		p += d.ConvShift
	}
	n := 1 + poisson(rng, d.MeanQuotesMinus1)
	qs := make([]Quote, n)
	for i := range qs {
		km := math.Exp(math.Log(4) + 0.6*rng.NormFloat64())
		surge := 1 + rng.ExpFloat64()*0.25
		uBook, uCancel := rng.Float64(), rng.Float64()
		qs[i].Fare = rule.Price(km, surge)
		qs[i].Booked = uBook < p
		qs[i].Cancelled = qs[i].Booked && uCancel < d.CancelProb
	}
	return qs
}

// Truth is the population effect of the treatment rule under this demand
// model, as the analysis reports it (docs/INTEGRATION_PRICING.md).
type Truth struct {
	BookingConversionAbs float64 `json:"booking_conversion_abs"`
	FarePerTripRel       float64 `json:"fare_per_trip_rel"`
	RevenuePerRiderRel   float64 `json:"revenue_per_rider_rel"`
	CancellationRateAbs  float64 `json:"cancellation_rate_abs"`
}

// TrueEffects: quotes, fares and cancellations are independent of the booking
// probability, so
//
//	booking conversion  Σbook/Σquote         -> E[p]            : abs effect = ConvShift
//	fare per trip       Σfare/Σcompleted     -> E[fare]         : rel effect = uplift - 1
//	revenue per rider   mean Σfare           -> E[n] E[p] (1-c) E[fare]
//	                                                            : rel = (1 + ConvShift/E[p]) * uplift - 1
//	cancellation rate   Σcancel/Σbook        -> c               : abs effect = 0
func (d Demand) TrueEffects(treatment SurgeRule) Truth {
	u := treatment.Uplift / DefaultRule.Uplift
	return Truth{
		BookingConversionAbs: d.ConvShift,
		FarePerTripRel:       u - 1,
		RevenuePerRiderRel:   (1+d.ConvShift/baseConvMean)*u - 1,
		CancellationRateAbs:  0,
	}
}

// RiderRNG is rider i's random stream for a run seed. Seed and index go
// through SplitMix64 first: PCG states that differ only in their high 64 bits
// (rand.NewPCG(seed, i) for consecutive seeds) give correlated streams, which
// made the 200 "independent" calibration runs correlated (their spread was
// 5-14% smaller than the reported standard errors).
func RiderRNG(seed uint64, i int) *rand.Rand {
	a := splitmix64(seed ^ 0x9e3779b97f4a7c15*uint64(i+1))   //nolint:gosec // i >= 0
	return rand.New(rand.NewPCG(a, splitmix64(a^uint64(i)))) //nolint:gosec // seeded simulation
}

func splitmix64(x uint64) uint64 {
	x += 0x9e3779b97f4a7c15
	x = (x ^ (x >> 30)) * 0xbf58476d1ce4e5b9
	x = (x ^ (x >> 27)) * 0x94d049bb133111eb
	return x ^ (x >> 31)
}

// beta44 draws Beta(4, 4) as the 4th order statistic of 7 uniforms.
func beta44(rng *rand.Rand) float64 {
	var u [7]float64
	for i := range u {
		u[i] = rng.Float64()
	}
	// Partial selection: the 4th smallest.
	for i := 0; i < 4; i++ {
		m := i
		for j := i + 1; j < 7; j++ {
			if u[j] < u[m] {
				m = j
			}
		}
		u[i], u[m] = u[m], u[i]
	}
	return u[3]
}

// poisson by inversion (small means only).
func poisson(rng *rand.Rand, mean float64) int {
	l, k, p := math.Exp(-mean), 0, 1.0
	for {
		p *= rng.Float64()
		if p <= l {
			return k
		}
		k++
	}
}
