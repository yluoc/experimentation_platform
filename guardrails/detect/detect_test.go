package detect

import (
	"encoding/json"
	"math"
	"os"
	"testing"
)

type vectors struct {
	SRMConcentration float64 `json:"srm_concentration"`
	Rate             []struct {
		XT, NT, XC, NC, Tau float64
		Delta, Var, LogLR   *float64
	} `json:"rate"`
	SRM []struct {
		Counts, Weights []float64
		LogBF           float64 `json:"log_bf"`
	} `json:"srm"`
	Sequence []struct {
		Tau   float64
		Looks [][4]float64
		P     []float64
	} `json:"sequence"`
}

func (v *vectors) UnmarshalJSON(b []byte) error {
	type raw struct {
		SRMConcentration float64 `json:"srm_concentration"`
		Rate             []map[string]*float64
		SRM              []struct {
			Counts, Weights []float64
			LogBF           float64 `json:"log_bf"`
		}
		Sequence []struct {
			Tau   float64
			Looks [][4]float64
			P     []float64
		}
	}
	var r raw
	if err := json.Unmarshal(b, &r); err != nil {
		return err
	}
	v.SRMConcentration, v.SRM, v.Sequence = r.SRMConcentration, r.SRM, r.Sequence
	for _, m := range r.Rate {
		v.Rate = append(v.Rate, struct {
			XT, NT, XC, NC, Tau float64
			Delta, Var, LogLR   *float64
		}{*m["x_t"], *m["n_t"], *m["x_c"], *m["n_c"], *m["tau"], m["delta"], m["var"], m["log_lr"]})
	}
	return nil
}

func near(t *testing.T, what string, got float64, want *float64) {
	t.Helper()
	if want == nil {
		if !math.IsNaN(got) {
			t.Fatalf("%s: got %v, want NaN", what, got)
		}
		return
	}
	if d := math.Abs(got - *want); d > 1e-9*math.Max(1, math.Abs(*want)) {
		t.Fatalf("%s: got %.17g, want %.17g", what, got, *want)
	}
}

// TestGoldenVectors: the Go port reproduces analysis/stats/sequential.py.
func TestGoldenVectors(t *testing.T) {
	b, err := os.ReadFile("../../testdata/guardrail_vectors.json")
	if err != nil {
		t.Fatal(err)
	}
	var v vectors
	if err := json.Unmarshal(b, &v); err != nil {
		t.Fatal(err)
	}
	if v.SRMConcentration != SRMConcentration {
		t.Fatalf("concentration %v in vectors, %v in Go", v.SRMConcentration, SRMConcentration)
	}
	if len(v.Rate) < 100 || len(v.SRM) < 100 || len(v.Sequence) < 10 {
		t.Fatal("vector file too small")
	}
	for i, c := range v.Rate {
		d, va := ProportionDiff(c.XT, c.NT, c.XC, c.NC)
		near(t, "delta", d, c.Delta)
		near(t, "var", va, c.Var)
		near(t, "log_lr", RateLogLR(c.XT, c.NT, c.XC, c.NC, c.Tau), c.LogLR)
		_ = i
	}
	for _, c := range v.SRM {
		want := c.LogBF
		near(t, "log_bf", DMLogBF(c.Counts, c.Weights, SRMConcentration), &want)
	}
	for _, s := range v.Sequence {
		p := 1.0
		for i, l := range s.Looks {
			p = UpdateP(p, RateLogLR(l[0], l[1], l[2], l[3], s.Tau))
			want := s.P[i]
			near(t, "running p", p, &want)
		}
	}
}

func TestRules(t *testing.T) {
	if !RateTriggered(0.001, 0.01, 5000, 5000, 0.01, 0.002, 1000) ||
		RateTriggered(0.02, 0.01, 5000, 5000, 0.01, 0.002, 1000) ||
		RateTriggered(0.001, 0.001, 5000, 5000, 0.01, 0.002, 1000) ||
		RateTriggered(0.001, 0.01, 999, 5000, 0.01, 0.002, 1000) {
		t.Fatal("RateTriggered")
	}
	r := []float64{1.0, 1.6, 1.7, 1.8}
	ok := []bool{true, true, true, true}
	if !PersistentRatio(r, ok, 1.5, 3) || PersistentRatio(r, ok, 1.5, 4) {
		t.Fatal("PersistentRatio")
	}
	ok[2] = false
	if PersistentRatio(r, ok, 1.5, 3) {
		t.Fatal("a window without enough requests must break the run")
	}
	if !AbsoluteMax(60, 1000, 0.05, 500) || AbsoluteMax(50, 1000, 0.05, 500) || AbsoluteMax(400, 499, 0.05, 500) || AbsoluteMax(0, 0, 0.05, 0) {
		t.Fatal("AbsoluteMax")
	}
	p := DefaultIncident
	if !ControlDegraded(50, 1000, 100, 10000, p) || ControlDegraded(15, 1000, 100, 10000, p) ||
		ControlDegraded(3, 100, 100, 10000, p) || ControlDegraded(50, 1000, 10, 100, p) {
		t.Fatal("ControlDegraded")
	}
	p.Ceiling = 0.05
	if !ControlDegraded(80, 1000, 10, 100, p) {
		t.Fatal("ControlDegraded ceiling")
	}
	if UpdateP(0.5, math.NaN()) != 0.5 || UpdateP(1, 1e6) != 0 || RateTau(0) != DefaultRateTau || RateTau(0.002) != 0.01 {
		t.Fatal("helpers")
	}
	if !math.IsNaN(DMLogBF([]float64{1}, []float64{1}, 1)) {
		t.Fatal("DMLogBF with one variant")
	}
}
