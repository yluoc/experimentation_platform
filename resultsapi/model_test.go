package resultsapi

import (
	"encoding/json"
	"math"
	"testing"
	"time"
)

func n(v float64) Num     { return Num{V: v, Valid: true} }
func sp(s string) *string { return &s }

func TestNumJSON(t *testing.T) {
	b, err := json.Marshal([]Num{n(1.5), {}, n(math.NaN()), n(math.Inf(1))})
	if err != nil || string(b) != "[1.5,null,null,null]" {
		t.Fatalf("got %s %v", b, err)
	}
	var back []Num
	if err := json.Unmarshal(b, &back); err != nil || !back[0].Valid || back[1].Valid {
		t.Fatalf("round trip: %+v %v", back, err)
	}
	nan := math.NaN()
	if num(&nan).Valid || num(nil).Valid {
		t.Fatal("NaN and nil must be invalid")
	}
}

func TestDecisionEffect(t *testing.T) {
	r := Row{RelEffect: n(0.01), RelCILow: n(-0.01), RelCIHigh: n(0.03), PValue: n(0.3),
		CupedRelEffect: n(0.012), CupedRelCILow: n(0.002), CupedRelCIHigh: n(0.022), CupedPValue: n(0.02)}
	if e := r.DecisionEffect(); e.Basis != "raw" || e.Direction != "neutral" {
		t.Fatalf("no decision_basis -> raw: %+v", e)
	}
	r.DecisionBasis = sp("cuped")
	if e := r.DecisionEffect(); e.Basis != "cuped" || e.Direction != "positive" || e.PValue.V != 0.02 {
		t.Fatalf("cuped: %+v", e)
	}
	r.CupedRelEffect = Num{} // ratio metric: no CUPED columns
	if e := r.DecisionEffect(); e.Basis != "raw" {
		t.Fatalf("missing cuped columns -> raw: %+v", e)
	}
	r.DecisionBasis = sp("raw")
	r.RelCILow, r.RelCIHigh = n(-0.05), n(-0.01)
	if e := r.DecisionEffect(); e.Direction != "negative" {
		t.Fatalf("negative: %+v", e)
	}
}

func TestTrustOf(t *testing.T) {
	trusted, untrusted := sp("trusted"), sp("untrusted")
	cases := []struct {
		name    string
		rows    []Row
		status  string
		reasons int
	}{
		{"no rows", nil, TrustNoResults, 0},
		{"all trusted", []Row{{TrustStatus: trusted}, {TrustStatus: trusted}}, TrustTrusted, 0},
		{"one unchecked", []Row{{TrustStatus: trusted}, {}}, TrustPending, 0},
		{"pipeline says untrusted", []Row{{TrustStatus: untrusted, UntrustedReasons: []string{"srm"}}, {TrustStatus: untrusted, UntrustedReasons: []string{"srm"}}}, TrustUntrusted, 1},
		// Loaded by the CLI (no pipeline checks yet) but the analysis flagged SRM.
		{"srm flag before checks", []Row{{SRMFlag: true}}, TrustUntrusted, 1},
	}
	for _, c := range cases {
		got := TrustOf(c.rows)
		if got.Status != c.status || len(got.Reasons) != c.reasons {
			t.Errorf("%s: %+v, want %s with %d reason(s)", c.name, got, c.status, c.reasons)
		}
	}
	got := TrustOf([]Row{{SRMPValue: n(0.2)}, {SRMPValue: n(1e-9), SRMFlag: true}})
	if !got.SRMFlag || got.SRMPValue.V != 1e-9 {
		t.Fatalf("srm summary: %+v", got)
	}
}

func ts(s string) *time.Time {
	t, err := time.Parse(time.RFC3339, s)
	if err != nil {
		panic(err)
	}
	return &t
}

func dt(s string) *Date {
	t, _ := time.Parse(time.DateOnly, s)
	return &Date{t}
}

func TestFreshnessOf(t *testing.T) {
	start := ts("2026-11-16T00:00:00Z")
	grace := 6 * time.Hour
	cases := []struct {
		name          string
		started, stop *time.Time
		latest        *Date
		now           string
		expected      string // "" = no expectation
		lag           int
		stale         bool
	}{
		{"running, fresh", start, nil, dt("2026-11-20"), "2026-11-21T07:00:00Z", "2026-11-20", 0, false},
		// 05:00: inside the grace period, yesterday's run may not have finished.
		{"running, before grace", start, nil, dt("2026-11-19"), "2026-11-21T05:00:00Z", "2026-11-19", 0, false},
		{"running, two days behind", start, nil, dt("2026-11-18"), "2026-11-21T07:00:00Z", "2026-11-20", 2, true},
		{"stopped: capped at the last day", start, ts("2026-11-30T00:00:00Z"), dt("2026-11-29"), "2026-12-05T12:00:00Z", "2026-11-29", 0, false},
		{"stopped mid-day", start, ts("2026-11-30T12:00:00Z"), dt("2026-11-29"), "2026-12-05T12:00:00Z", "2026-11-30", 1, true},
		{"started today: nothing due", ts("2026-11-21T03:00:00Z"), nil, nil, "2026-11-21T09:00:00Z", "", 0, false},
		{"started, no results at all", start, nil, nil, "2026-11-18T07:00:00Z", "2026-11-17", 2, true},
		{"draft", nil, nil, nil, "2026-11-18T07:00:00Z", "", 0, false},
	}
	for _, c := range cases {
		f := FreshnessOf(c.started, c.stop, c.latest, *ts(c.now), grace)
		exp := ""
		if f.ExpectedAsOf != nil {
			exp = f.ExpectedAsOf.Format(time.DateOnly)
		}
		if exp != c.expected || f.LagDays != c.lag || f.Stale != c.stale {
			t.Errorf("%s: expected %q lag %d stale %v; want %q %d %v", c.name, exp, f.LagDays, f.Stale, c.expected, c.lag, c.stale)
		}
	}
}

func TestDaysRunning(t *testing.T) {
	start := ts("2026-11-16T00:00:00Z")
	if d := DaysRunning(start, ts("2026-11-30T00:00:00Z"), *ts("2026-12-05T00:00:00Z")); d != 14 {
		t.Errorf("stopped: %d", d)
	}
	if d := DaysRunning(start, nil, *ts("2026-11-18T01:00:00Z")); d != 3 {
		t.Errorf("running: %d", d)
	}
	if d := DaysRunning(nil, nil, *ts("2026-11-18T01:00:00Z")); d != 0 {
		t.Errorf("draft: %d", d)
	}
}

func TestExposureDays(t *testing.T) {
	in := []ExposureDay{
		{AsOf: *dt("2026-11-16"), Variant: "control", Units: 100},
		{AsOf: *dt("2026-11-16"), Variant: "treatment", Units: 100},
		{AsOf: *dt("2026-11-17"), Variant: "control", Units: 150},
		{AsOf: *dt("2026-11-17"), Variant: "treatment", Units: 130},
	}
	out := exposureDays(in)
	if out[2].NewUnits != 50 || out[3].NewUnits != 30 {
		t.Fatalf("new units: %+v", out)
	}
	if math.Abs(out[3].DayShare.V-30.0/80) > 1e-12 || math.Abs(out[3].Share.V-130.0/280) > 1e-12 {
		t.Fatalf("shares: %+v", out[3])
	}
}

func TestVerdict(t *testing.T) {
	higher, lower, neutral := HigherIsBetter, LowerIsBetter, "neutral"
	for _, c := range []struct {
		sign string
		dir  *string
		want string
	}{
		{"positive", &higher, "good"}, {"negative", &higher, "bad"},
		{"positive", &lower, "bad"}, {"negative", &lower, "good"},
		{"positive", &neutral, "changed"}, {"negative", nil, "changed"},
		{"neutral", &higher, "inconclusive"}, {"neutral", nil, "inconclusive"},
	} {
		if got := verdict(c.sign, c.dir); got != c.want {
			t.Errorf("verdict(%s, %v) = %s, want %s", c.sign, c.dir, got, c.want)
		}
	}
}
