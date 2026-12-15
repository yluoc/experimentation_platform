package resultsapi

import (
	"encoding/json"
	"math"
	"sort"
	"time"
)

// Num is a nullable float that encodes NaN and ±Inf as null (JSON has no
// representation for them; the analysis writes NaN for undefined statistics).
type Num struct {
	V     float64
	Valid bool
}

// MarshalJSON implements json.Marshaler.
func (n Num) MarshalJSON() ([]byte, error) {
	if !n.Valid || math.IsNaN(n.V) || math.IsInf(n.V, 0) {
		return []byte("null"), nil
	}
	return json.Marshal(n.V)
}

// UnmarshalJSON implements json.Unmarshaler (used by tests and clients).
func (n *Num) UnmarshalJSON(b []byte) error {
	if string(b) == "null" {
		*n = Num{}
		return nil
	}
	n.Valid = true
	return json.Unmarshal(b, &n.V)
}

func num(p *float64) Num {
	if p == nil || math.IsNaN(*p) || math.IsInf(*p, 0) {
		return Num{}
	}
	return Num{V: *p, Valid: true}
}

// Date is a calendar day, encoded as "YYYY-MM-DD".
type Date struct{ time.Time }

// MarshalJSON implements json.Marshaler.
func (d Date) MarshalJSON() ([]byte, error) { return json.Marshal(d.Format(time.DateOnly)) }

// UnmarshalJSON implements json.Unmarshaler.
func (d *Date) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	t, err := time.Parse(time.DateOnly, s)
	d.Time = t
	return err
}

func day(t time.Time) Date {
	t = t.UTC()
	return Date{time.Date(t.Year(), t.Month(), t.Day(), 0, 0, 0, 0, time.UTC)}
}

// Row is one row of the results table: one (variant, metric) at one as-of date.
// Effect columns are null for the control row. See docs/DESIGN.md §9.
type Row struct {
	AsOf             Date      `json:"as_of"`
	Variant          string    `json:"variant"`
	IsControl        bool      `json:"is_control"`
	Metric           string    `json:"metric"`
	MetricKind       string    `json:"metric_kind"`
	MetricRole       string    `json:"metric_role"`
	N                int64     `json:"n"`
	Mean             Num       `json:"mean"`
	ControlN         *int64    `json:"control_n"`
	ControlMean      Num       `json:"control_mean"`
	AbsEffect        Num       `json:"abs_effect"`
	AbsCILow         Num       `json:"abs_ci_low"`
	AbsCIHigh        Num       `json:"abs_ci_high"`
	RelEffect        Num       `json:"rel_effect"`
	RelCILow         Num       `json:"rel_ci_low"`
	RelCIHigh        Num       `json:"rel_ci_high"`
	PValue           Num       `json:"p_value"`
	CupedMean        Num       `json:"cuped_mean"`
	CupedControlMean Num       `json:"cuped_control_mean"`
	CupedAbsEffect   Num       `json:"cuped_abs_effect"`
	CupedAbsCILow    Num       `json:"cuped_abs_ci_low"`
	CupedAbsCIHigh   Num       `json:"cuped_abs_ci_high"`
	CupedRelEffect   Num       `json:"cuped_rel_effect"`
	CupedRelCILow    Num       `json:"cuped_rel_ci_low"`
	CupedRelCIHigh   Num       `json:"cuped_rel_ci_high"`
	CupedPValue      Num       `json:"cuped_p_value"`
	VarianceReduct   Num       `json:"variance_reduction"`
	DecisionBasis    *string   `json:"decision_basis"`
	PValueBH         Num       `json:"p_value_bh"`
	AlwaysValidP     Num       `json:"always_valid_p"`
	SRMPValue        Num       `json:"srm_p_value"`
	SRMFlag          bool      `json:"srm_flag"`
	GuardrailStatus  *string   `json:"guardrail_status"`
	NMultiVariant    int64     `json:"n_multi_variant"`
	NNoPre           int64     `json:"n_no_pre"`
	Alpha            float64   `json:"alpha"`
	TrustStatus      *string   `json:"trust_status"`
	UntrustedReasons []string  `json:"untrusted_reasons"`
	ComputedAt       time.Time `json:"computed_at"`
	// Phase 15 (migration 0007). MetricDirection is the metric's good direction
	// from metric_catalog (higher_is_better, lower_is_better, neutral; null if
	// the catalogue has no row). Verdict is DecisionEffect().Verdict. The
	// provenance fields say which code and run wrote the row (null before 0007).
	MetricDirection  *string `json:"metric_direction"`
	Verdict          string  `json:"verdict"`
	Engine           *string `json:"engine"`
	EngineVersion    *string `json:"engine_version"`
	SQLVersion       *string `json:"sql_version"`
	RunDate          *Date   `json:"run_date"`
	InputFingerprint *string `json:"input_fingerprint"`
}

// Effect is the comparison the decision uses: CUPED-adjusted when the
// analysis chose it (decision_basis = 'cuped'), raw otherwise.
type Effect struct {
	Basis     string `json:"basis"`
	RelEffect Num    `json:"rel_effect"`
	RelCILow  Num    `json:"rel_ci_low"`
	RelCIHigh Num    `json:"rel_ci_high"`
	PValue    Num    `json:"p_value"`
	// Direction: "positive" / "negative" if the (1-alpha) CI excludes 0,
	// otherwise "neutral". The sign only; Verdict adds the metric's direction.
	Direction string `json:"direction"`
	// Verdict: "good" or "bad" when the CI excludes 0 and the metric has a
	// good direction, "changed" when it excludes 0 for a neutral metric (or one
	// with no catalogue row), "inconclusive" when the CI includes 0.
	Verdict string `json:"verdict"`
}

// DecisionEffect returns the effect the decision is based on.
func (r Row) DecisionEffect() Effect {
	e := Effect{Basis: "raw", RelEffect: r.RelEffect, RelCILow: r.RelCILow, RelCIHigh: r.RelCIHigh, PValue: r.PValue}
	if r.DecisionBasis != nil && *r.DecisionBasis == "cuped" && r.CupedRelEffect.Valid {
		e = Effect{Basis: "cuped", RelEffect: r.CupedRelEffect, RelCILow: r.CupedRelCILow, RelCIHigh: r.CupedRelCIHigh, PValue: r.CupedPValue}
	}
	e.Direction = direction(e.RelCILow, e.RelCIHigh)
	e.Verdict = verdict(e.Direction, r.MetricDirection)
	return e
}

// Metric directions (metric_catalog.direction, analysis/metrics.py).
const (
	HigherIsBetter = "higher_is_better"
	LowerIsBetter  = "lower_is_better"
)

func verdict(sign string, metricDirection *string) string {
	if sign == "neutral" {
		return "inconclusive"
	}
	dir := ""
	if metricDirection != nil {
		dir = *metricDirection
	}
	switch {
	case dir == HigherIsBetter && sign == "positive", dir == LowerIsBetter && sign == "negative":
		return "good"
	case dir == HigherIsBetter, dir == LowerIsBetter:
		return "bad"
	default:
		return "changed"
	}
}

// PipelineRun is a pipeline_runs row (migration 0006).
type PipelineRun struct {
	RunDate          Date       `json:"run_date"`
	Status           string     `json:"status"` // running, success, failed
	Trigger          string     `json:"trigger"`
	RunID            string     `json:"run_id"`
	Engine           string     `json:"engine"`
	InputFingerprint string     `json:"input_fingerprint"`
	StartedAt        time.Time  `json:"started_at"`
	FinishedAt       *time.Time `json:"finished_at"`
	Error            string     `json:"error,omitempty"`
}

// Provenance is the "how this was computed" block of a results response.
type Provenance struct {
	// The results' as-of window: the first and the requested as-of date.
	WindowStart *Date `json:"window_start"`
	WindowEnd   *Date `json:"window_end"`
	// From the rows (all rows of one as-of date are written by one load).
	RunDate          *Date   `json:"run_date"`
	Engine           *string `json:"engine"`
	EngineVersion    *string `json:"engine_version"`
	SQLVersion       *string `json:"sql_version"`
	InputFingerprint *string `json:"input_fingerprint"`
	// ProducedBy is the pipeline run that wrote the rows (null when they were
	// loaded by the analysis CLI); LastRun the newest pipeline run of any date.
	ProducedBy *PipelineRun `json:"produced_by"`
	LastRun    *PipelineRun `json:"last_run"`
	SQLFiles   string       `json:"sql_files"` // where the SQL stages live
}

// provenanceOf fills the row-derived fields: from the newest-written row.
func provenanceOf(rows []Row, dates []Date) Provenance {
	p := Provenance{}
	if len(dates) > 0 {
		p.WindowStart = &dates[0]
	}
	var last *Row
	for i := range rows {
		if last == nil || rows[i].ComputedAt.After(last.ComputedAt) {
			last = &rows[i]
		}
	}
	if last != nil {
		p.RunDate, p.Engine, p.EngineVersion = last.RunDate, last.Engine, last.EngineVersion
		p.SQLVersion, p.InputFingerprint = last.SQLVersion, last.InputFingerprint
	}
	return p
}

func direction(lo, hi Num) string {
	switch {
	case lo.Valid && lo.V > 0:
		return "positive"
	case hi.Valid && hi.V < 0:
		return "negative"
	default:
		return "neutral"
	}
}

// Trust statuses of an experiment's latest results.
const (
	TrustTrusted   = "trusted"
	TrustUntrusted = "untrusted"
	TrustPending   = "pending"    // results loaded, pipeline checks not run yet
	TrustNoResults = "no_results" // nothing computed yet
)

// Trust summarizes the rows of one as-of date.
type Trust struct {
	Status    string   `json:"status"`
	Reasons   []string `json:"reasons"`
	SRMFlag   bool     `json:"srm_flag"`
	SRMPValue Num      `json:"srm_p_value"`
}

// TrustOf combines the rows of one as-of date: untrusted if any row is
// (or carries the analysis SRM flag), pending if any row is unchecked,
// trusted otherwise.
func TrustOf(rows []Row) Trust {
	if len(rows) == 0 {
		return Trust{Status: TrustNoResults, Reasons: []string{}}
	}
	t := Trust{Status: TrustTrusted}
	reasons := map[string]bool{}
	for _, r := range rows {
		if r.SRMFlag {
			t.SRMFlag = true
			reasons["srm"] = true
		}
		// SRM p-values are per experiment (identical on every row); keep the smallest.
		if r.SRMPValue.Valid && (!t.SRMPValue.Valid || r.SRMPValue.V < t.SRMPValue.V) {
			t.SRMPValue = r.SRMPValue
		}
		switch {
		case r.TrustStatus == nil:
			if t.Status == TrustTrusted {
				t.Status = TrustPending
			}
		case *r.TrustStatus == TrustUntrusted:
			for _, x := range r.UntrustedReasons {
				reasons[x] = true
			}
		}
	}
	if len(reasons) > 0 {
		t.Status = TrustUntrusted
	}
	t.Reasons = make([]string, 0, len(reasons))
	for x := range reasons {
		t.Reasons = append(t.Reasons, x)
	}
	sort.Strings(t.Reasons)
	return t
}

// Freshness says whether the newest results are as recent as they should be.
type Freshness struct {
	LatestAsOf   *Date `json:"latest_as_of"`
	ExpectedAsOf *Date `json:"expected_as_of"` // null: no results expected yet
	LagDays      int   `json:"lag_days"`
	Stale        bool  `json:"stale"`
}

// FreshnessOf computes the expected newest as-of date: the last complete day
// before now - grace (the daily job runs at 02:00 for the day before, so
// grace covers its schedule and run time), capped at the experiment's last
// day. Results are stale when the newest as-of date is older than that.
func FreshnessOf(started, stopped *time.Time, latest *Date, now time.Time, grace time.Duration) Freshness {
	f := Freshness{LatestAsOf: latest}
	if started == nil {
		return f // draft or unregistered: no expectation
	}
	exp := day(now.Add(-grace)).AddDate(0, 0, -1)
	if stopped != nil {
		if last := day(stopped.Add(-time.Microsecond)).Time; last.Before(exp) {
			exp = last
		}
	}
	if exp.Before(day(*started).Time) {
		return f
	}
	e := Date{exp}
	f.ExpectedAsOf = &e
	switch {
	case latest == nil:
		f.LagDays = int(exp.Sub(day(*started).Time).Hours()/24) + 1
	case latest.Before(exp):
		f.LagDays = int(exp.Sub(latest.Time).Hours() / 24)
	}
	f.Stale = f.LagDays > 0
	return f
}

// Summary is one experiment in GET /api/experiments.
type Summary struct {
	ID            int64      `json:"id"`
	Key           string     `json:"key"`
	Status        string     `json:"status"` // draft, running, stopped; "unregistered" if only results exist
	Owner         string     `json:"owner"`
	Layer         string     `json:"layer"`
	Description   string     `json:"description"`
	Hypothesis    string     `json:"hypothesis"`
	PrimaryMetric string     `json:"primary_metric"`
	Guardrails    []string   `json:"guardrails"`
	StartedAt     *time.Time `json:"started_at"`
	StoppedAt     *time.Time `json:"stopped_at"`
	DaysRunning   int        `json:"days_running"`
	// Source is "native" or "imported" (a real dataset replayed into the
	// platform, migration 0005): read-only in the admin UI.
	Source    string    `json:"source"`
	Trust     Trust     `json:"trust"`
	Freshness Freshness `json:"freshness"`
	// Untrusted is the banner condition: SRM / failed checks or stale data.
	Untrusted bool `json:"untrusted"`
	// Headline: the primary metric of each treatment variant at the latest date.
	Headline []Headline `json:"headline"`
}

// Headline is a primary-metric result of one treatment variant.
type Headline struct {
	Variant      string `json:"variant"`
	Metric       string `json:"metric"`
	Effect       Effect `json:"effect"`
	AlwaysValidP Num    `json:"always_valid_p"`
}

// DaysRunning counts calendar days from start to stop (or now), inclusive of
// partial days; 0 before the start.
func DaysRunning(started, stopped *time.Time, now time.Time) int {
	if started == nil {
		return 0
	}
	end := now
	if stopped != nil && stopped.Before(now) {
		end = *stopped
	}
	if !end.After(*started) {
		return 0
	}
	return int(math.Ceil(end.Sub(*started).Hours() / 24))
}

func headlines(rows []Row) []Headline {
	out := []Headline{}
	for _, r := range rows {
		if r.MetricRole == "primary" && !r.IsControl {
			out = append(out, Headline{Variant: r.Variant, Metric: r.Metric, Effect: r.DecisionEffect(), AlwaysValidP: r.AlwaysValidP})
		}
	}
	return out
}

// finish fills the derived fields of a summary from its latest rows.
func (s *Summary) finish(latest []Row, latestDate *Date, now time.Time, grace time.Duration) {
	s.DaysRunning = DaysRunning(s.StartedAt, s.StoppedAt, now)
	s.Trust = TrustOf(latest)
	if s.Status != "unregistered" && s.Status != "draft" {
		s.Freshness = FreshnessOf(s.StartedAt, s.StoppedAt, latestDate, now, grace)
	} else {
		s.Freshness = Freshness{LatestAsOf: latestDate}
	}
	s.Untrusted = s.Trust.Status == TrustUntrusted || s.Freshness.Stale
	s.Headline = headlines(latest)
	if s.Guardrails == nil {
		s.Guardrails = []string{}
	}
}

// Variant is a variant of a registered experiment with its expected share
// of units (split width / 10000).
type Variant struct {
	Key           string  `json:"key"`
	IsControl     bool    `json:"is_control"`
	ExpectedShare float64 `json:"expected_share"`
}

// ExposureDay is the number of units of one variant on one as-of date.
type ExposureDay struct {
	AsOf     Date   `json:"as_of"`
	Variant  string `json:"variant"`
	Units    int64  `json:"units"`     // cumulative exposed units (analysis n)
	NewUnits int64  `json:"new_units"` // first exposed on this day
	Share    Num    `json:"share"`     // of all units on this as-of date
	DayShare Num    `json:"day_share"` // of the new units of this day
}

// exposureDays turns cumulative units per (date, variant) into daily new
// units and shares. Input sorted by date.
func exposureDays(in []ExposureDay) []ExposureDay {
	total := map[time.Time]int64{}
	prev := map[string]int64{}
	for i := range in {
		in[i].NewUnits = in[i].Units - prev[in[i].Variant]
		prev[in[i].Variant] = in[i].Units
		total[in[i].AsOf.Time] += in[i].Units
	}
	newTotal := map[time.Time]int64{}
	for _, d := range in {
		newTotal[d.AsOf.Time] += d.NewUnits
	}
	for i := range in {
		if t := total[in[i].AsOf.Time]; t > 0 {
			in[i].Share = Num{V: float64(in[i].Units) / float64(t), Valid: true}
		}
		if t := newTotal[in[i].AsOf.Time]; t > 0 {
			in[i].DayShare = Num{V: float64(in[i].NewUnits) / float64(t), Valid: true}
		}
	}
	return in
}
