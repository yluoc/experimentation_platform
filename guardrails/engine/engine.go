// Package engine is the guardrail job's state machine, with no I/O: it
// consumes exposure and metric events, keeps 1-minute event-time windows and
// cumulative-since-start counts per (experiment, variant), joins untagged
// metric events to exposures on unit_id, and evaluates the detection rules
// (package detect). docs/DESIGN.md §16 describes the semantics.
//
// Everything the engine knows is in State, which is serialized whole into the
// checkpoint together with the Kafka offsets it covers (package job), so a
// restart resumes without double counting.
package engine

import (
	"bytes"
	"encoding/gob"
	"math"
	"slices"
	"sort"
	"time"

	"github.com/yluoc/experimentation_platform/guardrails/detect"
	"github.com/yluoc/experimentation_platform/guardrails/hist"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// Check types (guardrails.type).
const (
	RateIncrease    = "rate_increase"
	PercentileRatio = "percentile_ratio"
	AbsoluteMax     = "absolute_max"
	SRM             = "srm"
)

// Statuses written to guardrail_status.
const (
	StatusOK           = "ok"
	StatusInsufficient = "insufficient_data"
	StatusTriggered    = "triggered"
	StatusIncident     = "incident"
)

// Metric names the engine counts (MetricEvent.metric_name).
const (
	MetricRequest = "request"
	MetricError   = "error"
	MetricCrash   = "crash"
	MetricLatency = "latency_ms"
)

// Variant is one arm of an experiment with its split weight.
type Variant struct {
	Key     string
	Weight  float64
	Control bool
}

// Check is one guardrail row (migration 0004).
type Check struct {
	Name, Metric, Type string
	Threshold, Alpha   float64
	MinSample          int64
	Persistence        int
	Action             string // alert | auto_kill
	Enabled            bool
}

// Experiment is the config the engine evaluates; only running experiments
// are passed to SetConfig.
type Experiment struct {
	ID              int64
	Key             string
	Start           time.Time
	Variants        []Variant
	AutoKillEnabled bool
	DryRun          bool
	Checks          []Check
}

func (e *Experiment) control() string {
	for _, v := range e.Variants {
		if v.Control {
			return v.Key
		}
	}
	return ""
}

func (e *Experiment) hasVariant(k string) bool {
	for _, v := range e.Variants {
		if v.Key == k {
			return true
		}
	}
	return false
}

// IncidentCeilingShare is the ceiling rule's share: control above this share of the error absolute-max
// threshold (over the recent windows) counts as a platform incident.
const IncidentCeilingShare = 0.5

// Options are the engine's windowing and state limits.
type Options struct {
	Window     time.Duration // 1m tumbling windows
	Watermark  time.Duration // 2m: a window closes when max event time passes its end + Watermark
	Retain     time.Duration // 90m of closed windows kept (persistence rules, incident baseline, live panel)
	UnitTTL    time.Duration // 24h: join state for a unit not seen for this long (event time) is dropped
	MaxUnits   int           // 2,000,000 tracked units; beyond that new units are counted but not joined
	MaxPending int           // 100,000 untagged events waiting for their exposure
	// Incident guard: recent and baseline spans of closed windows.
	IncidentRecent   int // 5 windows
	IncidentBaseline int // 30 windows before the recent ones
	Incident         detect.IncidentParams
}

// DefaultOptions are the documented defaults (DESIGN.md §16).
func DefaultOptions() Options {
	return Options{
		Window: time.Minute, Watermark: 2 * time.Minute, Retain: 90 * time.Minute, UnitTTL: 24 * time.Hour,
		MaxUnits: 2_000_000, MaxPending: 100_000, IncidentRecent: 5, IncidentBaseline: 30,
		Incident: detect.DefaultIncident,
	}
}

// Counts are additive per-(experiment, variant) aggregates.
type Counts struct {
	Units, Requests, Errors, Crashes int64
	Lat                              hist.H
}

func (c *Counts) merge(o *Counts) {
	c.Units += o.Units
	c.Requests += o.Requests
	c.Errors += o.Errors
	c.Crashes += o.Crashes
	c.Lat.Merge(&o.Lat)
}

// Rate returns the count of the given metric ("error" or "crash").
func (c *Counts) count(metric string) int64 {
	if metric == MetricCrash {
		return c.Crashes
	}
	return c.Errors
}

// ExpVar is a unit's first exposure in one experiment.
type ExpVar struct {
	Exp     int64
	Variant string
	First   int64 // unix ms
}

// UnitRec is the join state of one unit.
type UnitRec struct {
	Exps []ExpVar
	Last int64 // unix ms, newest event time seen for the unit
}

// PendingEv is an untagged metric event waiting for its unit's exposure.
type PendingEv struct {
	TS     int64
	Metric string
	Value  float64
}

// ExpState is the state of one experiment.
type ExpState struct {
	Cum       map[string]*Counts
	Win       map[int64]map[string]*Counts // window start (unix s) -> variant -> counts
	P         map[string]float64           // "check|variant" -> running always-valid p
	Conflicts int64                        // exposures of a known unit in another variant
}

// State is everything the engine knows; it is checkpointed whole.
type State struct {
	Exps     map[int64]*ExpState
	Units    map[string]*UnitRec
	Pending  map[string][]PendingEv
	NPending int
	MaxTS    int64 // newest event time seen, unix ms
	Closed   int64 // windows starting before this (unix s) are closed
	Counters map[string]int64
}

// Engine is not safe for concurrent use.
type Engine struct {
	opts Options
	cfg  map[int64]*Experiment
	st   *State
}

// New returns an empty engine.
func New(opts Options) *Engine {
	return &Engine{opts: opts, cfg: map[int64]*Experiment{}, st: newState()}
}

func newState() *State {
	return &State{Exps: map[int64]*ExpState{}, Units: map[string]*UnitRec{}, Pending: map[string][]PendingEv{},
		Counters: map[string]int64{}}
}

// SetConfig replaces the set of running experiments. State of experiments
// no longer running is dropped.
func (e *Engine) SetConfig(exps []Experiment) {
	cfg := make(map[int64]*Experiment, len(exps))
	for i := range exps {
		x := exps[i]
		cfg[x.ID] = &x
		if e.st.Exps[x.ID] == nil {
			e.st.Exps[x.ID] = &ExpState{Cum: map[string]*Counts{}, Win: map[int64]map[string]*Counts{}, P: map[string]float64{}}
		}
	}
	for id := range e.st.Exps {
		if cfg[id] == nil {
			delete(e.st.Exps, id)
		}
	}
	e.cfg = cfg
}

// Config returns the experiment with this id, if running.
func (e *Engine) Config(id int64) (*Experiment, bool) {
	x, ok := e.cfg[id]
	return x, ok
}

// Counters are event-handling counters (processed, late, unknown, ...).
func (e *Engine) Counters() map[string]int64 { return e.st.Counters }

// TrackedUnits is the number of units in the join state.
func (e *Engine) TrackedUnits() int { return len(e.st.Units) }

// PendingEvents is the number of untagged events waiting for an exposure.
func (e *Engine) PendingEvents() int { return e.st.NPending }

// Watermark is the newest event time minus the allowed lateness.
func (e *Engine) Watermark() time.Time {
	return time.UnixMilli(e.st.MaxTS).Add(-e.opts.Watermark).UTC()
}

// Now is the newest event time seen.
func (e *Engine) Now() time.Time { return time.UnixMilli(e.st.MaxTS).UTC() }

// Cumulative returns a copy of an experiment's cumulative counts per variant.
func (e *Engine) Cumulative(id int64) map[string]Counts {
	es := e.st.Exps[id]
	if es == nil {
		return nil
	}
	out := make(map[string]Counts, len(es.Cum))
	for k, c := range es.Cum {
		out[k] = *c
	}
	return out
}

func (e *Engine) winStart(ts int64) int64 {
	w := e.opts.Window.Milliseconds()
	return (ts - ((ts%w)+w)%w) / 1000
}

// late reports whether ts falls in a window that is already closed.
func (e *Engine) late(ts int64) bool {
	return e.st.Closed != 0 && e.winStart(ts) < e.st.Closed
}

func (e *Engine) observe(ts int64) {
	if ts > e.st.MaxTS {
		e.st.MaxTS = ts
	}
}

func (e *Engine) counts(id int64, variant string, ts int64) (cum, win *Counts) {
	es := e.st.Exps[id]
	cum = es.Cum[variant]
	if cum == nil {
		cum = &Counts{}
		es.Cum[variant] = cum
	}
	ws := e.winStart(ts)
	m := es.Win[ws]
	if m == nil {
		m = map[string]*Counts{}
		es.Win[ws] = m
	}
	win = m[variant]
	if win == nil {
		win = &Counts{}
		m[variant] = win
	}
	return cum, win
}

// Exposure processes one exposure event.
func (e *Engine) Exposure(ev *abv1.ExposureEvent) {
	ts := ev.GetTs().AsTime().UnixMilli()
	if e.late(ts) {
		e.st.Counters["exposures_late"]++
		return
	}
	e.observe(ts)
	x := e.cfg[ev.GetExperimentId()]
	if x == nil {
		e.st.Counters["exposures_unknown_experiment"]++
		return
	}
	if ts < x.Start.UnixMilli() || !x.hasVariant(ev.GetVariant()) {
		e.st.Counters["exposures_ignored"]++
		return
	}
	e.st.Counters["exposures"]++
	unit := ev.GetUnitId()
	rec := e.st.Units[unit]
	if rec == nil {
		if len(e.st.Units) >= e.opts.MaxUnits {
			// Counted for SRM, but not joinable (and counted again if seen again).
			e.st.Counters["units_not_tracked"]++
			cum, win := e.counts(x.ID, ev.GetVariant(), ts)
			cum.Units++
			win.Units++
			return
		}
		rec = &UnitRec{}
		e.st.Units[unit] = rec
	}
	rec.Last = max(rec.Last, ts)
	for _, ev2 := range rec.Exps {
		if ev2.Exp == x.ID {
			if ev2.Variant != ev.GetVariant() {
				e.st.Exps[x.ID].Conflicts++
			}
			return
		}
	}
	rec.Exps = append(rec.Exps, ExpVar{Exp: x.ID, Variant: ev.GetVariant(), First: ts})
	cum, win := e.counts(x.ID, ev.GetVariant(), ts)
	cum.Units++
	win.Units++
	if ps := e.st.Pending[unit]; len(ps) > 0 {
		var keep []PendingEv
		for _, p := range ps {
			if p.TS >= ts {
				e.apply(x.ID, ev.GetVariant(), p.TS, p.Metric, p.Value)
				e.st.Counters["metrics_joined_late"]++
			} else {
				keep = append(keep, p)
			}
		}
		e.st.NPending -= len(ps) - len(keep)
		if len(keep) == 0 {
			delete(e.st.Pending, unit)
		} else {
			e.st.Pending[unit] = keep
		}
	}
}

func known(metric string) bool {
	switch metric {
	case MetricRequest, MetricError, MetricCrash, MetricLatency:
		return true
	}
	return false
}

// Metric processes one metric event.
func (e *Engine) Metric(ev *abv1.MetricEvent) {
	if !known(ev.GetMetricName()) {
		e.st.Counters["metrics_other"]++
		return
	}
	ts := ev.GetTs().AsTime().UnixMilli()
	if e.late(ts) {
		e.st.Counters["metrics_late"]++
		return
	}
	e.observe(ts)
	e.st.Counters["metrics"]++
	if as := ev.GetAssignments(); len(as) > 0 {
		for _, a := range as {
			x := e.cfg[a.GetExperimentId()]
			if x == nil || ts < x.Start.UnixMilli() || !x.hasVariant(a.GetVariant()) {
				continue
			}
			e.apply(x.ID, a.GetVariant(), ts, ev.GetMetricName(), ev.GetValue())
		}
		return
	}
	// Untagged: join to the unit's exposures (stream-stream join on unit_id).
	unit := ev.GetUnitId()
	if rec := e.st.Units[unit]; rec != nil {
		rec.Last = max(rec.Last, ts)
		joined := false
		for _, x := range rec.Exps {
			if e.cfg[x.Exp] != nil && ts >= x.First {
				e.apply(x.Exp, x.Variant, ts, ev.GetMetricName(), ev.GetValue())
				joined = true
			}
		}
		if joined {
			e.st.Counters["metrics_joined"]++
			return
		}
	}
	if e.st.NPending >= e.opts.MaxPending {
		e.st.Counters["metrics_pending_full"]++
		return
	}
	e.st.Pending[unit] = append(e.st.Pending[unit], PendingEv{TS: ts, Metric: ev.GetMetricName(), Value: ev.GetValue()})
	e.st.NPending++
}

func (e *Engine) apply(id int64, variant string, ts int64, metric string, value float64) {
	cum, win := e.counts(id, variant, ts)
	for _, c := range []*Counts{cum, win} {
		switch metric {
		case MetricRequest:
			c.Requests += int64(math.Round(value))
		case MetricError:
			c.Errors += int64(math.Round(value))
		case MetricCrash:
			c.Crashes += int64(math.Round(value))
		case MetricLatency:
			c.Lat.Add(value, 1)
		}
	}
}

// AddAggregate adds pre-aggregated counts for one (experiment, variant) at
// event time ts, as if the events had arrived one by one. The offline
// benchmark (cmd/gbench) uses it to drive the production evaluation with
// simulated per-minute counts.
func (e *Engine) AddAggregate(id int64, variant string, ts time.Time, c *Counts) {
	ms := ts.UnixMilli()
	e.observe(ms)
	if e.cfg[id] == nil {
		return
	}
	cum, win := e.counts(id, variant, ms)
	cum.merge(c)
	win.merge(c)
}

// Window is one closed 1-minute window of one (experiment, variant).
type Window struct {
	ExpID   int64
	Variant string
	Start   time.Time
	Counts  Counts
}

// Advance closes every window whose end is at or before the watermark and
// returns them; it also drops state older than the retention, expired join
// state and unmatched pending events.
func (e *Engine) Advance() []Window {
	if e.st.MaxTS == 0 {
		return nil
	}
	wm := e.st.MaxTS - e.opts.Watermark.Milliseconds()
	boundary := e.winStart(wm) // windows starting before this have ended by wm
	if boundary <= e.st.Closed {
		return nil
	}
	var out []Window
	for id, es := range e.st.Exps {
		for ws, m := range es.Win {
			if ws >= e.st.Closed && ws < boundary {
				for v, c := range m {
					out = append(out, Window{ExpID: id, Variant: v, Start: time.Unix(ws, 0).UTC(), Counts: *c})
				}
			}
			if ws < boundary-int64(e.opts.Retain.Seconds()) {
				delete(es.Win, ws)
			}
		}
	}
	e.st.Closed = boundary
	cut := boundary * 1000
	for u, ps := range e.st.Pending {
		keep := ps[:0]
		for _, p := range ps {
			if p.TS >= cut {
				keep = append(keep, p)
			}
		}
		e.st.Counters["metrics_unmatched"] += int64(len(ps) - len(keep))
		e.st.NPending -= len(ps) - len(keep)
		if len(keep) == 0 {
			delete(e.st.Pending, u)
		} else {
			e.st.Pending[u] = keep
		}
	}
	ttl := wm - e.opts.UnitTTL.Milliseconds()
	for u, r := range e.st.Units {
		if r.Last < ttl {
			delete(e.st.Units, u)
		}
	}
	sort.Slice(out, func(i, j int) bool {
		a, b := out[i], out[j]
		if !a.Start.Equal(b.Start) {
			return a.Start.Before(b.Start)
		}
		if a.ExpID != b.ExpID {
			return a.ExpID < b.ExpID
		}
		return a.Variant < b.Variant
	})
	return out
}

// Marshal serializes the state (gob).
func (e *Engine) Marshal() ([]byte, error) {
	var b bytes.Buffer
	err := gob.NewEncoder(&b).Encode(e.st)
	return b.Bytes(), err
}

// Restore replaces the state with a checkpointed one.
func (e *Engine) Restore(b []byte) error {
	st := newState()
	if err := gob.NewDecoder(bytes.NewReader(b)).Decode(st); err != nil {
		return err
	}
	for _, es := range st.Exps {
		if es.Cum == nil {
			es.Cum = map[string]*Counts{}
		}
		if es.Win == nil {
			es.Win = map[int64]map[string]*Counts{}
		}
		if es.P == nil {
			es.P = map[string]float64{}
		}
	}
	if st.Units == nil {
		st.Units = map[string]*UnitRec{}
	}
	if st.Pending == nil {
		st.Pending = map[string][]PendingEv{}
	}
	if st.Counters == nil {
		st.Counters = map[string]int64{}
	}
	e.st = st
	return nil
}

// closedWindows returns the last k closed window starts, oldest first.
func (e *Engine) closedWindows(k int) []int64 {
	step := int64(e.opts.Window.Seconds())
	out := make([]int64, 0, k)
	for i := k; i >= 1; i-- {
		out = append(out, e.st.Closed-int64(i)*step)
	}
	return out
}

func (e *Engine) sumWindows(es *ExpState, variant string, starts []int64) Counts {
	var c Counts
	for _, ws := range starts {
		if w := es.Win[ws][variant]; w != nil {
			c.merge(w)
		}
	}
	return c
}

// Result is the outcome of one check for one experiment at one evaluation.
type Result struct {
	ExpID           int64
	ExpKey          string
	Check           Check
	Status          string
	Variant         string // the treatment variant the numbers are for (worst one)
	Value           float64
	P               float64
	Detail          map[string]float64
	Minute          time.Time // event-time minute the evaluation belongs to
	AutoKillEnabled bool
	DryRun          bool
}

// Triggered reports whether the check fired (with or without an incident).
func (r Result) Triggered() bool { return r.Status == StatusTriggered || r.Status == StatusIncident }

// Evaluate runs every enabled check of every running experiment. Rate and
// SRM checks look at the cumulative counts (each call is one look of the
// always-valid tests); window rules look at closed windows only.
func (e *Engine) Evaluate() []Result {
	ids := make([]int64, 0, len(e.cfg))
	for id := range e.cfg {
		ids = append(ids, id)
	}
	slices.Sort(ids)
	minute := time.Unix(e.winStart(e.st.MaxTS), 0).UTC()
	var out []Result
	for _, id := range ids {
		x := e.cfg[id]
		es := e.st.Exps[id]
		ctrl := x.control()
		if es == nil || ctrl == "" {
			continue
		}
		incident, incDetail := e.incident(x, es, ctrl)
		for _, c := range x.Checks {
			if !c.Enabled {
				continue
			}
			var r Result
			switch c.Type {
			case RateIncrease:
				r = e.rateCheck(x, es, ctrl, c)
			case SRM:
				r = e.srmCheck(x, es, c)
			case PercentileRatio:
				r = e.p99Check(x, es, ctrl, c)
			case AbsoluteMax:
				r = e.absMaxCheck(x, es, c)
			default:
				continue
			}
			r.ExpID, r.ExpKey, r.Check, r.Minute = x.ID, x.Key, c, minute
			r.AutoKillEnabled, r.DryRun = x.AutoKillEnabled, x.DryRun
			if r.Detail == nil {
				r.Detail = map[string]float64{}
			}
			if incident && r.Status == StatusTriggered && c.Type != SRM {
				r.Status = StatusIncident
				for k, v := range incDetail {
					r.Detail[k] = v
				}
			}
			out = append(out, r)
		}
	}
	return out
}

func (e *Engine) incident(x *Experiment, es *ExpState, ctrl string) (bool, map[string]float64) {
	p := e.opts.Incident
	// Control past half the hard-stop threshold is degraded: the absolute-max
	// check sums the same windows, so with a platform-wide fault control
	// crosses this ceiling well before the treatment crosses the threshold.
	for _, c := range x.Checks {
		if c.Enabled && c.Type == AbsoluteMax && c.Metric == MetricError {
			p.Ceiling = IncidentCeilingShare * c.Threshold
		}
	}
	all := e.closedWindows(e.opts.IncidentRecent + e.opts.IncidentBaseline)
	base := e.sumWindows(es, ctrl, all[:e.opts.IncidentBaseline])
	recent := e.sumWindows(es, ctrl, all[e.opts.IncidentBaseline:])
	deg := detect.ControlDegraded(float64(recent.Errors), float64(recent.Requests), float64(base.Errors), float64(base.Requests), p)
	return deg, map[string]float64{
		"control_recent_error_rate":   safeDiv(recent.Errors, recent.Requests),
		"control_baseline_error_rate": safeDiv(base.Errors, base.Requests),
	}
}

func safeDiv(a, b int64) float64 {
	if b == 0 {
		return math.NaN()
	}
	return float64(a) / float64(b)
}

func (e *Engine) treatments(x *Experiment) []string {
	var out []string
	for _, v := range x.Variants {
		if !v.Control {
			out = append(out, v.Key)
		}
	}
	return out
}

func (e *Engine) rateCheck(x *Experiment, es *ExpState, ctrl string, c Check) Result {
	cc := es.Cum[ctrl]
	if cc == nil {
		cc = &Counts{}
	}
	best := Result{Status: StatusInsufficient, P: 1, Value: math.NaN()}
	tau := detect.RateTau(c.Threshold)
	for _, v := range e.treatments(x) {
		tc := es.Cum[v]
		if tc == nil {
			tc = &Counts{}
		}
		xt, nt := float64(tc.count(c.Metric)), float64(tc.Requests)
		xc, nc := float64(cc.count(c.Metric)), float64(cc.Requests)
		key := c.Name + "|" + v
		p, ok := es.P[key]
		if !ok {
			p = 1
		}
		// Looks before min_sample are not taken: the normal approximation
		// is poor there, and skipping looks never hurts validity.
		enough := nt >= float64(c.MinSample) && nc >= float64(c.MinSample)
		if enough {
			p = detect.UpdateP(p, detect.RateLogLR(xt, nt, xc, nc, tau))
			es.P[key] = p
		}
		d, _ := detect.ProportionDiff(xt, nt, xc, nc)
		r := Result{Variant: v, Value: d, P: p, Detail: map[string]float64{
			"delta": d, "p_always_valid": p, "rate_treatment": xt / nt, "rate_control": xc / nc,
			"n_treatment": nt, "n_control": nc, "threshold": c.Threshold, "alpha": c.Alpha, "tau": tau,
		}}
		switch {
		case !enough:
			r.Status = StatusInsufficient
		case detect.RateTriggered(p, d, nt, nc, c.Alpha, c.Threshold, float64(c.MinSample)):
			r.Status = StatusTriggered
		default:
			r.Status = StatusOK
		}
		if rank(r.Status) > rank(best.Status) || (rank(r.Status) == rank(best.Status) && r.P < best.P) || best.Variant == "" {
			best = r
		}
	}
	return best
}

func rank(s string) int {
	switch s {
	case StatusTriggered:
		return 2
	case StatusOK:
		return 1
	}
	return 0
}

func (e *Engine) srmCheck(x *Experiment, es *ExpState, c Check) Result {
	counts := make([]float64, len(x.Variants))
	weights := make([]float64, len(x.Variants))
	n := 0.0
	for i, v := range x.Variants {
		if cc := es.Cum[v.Key]; cc != nil {
			counts[i] = float64(cc.Units)
		}
		weights[i] = v.Weight
		n += counts[i]
	}
	p, ok := es.P[c.Name]
	if !ok {
		p = 1
	}
	r := Result{Variant: "", Value: n, Detail: map[string]float64{"units": n, "alpha": c.Alpha}}
	for i, v := range x.Variants {
		r.Detail["units_"+v.Key] = counts[i]
		r.Detail["expected_share_"+v.Key] = weights[i] / sum(weights)
	}
	if n < float64(c.MinSample) {
		r.Status, r.P = StatusInsufficient, p
		return r
	}
	p = detect.UpdateP(p, detect.DMLogBF(counts, weights, detect.SRMConcentration))
	es.P[c.Name] = p
	r.P = p
	r.Detail["p_always_valid"] = p
	r.Status = StatusOK
	if p < c.Alpha {
		r.Status = StatusTriggered
	}
	return r
}

func sum(xs []float64) float64 {
	s := 0.0
	for _, x := range xs {
		s += x
	}
	return s
}

func (e *Engine) p99Check(x *Experiment, es *ExpState, ctrl string, c Check) Result {
	k := max(c.Persistence, 1)
	starts := e.closedWindows(k)
	best := Result{Status: StatusInsufficient, Value: math.NaN(), P: math.NaN()}
	for _, v := range e.treatments(x) {
		ratios := make([]float64, k)
		ok := make([]bool, k)
		for i, ws := range starts {
			t, cc := es.Win[ws][v], es.Win[ws][ctrl]
			if t != nil && cc != nil && t.Lat.N >= c.MinSample && cc.Lat.N >= c.MinSample {
				ratios[i] = t.Lat.Quantile(0.99) / cc.Lat.Quantile(0.99)
				ok[i] = true
			}
		}
		last := math.NaN()
		if ok[k-1] {
			last = ratios[k-1]
		}
		r := Result{Variant: v, Value: last, P: math.NaN(), Detail: map[string]float64{
			"p99_ratio_last_window": last, "threshold": c.Threshold, "persistence_windows": float64(k)}}
		windowsOK := 0
		for i := range ok {
			if ok[i] {
				windowsOK++
			}
		}
		switch {
		case detect.PersistentRatio(ratios, ok, c.Threshold, k):
			r.Status = StatusTriggered
		case !ok[k-1]:
			r.Status = StatusInsufficient
		default:
			r.Status = StatusOK
		}
		if ok[k-1] {
			t, cc := es.Win[starts[k-1]][v], es.Win[starts[k-1]][ctrl]
			r.Detail["p99_treatment_ms"] = t.Lat.Quantile(0.99)
			r.Detail["p99_control_ms"] = cc.Lat.Quantile(0.99)
		}
		if rank(r.Status) > rank(best.Status) || best.Variant == "" ||
			(rank(r.Status) == rank(best.Status) && r.Value > best.Value) {
			best = r
		}
	}
	return best
}

func (e *Engine) absMaxCheck(x *Experiment, es *ExpState, c Check) Result {
	starts := e.closedWindows(max(c.Persistence, 1))
	best := Result{Status: StatusInsufficient, Value: math.NaN(), P: math.NaN()}
	for _, v := range e.treatments(x) {
		s := e.sumWindows(es, v, starts)
		xe, n := float64(s.count(c.Metric)), float64(s.Requests)
		r := Result{Variant: v, Value: safeDiv(s.count(c.Metric), s.Requests), P: math.NaN(), Detail: map[string]float64{
			"rate_treatment": safeDiv(s.count(c.Metric), s.Requests), "requests": n, "threshold": c.Threshold,
			"windows": float64(len(starts))}}
		switch {
		case n < math.Max(float64(c.MinSample), 1):
			r.Status = StatusInsufficient
		case detect.AbsoluteMax(xe, n, c.Threshold, float64(c.MinSample)):
			r.Status = StatusTriggered
		default:
			r.Status = StatusOK
		}
		if rank(r.Status) > rank(best.Status) || best.Variant == "" {
			best = r
		}
	}
	return best
}
