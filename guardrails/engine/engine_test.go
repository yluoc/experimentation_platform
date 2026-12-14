package engine

import (
	"fmt"
	"math"
	"math/rand/v2"
	"reflect"
	"strconv"
	"testing"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

var t0 = time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)

func defaultChecks() []Check {
	return []Check{
		{Name: "error_rate", Metric: MetricError, Type: RateIncrease, Threshold: 0.002, Alpha: 0.01, MinSample: 1000, Persistence: 1, Action: "auto_kill", Enabled: true},
		{Name: "crash_rate", Metric: MetricCrash, Type: RateIncrease, Threshold: 0.001, Alpha: 0.01, MinSample: 1000, Persistence: 1, Action: "auto_kill", Enabled: true},
		{Name: "latency_p99", Metric: MetricLatency, Type: PercentileRatio, Threshold: 1.5, Alpha: 0.01, MinSample: 200, Persistence: 3, Action: "auto_kill", Enabled: true},
		{Name: "error_rate_max", Metric: MetricError, Type: AbsoluteMax, Threshold: 0.05, Alpha: 0.01, MinSample: 500, Persistence: 5, Action: "auto_kill", Enabled: true},
		{Name: "srm", Metric: "exposure", Type: SRM, Alpha: 0.001, MinSample: 100, Persistence: 1, Action: "alert", Enabled: true},
	}
}

func exp1() Experiment {
	return Experiment{ID: 1, Key: "exp", Start: t0, Variants: []Variant{
		{Key: "control", Weight: 0.5, Control: true}, {Key: "treatment", Weight: 0.5}}, Checks: defaultChecks()}
}

func newEngine() *Engine {
	e := New(DefaultOptions())
	e.SetConfig([]Experiment{exp1()})
	return e
}

func expo(unit, variant string, ts time.Time) *abv1.ExposureEvent {
	return &abv1.ExposureEvent{UnitId: unit, ExperimentId: 1, Variant: variant, Ts: timestamppb.New(ts)}
}

func met(unit, name string, v float64, ts time.Time, tag string) *abv1.MetricEvent {
	ev := &abv1.MetricEvent{UnitId: unit, MetricName: name, Value: v, Ts: timestamppb.New(ts)}
	if tag != "" {
		ev.Assignments = []*abv1.Assignment{{ExperimentId: 1, Variant: tag}}
	}
	return ev
}

func TestWindowsCloseAtWatermarkAndLateEventsDrop(t *testing.T) {
	e := newEngine()
	e.Exposure(expo("u1", "control", t0.Add(10*time.Second)))
	e.Metric(met("u1", MetricRequest, 1, t0.Add(20*time.Second), "control"))
	if ws := e.Advance(); len(ws) != 0 {
		t.Fatalf("closed too early: %v", ws)
	}
	// Max event time 12:03:00 -> watermark 12:01:00 -> window 12:00 closes.
	e.Metric(met("u1", MetricRequest, 1, t0.Add(3*time.Minute), "control"))
	ws := e.Advance()
	if len(ws) != 1 || !ws[0].Start.Equal(t0) || ws[0].Counts.Requests != 1 || ws[0].Counts.Units != 1 {
		t.Fatalf("windows %+v", ws)
	}
	if !e.Watermark().Equal(t0.Add(time.Minute)) {
		t.Fatalf("watermark %v", e.Watermark())
	}
	// An event for the closed 12:00 window is late and dropped everywhere.
	e.Metric(met("u1", MetricRequest, 1, t0.Add(30*time.Second), "control"))
	if e.Counters()["metrics_late"] != 1 || e.Cumulative(1)["control"].Requests != 2 {
		t.Fatalf("late handling: %v %+v", e.Counters(), e.Cumulative(1))
	}
	// 12:01 is still open (watermark is exactly its start).
	e.Metric(met("u1", MetricRequest, 1, t0.Add(61*time.Second), "control"))
	if e.Cumulative(1)["control"].Requests != 3 {
		t.Fatal("on-time event dropped")
	}
}

func TestUnitsCountedOnceConflictsAndPreStart(t *testing.T) {
	e := newEngine()
	e.Exposure(expo("u1", "control", t0.Add(time.Second)))
	e.Exposure(expo("u1", "control", t0.Add(2*time.Second)))
	e.Exposure(expo("u1", "treatment", t0.Add(3*time.Second)))
	e.Exposure(expo("u0", "control", t0.Add(-time.Second))) // before start
	e.Exposure(&abv1.ExposureEvent{UnitId: "u9", ExperimentId: 7, Variant: "x", Ts: timestamppb.New(t0)})
	c := e.Cumulative(1)
	if c["control"].Units != 1 || c["treatment"].Units != 0 || e.st.Exps[1].Conflicts != 1 {
		t.Fatalf("%+v conflicts %d", c, e.st.Exps[1].Conflicts)
	}
	if e.Counters()["exposures_ignored"] != 1 || e.Counters()["exposures_unknown_experiment"] != 1 {
		t.Fatal(e.Counters())
	}
}

func TestUntaggedJoin(t *testing.T) {
	e := newEngine()
	e.Exposure(expo("u1", "treatment", t0.Add(10*time.Second)))
	e.Metric(met("u1", MetricError, 1, t0.Add(5*time.Second), ""))  // before exposure: not attributed, waits
	e.Metric(met("u1", MetricError, 1, t0.Add(11*time.Second), "")) // joined
	// Out-of-order delivery: the metric arrives before its exposure.
	e.Metric(met("u2", MetricRequest, 1, t0.Add(20*time.Second), ""))
	if e.PendingEvents() != 2 {
		t.Fatalf("pending %d", e.PendingEvents())
	}
	e.Exposure(expo("u2", "control", t0.Add(15*time.Second)))
	c := e.Cumulative(1)
	if c["treatment"].Errors != 1 || c["control"].Requests != 1 || e.PendingEvents() != 1 {
		t.Fatalf("%+v pending %d", c, e.PendingEvents())
	}
	// The pre-exposure event of u1 expires unmatched when its window closes.
	e.Metric(met("u3", "unrelated_metric", 1, t0.Add(10*time.Minute), ""))
	e.Exposure(expo("u3", "control", t0.Add(10*time.Minute)))
	e.Advance()
	if e.PendingEvents() != 0 || e.Counters()["metrics_unmatched"] != 1 || e.Counters()["metrics_other"] != 1 {
		t.Fatalf("pending %d counters %v", e.PendingEvents(), e.Counters())
	}
}

func TestUnitTTL(t *testing.T) {
	o := DefaultOptions()
	o.UnitTTL = 10 * time.Minute
	e := New(o)
	e.SetConfig([]Experiment{exp1()})
	e.Exposure(expo("u1", "control", t0))
	e.Exposure(expo("u2", "control", t0.Add(20*time.Minute)))
	e.Advance()
	if e.TrackedUnits() != 1 {
		t.Fatalf("tracked %d", e.TrackedUnits())
	}
}

// feed simulates per-second traffic: n requests per arm per second with the
// given error rates and latency multiplier for the treatment.
func feed(e *Engine, r *rand.Rand, from time.Time, secs, n int, errC, errT, latT float64, unitBase int, dropT float64) {
	u := unitBase
	for s := range secs {
		ts := from.Add(time.Duration(s) * time.Second)
		for range 2 * n {
			u++
			id := "u" + strconv.Itoa(u)
			v := "control"
			if r.IntN(2) == 1 {
				v = "treatment"
			}
			if !(v == "treatment" && r.Float64() < dropT) {
				e.Exposure(&abv1.ExposureEvent{UnitId: id, ExperimentId: 1, Variant: v, Ts: timestamppb.New(ts)})
			}
			rate, lat := errC, 1.0
			if v == "treatment" {
				rate, lat = errT, latT
			}
			e.Metric(met(id, MetricRequest, 1, ts, v))
			if r.Float64() < rate {
				e.Metric(met(id, MetricError, 1, ts, v))
			}
			e.Metric(met(id, MetricLatency, lat*math.Exp(4+0.5*r.NormFloat64()), ts, v))
		}
		if s%10 == 9 {
			e.Advance()
			e.Evaluate()
		}
	}
	e.Advance()
}

func status(rs []Result, check string) Result {
	for _, r := range rs {
		if r.Check.Name == check {
			return r
		}
	}
	return Result{}
}

func TestAAStaysQuiet(t *testing.T) {
	e := newEngine()
	feed(e, rand.New(rand.NewPCG(1, 1)), t0, 20*60, 10, 0.01, 0.01, 1, 0, 0)
	for _, r := range e.Evaluate() {
		if r.Triggered() {
			t.Fatalf("A/A triggered %s: %+v", r.Check.Name, r)
		}
		if r.Status != StatusOK {
			t.Fatalf("%s: %s", r.Check.Name, r.Status)
		}
	}
}

func TestErrorFaultTriggersRateAndAbsoluteMax(t *testing.T) {
	e := newEngine()
	feed(e, rand.New(rand.NewPCG(2, 2)), t0, 10*60, 10, 0.01, 0.08, 1, 0, 0)
	rs := e.Evaluate()
	if r := status(rs, "error_rate"); r.Status != StatusTriggered || r.Variant != "treatment" || r.Detail["delta"] < 0.05 {
		t.Fatalf("error_rate %+v", r)
	}
	if r := status(rs, "error_rate_max"); r.Status != StatusTriggered {
		t.Fatalf("error_rate_max %+v", r)
	}
	if r := status(rs, "latency_p99"); r.Triggered() {
		t.Fatalf("latency %+v", r)
	}
}

func TestLatencyFaultNeedsPersistence(t *testing.T) {
	e := newEngine()
	r := rand.New(rand.NewPCG(3, 3))
	feed(e, r, t0, 5*60, 10, 0.01, 0.01, 1, 0, 0)
	feed(e, r, t0.Add(5*time.Minute), 3*60, 10, 0.01, 0.01, 2, 1<<20, 0) // closed: 12:03-12:05, one slow
	if s := status(e.Evaluate(), "latency_p99"); s.Triggered() {
		t.Fatalf("fired before 3 windows: %+v", s)
	}
	// Through 12:10:59: the watermark closes 12:06-12:08, all slow.
	feed(e, r, t0.Add(8*time.Minute), 3*60, 10, 0.01, 0.01, 2, 1<<21, 0)
	if s := status(e.Evaluate(), "latency_p99"); s.Status != StatusTriggered || s.Value < 1.7 {
		t.Fatalf("latency %+v", s)
	}
}

func TestSRMFromDroppedExposures(t *testing.T) {
	e := newEngine()
	feed(e, rand.New(rand.NewPCG(4, 4)), t0, 10*60, 10, 0.01, 0.01, 1, 0, 0.15)
	if s := status(e.Evaluate(), "srm"); s.Status != StatusTriggered {
		t.Fatalf("srm %+v", s)
	}
}

func TestControlDegradeIsIncident(t *testing.T) {
	e := newEngine()
	r := rand.New(rand.NewPCG(5, 5))
	feed(e, r, t0, 40*60, 5, 0.01, 0.01, 1, 0, 0)
	feed(e, r, t0.Add(40*time.Minute), 8*60, 5, 0.09, 0.09, 1, 1<<20, 0)
	s := status(e.Evaluate(), "error_rate_max")
	if s.Status != StatusIncident || s.Detail["control_recent_error_rate"] < 0.05 {
		t.Fatalf("expected incident, got %+v", s)
	}
}

func TestCheckpointRoundTrip(t *testing.T) {
	a := newEngine()
	r := rand.New(rand.NewPCG(6, 6))
	feed(a, r, t0, 3*60, 5, 0.01, 0.03, 1, 0, 0)
	b, err := a.Marshal()
	if err != nil {
		t.Fatal(err)
	}
	c := New(DefaultOptions())
	c.SetConfig([]Experiment{exp1()})
	if err := c.Restore(b); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(a.st, c.st) {
		t.Fatal("restored state differs")
	}
	if fmt.Sprint(a.Evaluate()) != fmt.Sprint(c.Evaluate()) { // Sprint: NaN != NaN in DeepEqual
		t.Fatal("restored evaluation differs")
	}
}

func TestAddAggregateMatchesEvents(t *testing.T) {
	a, b := newEngine(), newEngine()
	ts := t0.Add(30 * time.Second)
	var c Counts
	for i := range 50 {
		a.Metric(met("x", MetricRequest, 1, ts, "treatment"))
		a.Metric(met("x", MetricLatency, float64(i+1), ts, "treatment"))
		c.Requests++
		c.Lat.Add(float64(i+1), 1)
	}
	b.AddAggregate(1, "treatment", ts, &c)
	if !reflect.DeepEqual(a.Cumulative(1), b.Cumulative(1)) {
		t.Fatal("aggregate differs")
	}
}
