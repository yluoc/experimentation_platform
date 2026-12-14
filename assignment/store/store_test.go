package store

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/yluoc/experimentation_platform/assignment/internal/testdb"
	"github.com/yluoc/experimentation_platform/assignment/ramp"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"
)

func newStore(t *testing.T, cooldown time.Duration) (*Store, context.Context) {
	t.Helper()
	return New(testdb.New(t), cooldown), context.Background()
}

func input(layerID int64, key string, alloc ...ramp.Range) ExperimentInput {
	return ExperimentInput{
		Key: key, LayerID: layerID, Owner: "tester", PrimaryMetric: "sessions",
		Variants: []Variant{
			{Key: "control", IsControl: true, Split: ramp.Range{Start: 0, End: 5000}},
			{Key: "treatment", Split: ramp.Range{Start: 5000, End: 10000}, Payload: json.RawMessage(`{"on": true}`)},
		},
		Allocation: alloc,
	}
}

func mustLayer(t *testing.T, s *Store, key string) Layer {
	t.Helper()
	l, err := s.CreateLayer(context.Background(), "tester", Layer{Key: key})
	if err != nil {
		t.Fatal(err)
	}
	return l
}

func TestLifecyclePublishesSnapshots(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	e, err := s.CreateExperiment(ctx, "alice", input(l.ID, "exp-a", ramp.Range{Start: 0, End: 1000}))
	if err != nil {
		t.Fatal(err)
	}
	if e.Status != StatusDraft || len(e.Salt) != 32 {
		t.Fatalf("unexpected draft: %+v", e)
	}
	if snap, _ := s.LatestSnapshot(ctx); snap != nil {
		t.Fatalf("draft must not publish, got version %d", snap.GetVersion())
	}

	_, pub, err := s.Start(ctx, "alice", e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if pub.ConfigVersion != 1 {
		t.Fatalf("first publish version = %d", pub.ConfigVersion)
	}
	snap, err := s.LatestSnapshot(ctx)
	if err != nil {
		t.Fatal(err)
	}
	compiled, err := eval.Compile(snap)
	if err != nil {
		t.Fatalf("published snapshot does not compile: %v", err)
	}
	if compiled.Version() != 1 || len(snap.GetLayers()) != 1 || snap.GetLayers()[0].GetExperiments()[0].GetKey() != "exp-a" {
		t.Fatalf("unexpected snapshot: %v", snap)
	}

	_, pub, err = s.Ramp(ctx, "alice", e.ID, []ramp.Range{{Start: 0, End: 2500}})
	if err != nil || pub == nil || pub.ConfigVersion != 2 {
		t.Fatalf("ramp: pub=%v err=%v", pub, err)
	}
	got, _ := s.GetExperiment(ctx, e.ID)
	if ramp.Count(got.Allocation) != 2500 {
		t.Fatalf("allocation after ramp: %v", got.Allocation)
	}

	_, pub, err = s.Stop(ctx, "alice", e.ID)
	if err != nil || pub.ConfigVersion != 3 {
		t.Fatalf("stop: pub=%v err=%v", pub, err)
	}
	snap, _ = s.LatestSnapshot(ctx)
	if len(snap.GetLayers()) != 0 {
		t.Fatalf("stopped experiment still in snapshot: %v", snap)
	}

	// One audit row per change, each publish linked to its version.
	entries, err := s.ListAudit(ctx, "experiment", e.ID, 0)
	if err != nil {
		t.Fatal(err)
	}
	var actions []string
	for _, a := range entries {
		actions = append(actions, a.Action)
		if a.Action != "experiment.create" && (a.ConfigVersion == nil || a.Actor != "alice") {
			t.Errorf("audit %s missing version/actor: %+v", a.Action, a)
		}
	}
	want := []string{"experiment.stop", "experiment.ramp", "experiment.start", "experiment.create"}
	if len(actions) != len(want) {
		t.Fatalf("audit actions %v, want %v", actions, want)
	}
	for i := range want {
		if actions[i] != want[i] {
			t.Fatalf("audit actions %v, want %v", actions, want)
		}
	}
}

func TestUnsafeChangesRejected(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	e, err := s.CreateExperiment(ctx, "a", input(l.ID, "exp", ramp.Range{Start: 1000, End: 3000}))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Start(ctx, "a", e.ID); err != nil {
		t.Fatal(err)
	}
	cur, _ := s.GetExperiment(ctx, e.ID)
	mut := map[string]func(*ExperimentInput){
		"shrink allocation": func(in *ExperimentInput) { in.Allocation = []ramp.Range{{Start: 1000, End: 2999}} },
		"remove allocation": func(in *ExperimentInput) { in.Allocation = nil },
		"change split": func(in *ExperimentInput) {
			in.Variants[0].Split.End, in.Variants[1].Split.Start = 4000, 4000
		},
		"change payload":    func(in *ExperimentInput) { in.Variants[1].Payload = json.RawMessage(`{"on": false}`) },
		"add targeting":     func(in *ExperimentInput) { in.Targeting = json.RawMessage(`{"op":"OP_AND"}`) },
		"change key":        func(in *ExperimentInput) { in.Key = "exp2" },
		"change primary":    func(in *ExperimentInput) { in.PrimaryMetric = "revenue" },
		"change guardrails": func(in *ExperimentInput) { in.Guardrails = []string{"revenue"} },
		"change unit type":  func(in *ExperimentInput) { in.UnitType = "device_id" },
		"add holdout":       func(in *ExperimentInput) { in.HoldoutIDs = []int64{1} },
		"rename a variant":  func(in *ExperimentInput) { in.Variants[1].Key = "t" },
		"drop a variant":    func(in *ExperimentInput) { in.Variants = in.Variants[:1] },
		"ramp-down partial": func(in *ExperimentInput) { in.Allocation = []ramp.Range{{Start: 1500, End: 4000}} },
	}
	for name, f := range mut {
		t.Run(name, func(t *testing.T) {
			in := cur.ExperimentInput
			in.Variants = append([]Variant(nil), cur.Variants...)
			f(&in)
			_, _, err := s.UpdateExperiment(ctx, "a", e.ID, in)
			var u *ramp.UnsafeChangeError
			var v *ValidationError
			if !errors.As(err, &u) && !errors.As(err, &v) {
				t.Fatalf("want rejection, got %v", err)
			}
		})
	}
	// Nothing was published by the rejected changes.
	snap, _ := s.LatestSnapshot(ctx)
	if snap.GetVersion() != 1 {
		t.Fatalf("rejected changes published: version %d", snap.GetVersion())
	}
	// A no-op PUT and a description change are fine and publish nothing.
	in := cur.ExperimentInput
	in.Description = "now with a description"
	if _, pub, err := s.UpdateExperiment(ctx, "a", e.ID, in); err != nil || pub != nil {
		t.Fatalf("description edit: pub=%v err=%v", pub, err)
	}
	// JSON formatting differences are not a payload change.
	in.Variants = append([]Variant(nil), cur.Variants...)
	in.Variants[1].Payload = json.RawMessage(`{ "on" :true }`)
	if _, _, err := s.UpdateExperiment(ctx, "a", e.ID, in); err != nil {
		t.Fatalf("reformatted payload rejected: %v", err)
	}
}

// TestGuardrails: default on create, omitted means unchanged, editable in
// draft, validated.
func TestGuardrails(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	e, err := s.CreateExperiment(ctx, "a", input(l.ID, "exp"))
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(e.Guardrails, DefaultGuardrails) {
		t.Fatalf("default guardrails %v, want %v", e.Guardrails, DefaultGuardrails)
	}
	in := e.ExperimentInput
	in.Guardrails = []string{"latency_per_session", "revenue"}
	if e, _, err = s.UpdateExperiment(ctx, "a", e.ID, in); err != nil || len(e.Guardrails) != 2 {
		t.Fatalf("draft edit: %v %v", e.Guardrails, err)
	}
	in.Guardrails = nil // omitted: kept
	if e, _, err = s.UpdateExperiment(ctx, "a", e.ID, in); err != nil || len(e.Guardrails) != 2 {
		t.Fatalf("omitted guardrails: %v %v", e.Guardrails, err)
	}
	in.Guardrails = []string{} // explicitly none
	if e, _, err = s.UpdateExperiment(ctx, "a", e.ID, in); err != nil || len(e.Guardrails) != 0 {
		t.Fatalf("empty guardrails: %v %v", e.Guardrails, err)
	}
	for _, bad := range [][]string{{"Revenue"}, {"revenue", "revenue"}, {""}} {
		in.Guardrails = bad
		var v *ValidationError
		if _, _, err := s.UpdateExperiment(ctx, "a", e.ID, in); !errors.As(err, &v) {
			t.Errorf("guardrails %q: want validation error, got %v", bad, err)
		}
	}
}

// TestMetrics: the analysed metric list (phase 17): NULL by default, must
// cover the primary metric and guardrails, omitted means unchanged, frozen
// once running.
func TestMetrics(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "pricing")
	in := input(l.ID, "surge", ramp.Range{Start: 0, End: 5000})
	in.PrimaryMetric = "revenue_per_rider"
	in.Guardrails = []string{"cancellation_rate"}
	in.Metrics = []string{"revenue_per_rider", "booking_conversion", "fare_per_trip", "cancellation_rate"}
	e, err := s.CreateExperiment(ctx, "a", in)
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(e.Metrics, in.Metrics) {
		t.Fatalf("metrics %v, want %v", e.Metrics, in.Metrics)
	}
	d, err := s.CreateExperiment(ctx, "a", input(l.ID, "default", ramp.Range{Start: 9000, End: 10000}))
	if err != nil || d.Metrics != nil {
		t.Fatalf("no metrics given: %v (want nil = the default set), %v", d.Metrics, err)
	}

	var v *ValidationError
	bad := in
	bad.Key, bad.Allocation = "bad", nil
	bad.Guardrails = nil // the default guardrail (latency_per_session) is not in the list
	if _, err := s.CreateExperiment(ctx, "a", bad); !errors.As(err, &v) {
		t.Errorf("default guardrail outside metrics: want validation error, got %v", err)
	}
	for _, m := range [][]string{{}, {"Revenue"}, {"fare_per_trip", "fare_per_trip"}} {
		bad.Metrics, bad.Guardrails = m, []string{}
		if _, err := s.CreateExperiment(ctx, "a", bad); !errors.As(err, &v) {
			t.Errorf("metrics %q: want validation error, got %v", m, err)
		}
	}

	up := e.ExperimentInput
	up.Metrics = nil // omitted: kept
	if e, _, err = s.UpdateExperiment(ctx, "a", e.ID, up); err != nil || len(e.Metrics) != 4 {
		t.Fatalf("omitted metrics: %v %v", e.Metrics, err)
	}
	if _, _, err := s.Start(ctx, "a", e.ID); err != nil {
		t.Fatal(err)
	}
	up = e.ExperimentInput
	up.Metrics = []string{"revenue_per_rider", "cancellation_rate"}
	var u *ramp.UnsafeChangeError
	if _, _, err := s.UpdateExperiment(ctx, "a", e.ID, up); !errors.As(err, &u) {
		t.Fatalf("metrics changed while running: want UnsafeChangeError, got %v", err)
	}
}

func TestMutualExclusionEnforcedByDB(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	if _, err := s.CreateExperiment(ctx, "a", input(l.ID, "e1", ramp.Range{Start: 0, End: 5000})); err != nil {
		t.Fatal(err)
	}
	_, err := s.CreateExperiment(ctx, "a", input(l.ID, "e2", ramp.Range{Start: 4999, End: 6000}))
	var c *ConflictError
	if !errors.As(err, &c) {
		t.Fatalf("overlapping allocation: want ConflictError, got %v", err)
	}
	// Ramp into a neighbour's buckets is also a conflict.
	e2, err := s.CreateExperiment(ctx, "a", input(l.ID, "e2", ramp.Range{Start: 5000, End: 6000}))
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Start(ctx, "a", e2.ID); err != nil {
		t.Fatal(err)
	}
	_, _, err = s.Ramp(ctx, "a", e2.ID, []ramp.Range{{Start: 4000, End: 6000}})
	if !errors.As(err, &c) {
		t.Fatalf("ramp into neighbour: want ConflictError, got %v", err)
	}
}

func TestReuseCooldown(t *testing.T) {
	s, ctx := newStore(t, time.Hour)
	l := mustLayer(t, s, "home")
	e1, _ := s.CreateExperiment(ctx, "a", input(l.ID, "e1", ramp.Range{Start: 0, End: 1000}))
	if _, _, err := s.Start(ctx, "a", e1.ID); err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Stop(ctx, "a", e1.ID); err != nil {
		t.Fatal(err)
	}
	_, err := s.CreateExperiment(ctx, "a", input(l.ID, "e2", ramp.Range{Start: 500, End: 1500}))
	var c *ConflictError
	if !errors.As(err, &c) {
		t.Fatalf("reuse within cooldown: want ConflictError, got %v", err)
	}
	if _, err := s.CreateExperiment(ctx, "a", input(l.ID, "e2", ramp.Range{Start: 1000, End: 1500})); err != nil {
		t.Fatalf("fresh buckets rejected: %v", err)
	}
}

func TestLayerUnitTypeConsistency(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	if _, err := s.CreateExperiment(ctx, "a", input(l.ID, "e1", ramp.Range{Start: 0, End: 10})); err != nil {
		t.Fatal(err)
	}
	in := input(l.ID, "e2", ramp.Range{Start: 10, End: 20})
	in.UnitType = "device_id"
	var v *ValidationError
	if _, err := s.CreateExperiment(ctx, "a", in); !errors.As(err, &v) {
		t.Fatalf("mixed unit types: want ValidationError, got %v", err)
	}
}

func TestInvalidInputs(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	cases := map[string]func(*ExperimentInput){
		"split gap":     func(in *ExperimentInput) { in.Variants[1].Split.Start = 5001 },
		"no control":    func(in *ExperimentInput) { in.Variants[0].IsControl = false },
		"bad payload":   func(in *ExperimentInput) { in.Variants[0].Payload = json.RawMessage(`[1]`) },
		"bad range":     func(in *ExperimentInput) { in.Allocation = []ramp.Range{{Start: 9000, End: 10001}} },
		"bad targeting": func(in *ExperimentInput) { in.Targeting = json.RawMessage(`{"op":"OP_XOR"}`) },
		"bad semver rule": func(in *ExperimentInput) {
			in.Targeting = json.RawMessage(`{"op":"OP_AND","conditions":[{"attribute":"v","operator":"OPERATOR_SEMVER_GT","values":["x"]}]}`)
		},
		"missing owner":   func(in *ExperimentInput) { in.Owner = "" },
		"bad key":         func(in *ExperimentInput) { in.Key = "Has Spaces" },
		"unknown layer":   func(in *ExperimentInput) { in.LayerID = 999 },
		"unknown holdout": func(in *ExperimentInput) { in.HoldoutIDs = []int64{999} },
	}
	for name, f := range cases {
		t.Run(name, func(t *testing.T) {
			in := input(l.ID, "e", ramp.Range{Start: 0, End: 10})
			f(&in)
			_, err := s.CreateExperiment(ctx, "a", in)
			var v *ValidationError
			if !errors.As(err, &v) {
				t.Fatalf("want ValidationError, got %v", err)
			}
		})
	}
	// Start without allocation.
	e, err := s.CreateExperiment(ctx, "a", input(l.ID, "e"))
	if err != nil {
		t.Fatal(err)
	}
	var v *ValidationError
	if _, _, err := s.Start(ctx, "a", e.ID); !errors.As(err, &v) {
		t.Fatalf("start without allocation: %v", err)
	}
}

func TestHoldoutInSnapshot(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	h, err := s.CreateHoldout(ctx, "a", Holdout{Key: "global", Buckets: ramp.Range{Start: 0, End: 500}})
	if err != nil {
		t.Fatal(err)
	}
	in := input(l.ID, "e", ramp.Range{Start: 0, End: 10000})
	in.HoldoutIDs = []int64{h.ID}
	e, err := s.CreateExperiment(ctx, "a", in)
	if err != nil {
		t.Fatal(err)
	}
	if _, _, err := s.Start(ctx, "a", e.ID); err != nil {
		t.Fatal(err)
	}
	snap, _ := s.LatestSnapshot(ctx)
	if len(snap.GetHoldouts()) != 1 || len(snap.GetLayers()[0].GetExperiments()[0].GetHoldoutIds()) != 1 {
		t.Fatalf("holdout missing from snapshot: %v", snap)
	}
	pub, err := s.DeactivateHoldout(ctx, "a", h.ID)
	if err != nil || pub.ConfigVersion != 2 {
		t.Fatalf("deactivate: %v %v", pub, err)
	}
	snap, _ = s.LatestSnapshot(ctx)
	if len(snap.GetHoldouts()) != 0 || len(snap.GetLayers()[0].GetExperiments()[0].GetHoldoutIds()) != 0 {
		t.Fatalf("inactive holdout still in snapshot: %v", snap)
	}
	if _, err := eval.Compile(snap); err != nil {
		t.Fatal(err)
	}
}

// Concurrent publishes must produce gap-free versions 1..N (DECISIONS.md D4).
func TestConcurrentPublishesAreGapFree(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	const n = 20
	ids := make([]int64, n)
	for i := range ids {
		e, err := s.CreateExperiment(ctx, "a", input(l.ID, "e"+string(rune('a'+i)), ramp.Range{Start: i * 100, End: i*100 + 100}))
		if err != nil {
			t.Fatal(err)
		}
		ids[i] = e.ID
	}
	var wg sync.WaitGroup
	versions := make(chan int64, n)
	for _, id := range ids {
		wg.Add(1)
		go func(id int64) {
			defer wg.Done()
			_, pub, err := s.Start(ctx, "a", id)
			if err != nil {
				t.Error(err)
				return
			}
			versions <- pub.ConfigVersion
		}(id)
	}
	wg.Wait()
	close(versions)
	seen := map[int64]bool{}
	for v := range versions {
		seen[v] = true
	}
	for v := int64(1); v <= n; v++ {
		if !seen[v] {
			t.Fatalf("version %d missing; got %v", v, seen)
		}
	}
	snap, _ := s.LatestSnapshot(ctx)
	if snap.GetVersion() != n || len(snap.GetLayers()[0].GetExperiments()) != n {
		t.Fatalf("latest snapshot v%d has %d experiments", snap.GetVersion(), len(snap.GetLayers()[0].GetExperiments()))
	}
}
