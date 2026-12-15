package store

import (
	"encoding/json"
	"errors"
	"testing"

	"github.com/yluoc/experimentation_platform/assignment/ramp"
)

func TestRealtimeGuardrailsDefaultsAndOverrides(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	e, err := s.CreateExperiment(ctx, "a", input(l.ID, "exp"))
	if err != nil {
		t.Fatal(err)
	}
	if e.AutoKillEnabled || e.DryRun {
		t.Fatalf("new experiment: auto_kill_enabled=%v dry_run=%v, want both false", e.AutoKillEnabled, e.DryRun)
	}
	gs, err := s.EffectiveGuardrails(ctx, e.ID)
	if err != nil {
		t.Fatal(err)
	}
	byName := map[string]Guardrail{}
	for _, g := range gs {
		byName[g.Name] = g
	}
	want := map[string]string{"error_rate": "rate_increase", "crash_rate": "rate_increase",
		"latency_p99": "percentile_ratio", "error_rate_max": "absolute_max", "srm": "srm"}
	if len(byName) != len(want) {
		t.Fatalf("defaults %v", gs)
	}
	for n, typ := range want {
		if g := byName[n]; g.Type != typ || g.ExperimentID != nil || !g.Enabled {
			t.Errorf("default %s: %+v", n, g)
		}
	}
	if byName["srm"].Action != "alert" || byName["error_rate"].Action != "auto_kill" {
		t.Errorf("default actions: srm %s, error_rate %s", byName["srm"].Action, byName["error_rate"].Action)
	}

	// Override one default, disable another, add one.
	put := []Guardrail{
		{Name: "error_rate", Metric: "error", Type: "rate_increase", Threshold: 0.01, MinSample: 50, Action: "alert", Enabled: true},
		{Name: "crash_rate", Metric: "crash", Type: "rate_increase", Threshold: 0.001, Action: "auto_kill", Enabled: false},
		{Name: "latency_p50", Metric: "latency_ms", Type: "percentile_ratio", Threshold: 1.2, Action: "alert", Enabled: true},
	}
	gs, err = s.PutGuardrails(ctx, "a", e.ID, put)
	if err != nil {
		t.Fatal(err)
	}
	byName = map[string]Guardrail{}
	for _, g := range gs {
		byName[g.Name] = g
	}
	if len(gs) != 6 {
		t.Fatalf("effective after override: %d rows, want 6", len(gs))
	}
	if g := byName["error_rate"]; g.ExperimentID == nil || g.Threshold != 0.01 || g.Action != "alert" || g.Alpha != 0.01 || g.PersistenceWindows != 1 {
		t.Errorf("override not effective (or defaults for alpha/persistence missing): %+v", g)
	}
	if byName["crash_rate"].Enabled {
		t.Error("disabled override still enabled")
	}
	if byName["latency_p99"].ExperimentID != nil {
		t.Error("untouched default replaced")
	}
	// Another experiment still sees the defaults.
	e2, err := s.CreateExperiment(ctx, "a", input(l.ID, "exp2"))
	if err != nil {
		t.Fatal(err)
	}
	gs2, _ := s.EffectiveGuardrails(ctx, e2.ID)
	for _, g := range gs2 {
		if g.ExperimentID != nil {
			t.Errorf("experiment 2 sees experiment 1's override %+v", g)
		}
	}
	// Bad input.
	var v *ValidationError
	if _, err := s.PutGuardrails(ctx, "a", e.ID, []Guardrail{{Name: "x"}}); !errors.As(err, &v) {
		t.Errorf("incomplete guardrail: %v", err)
	}
	if _, err := s.EffectiveGuardrails(ctx, 9999); !errors.Is(err, ErrNotFound) {
		t.Errorf("missing experiment: %v", err)
	}
}

func TestGuardrailSettingsAndStopReason(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "home")
	e, err := s.CreateExperiment(ctx, "a", input(l.ID, "exp", ramp.Range{Start: 0, End: 10000}))
	if err != nil {
		t.Fatal(err)
	}
	on := true
	if e, err = s.SetGuardrailSettings(ctx, "owner", e.ID, GuardrailSettings{AutoKillEnabled: &on}); err != nil {
		t.Fatal(err)
	}
	if !e.AutoKillEnabled || e.DryRun {
		t.Fatalf("after enabling auto-kill: %v %v", e.AutoKillEnabled, e.DryRun)
	}
	if e, err = s.SetGuardrailSettings(ctx, "owner", e.ID, GuardrailSettings{DryRun: &on}); err != nil {
		t.Fatal(err)
	}
	if !e.AutoKillEnabled || !e.DryRun {
		t.Fatalf("nil field must be left unchanged: %v %v", e.AutoKillEnabled, e.DryRun)
	}
	if _, pub, err := s.Start(ctx, "owner", e.ID); err != nil || pub == nil {
		t.Fatalf("start: %v", err)
	}
	reason := json.RawMessage(`{"check":"error_rate","p_value":0.001}`)
	e, pub, err := s.StopWithReason(ctx, "guardrail-bot", e.ID, reason)
	if err != nil || pub == nil || e.Status != "stopped" {
		t.Fatalf("stop: %v %v %v", e.Status, pub, err)
	}
	// A second stop is a conflict (the bot treats it as already done).
	var c *ConflictError
	if _, _, err := s.StopWithReason(ctx, "guardrail-bot", e.ID, reason); !errors.As(err, &c) {
		t.Fatalf("second stop: %v", err)
	}
	audit, err := s.ListAudit(ctx, "experiment", e.ID, 10)
	if err != nil {
		t.Fatal(err)
	}
	var sawSettings, sawStop bool
	for _, a := range audit {
		switch a.Action {
		case "experiment.guardrail_settings":
			sawSettings = true
		case "experiment.stop":
			sawStop = true
			var r map[string]any
			if a.Actor != "guardrail-bot" || json.Unmarshal(a.Reason, &r) != nil || r["check"] != "error_rate" {
				t.Errorf("stop audit entry: actor %s reason %s", a.Actor, a.Reason)
			}
		}
	}
	if !sawSettings || !sawStop {
		t.Errorf("audit log missing entries: %+v", audit)
	}
}
