package actions

import (
	"context"
	"errors"
	"io"
	"log/slog"
	"sync"
	"testing"
	"time"

	"github.com/yluoc/experimentation_platform/guardrails/engine"
)

type fakeStop struct {
	mu    sync.Mutex
	calls []int64
	fail  error
	// stopped mimics the admin API: a second stop of the same experiment is a 409.
	stopped map[int64]bool
	audits  int
}

func (f *fakeStop) Stop(_ context.Context, id int64, reason []byte) (int64, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.calls = append(f.calls, id)
	if f.fail != nil {
		return 0, f.fail
	}
	if f.stopped == nil {
		f.stopped = map[int64]bool{}
	}
	if f.stopped[id] {
		return 0, ErrAlreadyStopped
	}
	if len(reason) == 0 {
		panic("no reason")
	}
	f.stopped[id] = true
	f.audits++
	return 100 + id, nil
}

type fakeAlert struct{ got []map[string]any }

func (f *fakeAlert) Alert(_ context.Context, p map[string]any) error {
	f.got = append(f.got, p)
	return nil
}

func (f *fakeAlert) kinds() map[string]int {
	m := map[string]int{}
	for _, p := range f.got {
		m[p["kind"].(string)]++
	}
	return m
}

// memStore mimics guardrail_actions with its unique kill index.
type memStore struct {
	rows  []Record
	kills map[int64]string // exp -> stop_status
}

func (m *memStore) ClaimKill(_ context.Context, r Record) (int64, bool, error) {
	if m.kills == nil {
		m.kills = map[int64]string{}
	}
	if s, ok := m.kills[r.ExpID]; ok {
		return r.ExpID, s == "done", nil
	}
	m.kills[r.ExpID] = "pending"
	m.rows = append(m.rows, r)
	return r.ExpID, false, nil
}

func (m *memStore) FinishKill(_ context.Context, id, _ int64, err error) error {
	if err != nil {
		m.kills[id] = "failed"
	} else {
		m.kills[id] = "done"
	}
	return nil
}

func (m *memStore) Insert(_ context.Context, r Record) error { m.rows = append(m.rows, r); return nil }

func (m *memStore) KilledExperiments(context.Context) ([]int64, error) {
	var out []int64
	for id, s := range m.kills {
		if s == "done" {
			out = append(out, id)
		}
	}
	return out, nil
}

func (m *memStore) count(action string) int {
	n := 0
	for _, r := range m.rows {
		if r.Action == action {
			n++
		}
	}
	return n
}

type clock struct{ t time.Time }

func (c *clock) now() time.Time { return c.t }

func setup() (*Actuator, *fakeStop, *fakeAlert, *memStore, *clock) {
	st, al, ms := &fakeStop{}, &fakeAlert{}, &memStore{}
	c := &clock{time.Date(2026, 12, 5, 12, 0, 0, 0, time.UTC)}
	a := New(st, al, ms, Options{Now: c.now, Log: slog.New(slog.NewTextHandler(io.Discard, nil)), DashboardURL: "http://dash"})
	return a, st, al, ms, c
}

func result(exp int64, status string, autoKill, dry bool) engine.Result {
	return engine.Result{ExpID: exp, ExpKey: "e", Status: status, AutoKillEnabled: autoKill, DryRun: dry,
		Check:  engine.Check{Name: "error_rate", Type: engine.RateIncrease, Action: "auto_kill"},
		Detail: map[string]float64{"delta": 0.04}}
}

func TestRepeatedTriggersOneStopOneAudit(t *testing.T) {
	a, st, al, ms, c := setup()
	ctx := context.Background()
	for range 50 {
		a.Handle(ctx, result(1, engine.StatusTriggered, true, false))
		c.t = c.t.Add(time.Second)
	}
	// A restarted bot (fresh Actuator, same store) replaying the trigger.
	b := New(st, al, ms, Options{Now: c.now, Log: slog.New(slog.NewTextHandler(io.Discard, nil))})
	if err := b.Init(ctx); err != nil {
		t.Fatal(err)
	}
	b.Handle(ctx, result(1, engine.StatusTriggered, true, false))
	if len(st.calls) != 1 || st.audits != 1 || ms.count(ActKill) != 1 || al.kinds()["auto_kill"] != 1 {
		t.Fatalf("calls %v audits %d kills %d alerts %v", st.calls, st.audits, ms.count(ActKill), al.kinds())
	}
	if p := al.got[0]; p["dashboard"] != "http://dash/#/experiments/1/live" || p["numbers"].(map[string]any)["delta"] != 0.04 {
		t.Fatalf("alert payload %v", p)
	}
}

func TestStopFailureIsRetriedThenSucceeds(t *testing.T) {
	a, st, _, ms, c := setup()
	ctx := context.Background()
	st.fail = errors.New("admin down")
	a.Handle(ctx, result(1, engine.StatusTriggered, true, false))
	st.fail = nil
	c.t = c.t.Add(time.Second)
	a.Handle(ctx, result(1, engine.StatusTriggered, true, false))
	a.Handle(ctx, result(1, engine.StatusTriggered, true, false))
	if len(st.calls) != 2 || st.audits != 1 || ms.kills[1] != "done" || ms.count(ActKill) != 1 {
		t.Fatalf("calls %v audits %d status %v", st.calls, st.audits, ms.kills)
	}
}

func TestAlreadyStoppedCountsAsDone(t *testing.T) {
	a, st, _, ms, _ := setup()
	st.stopped = map[int64]bool{1: true} // a human stopped it first
	a.Handle(context.Background(), result(1, engine.StatusTriggered, true, false))
	if ms.kills[1] != "done" || st.audits != 0 {
		t.Fatalf("%v audits %d", ms.kills, st.audits)
	}
}

func TestAutoKillDisabledOnlyAlertsWithCooldown(t *testing.T) {
	a, st, al, ms, c := setup()
	ctx := context.Background()
	for range 10 {
		a.Handle(ctx, result(1, engine.StatusTriggered, false, false))
		c.t = c.t.Add(time.Minute)
	}
	if len(st.calls) != 0 || al.kinds()["guardrail_alert"] != 1 || ms.count(ActAlert) != 1 {
		t.Fatalf("calls %v alerts %v", st.calls, al.kinds())
	}
	c.t = c.t.Add(15 * time.Minute) // past the cooldown
	a.Handle(ctx, result(1, engine.StatusTriggered, false, false))
	if al.kinds()["guardrail_alert"] != 2 {
		t.Fatalf("alerts %v", al.kinds())
	}
}

func TestDryRunNeverStops(t *testing.T) {
	a, st, al, ms, _ := setup()
	for range 5 {
		a.Handle(context.Background(), result(1, engine.StatusTriggered, true, true))
	}
	if len(st.calls) != 0 || ms.count(ActWouldKill) != 1 || al.kinds()["dry_run_would_kill"] != 1 {
		t.Fatalf("calls %v rows %v alerts %v", st.calls, ms.rows, al.kinds())
	}
}

func TestAlertActionNeverStops(t *testing.T) {
	a, st, _, _, _ := setup()
	r := result(1, engine.StatusTriggered, true, false)
	r.Check.Action = "alert"
	a.Handle(context.Background(), r)
	if len(st.calls) != 0 {
		t.Fatal("an alert-only check stopped an experiment")
	}
}

func TestCircuitBreaker(t *testing.T) {
	a, st, al, ms, c := setup()
	ctx := context.Background()
	for id := int64(1); id <= 6; id++ {
		a.Handle(ctx, result(id, engine.StatusTriggered, true, false))
		c.t = c.t.Add(30 * time.Second)
	}
	// N = 3: the first three are stopped, the fourth opens the breaker.
	if len(st.calls) != 3 || !a.CircuitOpen() || al.kinds()["circuit_open"] != 1 || ms.count(ActCircuitOpen) != 1 {
		t.Fatalf("calls %v open %v alerts %v", st.calls, a.CircuitOpen(), al.kinds())
	}
	if ms.count(ActKillSuppressed) != 3 {
		t.Fatalf("suppressed %d", ms.count(ActKillSuppressed))
	}
	// Quiet for longer than the window: the breaker closes and kills resume.
	c.t = c.t.Add(11 * time.Minute)
	if a.CircuitOpen() {
		t.Fatal("still open")
	}
	a.Handle(ctx, result(7, engine.StatusTriggered, true, false))
	if len(st.calls) != 4 {
		t.Fatalf("calls %v", st.calls)
	}
}

func TestIncidentNeverKillsOneAlert(t *testing.T) {
	a, st, al, ms, c := setup()
	ctx := context.Background()
	for i := range 20 {
		for id := int64(1); id <= 3; id++ {
			a.Handle(ctx, result(id, engine.StatusIncident, true, false))
		}
		c.t = c.t.Add(time.Duration(i) * time.Second)
	}
	if len(st.calls) != 0 || al.kinds()["platform_incident"] != 1 || ms.count(ActIncidentAlert) != 1 {
		t.Fatalf("calls %v alerts %v", st.calls, al.kinds())
	}
	if ms.count(ActKillSuppressed) != 3 {
		t.Fatalf("suppressed %d", ms.count(ActKillSuppressed))
	}
}

func TestNotTriggeredIgnored(t *testing.T) {
	a, st, al, _, _ := setup()
	a.Handle(context.Background(), result(1, engine.StatusOK, true, false))
	a.Handle(context.Background(), result(1, engine.StatusInsufficient, true, false))
	if len(st.calls)+len(al.got) != 0 {
		t.Fatal("acted on a non-triggered result")
	}
}

// TestStopperHasOnlyStop pins the "kills only stop" rail at compile time:
// any new method on Stopper breaks this assignment.
func TestStopperHasOnlyStop(_ *testing.T) {
	type onlyStop interface {
		Stop(context.Context, int64, []byte) (int64, error)
	}
	// An onlyStop is assignable to Stopper only while Stopper has no other method.
	var _ Stopper = onlyStop(nil)
}
