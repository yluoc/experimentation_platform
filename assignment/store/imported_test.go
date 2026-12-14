package store

import (
	"errors"
	"testing"

	"github.com/yluoc/experimentation_platform/assignment/ramp"
)

// An imported dataset (source = 'imported', migration 0005) is read-only:
// every mutating call is refused with a ConflictError and changes nothing.
func TestImportedExperimentIsReadOnly(t *testing.T) {
	s, ctx := newStore(t, 0)
	l := mustLayer(t, s, "imp")
	e, err := s.CreateExperiment(ctx, "a", input(l.ID, "draft-imp", ramp.Range{Start: 0, End: 1000}))
	if err != nil {
		t.Fatal(err)
	}
	if e.Source != "native" {
		t.Fatalf("new experiment source %q, want native", e.Source)
	}
	if _, err := s.pool.Exec(ctx, `UPDATE experiments SET source = 'imported' WHERE id = $1`, e.ID); err != nil {
		t.Fatal(err)
	}
	got, err := s.GetExperiment(ctx, e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if got.Source != SourceImported {
		t.Fatalf("source %q, want imported", got.Source)
	}

	calls := map[string]func() error{
		"update": func() error { _, _, err := s.UpdateExperiment(ctx, "a", e.ID, input(l.ID, "draft-imp")); return err },
		"ramp": func() error {
			_, _, err := s.Ramp(ctx, "a", e.ID, []ramp.Range{{Start: 0, End: 2000}})
			return err
		},
		"start":  func() error { _, _, err := s.Start(ctx, "a", e.ID); return err },
		"stop":   func() error { _, _, err := s.Stop(ctx, "a", e.ID); return err },
		"delete": func() error { return s.DeleteExperiment(ctx, "a", e.ID) },
	}
	for name, f := range calls {
		var cerr *ConflictError
		if err := f(); !errors.As(err, &cerr) {
			t.Errorf("%s: err %v, want a ConflictError", name, err)
		}
	}
	after, err := s.GetExperiment(ctx, e.ID)
	if err != nil {
		t.Fatal(err)
	}
	if after.Status != got.Status || after.Source != SourceImported {
		t.Errorf("changed: status %s -> %s", got.Status, after.Status)
	}
}
