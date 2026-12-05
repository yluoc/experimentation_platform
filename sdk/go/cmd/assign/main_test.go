package main

import (
	"bytes"
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"
)

const goldenFile = "../../../../testdata/bucketing_vectors.json"

// TestGoldenThroughCLI feeds every full-evaluation golden case (from the
// independent Python implementation) through the CLI's stdin/stdout path.
func TestGoldenThroughCLI(t *testing.T) {
	raw, err := os.ReadFile(goldenFile)
	if err != nil {
		t.Fatal(err)
	}
	var g struct {
		Snapshot   json.RawMessage `json:"snapshot"`
		Evaluation []struct {
			IDs      map[string]string `json:"ids"`
			Attrs    map[string]string `json:"attrs"`
			Expected []struct {
				Experiment string `json:"experiment"`
				Variant    string `json:"variant"`
			} `json:"expected"`
		} `json:"evaluation"`
	}
	if err := json.Unmarshal(raw, &g); err != nil {
		t.Fatal(err)
	}
	snapPath := filepath.Join(t.TempDir(), "snapshot.json")
	if err := os.WriteFile(snapPath, g.Snapshot, 0o600); err != nil {
		t.Fatal(err)
	}
	var in bytes.Buffer
	for _, c := range g.Evaluation {
		b, _ := json.Marshal(input{IDs: c.IDs, Attrs: c.Attrs})
		in.Write(b)
		in.WriteByte('\n')
	}
	var out bytes.Buffer
	if err := run(snapPath, &in, &out); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimRight(out.String(), "\n"), "\n")
	if len(lines) != len(g.Evaluation) {
		t.Fatalf("got %d output lines for %d inputs", len(lines), len(g.Evaluation))
	}
	for i, c := range g.Evaluation {
		var o output
		if err := json.Unmarshal([]byte(lines[i]), &o); err != nil {
			t.Fatal(err)
		}
		var got, want []string
		for _, a := range o.Assignments {
			got = append(got, a.Experiment+"="+a.Variant)
		}
		for _, e := range c.Expected {
			want = append(want, e.Experiment+"="+e.Variant)
		}
		sort.Strings(got)
		sort.Strings(want)
		if strings.Join(got, ",") != strings.Join(want, ",") {
			t.Errorf("case %d: got %v, want %v", i, got, want)
		}
	}
}

func TestRejectsBadInput(t *testing.T) {
	snapPath := filepath.Join(t.TempDir(), "s.json")
	if err := os.WriteFile(snapPath, []byte(`{"version":"1"}`), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := run(snapPath, strings.NewReader("not json\n"), &bytes.Buffer{}); err == nil {
		t.Fatal("expected an error for a malformed line")
	}
	if err := run(filepath.Join(t.TempDir(), "missing.json"), strings.NewReader(""), &bytes.Buffer{}); err == nil {
		t.Fatal("expected an error for a missing snapshot")
	}
}
