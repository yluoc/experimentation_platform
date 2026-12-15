// Command assign evaluates units against a ConfigSnapshot with the real SDK
// evaluator (sdk/go/eval). The Python simulator uses it so that simulated
// assignments are exactly what a production SDK would compute (DECISIONS.md D21).
//
// Usage:
//
//	assign -snapshot snapshot.json < units.jsonl > assignments.jsonl
//
// The snapshot is an abplatform.v1.ConfigSnapshot in protojson form. Each
// input line is {"ids": {"user_id": "u1"}, "attrs": {"country": "US"}}; each
// output line (same order) is {"assignments": [{"experiment_id": 10, ...}]}
// with one entry per layer the unit is in an experiment of (Snapshot.Evaluate).
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"

	"google.golang.org/protobuf/encoding/protojson"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"
)

type input struct {
	IDs   map[string]string `json:"ids"`
	Attrs map[string]string `json:"attrs"`
}

type assignment struct {
	ExperimentID  int64  `json:"experiment_id"`
	Experiment    string `json:"experiment"`
	LayerID       int64  `json:"layer_id"`
	Variant       string `json:"variant"`
	UnitType      string `json:"unit_type"`
	UnitID        string `json:"unit_id"`
	ConfigVersion int64  `json:"config_version"`
}

type output struct {
	Assignments []assignment `json:"assignments"`
}

func main() {
	snapPath := flag.String("snapshot", "", "path to a protojson ConfigSnapshot (required)")
	flag.Parse()
	if *snapPath == "" {
		fmt.Fprintln(os.Stderr, "assign: -snapshot is required")
		os.Exit(2)
	}
	if err := run(*snapPath, os.Stdin, os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "assign:", err)
		os.Exit(1)
	}
}

func loadSnapshot(path string) (*eval.Snapshot, error) {
	raw, err := os.ReadFile(path) //nolint:gosec // path is an operator-supplied flag
	if err != nil {
		return nil, err
	}
	pb := &abv1.ConfigSnapshot{}
	if err := protojson.Unmarshal(raw, pb); err != nil {
		return nil, fmt.Errorf("parse snapshot: %w", err)
	}
	return eval.Compile(pb)
}

func run(snapPath string, in io.Reader, out io.Writer) error {
	snap, err := loadSnapshot(snapPath)
	if err != nil {
		return err
	}
	sc := bufio.NewScanner(in)
	sc.Buffer(make([]byte, 64*1024), 16*1024*1024)
	w := bufio.NewWriterSize(out, 1<<20)
	enc := json.NewEncoder(w)
	var buf []eval.Assignment
	line := 0
	for sc.Scan() {
		line++
		var u input
		if err := json.Unmarshal(sc.Bytes(), &u); err != nil {
			return fmt.Errorf("line %d: %w", line, err)
		}
		buf = snap.EvaluateInto(buf[:0], eval.UnitContext{IDs: u.IDs, Attrs: u.Attrs})
		o := output{Assignments: make([]assignment, 0, len(buf))}
		for _, a := range buf {
			o.Assignments = append(o.Assignments, assignment{
				ExperimentID: a.ExperimentID, Experiment: a.ExperimentKey, LayerID: a.LayerID,
				Variant: a.Variant, UnitType: a.UnitType, UnitID: a.UnitID, ConfigVersion: a.ConfigVersion,
			})
		}
		if err := enc.Encode(o); err != nil {
			return err
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return w.Flush()
}
