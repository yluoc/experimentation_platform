// Command pqcheck compares a Parquet data tree with a simulator run's
// ground_truth.json and exits non-zero on any mismatch:
//
//   - rows per topic (on-time + late) equal the events the simulator delivered,
//     duplicates included (the sink must neither lose nor add records);
//   - rows under late/ equal the simulator's late_beyond_window count;
//   - duplicate event_ids equal the injected duplicates (dedupe is analysis's job);
//   - no (partition, offset) appears twice, no .tmp files, no misplaced rows.
//
// Usage: pqcheck -data data -ground-truth data/runs/e2e/ground_truth.json
package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"os"
	"time"

	"github.com/yluoc/experimentation_platform/sink/datacheck"
)

type groundTruth struct {
	Delivery map[string]struct {
		Events           int64 `json:"events"`
		Duplicates       int64 `json:"duplicates"`
		LateBeyondWindow int64 `json:"late_beyond_window"`
	} `json:"delivery"`
}

type result struct {
	Topics   map[string]*datacheck.TopicReport `json:"topics"`
	TmpFiles int                               `json:"tmp_files"`
	Problems []string                          `json:"problems"`
	OK       bool                              `json:"ok"`
}

func main() {
	data := flag.String("data", "data", "data root")
	gtPath := flag.String("ground-truth", "", "simulator ground_truth.json (required)")
	maxSkew := flag.Duration("max-skew", time.Hour, "must match the sink's -max-skew")
	sinkStats := flag.String("sink-stats", "", "optional sink -stats-out file: its counters must match too")
	flag.Parse()
	res, err := check(*data, *gtPath, *maxSkew, *sinkStats)
	if err != nil {
		fmt.Fprintln(os.Stderr, "pqcheck:", err)
		os.Exit(2)
	}
	b, _ := json.MarshalIndent(res, "", "  ")
	fmt.Println(string(b))
	if !res.OK {
		os.Exit(1)
	}
}

func check(data, gtPath string, maxSkew time.Duration, sinkStats string) (*result, error) {
	raw, err := os.ReadFile(gtPath) //nolint:gosec // operator-supplied path
	if err != nil {
		return nil, err
	}
	var gt groundTruth
	if err := json.Unmarshal(raw, &gt); err != nil {
		return nil, err
	}
	rep, err := datacheck.Scan(data, maxSkew)
	if err != nil {
		return nil, err
	}
	res := &result{Topics: rep.Topics, TmpFiles: len(rep.TmpFiles)}
	problem := func(format string, a ...any) { res.Problems = append(res.Problems, fmt.Sprintf(format, a...)) }
	if len(rep.TmpFiles) > 0 {
		problem("%d leftover .tmp files", len(rep.TmpFiles))
	}
	for topic, want := range gt.Delivery {
		tr := rep.Topics[topic]
		if tr == nil {
			problem("%s: no files", topic)
			continue
		}
		if got := tr.OnTimeRows + tr.LateRows; got != want.Events {
			problem("%s: %d rows, simulator delivered %d", topic, got, want.Events)
		}
		if tr.LateRows != want.LateBeyondWindow {
			problem("%s: %d late rows, simulator delayed %d beyond the window", topic, tr.LateRows, want.LateBeyondWindow)
		}
		if tr.DuplicateEventIDs != want.Duplicates {
			problem("%s: %d duplicate event_ids, simulator injected %d", topic, tr.DuplicateEventIDs, want.Duplicates)
		}
		if tr.DuplicateOffsets != 0 {
			problem("%s: %d rows share a (partition, offset)", topic, tr.DuplicateOffsets)
		}
		if tr.MisplacedRows != 0 {
			problem("%s: %d rows outside their event-time hour", topic, tr.MisplacedRows)
		}
	}
	if sinkStats != "" {
		if err := checkCounters(sinkStats, gt, problem); err != nil {
			return nil, err
		}
	}
	res.OK = len(res.Problems) == 0
	return res, nil
}

// checkCounters compares the sink's own counters with the ground truth: the
// late-event counter must equal the events the simulator delayed beyond the
// window, and nothing may have failed to decode.
func checkCounters(path string, gt groundTruth, problem func(string, ...any)) error {
	raw, err := os.ReadFile(path) //nolint:gosec // operator-supplied path
	if err != nil {
		return err
	}
	var st struct {
		Counters map[string]float64 `json:"counters"`
	}
	if err := json.Unmarshal(raw, &st); err != nil {
		return err
	}
	for topic, want := range gt.Delivery {
		if got := st.Counters["abp_sink_late_events_total{topic="+topic+"}"]; int64(got) != want.LateBeyondWindow {
			problem("%s: sink counted %v late events, simulator delayed %d beyond the window", topic, got, want.LateBeyondWindow)
		}
		if got := st.Counters["abp_sink_decode_errors_total{topic="+topic+"}"]; got != 0 {
			problem("%s: sink counted %v decode errors", topic, got)
		}
	}
	return nil
}
