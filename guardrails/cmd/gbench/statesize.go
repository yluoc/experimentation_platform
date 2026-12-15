package main

import (
	"flag"
	"fmt"
	"runtime"
	"strconv"
	"time"

	"google.golang.org/protobuf/types/known/timestamppb"

	"github.com/yluoc/experimentation_platform/guardrails/engine"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

// statesize measures the join state: Go heap and checkpoint (gob) size for
// N tracked units, each exposed to two experiments, plus untagged events
// waiting for an exposure. Results go to stdout (make guardrail-bench saves
// them in state_size.txt).
func statesize(args []string) error {
	fs := flag.NewFlagSet("statesize", flag.ExitOnError)
	_ = fs.Parse(args)
	start := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	cfg := func(id int64) engine.Experiment {
		return engine.Experiment{ID: id, Key: "e" + strconv.FormatInt(id, 10), Start: start,
			Variants: []engine.Variant{{Key: "control", Weight: 0.5, Control: true}, {Key: "treatment", Weight: 0.5}}}
	}
	fmt.Println("units  experiments/unit  pending  heap_MB  heap_B/unit  checkpoint_MB  checkpoint_B/unit  marshal_ms")
	for _, n := range []int{100_000, 500_000, 1_000_000, 2_000_000} {
		runtime.GC()
		var m0 runtime.MemStats
		runtime.ReadMemStats(&m0)
		e := engine.New(engine.DefaultOptions())
		e.SetConfig([]engine.Experiment{cfg(1), cfg(2)})
		ts := timestamppb.New(start.Add(time.Minute))
		for u := 0; u < n; u++ {
			id := "user-" + strconv.Itoa(u)
			for _, x := range []int64{1, 2} {
				v := "control"
				if (u+int(x))%2 == 0 {
					v = "treatment"
				}
				e.Exposure(&abv1.ExposureEvent{ExperimentId: x, Variant: v, UnitId: id, Ts: ts})
			}
		}
		// Untagged events of units with no exposure yet (the pending buffer).
		pending := 10_000
		for u := 0; u < pending; u++ {
			e.Metric(&abv1.MetricEvent{MetricName: "request", Value: 1, UnitId: "new-" + strconv.Itoa(u), Ts: ts})
		}
		runtime.GC()
		var m1 runtime.MemStats
		runtime.ReadMemStats(&m1)
		t0 := time.Now()
		b, err := e.Marshal()
		if err != nil {
			return err
		}
		ms := float64(time.Since(t0).Microseconds()) / 1000
		heap := float64(m1.HeapAlloc) - float64(m0.HeapAlloc)
		fmt.Printf("%7d  %16d  %7d  %7.1f  %11.0f  %13.1f  %17.0f  %10.0f\n", e.TrackedUnits(), 2, e.PendingEvents(),
			heap/1e6, heap/float64(n), float64(len(b))/1e6, float64(len(b))/float64(n), ms)
		runtime.KeepAlive(e)
	}
	return nil
}
