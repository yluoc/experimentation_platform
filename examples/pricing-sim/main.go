// Command pricing-sim is an external fare service that A/B tests two surge
// pricing rules with the abplatform Go SDK (phase 17;
// docs/INTEGRATION_PRICING.md). Riders arrive, ask for fare quotes, book,
// cancel or complete trips. The demand model is seeded and its true effects
// are known (model.go), so the analysis can be checked against them.
//
// Two modes:
//
//	-mode kafka   the real SDK client against the assignment service: config
//	              over gRPC, GetVariant at every quote (exposures logged by the
//	              SDK), events with client.Track, both to Kafka. Real time.
//	-mode lines   no services: the SDK evaluator on a snapshot built here,
//	              events written as event lines (sink/eventline format) with
//	              simulated timestamps, for `replay -mode parquet`. Used by the
//	              200-seed A/A check (validation/pricing_aa.py).
//
// Both print the true effects as JSON (-truth) and a one-line summary.
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log"
	"os"
	"time"

	"github.com/yluoc/experimentation_platform/sdk/go/client"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"
	"github.com/yluoc/experimentation_platform/sdk/go/exposure"
	"github.com/yluoc/experimentation_platform/sdk/go/kafkasink"
	"github.com/yluoc/experimentation_platform/sdk/go/track"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

const unitType = "rider_id"

func main() {
	var (
		mode       = flag.String("mode", "kafka", "kafka | lines")
		riders     = flag.Int("riders", 40000, "riders to simulate")
		seed       = flag.Uint64("seed", 1, "random seed")
		expKey     = flag.String("experiment", "surge_rule_v1", "the A/B experiment's key")
		aaKey      = flag.String("aa-experiment", "", "kafka mode: an A/A experiment to evaluate at each quote too (exposures only)")
		convShift  = flag.Float64("conv-shift", DefaultDemand.ConvShift, "true booking-probability shift under the treatment rule")
		uplift     = flag.Float64("uplift", 1.08, "lines mode: the treatment rule's uplift (kafka mode reads it from the payload)")
		aa         = flag.Bool("aa", false, "lines mode: both arms get the default rule (A/A)")
		target     = flag.String("assignment", "localhost:9090", "kafka mode: assignment service gRPC address")
		brokers    = flag.String("brokers", "localhost:19092", "kafka mode: Kafka brokers")
		out        = flag.String("out", "", "lines mode: event-lines output file")
		start      = flag.String("start", "2026-03-02T00:00:00Z", "lines mode: first arrival (RFC 3339)")
		days       = flag.Int("days", 3, "lines mode: arrivals spread over this many days")
		truthPath  = flag.String("truth", "", "write the true effects as JSON here")
		waitConfig = flag.Duration("wait-config", 30*time.Second, "kafka mode: how long to wait for the first config")
	)
	flag.Parse()
	demand := DefaultDemand
	demand.ConvShift = *convShift

	var truth Truth
	var err error
	switch *mode {
	case "kafka":
		truth, err = runKafka(*target, *brokers, *expKey, *aaKey, *riders, *seed, demand, *waitConfig)
	case "lines":
		t0, perr := time.Parse(time.RFC3339, *start)
		if perr != nil {
			log.Fatal(perr)
		}
		truth, err = runLines(*out, *riders, *seed, demand, *uplift, *aa, t0, *days)
	default:
		err = fmt.Errorf("unknown -mode %q", *mode)
	}
	if err != nil {
		log.Fatal(err)
	}
	if *truthPath != "" {
		b, _ := json.MarshalIndent(truth, "", "  ")
		if err := os.WriteFile(*truthPath, append(b, '\n'), 0o600); err != nil {
			log.Fatal(err)
		}
	}
}

// fareService is the part of the fare service the experiment touches.
type fareService struct {
	c      *client.Client
	expKey string
	aaKey  string
	badCfg int
}

// rule is what the service does at fare-quote time: GetVariant (which logs
// the exposure), then the variant's rule, or the default rule when the rider
// is not in the experiment or there is no config yet (no exposure then).
func (s *fareService) rule(ctx context.Context, u eval.UnitContext) SurgeRule {
	if s.aaKey != "" {
		s.c.GetVariant(ctx, s.aaKey, u)
	}
	a, in := s.c.GetVariant(ctx, s.expKey, u)
	if !in {
		return DefaultRule
	}
	r, err := ParseRule(a.Payload)
	if err != nil {
		s.badCfg++
		return DefaultRule
	}
	return r
}

func runKafka(target, brokers, expKey, aaKey string, riders int, seed uint64, d Demand, wait time.Duration) (Truth, error) {
	ctx := context.Background()
	es, err := kafkasink.New([]string{brokers}, "")
	if err != nil {
		return Truth{}, err
	}
	ms, err := kafkasink.NewMetrics([]string{brokers}, "")
	if err != nil {
		return Truth{}, err
	}
	c, err := client.New(client.Options{
		Target: target, ClientID: "pricing-sim",
		ExposureSink: es, Exposure: exposure.Options{QueueSize: 1 << 18, DedupeSize: 1 << 18},
		MetricSink: ms, Metrics: track.Options{QueueSize: 1 << 21},
		TrackUnitType: unitType,
	})
	if err != nil {
		return Truth{}, err
	}
	wctx, cancel := context.WithTimeout(ctx, wait)
	defer cancel()
	if err := c.WaitForConfig(wctx); err != nil {
		return Truth{}, fmt.Errorf("no config from %s: %w", target, err)
	}
	treatment, err := variantRule(c.Snapshot(), expKey, "treatment")
	if err != nil {
		return Truth{}, err
	}
	svc := &fareService{c: c, expKey: expKey, aaKey: aaKey}
	t0 := time.Now()
	var quotes, bookings, trips int
	for i := 0; i < riders; i++ {
		rng := RiderRNG(seed, i)
		u := eval.UnitContext{IDs: map[string]string{unitType: fmt.Sprintf("rider-%d-%d", seed, i)}}
		for _, q := range d.Rider(rng, svc.rule(ctx, u)) {
			quotes++
			c.Track(ctx, u, "fare_quote", 1)
			if !q.Booked {
				continue
			}
			bookings++
			c.Track(ctx, u, "booking", 1)
			if q.Cancelled {
				c.Track(ctx, u, "cancellation", 1)
				continue
			}
			trips++
			c.Track(ctx, u, "trip_completed", 1)
			c.Track(ctx, u, "fare_amount", q.Fare)
		}
	}
	cctx, ccancel := context.WithTimeout(ctx, time.Minute)
	defer ccancel()
	if err := c.Close(cctx); err != nil {
		return Truth{}, err
	}
	xs, mt := c.ExposureStats(), c.MetricStats()
	fmt.Printf("pricing-sim kafka: %d riders, %d quotes, %d bookings, %d trips in %.1f s; "+
		"exposures emitted %d deduped %d dropped %d failed %d; metric events emitted %d dropped %d failed %d; "+
		"unusable payloads %d\n",
		riders, quotes, bookings, trips, time.Since(t0).Seconds(),
		xs.Emitted, xs.Deduped, xs.Dropped, xs.Failed, mt.Emitted, mt.Dropped, mt.Failed, svc.badCfg)
	if xs.Dropped+xs.Failed+mt.Dropped+mt.Failed > 0 {
		return Truth{}, fmt.Errorf("events were lost; the analysis would not see them")
	}
	return d.TrueEffects(treatment), nil
}

// variantRule reads a variant's rule from the published snapshot.
func variantRule(s *eval.Snapshot, key, variant string) (SurgeRule, error) {
	for i := 0; i < 100000; i++ {
		u := eval.UnitContext{IDs: map[string]string{unitType: fmt.Sprintf("probe-%d", i)}}
		if a, in := s.GetVariant(key, u); in && a.Variant == variant {
			return ParseRule(a.Payload)
		}
	}
	return SurgeRule{}, fmt.Errorf("experiment %q has no %q variant in the published config", key, variant)
}

// Lines mode: experiment 1 in layer 1, 50/50, payloads as the admin API would hold them.
func linesSnapshot(uplift float64, aa bool) (*eval.Snapshot, error) {
	treat := DefaultRule
	if !aa {
		treat = SurgeRule{SchemaVersion: 1, Rule: "demand_scaled", BaseFare: DefaultRule.BaseFare,
			PerKm: DefaultRule.PerKm, SurgeCap: DefaultRule.SurgeCap, Uplift: uplift}
	}
	cp, _ := json.Marshal(DefaultRule)
	tp, _ := json.Marshal(treat)
	return eval.Compile(&abv1.ConfigSnapshot{Version: 1, Layers: []*abv1.Layer{{
		Id: 1, Key: "pricing", Salt: "pricing-layer",
		Experiments: []*abv1.Experiment{{
			Id: 1, Key: "surge_rule_v1", Salt: "surge-v1", UnitType: unitType,
			Allocation: []*abv1.BucketRange{{Start: 0, End: 10000}},
			Variants: []*abv1.Variant{
				{Id: 1, Key: "control", IsControl: true, Split: &abv1.BucketRange{Start: 0, End: 5000}, PayloadJson: string(cp)},
				{Id: 2, Key: "treatment", Split: &abv1.BucketRange{Start: 5000, End: 10000}, PayloadJson: string(tp)},
			},
		}},
	}}})
}

func runLines(out string, riders int, seed uint64, d Demand, uplift float64, aa bool, t0 time.Time, days int) (Truth, error) {
	if out == "" {
		return Truth{}, fmt.Errorf("-mode lines needs -out")
	}
	snap, err := linesSnapshot(uplift, aa)
	if err != nil {
		return Truth{}, err
	}
	f, err := os.Create(out) //nolint:gosec // operator-chosen output path
	if err != nil {
		return Truth{}, err
	}
	w := bufio.NewWriterSize(f, 1<<20)
	us := func(t time.Time) int64 { return t.UnixMicro() }
	span := time.Duration(days) * 24 * time.Hour
	n := 0
	for i := 0; i < riders; i++ {
		rng := RiderRNG(seed, i)
		id := fmt.Sprintf("rider-%d-%d", seed, i)
		arrive := t0.Add(time.Duration(rng.Int64N(int64(span - time.Hour))))
		a, in := snap.GetVariant("surge_rule_v1", eval.UnitContext{IDs: map[string]string{unitType: id}})
		rule := DefaultRule
		if in {
			if rule, err = ParseRule(a.Payload); err != nil {
				return Truth{}, err
			}
			_, _ = fmt.Fprintf(w, "E\tx%d-%d\t%d\t%d\t%s\t%s\t%d\t%d\t%s\t%d\n", seed, i, us(arrive), us(arrive.Add(time.Second)),
				id, unitType, a.ExperimentID, a.LayerID, a.Variant, a.ConfigVersion)
		}
		m := func(k int, name string, v float64) {
			ts := arrive.Add(time.Duration(k+1) * time.Minute)
			n++
			_, _ = fmt.Fprintf(w, "M\tm%d-%d-%d\t%d\t%d\t%s\t%s\t%s\t%g\n", seed, i, n, us(ts), us(ts.Add(time.Second)),
				id, unitType, name, v)
		}
		for k, q := range d.Rider(rng, rule) {
			m(k, "fare_quote", 1)
			if !q.Booked {
				continue
			}
			m(k, "booking", 1)
			if q.Cancelled {
				m(k, "cancellation", 1)
				continue
			}
			m(k, "trip_completed", 1)
			m(k, "fare_amount", q.Fare)
		}
	}
	if err := w.Flush(); err != nil {
		return Truth{}, err
	}
	if err := f.Close(); err != nil {
		return Truth{}, err
	}
	treat := DefaultRule
	if !aa {
		treat.Uplift = uplift
		treat.Rule = "demand_scaled"
	}
	if aa {
		d.ConvShift = 0
	}
	return d.TrueEffects(treat), nil
}
