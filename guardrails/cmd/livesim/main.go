// Command livesim is the simulator's live mode (`python -m simulator
// --realtime` runs it): synthetic users send requests at wall-clock rate
// (times a speed multiplier for event time), read their variants from the
// real Go SDK (config stream from the assignment service, exposures and
// metric events to Kafka), and suffer configurable faults. Because variants
// come from the SDK, an auto-kill (a new config without the experiment)
// switches their traffic to control: this is what closes the loop.
//
// It writes a JSONL report: one line per wall-clock second (requests, errors,
// share of requests in the faulted treatment) and one line per event
// (fault_start, config, experiment_gone, recovered).
package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"log/slog"
	"math"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/yluoc/experimentation_platform/sdk/go/client"
	"github.com/yluoc/experimentation_platform/sdk/go/eval"
	"github.com/yluoc/experimentation_platform/sdk/go/exposure"
	"github.com/yluoc/experimentation_platform/sdk/go/kafkasink"

	abv1 "github.com/yluoc/experimentation_platform/proto/gen/go/abplatform/v1"
)

type opts struct {
	target, brokers, experiments, faultExp, control, report string
	users, rps                                              int
	speed                                                   float64
	duration, maxWall, faultAfter, exitAfterRecovery        time.Duration
	seed                                                    uint64
	baseErr, baseCrash, latMedian, latSigma                 float64
	tErr, tLatMult, tCrash, controlDegrade, dropT           float64
}

func main() {
	var o opts
	flag.StringVar(&o.target, "assignment", "localhost:9090", "assignment service gRPC address")
	flag.StringVar(&o.brokers, "brokers", "localhost:19092", "Kafka brokers")
	flag.StringVar(&o.experiments, "experiments", "", "experiment keys to evaluate per request, comma separated (required)")
	flag.StringVar(&o.faultExp, "fault-experiment", "", "experiment whose treatment gets the faults (default: the first)")
	flag.StringVar(&o.control, "control-variant", "control", "variant key that is never faulted")
	flag.StringVar(&o.report, "report", "", "JSONL report path (default: stdout)")
	flag.IntVar(&o.users, "users", 50000, "distinct users")
	flag.IntVar(&o.rps, "rps", 1000, "requests per wall-clock second")
	flag.Float64Var(&o.speed, "speed", 1, "event-time speed multiplier (event time = start + speed x wall elapsed)")
	flag.DurationVar(&o.duration, "duration", 30*time.Minute, "event-time duration")
	flag.DurationVar(&o.maxWall, "max-wall", 0, "stop after this much wall time (0: no limit)")
	flag.DurationVar(&o.faultAfter, "fault-start-after", 10*time.Minute, "event time from start until the faults begin")
	flag.DurationVar(&o.exitAfterRecovery, "exit-after-recovery", 0, "exit this long (wall) after recovery is observed (0: run on)")
	flag.Uint64Var(&o.seed, "seed", 1, "random seed")
	flag.Float64Var(&o.baseErr, "base-error-rate", 0.01, "error rate per request without faults")
	flag.Float64Var(&o.baseCrash, "base-crash-rate", 0.0005, "crash rate per request without faults")
	flag.Float64Var(&o.latMedian, "latency-median-ms", 50, "median latency (lognormal)")
	flag.Float64Var(&o.latSigma, "latency-sigma", 0.5, "lognormal sigma of latency")
	flag.Float64Var(&o.tErr, "treatment-error-rate", 0, "fault: treatment error rate (0: unchanged)")
	flag.Float64Var(&o.tLatMult, "treatment-latency-multiplier", 1, "fault: treatment latency multiplier")
	flag.Float64Var(&o.tCrash, "treatment-crash-rate", 0, "fault: treatment crash rate (0: unchanged)")
	flag.Float64Var(&o.controlDegrade, "control-degrade", 0, "fault: error rate for every request, control included (a platform incident; 0: off)")
	flag.Float64Var(&o.dropT, "drop-treatment-exposures", 0, "fault: drop this share of non-control exposures (SRM) from the start")
	flag.Parse()
	if o.experiments == "" {
		fmt.Fprintln(os.Stderr, "livesim: -experiments is required")
		os.Exit(2)
	}
	if err := run(o); err != nil {
		fmt.Fprintln(os.Stderr, "livesim:", err)
		os.Exit(1)
	}
}

// dropSink drops a share of non-control exposures before Kafka.
type dropSink struct {
	next    exposure.Sink
	share   float64
	control string
	mu      sync.Mutex
	r       *rand.Rand
	dropped int64
}

func (d *dropSink) Send(ctx context.Context, evs []*abv1.ExposureEvent) error {
	if d.share <= 0 {
		return d.next.Send(ctx, evs)
	}
	keep := evs[:0:0]
	d.mu.Lock()
	for _, ev := range evs {
		if ev.GetVariant() != d.control && d.r.Float64() < d.share {
			d.dropped++
			continue
		}
		keep = append(keep, ev)
	}
	d.mu.Unlock()
	if len(keep) == 0 {
		return nil
	}
	return d.next.Send(ctx, keep)
}

type reporter struct {
	mu  sync.Mutex
	enc *json.Encoder
}

func (r *reporter) write(v map[string]any) {
	r.mu.Lock()
	defer r.mu.Unlock()
	_ = r.enc.Encode(v)
}

func run(o opts) error {
	keys := strings.Split(o.experiments, ",")
	if o.faultExp == "" {
		o.faultExp = keys[0]
	}
	out := os.Stdout
	if o.report != "" {
		f, err := os.Create(o.report)
		if err != nil {
			return err
		}
		defer func() { _ = f.Close() }()
		out = f
	}
	rep := &reporter{enc: json.NewEncoder(out)}
	log := slog.New(slog.NewTextHandler(os.Stderr, nil))
	brokers := strings.Split(o.brokers, ",")
	ks, err := kafkasink.New(brokers, kafkasink.DefaultTopic)
	if err != nil {
		return err
	}
	defer ks.Close()
	ms, err := kafkasink.NewMetrics(brokers, kafkasink.MetricsTopic)
	if err != nil {
		return err
	}
	defer ms.Close()

	wallStart := time.Now()
	evStart := wallStart.UTC()
	vnow := func() time.Time {
		return evStart.Add(time.Duration(float64(time.Since(wallStart)) * o.speed))
	}
	drop := &dropSink{next: ks, share: o.dropT, control: o.control, r: rand.New(rand.NewPCG(o.seed, 99))} //nolint:gosec // seeded simulation

	var (
		gone      sync.Once
		goneAt    time.Time
		goneMu    sync.Mutex
		seenFault bool
	)
	var c *client.Client
	c, err = client.New(client.Options{
		Target: o.target, ClientID: "livesim", Log: log,
		ExposureSink: drop, Exposure: exposure.Options{Now: vnow, DedupeSize: 4 * o.users * len(keys), QueueSize: 200000},
		MetricSink: ms, Now: vnow,
		OnConfig: func(v int64) {
			s := c.Snapshot()
			has := s.HasExperiment(o.faultExp)
			rep.write(map[string]any{"event": "config", "wall": time.Now().UTC(), "version": v, "fault_experiment_running": has})
			goneMu.Lock()
			defer goneMu.Unlock()
			if has {
				seenFault = true
			} else if seenFault {
				gone.Do(func() {
					goneAt = time.Now()
					rep.write(map[string]any{"event": "experiment_gone", "wall": goneAt.UTC(), "version": v})
				})
			}
		},
	})
	if err != nil {
		return err
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	wctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	err = c.WaitForConfig(wctx)
	cancel()
	if err != nil {
		return fmt.Errorf("no config from %s: %w", o.target, err)
	}
	for _, k := range keys {
		if !c.Snapshot().HasExperiment(k) {
			return fmt.Errorf("experiment %q is not running", k)
		}
	}
	rep.write(map[string]any{"event": "start", "wall": time.Now().UTC(), "event_time": vnow(), "rps": o.rps, "speed": o.speed,
		"experiments": keys, "fault_experiment": o.faultExp, "config_version": c.Version()})

	r := rand.New(rand.NewPCG(o.seed, 1)) //nolint:gosec // seeded simulation
	mu := math.Log(o.latMedian)
	units := make([]eval.UnitContext, o.users)
	for i := range units {
		units[i] = eval.UnitContext{IDs: map[string]string{"user_id": fmt.Sprintf("live-%d-%d", o.seed, i)}}
	}
	tick := time.NewTicker(10 * time.Millisecond)
	defer tick.Stop()
	var (
		owed                         float64
		last                         = time.Now()
		secStart                     = time.Now()
		secReq, secErr, secTreat     int64
		faultOn                      bool
		recovered                    bool
		recoveredAt                  time.Time
		treatAfterGone, reqAfterGone int64
	)
	for {
		select {
		case <-ctx.Done():
			return closeAll(c, rep, drop)
		case now := <-tick.C:
			vt := vnow()
			if vt.Sub(evStart) >= o.duration || (o.maxWall > 0 && now.Sub(wallStart) >= o.maxWall) {
				return closeAll(c, rep, drop)
			}
			if !faultOn && vt.Sub(evStart) >= o.faultAfter {
				faultOn = true
				rep.write(map[string]any{"event": "fault_start", "wall": now.UTC(), "event_time": vt})
			}
			goneMu.Lock()
			ga := goneAt
			goneMu.Unlock()
			owed += float64(o.rps) * now.Sub(last).Seconds()
			last = now
			for ; owed >= 1; owed-- {
				u := units[r.IntN(len(units))]
				inTreat := false
				for _, k := range keys {
					a, in := c.GetVariant(ctx, k, u)
					if k == o.faultExp && in && a.Variant != o.control {
						inTreat = true
					}
				}
				errRate, crashRate, lat := o.baseErr, o.baseCrash, math.Exp(mu+o.latSigma*r.NormFloat64())
				if faultOn && inTreat {
					if o.tErr > 0 {
						errRate = o.tErr
					}
					if o.tCrash > 0 {
						crashRate = o.tCrash
					}
					lat *= o.tLatMult
				}
				if faultOn && o.controlDegrade > 0 {
					errRate = max(errRate, o.controlDegrade)
				}
				c.Track(ctx, u, "request", 1)
				isErr := r.Float64() < errRate
				if isErr {
					c.Track(ctx, u, "error", 1)
				}
				if r.Float64() < crashRate {
					c.Track(ctx, u, "crash", 1)
				}
				c.Track(ctx, u, "latency_ms", lat)
				secReq++
				if isErr {
					secErr++
				}
				if inTreat {
					secTreat++
				}
				if !ga.IsZero() && now.After(ga) {
					if reqAfterGone == 0 {
						rep.write(map[string]any{"event": "first_request_after_gone", "wall": time.Now().UTC(), "in_treatment": inTreat})
					}
					reqAfterGone++
					if inTreat {
						treatAfterGone++
					}
				}
			}
			if now.Sub(secStart) >= time.Second {
				rate := float64(secErr) / math.Max(1, float64(secReq))
				line := map[string]any{"wall": now.UTC(), "event_time": vt, "requests": secReq, "errors": secErr,
					"error_rate": rate, "treatment_share": float64(secTreat) / math.Max(1, float64(secReq)), "config_version": c.Version()}
				rep.write(line)
				// Recovered: the first full second that starts after the SDK
				// dropped the experiment, with no faulted request and an error
				// rate within 3 SE of the baseline.
				if !recovered && !ga.IsZero() && secStart.After(ga) && secTreat == 0 {
					se := math.Sqrt(o.baseErr * (1 - o.baseErr) / math.Max(1, float64(secReq)))
					if o.controlDegrade == 0 && rate <= o.baseErr+3*se {
						recovered, recoveredAt = true, now
						rep.write(map[string]any{"event": "recovered", "wall": now.UTC(), "second_start": secStart.UTC(),
							"error_rate": rate, "requests": secReq})
					}
				}
				secStart, secReq, secErr, secTreat = now, 0, 0, 0
			}
			if recovered && o.exitAfterRecovery > 0 && now.Sub(recoveredAt) >= o.exitAfterRecovery {
				rep.write(map[string]any{"event": "summary", "requests_after_gone": reqAfterGone, "treatment_requests_after_gone": treatAfterGone})
				return closeAll(c, rep, drop)
			}
		}
	}
}

func closeAll(c *client.Client, rep *reporter, drop *dropSink) error {
	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	err := c.Close(ctx)
	es, ms := c.ExposureStats(), c.MetricStats()
	rep.write(map[string]any{"event": "end", "wall": time.Now().UTC(), "exposures_emitted": es.Emitted,
		"exposures_dropped_queue": es.Dropped, "exposures_dropped_fault": drop.dropped,
		"metric_events_emitted": ms.Emitted, "metric_events_dropped": ms.Dropped, "metric_events_failed": ms.Failed})
	return err
}
