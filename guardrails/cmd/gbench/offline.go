package main

import (
	"encoding/json"
	"flag"
	"fmt"
	"math"
	"math/rand/v2"
	"os"
	"path/filepath"
	"sort"
	"sync"
	"time"

	"github.com/yluoc/experimentation_platform/guardrails/detect"
	"github.com/yluoc/experimentation_platform/guardrails/engine"
)

// defaultChecks mirrors the default rows of migration 0004.
func defaultChecks() []engine.Check {
	return []engine.Check{
		{Name: "error_rate", Metric: engine.MetricError, Type: engine.RateIncrease, Threshold: 0.002, Alpha: 0.01, MinSample: 1000, Persistence: 1, Action: "auto_kill", Enabled: true},
		{Name: "crash_rate", Metric: engine.MetricCrash, Type: engine.RateIncrease, Threshold: 0.001, Alpha: 0.01, MinSample: 1000, Persistence: 1, Action: "auto_kill", Enabled: true},
		{Name: "latency_p99", Metric: engine.MetricLatency, Type: engine.PercentileRatio, Threshold: 1.5, Alpha: 0.01, MinSample: 200, Persistence: 3, Action: "auto_kill", Enabled: true},
		{Name: "error_rate_max", Metric: engine.MetricError, Type: engine.AbsoluteMax, Threshold: 0.05, Alpha: 0.01, MinSample: 500, Persistence: 5, Action: "auto_kill", Enabled: true},
		{Name: "srm", Metric: "exposure", Type: engine.SRM, Alpha: 0.001, MinSample: 100, Persistence: 1, Action: "alert", Enabled: true},
	}
}

// binomial draws Binomial(n, p) exactly by geometric skips (cost O(np)).
func binomial(r *rand.Rand, n int64, p float64) int64 {
	if p <= 0 || n <= 0 {
		return 0
	}
	if p >= 1 {
		return n
	}
	if p > 0.5 {
		return n - binomial(r, n, 1-p)
	}
	lq := math.Log1p(-p)
	var x, sum int64
	for {
		sum += int64(math.Floor(math.Log(1-r.Float64())/lq)) + 1
		if sum > n {
			return x
		}
		x++
	}
}

type traffic struct {
	ReqPerMinArm   int64   `json:"requests_per_minute_per_arm"`
	UnitsPerMinArm int64   `json:"new_units_per_minute_per_arm"`
	ErrRate        float64 `json:"base_error_rate"`
	CrashRate      float64 `json:"base_crash_rate"`
	LatMedian      float64 `json:"latency_median_ms"`
	LatSigma       float64 `json:"latency_sigma"`
}

// minute draws one minute of aggregates for one arm.
func (tr traffic) minute(r *rand.Rand, errRate float64, units int64) *engine.Counts {
	c := &engine.Counts{Requests: tr.ReqPerMinArm, Units: units}
	c.Errors = binomial(r, tr.ReqPerMinArm, errRate)
	c.Crashes = binomial(r, tr.ReqPerMinArm, tr.CrashRate)
	mu := math.Log(tr.LatMedian)
	for range tr.ReqPerMinArm {
		c.Lat.Add(math.Exp(mu+tr.LatSigma*r.NormFloat64()), 1)
	}
	return c
}

func zP(xt, nt, xc, nc float64) (float64, float64) {
	d, v := detect.ProportionDiff(xt, nt, xc, nc)
	if !(v > 0) {
		return d, 1
	}
	return d, math.Erfc(math.Abs(d) / math.Sqrt(v) / math.Sqrt2) // two-sided
}

func chi2P1(o1, o2 float64) float64 { // 50/50, df = 1
	n := o1 + o2
	if n == 0 {
		return 1
	}
	e := n / 2
	x := (o1-e)*(o1-e)/e + (o2-e)*(o2-e)/e
	return math.Erfc(math.Sqrt(x / 2))
}

type runResult struct {
	Killed     bool    `json:"killed"`
	KillCheck  string  `json:"kill_check,omitempty"`
	KillMinute int     `json:"kill_minute"`
	SRMAlert   bool    `json:"srm_alert"`
	Naive      [4]bool `json:"naive"`
	NaiveAt    int     `json:"-"`
}

// simulate runs one experiment for `minutes` event-time minutes through the
// production engine, with an optional error fault on the treatment from
// faultAt (minutes). It stops at the first auto-kill trigger.
func simulate(seed uint64, tr traffic, minutes, faultAt int, faultErr float64, stopAtKill bool) runResult {
	r := rand.New(rand.NewPCG(seed, 0xabcdef)) //nolint:gosec // seeded simulation
	e := engine.New(engine.DefaultOptions())
	t0 := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
	e.SetConfig([]engine.Experiment{{ID: 1, Key: "x", Start: t0, AutoKillEnabled: true,
		Variants: []engine.Variant{{Key: "control", Weight: 0.5, Control: true}, {Key: "treatment", Weight: 0.5}},
		Checks:   defaultChecks()}})
	var res runResult
	res.KillMinute = -1
	var cumT, cumC engine.Counts
	for m := range minutes {
		ts := t0.Add(time.Duration(m)*time.Minute + 59*time.Second)
		uT := binomial(r, 2*tr.UnitsPerMinArm, 0.5)
		uC := 2*tr.UnitsPerMinArm - uT
		errT := tr.ErrRate
		if faultAt >= 0 && m >= faultAt {
			errT = faultErr
		}
		ct, cc := tr.minute(r, errT, uT), tr.minute(r, tr.ErrRate, uC)
		e.AddAggregate(1, "treatment", ts, ct)
		e.AddAggregate(1, "control", ts, cc)
		e.Advance()
		rs := e.Evaluate()
		for _, x := range rs {
			if !x.Triggered() {
				continue
			}
			if x.Check.Action == "auto_kill" && x.Status == engine.StatusTriggered && !res.Killed {
				res.Killed, res.KillCheck, res.KillMinute = true, x.Check.Name, m
			}
			if x.Check.Type == engine.SRM {
				res.SRMAlert = true
			}
		}
		// Naive per-minute peeking on the same data.
		cumT.Requests += ct.Requests
		cumT.Errors += ct.Errors
		cumT.Units += ct.Units
		cumC.Requests += cc.Requests
		cumC.Errors += cc.Errors
		cumC.Units += cc.Units
		if cumT.Requests >= 1000 {
			d, p := zP(float64(cumT.Errors), float64(cumT.Requests), float64(cumC.Errors), float64(cumC.Requests))
			if p < 0.05 && d > 0 {
				res.Naive[0] = true
			}
			if p < 0.05 && d > 0.002 {
				res.Naive[1] = true
			}
			_, pw := zP(float64(ct.Errors), float64(ct.Requests), float64(cc.Errors), float64(cc.Requests))
			if pw < 0.05 && float64(ct.Errors)/float64(ct.Requests) > float64(cc.Errors)/float64(cc.Requests) {
				res.Naive[2] = true
			}
			if chi2P1(float64(cumT.Units), float64(cumC.Units)) < 0.05 {
				res.Naive[3] = true
			}
		}
		if stopAtKill && res.Killed {
			break
		}
	}
	return res
}

func parallel(n int, f func(i int)) {
	var wg sync.WaitGroup
	ch := make(chan int)
	for range 24 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for i := range ch {
				f(i)
			}
		}()
	}
	for i := range n {
		ch <- i
	}
	close(ch)
	wg.Wait()
}

// poissonCI is the exact (Garwood) 95% CI of a Poisson mean given k events.
func poissonCI(k int) (lo, hi float64) {
	// chi2 quantiles via bisection on the regularized gamma function.
	q := func(p, df float64) float64 {
		a, b := 0.0, 10.0+10*df
		for range 200 {
			m := (a + b) / 2
			if gammaP(df/2, m/2) < p {
				a = m
			} else {
				b = m
			}
		}
		return (a + b) / 2
	}
	if k > 0 {
		lo = q(0.025, 2*float64(k)) / 2
	}
	hi = q(0.975, 2*float64(k+1)) / 2
	return
}

// gammaP is the regularized lower incomplete gamma function (series / CF).
func gammaP(a, x float64) float64 {
	if x <= 0 {
		return 0
	}
	lg, _ := math.Lgamma(a)
	if x < a+1 {
		sum, term := 1/a, 1/a
		for n := 1; n < 1000; n++ {
			term *= x / (a + float64(n))
			sum += term
			if term < sum*1e-15 {
				break
			}
		}
		return sum * math.Exp(-x+a*math.Log(x)-lg)
	}
	b, c, d := x+1-a, 1/1e-300, 1/(x+1-a)
	h := d
	for i := 1; i < 1000; i++ {
		an := -float64(i) * (float64(i) - a)
		b += 2
		d = an*d + b
		if math.Abs(d) < 1e-300 {
			d = 1e-300
		}
		c = b + an/c
		if math.Abs(c) < 1e-300 {
			c = 1e-300
		}
		d = 1 / d
		del := d * c
		h *= del
		if math.Abs(del-1) < 1e-15 {
			break
		}
	}
	return 1 - math.Exp(-x+a*math.Log(x)-lg)*h
}

type rate struct {
	Count       int     `json:"count"`
	PerExpDay   float64 `json:"per_experiment_day"`
	CI95        [2]float64
	ShareKilled float64 `json:"share_of_experiments"`
}

func mkRate(k, runs int, days float64) rate {
	lo, hi := poissonCI(k)
	return rate{Count: k, PerExpDay: float64(k) / days, CI95: [2]float64{lo / days, hi / days}, ShareKilled: float64(k) / float64(runs)}
}

func offline(args []string) error {
	fs := flag.NewFlagSet("offline", flag.ExitOnError)
	out := fs.String("out", "docs/results/guardrails", "output directory")
	runs := fs.Int("aa-runs", 1000, "A/A experiments")
	hours := fs.Int("aa-hours", 24, "event-time hours per A/A experiment")
	powerRuns := fs.Int("power-runs", 200, "runs per effect size")
	powerHours := fs.Int("power-hours", 6, "max hours to detect")
	seed := fs.Uint64("seed", 20261206, "seed")
	_ = fs.Parse(args)
	tr := traffic{ReqPerMinArm: 3000, UnitsPerMinArm: 200, ErrRate: 0.01, CrashRate: 0.0005, LatMedian: 50, LatSigma: 0.5}
	start := time.Now()

	// 1. A/A false kills.
	aa := make([]runResult, *runs)
	parallel(*runs, func(i int) {
		aa[i] = simulate(*seed+uint64(i), //nolint:gosec // i >= 0
			tr, *hours*60, -1, 0, false)
	})
	days := float64(*runs) * float64(*hours) / 24
	var seqKills, srmAlerts int
	var naiveK [4]int
	byCheck := map[string]int{}
	for _, r := range aa {
		if r.Killed {
			seqKills++
			byCheck[r.KillCheck]++
		}
		if r.SRMAlert {
			srmAlerts++
		}
		for j := range 4 {
			if r.Naive[j] {
				naiveK[j]++
			}
		}
	}
	falseKill := map[string]any{
		"traffic": tr, "experiments": *runs, "hours_each": *hours, "experiment_days": days, "seed": *seed,
		"looks":                "one evaluation per event-time minute (the live job looks every second; always-valid tests allow any number of looks)",
		"sequential_auto_kill": mkRate(seqKills, *runs, days), "sequential_kills_by_check": byCheck,
		"sequential_srm_alert":             mkRate(srmAlerts, *runs, days),
		"naive_cumulative_z_p05":           mkRate(naiveK[0], *runs, days),
		"naive_cumulative_z_p05_threshold": mkRate(naiveK[1], *runs, days),
		"naive_per_window_z_p05":           mkRate(naiveK[2], *runs, days),
		"naive_chi2_srm_p05":               mkRate(naiveK[3], *runs, days),
		"note":                             "at most one kill per experiment (a killed experiment stops); counts are experiments falsely killed",
	}

	// 2. Detection power: time to detect an error-rate increase from minute 30.
	type pw struct {
		LiftPP      float64        `json:"lift_pp"`
		Runs        int            `json:"runs"`
		Detected    int            `json:"detected"`
		MedianMin   float64        `json:"median_minutes_to_detect"`
		P90Min      float64        `json:"p90_minutes_to_detect"`
		ByCheck     map[string]int `json:"first_check"`
		Within10Min float64        `json:"share_within_10_min"`
		Within60Min float64        `json:"share_within_60_min"`
	}
	var power []pw
	for k, lift := range []float64{0.005, 0.01, 0.02} {
		rs := make([]runResult, *powerRuns)
		parallel(*powerRuns, func(i int) {
			rs[i] = simulate(*seed+1_000_000*uint64(k+1)+uint64(i), //nolint:gosec // k, i >= 0
				tr, 30+*powerHours*60, 30, tr.ErrRate+lift, true)
		})
		p := pw{LiftPP: lift * 100, Runs: *powerRuns, ByCheck: map[string]int{}}
		var ts []float64
		for _, r := range rs {
			if r.Killed && r.KillMinute >= 30 {
				p.Detected++
				// The fault starts at the beginning of minute 30; detection
				// at the end of minute m is (m - 30 + 1) minutes later.
				ts = append(ts, float64(r.KillMinute-30+1))
				p.ByCheck[r.KillCheck]++
			}
		}
		sort.Float64s(ts)
		if len(ts) > 0 {
			p.MedianMin = ts[len(ts)/2]
			p.P90Min = ts[int(math.Ceil(0.9*float64(len(ts))))-1]
		}
		for _, t := range ts {
			if t <= 10 {
				p.Within10Min++
			}
			if t <= 60 {
				p.Within60Min++
			}
		}
		p.Within10Min /= float64(*powerRuns)
		p.Within60Min /= float64(*powerRuns)
		power = append(power, p)
	}
	powerDoc := map[string]any{"traffic": tr, "fault_start_minute": 30, "max_hours": *powerHours, "seed": *seed,
		"looks": "one per event-time minute; a kill before minute 30 would be a false kill and is not counted", "results": power}

	if err := os.MkdirAll(*out, 0o750); err != nil {
		return err
	}
	for name, v := range map[string]any{"false_kill.json": falseKill, "power.json": powerDoc} {
		b, _ := json.MarshalIndent(v, "", "  ")
		if err := os.WriteFile(filepath.Join(*out, name), append(b, '\n'), 0o600); err != nil {
			return err
		}
	}
	f := func(r rate) string {
		return fmt.Sprintf("%d / %d experiments (%.1f%%); %.3f per experiment-day [95%% CI %.3f, %.3f]",
			r.Count, *runs, 100*r.ShareKilled, r.PerExpDay, r.CI95[0], r.CI95[1])
	}
	fmt.Printf("False kills, A/A: %d experiments x %d h (%.0f experiment-days), %d req/min/arm, 1%% errors\n", *runs, *hours, days, tr.ReqPerMinArm)
	fmt.Printf("  sequential (production engine, auto-kill checks): %s\n", f(falseKill["sequential_auto_kill"].(rate)))
	fmt.Printf("  sequential SRM alerts (alpha 0.001):               %s\n", f(falseKill["sequential_srm_alert"].(rate)))
	fmt.Printf("  naive cumulative z-test, p<0.05:                  %s\n", f(falseKill["naive_cumulative_z_p05"].(rate)))
	fmt.Printf("  naive cumulative z-test, p<0.05 and > +0.2 pp:    %s\n", f(falseKill["naive_cumulative_z_p05_threshold"].(rate)))
	fmt.Printf("  naive per-minute-window z-test, p<0.05:           %s\n", f(falseKill["naive_per_window_z_p05"].(rate)))
	fmt.Printf("  naive cumulative chi-square SRM, p<0.05:          %s\n", f(falseKill["naive_chi2_srm_p05"].(rate)))
	fmt.Printf("Detection power (fault at minute 30, same traffic, %d runs each):\n", *powerRuns)
	for _, p := range power {
		fmt.Printf("  +%.1f pp: detected %d/%d; median %.0f min, p90 %.0f min; within 10 min %.0f%%, within 60 min %.0f%%; first check %v\n",
			p.LiftPP, p.Detected, p.Runs, p.MedianMin, p.P90Min, 100*p.Within10Min, 100*p.Within60Min, p.ByCheck)
	}
	fmt.Printf("offline bench: %.0f s\n", time.Since(start).Seconds())
	return nil
}
