package main

import (
	"bufio"
	"bytes"
	"context"
	"encoding/csv"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"math"
	"net/http"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strconv"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

type liveFlags struct {
	admin, db, livesim, out, assignment, brokers string
}

func (l *liveFlags) register(fs *flag.FlagSet) {
	fs.StringVar(&l.admin, "admin", "http://127.0.0.1:8090", "admin API")
	fs.StringVar(&l.db, "db", "postgres://abp:abp@localhost:5432/abplatform", "Postgres")
	fs.StringVar(&l.livesim, "livesim", "bin/livesim", "livesim binary")
	fs.StringVar(&l.out, "out", "docs/results/guardrails", "output directory")
	fs.StringVar(&l.assignment, "assignment", "localhost:9090", "assignment gRPC")
	fs.StringVar(&l.brokers, "brokers", "localhost:19092", "Kafka brokers")
}

func call(method, url string, body any, out any) error {
	var rd io.Reader
	if body != nil {
		b, _ := json.Marshal(body)
		rd = bytes.NewReader(b)
	}
	req, err := http.NewRequest(method, url, rd)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Actor", "gbench")
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		return err
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(resp.Body)
	if resp.StatusCode >= 300 {
		return fmt.Errorf("%s %s: HTTP %d %s", method, url, resp.StatusCode, b)
	}
	if out != nil {
		return json.Unmarshal(b, out)
	}
	return nil
}

// newExperiment creates a layer and a 50/50 experiment on all of it, turns
// auto-kill on and starts it.
func newExperiment(admin, key string) (int64, error) {
	var l struct{ ID int64 }
	if err := call("POST", admin+"/layers", map[string]any{"key": key}, &l); err != nil {
		return 0, err
	}
	var e struct{ ID int64 }
	if err := call("POST", admin+"/experiments", map[string]any{
		"key": key, "layer_id": l.ID, "owner": "gbench", "primary_metric": "sessions",
		"variants": []map[string]any{
			{"key": "control", "is_control": true, "split": map[string]int{"start": 0, "end": 5000}},
			{"key": "treatment", "split": map[string]int{"start": 5000, "end": 10000}}},
		"allocation": []map[string]int{{"start": 0, "end": 10000}},
	}, &e); err != nil {
		return 0, err
	}
	if err := call("PUT", fmt.Sprintf("%s/experiments/%d/guardrail-settings", admin, e.ID), map[string]any{"auto_kill_enabled": true}, nil); err != nil {
		return 0, err
	}
	return e.ID, call("POST", fmt.Sprintf("%s/experiments/%d/start", admin, e.ID), nil, nil)
}

func newExperimentCmd(args []string) error {
	fs := flag.NewFlagSet("new-experiment", flag.ExitOnError)
	admin := fs.String("admin", "http://127.0.0.1:8090", "admin API")
	key := fs.String("key", "", "experiment and layer key")
	dryRun := fs.Bool("dry-run", false, "record would_kill instead of stopping")
	_ = fs.Parse(args)
	if *key == "" {
		return errors.New("-key is required")
	}
	id, err := newExperiment(*admin, *key)
	if err != nil {
		return err
	}
	if *dryRun {
		if err := call("PUT", fmt.Sprintf("%s/experiments/%d/guardrail-settings", *admin, id),
			map[string]any{"auto_kill_enabled": true, "dry_run": true}, nil); err != nil {
			return err
		}
	}
	fmt.Println(id)
	return nil
}

func readReport(path string) (map[string]time.Time, map[string]map[string]any, error) {
	f, err := os.Open(path) //nolint:gosec // report path chosen by the bench
	if err != nil {
		return nil, nil, err
	}
	defer func() { _ = f.Close() }()
	ts := map[string]time.Time{}
	raw := map[string]map[string]any{}
	sc := bufio.NewScanner(f)
	sc.Buffer(make([]byte, 1<<20), 1<<20)
	for sc.Scan() {
		var m map[string]any
		if json.Unmarshal(sc.Bytes(), &m) != nil {
			continue
		}
		ev, _ := m["event"].(string)
		if ev == "" {
			continue
		}
		if _, seen := ts[ev]; seen {
			continue
		}
		if w, ok := m["wall"].(string); ok {
			t, _ := time.Parse(time.RFC3339Nano, w)
			ts[ev] = t
		}
		raw[ev] = m
	}
	return ts, raw, sc.Err()
}

func runLivesim(lf liveFlags, report string, args ...string) error {
	a := append([]string{"-assignment", lf.assignment, "-brokers", lf.brokers, "-report", report}, args...)
	cmd := exec.Command(lf.livesim, a...) //nolint:gosec // the bench's own binary
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		return fmt.Errorf("livesim: %w: %s", err, stderr.String())
	}
	return nil
}

type trial struct {
	N                                                   int
	Key                                                 string
	ExpID                                               int64
	FaultStart, Detected, StopDone, Published, SDK, Rec time.Time
	Verified                                            time.Time // first full 1 s window at the baseline error rate
	ConfigVersion                                       int64
	Check                                               string
	TreatAfter                                          float64
	Err                                                 string
}

func ms(a, b time.Time) float64 {
	if a.IsZero() || b.IsZero() {
		return math.NaN()
	}
	return float64(b.Sub(a).Microseconds()) / 1000
}

func pct(xs []float64, q float64) float64 {
	var v []float64
	for _, x := range xs {
		if !math.IsNaN(x) {
			v = append(v, x)
		}
	}
	if len(v) == 0 {
		return math.NaN()
	}
	sort.Float64s(v)
	return v[max(int(math.Ceil(q*float64(len(v))))-1, 0)]
}

func ttk(args []string) error {
	fs := flag.NewFlagSet("ttk", flag.ExitOnError)
	var lf liveFlags
	lf.register(fs)
	trials := fs.Int("trials", 20, "trials")
	rps := fs.Int("rps", 1000, "requests per second")
	faultAfter := fs.Duration("fault-start-after", 30*time.Second, "fault start (wall = event time at speed 1)")
	tErr := fs.Float64("treatment-error-rate", 0.05, "treatment error rate during the fault (baseline 1%)")
	_ = fs.Parse(args)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, lf.db)
	if err != nil {
		return err
	}
	defer pool.Close()
	if err := os.MkdirAll(filepath.Join(lf.out, "ttk-reports"), 0o750); err != nil {
		return err
	}
	runID := time.Now().UTC().Format("0102150405")
	var res []trial
	for i := 1; i <= *trials; i++ {
		t := trial{N: i, Key: fmt.Sprintf("gr-ttk-%s-%02d", runID, i)}
		t.ExpID, err = newExperiment(lf.admin, t.Key)
		if err != nil {
			return err
		}
		time.Sleep(2 * time.Second) // let the guardrail job pick up the config
		report := filepath.Join(lf.out, "ttk-reports", fmt.Sprintf("trial-%02d.jsonl", i))
		err = runLivesim(lf, report, "-experiments", t.Key, "-rps", strconv.Itoa(*rps), "-seed", strconv.Itoa(i),
			"-fault-start-after", faultAfter.String(), "-treatment-error-rate", fmt.Sprint(*tErr),
			"-max-wall", (*faultAfter + 120*time.Second).String(), "-exit-after-recovery", "3s")
		if err != nil {
			return err
		}
		ev, raw, err := readReport(report)
		if err != nil {
			return err
		}
		t.FaultStart, t.SDK, t.Rec, t.Verified = ev["fault_start"], ev["experiment_gone"], ev["first_request_after_gone"], ev["recovered"]
		if s, ok := raw["summary"]; ok {
			t.TreatAfter, _ = s["treatment_requests_after_gone"].(float64)
		}
		var cv *int64
		var done *time.Time
		err = pool.QueryRow(ctx, `
			SELECT a.detected_at, a.stop_completed_at, a.config_version, a.check_name
			FROM guardrail_actions a WHERE a.experiment_id = $1 AND a.action = 'kill'`, t.ExpID).
			Scan(&t.Detected, &done, &cv, &t.Check)
		if errors.Is(err, pgx.ErrNoRows) {
			t.Err = "no kill"
		} else if err != nil {
			return err
		}
		if done != nil {
			t.StopDone = *done
		}
		if cv != nil {
			t.ConfigVersion = *cv
			_ = pool.QueryRow(ctx, `SELECT published_at FROM config_versions WHERE version = $1`, *cv).Scan(&t.Published)
		}
		fmt.Printf("trial %2d %s: detect %7.0f ms, stop API %4.0f ms, publish->SDK %4.0f ms, SDK->first control request %5.2f ms, total %7.0f ms; 1 s window at baseline after %5.0f ms (%s) %s\n",
			i, t.Key, ms(t.FaultStart, t.Detected), ms(t.Detected, t.StopDone), ms(t.Published, t.SDK), ms(t.SDK, t.Rec),
			ms(t.FaultStart, t.Rec), ms(t.FaultStart, t.Verified), t.Check, t.Err)
		res = append(res, t)
	}
	// CSV + summary.
	f, err := os.Create(filepath.Join(lf.out, "ttk_trials.csv"))
	if err != nil {
		return err
	}
	w := csv.NewWriter(f)
	_ = w.Write([]string{"trial", "experiment", "check", "fault_start", "detected", "stop_completed", "config_published", "sdk_config",
		"first_control_request", "baseline_second_end", "detect_ms", "stop_api_ms", "publish_to_sdk_ms", "detect_to_sdk_ms", "sdk_to_recovered_ms", "total_ms",
		"treatment_requests_after_sdk_config", "error"})
	stages := map[string][]float64{}
	add := func(k string, v float64) { stages[k] = append(stages[k], v) }
	for _, t := range res {
		d, s, p, ds, r, tot := ms(t.FaultStart, t.Detected), ms(t.Detected, t.StopDone), ms(t.Published, t.SDK),
			ms(t.Detected, t.SDK), ms(t.SDK, t.Rec), ms(t.FaultStart, t.Rec)
		add("1_fault_to_detection", d)
		add("2_detection_to_stop_api_returned", s)
		add("3_config_published_to_sdk", p)
		add("detection_to_sdk_config", ds)
		add("4_sdk_config_to_first_request_served_control", r)
		add("total_fault_to_first_request_served_control", tot)
		add("fault_to_first_full_second_at_baseline_error_rate", ms(t.FaultStart, t.Verified))
		ts := func(x time.Time) string {
			if x.IsZero() {
				return ""
			}
			return x.UTC().Format(time.RFC3339Nano)
		}
		_ = w.Write([]string{strconv.Itoa(t.N), t.Key, t.Check, ts(t.FaultStart), ts(t.Detected), ts(t.StopDone), ts(t.Published),
			ts(t.SDK), ts(t.Rec), ts(t.Verified), fmt.Sprint(d), fmt.Sprint(s), fmt.Sprint(p), fmt.Sprint(ds), fmt.Sprint(r), fmt.Sprint(tot),
			fmt.Sprint(t.TreatAfter), t.Err})
	}
	w.Flush()
	if err := f.Close(); err != nil {
		return err
	}
	sum := map[string]any{"trials": len(res), "rps": *rps, "fault": fmt.Sprintf("treatment error rate 1%% -> %.0f%%", 100**tErr),
		"fault_start_after": faultAfter.String(), "stages_ms": map[string]any{}}
	keys := make([]string, 0, len(stages))
	for k := range stages {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	fmt.Println("stage                                   p50 ms    p95 ms")
	for _, k := range keys {
		p50, p95 := pct(stages[k], 0.5), pct(stages[k], 0.95)
		sum["stages_ms"].(map[string]any)[k] = map[string]float64{"p50": p50, "p95": p95, "min": pct(stages[k], 0), "max": pct(stages[k], 1)}
		fmt.Printf("%-38s %8.0f  %8.0f\n", k, p50, p95)
	}
	kills, treat := 0, 0.0
	for _, t := range res {
		if t.Err == "" {
			kills++
		}
		treat += t.TreatAfter
	}
	sum["killed"], sum["treatment_requests_after_sdk_config"] = kills, treat
	fmt.Printf("killed %d/%d; requests served treatment after the SDK dropped the experiment: %.0f\n", kills, len(res), treat)
	b, _ := json.MarshalIndent(sum, "", "  ")
	return os.WriteFile(filepath.Join(lf.out, "ttk.json"), append(b, '\n'), 0o600)
}

func incident(args []string) error {
	fs := flag.NewFlagSet("incident", flag.ExitOnError)
	var lf liveFlags
	lf.register(fs)
	n := fs.Int("experiments", 3, "experiments, one layer each, all with auto-kill on")
	degrade := fs.Float64("control-degrade", 0.08, "error rate of every request during the incident")
	speed := fs.Float64("speed", 10, "event-time speed")
	wall := fs.Duration("wall", 150*time.Second, "how long to run")
	_ = fs.Parse(args)
	ctx := context.Background()
	pool, err := pgxpool.New(ctx, lf.db)
	if err != nil {
		return err
	}
	defer pool.Close()
	runID := time.Now().UTC().Format("0102150405")
	var keys []string
	var ids []int64
	for i := 1; i <= *n; i++ {
		k := fmt.Sprintf("gr-inc-%s-%d", runID, i)
		id, err := newExperiment(lf.admin, k)
		if err != nil {
			return err
		}
		keys, ids = append(keys, k), append(ids, id)
	}
	time.Sleep(2 * time.Second)
	start := time.Now()
	report := filepath.Join(lf.out, "incident-livesim.jsonl")
	joined := keys[0]
	for _, k := range keys[1:] {
		joined += "," + k
	}
	if err := runLivesim(lf, report, "-experiments", joined, "-rps", "1000", "-speed", fmt.Sprint(*speed),
		"-fault-start-after", "5m", "-control-degrade", fmt.Sprint(*degrade), "-max-wall", wall.String()); err != nil {
		return err
	}
	time.Sleep(3 * time.Second)
	rows, err := pool.Query(ctx, `
		SELECT action, count(*) FROM guardrail_actions
		WHERE (experiment_id = ANY($1) OR action IN ('incident_alert', 'circuit_open')) AND detected_at >= $2
		GROUP BY action ORDER BY action`, ids, start)
	if err != nil {
		return err
	}
	counts := map[string]int64{}
	var a string
	var c int64
	if _, err := pgx.ForEachRow(rows, []any{&a, &c}, func() error { counts[a] = c; return nil }); err != nil {
		return err
	}
	var running int
	if err := pool.QueryRow(ctx, `SELECT count(*) FROM experiments WHERE id = ANY($1) AND status = 'running'`, ids).Scan(&running); err != nil {
		return err
	}
	rows, err = pool.Query(ctx, `
		SELECT experiment_id, check_name, status, count(*) FROM guardrail_status
		WHERE experiment_id = ANY($1) AND status IN ('triggered', 'incident')
		GROUP BY 1, 2, 3 ORDER BY 1, 2, 3`, ids)
	if err != nil {
		return err
	}
	type st struct {
		Exp           int64
		Check, Status string
		Minutes       int64
	}
	var sts []st
	var s st
	if _, err := pgx.ForEachRow(rows, []any{&s.Exp, &s.Check, &s.Status, &s.Minutes}, func() error { sts = append(sts, s); return nil }); err != nil {
		return err
	}
	out := map[string]any{"experiments": keys, "experiment_ids": ids, "control_degrade_error_rate": *degrade, "speed": *speed,
		"wall_seconds": wall.Seconds(), "actions": counts, "still_running": running, "non_ok_status_minutes": sts,
		"pass": counts["kill"] == 0 && counts["incident_alert"] == 1 && running == *n}
	b, _ := json.MarshalIndent(out, "", "  ")
	fmt.Println(string(b))
	return os.WriteFile(filepath.Join(lf.out, "incident.json"), append(b, '\n'), 0o600)
}
