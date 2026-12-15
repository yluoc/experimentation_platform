package resultsapi

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestPipelineCollector: the freshness gauge is the finish time of the newest
// successful run that wrote an experiment's rows; the last-run gauges follow
// the newest finished run (a failed one here).
func TestPipelineCollector(t *testing.T) {
	pool := fixture(t)
	exec(t, pool, `UPDATE results SET run_date = '2026-11-18', input_fingerprint = 'fp-18' WHERE experiment_id = 1`)
	exec(t, pool, `INSERT INTO pipeline_runs (run_date, input_fingerprint, engine, started_at, finished_at, status, run_id,
		trigger, input_files, input_bytes) VALUES
		('2026-11-18', 'fp-18', 'sql', '2026-11-19T02:00:00Z', '2026-11-19T02:01:00Z', 'success', 'a', 'scheduled', 1, 1),
		('2026-11-19', 'fp-19', 'sql', '2026-11-20T02:00:00Z', '2026-11-20T02:00:30Z', 'failed', 'b', 'scheduled', 1, 1)`)
	exec(t, pool, `INSERT INTO pipeline_runs (run_date, input_fingerprint, engine, status, run_id, trigger, input_files,
		input_bytes) VALUES ('2026-11-20', 'fp-20', 'sql', 'running', 'c', 'scheduled', 1, 1)`)
	srv := httptest.NewServer(WithMetrics(http.NotFoundHandler(), NewPipelineCollector(pool)))
	defer srv.Close()
	resp, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	b, _ := io.ReadAll(resp.Body)
	_ = resp.Body.Close()
	body := string(b)
	for _, want := range []string{
		`abp_results_latest_run_timestamp_seconds{experiment="feed",status="running"} 1.79505366e+09`, // 2026-11-19T02:01Z
		`abp_pipeline_last_run_timestamp_seconds 1.79514003e+09`,                                      // 2026-11-20T02:00:30Z
		`abp_pipeline_last_run_success 0`,
		`abp_pipeline_runs{status="failed"} 1`,
		`abp_pipeline_runs{status="running"} 1`,
		`abp_pipeline_runs{status="success"} 1`,
	} {
		if !strings.Contains(body, want) {
			t.Errorf("missing %q in\n%s", want, grep(body, "abp_"))
		}
	}
	if strings.Contains(body, `experiment="sim_only"`) {
		t.Error("an experiment whose rows no pipeline run wrote must have no freshness series")
	}
}

func grep(s, sub string) string {
	var out []string
	for _, l := range strings.Split(s, "\n") {
		if strings.Contains(l, sub) && !strings.HasPrefix(l, "#") {
			out = append(out, l)
		}
	}
	return strings.Join(out, "\n")
}
