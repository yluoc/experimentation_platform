package resultsapi

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
)

// PipelineCollector exports the analysis pipeline's state from Postgres at
// scrape time (phase 16), for the "results stale" and "pipeline run failed"
// alerts and the Grafana dashboard:
//
//	abp_results_latest_run_timestamp_seconds{experiment,status}
//	    finished_at of the newest successful pipeline run that wrote the
//	    experiment's results (results.run_date + input_fingerprint, migration
//	    0007, joined to pipeline_runs); status is the experiment's status
//	abp_pipeline_last_run_timestamp_seconds  finished_at of the newest finished run
//	abp_pipeline_last_run_success            1 if that run succeeded, 0 if it failed
//	abp_pipeline_runs{status}                pipeline_runs rows by status
//
// A query error is reported to Prometheus as a failed scrape of that series.
type PipelineCollector struct {
	pool    *pgxpool.Pool
	timeout time.Duration
	fresh   *prometheus.Desc
	lastTS  *prometheus.Desc
	lastOK  *prometheus.Desc
	runs    *prometheus.Desc
}

// NewPipelineCollector returns a collector over the platform database.
func NewPipelineCollector(pool *pgxpool.Pool) *PipelineCollector {
	return &PipelineCollector{
		pool:    pool,
		timeout: 5 * time.Second,
		fresh: prometheus.NewDesc("abp_results_latest_run_timestamp_seconds",
			"Finish time of the newest successful pipeline run that wrote the experiment's results.",
			[]string{"experiment", "status"}, nil),
		lastTS: prometheus.NewDesc("abp_pipeline_last_run_timestamp_seconds",
			"Finish time of the newest finished pipeline run (any date).", nil, nil),
		lastOK: prometheus.NewDesc("abp_pipeline_last_run_success",
			"1 if the newest finished pipeline run succeeded, 0 if it failed.", nil, nil),
		runs: prometheus.NewDesc("abp_pipeline_runs",
			"Rows of pipeline_runs by status.", []string{"status"}, nil),
	}
}

// Describe implements prometheus.Collector.
func (c *PipelineCollector) Describe(ch chan<- *prometheus.Desc) {
	ch <- c.fresh
	ch <- c.lastTS
	ch <- c.lastOK
	ch <- c.runs
}

// Collect implements prometheus.Collector.
func (c *PipelineCollector) Collect(ch chan<- prometheus.Metric) {
	ctx, cancel := context.WithTimeout(context.Background(), c.timeout)
	defer cancel()

	rows, err := c.pool.Query(ctx, `
		SELECT r.experiment_key, coalesce(e.status, 'unregistered'), extract(epoch FROM max(p.finished_at))::float8
		FROM (SELECT DISTINCT experiment_id, experiment_key, run_date, input_fingerprint
		      FROM results WHERE input_fingerprint IS NOT NULL) r
		JOIN pipeline_runs p ON p.run_date = r.run_date AND p.input_fingerprint = r.input_fingerprint
		     AND p.status = 'success' AND p.finished_at IS NOT NULL
		LEFT JOIN experiments e ON e.id = r.experiment_id
		GROUP BY 1, 2`)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.fresh, err)
	} else {
		for rows.Next() {
			var key, status string
			var ts float64
			if err := rows.Scan(&key, &status, &ts); err != nil {
				ch <- prometheus.NewInvalidMetric(c.fresh, err)
				break
			}
			ch <- prometheus.MustNewConstMetric(c.fresh, prometheus.GaugeValue, ts, key, status)
		}
		rows.Close()
	}

	var status string
	var ts float64
	err = c.pool.QueryRow(ctx, `SELECT status, extract(epoch FROM finished_at)::float8 FROM pipeline_runs
		WHERE finished_at IS NOT NULL ORDER BY finished_at DESC, id DESC LIMIT 1`).Scan(&status, &ts)
	switch {
	case err == nil:
		ok := 0.0
		if status == "success" {
			ok = 1
		}
		ch <- prometheus.MustNewConstMetric(c.lastTS, prometheus.GaugeValue, ts)
		ch <- prometheus.MustNewConstMetric(c.lastOK, prometheus.GaugeValue, ok)
	case errors.Is(err, pgx.ErrNoRows):
		// no finished run yet: no series
	default:
		ch <- prometheus.NewInvalidMetric(c.lastOK, err)
	}

	counts := map[string]float64{"running": 0, "success": 0, "failed": 0}
	rows, err = c.pool.Query(ctx, `SELECT status, count(*)::float8 FROM pipeline_runs GROUP BY 1`)
	if err != nil {
		ch <- prometheus.NewInvalidMetric(c.runs, err)
		return
	}
	for rows.Next() {
		var s string
		var n float64
		if rows.Scan(&s, &n) == nil {
			counts[s] = n
		}
	}
	rows.Close()
	for s, n := range counts {
		ch <- prometheus.MustNewConstMetric(c.runs, prometheus.GaugeValue, n, s)
	}
}
