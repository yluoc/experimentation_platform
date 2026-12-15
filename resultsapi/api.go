package resultsapi

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"net/http"
	"net/http/httputil"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
)

// Config configures Handler.
type Config struct {
	Pool *pgxpool.Pool
	// Admin is the assignment service's admin API; /api/admin/* is proxied
	// there (nil: 503). See DECISIONS.md D40.
	Admin *url.URL
	// Static, if set, is a directory served at / (the built dashboard).
	Static string
	// FreshnessGrace is how long after midnight UTC the previous day's
	// results are expected (default 6h: the daily job starts at 02:00).
	FreshnessGrace time.Duration
	// SQLFilesURL is linked from the "how this was computed" panel (default:
	// analysis/sql/ on GitHub).
	SQLFilesURL string
	Now         func() time.Time
	Log         *slog.Logger
}

// Handler returns the results API:
//
//	GET /api/healthz
//	GET /api/experiments                          list with status, trust, freshness, headline
//	GET /api/experiments/{id}                     one list entry
//	GET /api/experiments/{id}/results?as_of=      scorecard rows (default: newest date)
//	GET /api/experiments/{id}/timeseries?metric=  daily cumulative effect, CI, p, always-valid p
//	GET /api/experiments/{id}/health              trust, freshness, units per variant per day vs split
//	GET /api/experiments/{id}/live?minutes=       real-time guardrails: 1-minute windows, check status, kill timeline
//	*   /api/admin/...                            proxied to the assignment admin API
func Handler(c Config) http.Handler {
	if c.Now == nil {
		c.Now = time.Now
	}
	if c.FreshnessGrace == 0 {
		c.FreshnessGrace = 6 * time.Hour
	}
	if c.Log == nil {
		c.Log = slog.Default()
	}
	if c.SQLFilesURL == "" {
		c.SQLFilesURL = DefaultSQLFilesURL
	}
	a := &api{c: c, s: store{c.Pool}}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /api/healthz", func(w http.ResponseWriter, _ *http.Request) {
		writeJSON(w, http.StatusOK, map[string]string{"status": "ok"})
	})
	mux.HandleFunc("GET /api/experiments", a.list)
	mux.HandleFunc("GET /api/experiments/{id}", a.get)
	mux.HandleFunc("GET /api/experiments/{id}/results", a.results)
	mux.HandleFunc("GET /api/experiments/{id}/timeseries", a.timeseries)
	mux.HandleFunc("GET /api/experiments/{id}/health", a.health)
	mux.HandleFunc("GET /api/experiments/{id}/live", a.live)
	mux.Handle("/api/admin/", adminProxy(c.Admin, c.Log))
	if c.Static != "" {
		mux.Handle("/", http.FileServer(http.Dir(c.Static)))
	}
	return mux
}

type api struct {
	c Config
	s store
}

// summaries returns the list entries (all, or the one with id) with trust,
// freshness and headline filled in.
func (a *api) summaries(ctx context.Context, id int64) ([]Summary, error) {
	ss, err := a.s.summaries(ctx, id)
	if err != nil {
		return nil, err
	}
	latest, err := a.s.latestRows(ctx, id)
	if err != nil {
		return nil, err
	}
	now := a.c.Now()
	for i := range ss {
		rows := latest[ss[i].ID]
		var d *Date
		if len(rows) > 0 {
			d = &rows[0].AsOf
		}
		ss[i].finish(rows, d, now, a.c.FreshnessGrace)
	}
	return ss, nil
}

func (a *api) summary(ctx context.Context, id int64) (Summary, error) {
	ss, err := a.summaries(ctx, id)
	if err != nil {
		return Summary{}, err
	}
	if len(ss) == 0 {
		return Summary{}, errNotFound
	}
	return ss[0], nil
}

func (a *api) list(w http.ResponseWriter, r *http.Request) {
	ss, err := a.summaries(r.Context(), 0)
	if ss == nil {
		ss = []Summary{}
	}
	a.respond(w, r, ss, err)
}

func (a *api) get(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	s, err := a.summary(r.Context(), id)
	a.respond(w, r, s, err)
}

// ResultsResponse is GET /api/experiments/{id}/results.
type ResultsResponse struct {
	Experiment Summary    `json:"experiment"`
	AsOf       *Date      `json:"as_of"`
	AsOfDates  []Date     `json:"as_of_dates"`
	Trust      Trust      `json:"trust"` // of the requested date
	Rows       []Row      `json:"rows"`
	Provenance Provenance `json:"provenance"` // phase 15: how the rows were computed
}

// DefaultSQLFilesURL is Config.SQLFilesURL's default.
const DefaultSQLFilesURL = "https://github.com/yluoc/experimentation_platform/tree/main/analysis/sql"

func (a *api) results(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	var want *time.Time
	if s := r.URL.Query().Get("as_of"); s != "" {
		t, err := time.Parse(time.DateOnly, s)
		if err != nil {
			writeError(w, http.StatusBadRequest, "as_of must be YYYY-MM-DD")
			return
		}
		want = &t
	}
	ctx := r.Context()
	sum, err := a.summary(ctx, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	dates, err := a.s.asOfDates(ctx, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	out := ResultsResponse{Experiment: sum, AsOfDates: dates, Rows: []Row{}}
	if dates == nil {
		out.AsOfDates = []Date{}
	}
	switch {
	case want != nil:
		d := day(*want)
		out.AsOf = &d
	case len(dates) > 0:
		out.AsOf = &dates[len(dates)-1]
	}
	if out.AsOf != nil {
		if out.Rows, err = a.s.rows(ctx, id, out.AsOf.Time); err != nil {
			a.respond(w, r, nil, err)
			return
		}
		if want != nil && len(out.Rows) == 0 {
			writeError(w, http.StatusNotFound, "no results for as_of "+out.AsOf.Format(time.DateOnly))
			return
		}
	}
	out.Trust = TrustOf(out.Rows)
	out.Provenance = provenanceOf(out.Rows, out.AsOfDates)
	out.Provenance.WindowEnd = out.AsOf
	out.Provenance.SQLFiles = a.c.SQLFilesURL
	if out.Provenance.ProducedBy, err = a.s.producingRun(ctx, out.Provenance.RunDate, out.Provenance.InputFingerprint); err != nil {
		a.respond(w, r, nil, err)
		return
	}
	if out.Provenance.LastRun, err = a.s.lastRun(ctx); err != nil {
		a.respond(w, r, nil, err)
		return
	}
	a.respond(w, r, out, nil)
}

// TimeseriesPoint is one variant of one metric on one as-of date (cumulative
// from the start). The always-valid p-value is for the raw estimate.
type TimeseriesPoint struct {
	AsOf           Date   `json:"as_of"`
	Variant        string `json:"variant"`
	N              int64  `json:"n"`
	ControlN       *int64 `json:"control_n"`
	RelEffect      Num    `json:"rel_effect"`
	RelCILow       Num    `json:"rel_ci_low"`
	RelCIHigh      Num    `json:"rel_ci_high"`
	PValue         Num    `json:"p_value"`
	CupedRelEffect Num    `json:"cuped_rel_effect"`
	CupedRelCILow  Num    `json:"cuped_rel_ci_low"`
	CupedRelCIHigh Num    `json:"cuped_rel_ci_high"`
	CupedPValue    Num    `json:"cuped_p_value"`
	AlwaysValidP   Num    `json:"always_valid_p"`
	SRMFlag        bool   `json:"srm_flag"`
}

// TimeseriesResponse is GET /api/experiments/{id}/timeseries.
type TimeseriesResponse struct {
	ExperimentID int64             `json:"experiment_id"`
	Metric       string            `json:"metric"`
	MetricKind   string            `json:"metric_kind"`
	MetricRole   string            `json:"metric_role"`
	Alpha        float64           `json:"alpha"`
	Metrics      []string          `json:"metrics"` // every metric of the experiment
	Points       []TimeseriesPoint `json:"points"`  // treatment variants only, by date
}

func (a *api) timeseries(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	metrics, err := a.s.metrics(ctx, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	if len(metrics) == 0 {
		writeError(w, http.StatusNotFound, "no results for this experiment")
		return
	}
	metric := r.URL.Query().Get("metric")
	if metric == "" {
		metric = metrics[0] // the primary metric sorts first
	}
	rows, err := a.s.metricRows(ctx, id, metric)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	if len(rows) == 0 {
		writeError(w, http.StatusNotFound, "unknown metric "+strconv.Quote(metric))
		return
	}
	out := TimeseriesResponse{ExperimentID: id, Metric: metric, MetricKind: rows[0].MetricKind,
		MetricRole: rows[0].MetricRole, Alpha: rows[0].Alpha, Metrics: metrics, Points: []TimeseriesPoint{}}
	for _, x := range rows {
		if x.IsControl {
			continue
		}
		out.Points = append(out.Points, TimeseriesPoint{
			AsOf: x.AsOf, Variant: x.Variant, N: x.N, ControlN: x.ControlN,
			RelEffect: x.RelEffect, RelCILow: x.RelCILow, RelCIHigh: x.RelCIHigh, PValue: x.PValue,
			CupedRelEffect: x.CupedRelEffect, CupedRelCILow: x.CupedRelCILow, CupedRelCIHigh: x.CupedRelCIHigh,
			CupedPValue: x.CupedPValue, AlwaysValidP: x.AlwaysValidP, SRMFlag: x.SRMFlag,
		})
	}
	a.respond(w, r, out, nil)
}

// HealthResponse is GET /api/experiments/{id}/health.
type HealthResponse struct {
	ExperimentID int64         `json:"experiment_id"`
	Trust        Trust         `json:"trust"`
	Freshness    Freshness     `json:"freshness"`
	ComputedAt   *time.Time    `json:"computed_at"` // newest results load
	Variants     []Variant     `json:"variants"`    // expected split (registered experiments)
	Exposures    []ExposureDay `json:"exposures"`
	// SRM per as-of date (cumulative counts), to see when a mismatch appeared.
	SRM []SRMDay `json:"srm"`
}

// SRMDay is the SRM test on one as-of date.
type SRMDay struct {
	AsOf   Date `json:"as_of"`
	PValue Num  `json:"p_value"`
	Flag   bool `json:"flag"`
}

func (a *api) health(w http.ResponseWriter, r *http.Request) {
	id, ok := pathID(w, r)
	if !ok {
		return
	}
	ctx := r.Context()
	sum, err := a.summary(ctx, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	out := HealthResponse{ExperimentID: id, Trust: sum.Trust, Freshness: sum.Freshness, SRM: []SRMDay{}}
	if out.Variants, err = a.s.variants(ctx, id); err != nil {
		a.respond(w, r, nil, err)
		return
	}
	if out.Variants == nil {
		out.Variants = []Variant{}
	}
	ex, err := a.s.exposures(ctx, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	out.Exposures = exposureDays(ex)
	if out.Exposures == nil {
		out.Exposures = []ExposureDay{}
	}
	err = a.c.Pool.QueryRow(ctx, `SELECT max(computed_at) FROM results WHERE experiment_id = $1`, id).Scan(&out.ComputedAt)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	if out.ComputedAt != nil {
		utc := out.ComputedAt.UTC()
		out.ComputedAt = &utc
	}
	rows, err := a.c.Pool.Query(ctx, `
		SELECT as_of_date, min(srm_p_value), bool_or(srm_flag) FROM results
		WHERE experiment_id = $1 GROUP BY as_of_date ORDER BY as_of_date`, id)
	if err != nil {
		a.respond(w, r, nil, err)
		return
	}
	defer rows.Close()
	for rows.Next() {
		var t time.Time
		var p *float64
		var d SRMDay
		if err := rows.Scan(&t, &p, &d.Flag); err != nil {
			a.respond(w, r, nil, err)
			return
		}
		d.AsOf, d.PValue = day(t), num(p)
		out.SRM = append(out.SRM, d)
	}
	a.respond(w, r, out, rows.Err())
}

// adminProxy forwards /api/admin/<path> to <admin>/<path>. The dashboard
// talks to one origin; the assignment service stays the only writer of
// experiment config and returns its own status codes (409 for unsafe ramps).
func adminProxy(admin *url.URL, log *slog.Logger) http.Handler {
	if admin == nil {
		return http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			writeError(w, http.StatusServiceUnavailable, "admin API not configured (resultsapi -admin)")
		})
	}
	p := &httputil.ReverseProxy{
		Rewrite: func(pr *httputil.ProxyRequest) {
			pr.SetURL(admin)
			pr.Out.URL.Path = strings.TrimSuffix(admin.Path, "/") + strings.TrimPrefix(pr.In.URL.Path, "/api/admin")
			pr.Out.URL.RawPath = ""
			if pr.Out.Header.Get("X-Actor") == "" {
				pr.Out.Header.Set("X-Actor", "dashboard")
			}
		},
		ErrorHandler: func(w http.ResponseWriter, r *http.Request, err error) {
			log.Error("admin proxy", "path", r.URL.Path, "err", err)
			writeError(w, http.StatusBadGateway, "assignment service unreachable")
		},
	}
	return p
}

// ---------------------------------------------------------------- helpers

func pathID(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid id")
		return 0, false
	}
	return id, true
}

func (a *api) respond(w http.ResponseWriter, r *http.Request, v any, err error) {
	switch {
	case err == nil:
		writeJSON(w, http.StatusOK, v)
	case errors.Is(err, errNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.Is(err, context.Canceled):
		// client went away
	default:
		a.c.Log.Error("request failed", "method", r.Method, "path", r.URL.Path, "err", err)
		writeError(w, http.StatusInternalServerError, "internal error")
	}
}

func writeJSON(w http.ResponseWriter, status int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(v)
}

func writeError(w http.ResponseWriter, status int, msg string) {
	writeJSON(w, status, map[string]string{"error": msg})
}
