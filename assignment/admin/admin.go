// Package admin is the JSON admin API for layers, experiments, variants,
// targeting rules and holdouts. Unsafe changes to running experiments return
// 409 with the reason (docs/DESIGN.md §4).
//
// Routes:
//
//	GET    /healthz
//	GET    /layers                      POST /layers
//	GET    /layers/{id}                 DELETE /layers/{id}
//	GET    /experiments?status=         POST /experiments
//	GET    /experiments/{id}            PUT /experiments/{id}     DELETE /experiments/{id}
//	PUT    /experiments/{id}/variants   PUT /experiments/{id}/targeting
//	POST   /experiments/{id}/start      POST /experiments/{id}/stop
//	POST   /experiments/{id}/ramp       body {"allocation":[{"start":0,"end":2000}]}
//	GET    /holdouts                    POST /holdouts    POST /holdouts/{id}/deactivate
//	GET    /config/latest               newest published snapshot (protojson)
//	GET    /audit?entity_type=&entity_id=&limit=
//
// The caller identifies itself with the X-Actor header (no auth: non-goal).
package admin

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"log/slog"
	"net/http"
	"strconv"

	"google.golang.org/protobuf/encoding/protojson"

	"github.com/yluoc/experimentation_platform/assignment/ramp"
	"github.com/yluoc/experimentation_platform/assignment/store"
)

// maxBody bounds request bodies.
const maxBody = 1 << 20

// Handler returns the admin API mux.
func Handler(s *store.Store, log *slog.Logger) http.Handler {
	a := &api{s: s, log: log}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { writeJSON(w, 200, map[string]string{"status": "ok"}) })

	mux.HandleFunc("GET /layers", a.listLayers)
	mux.HandleFunc("POST /layers", a.createLayer)
	mux.HandleFunc("GET /layers/{id}", a.getLayer)
	mux.HandleFunc("DELETE /layers/{id}", a.deleteLayer)

	mux.HandleFunc("GET /experiments", a.listExperiments)
	mux.HandleFunc("POST /experiments", a.createExperiment)
	mux.HandleFunc("GET /experiments/{id}", a.getExperiment)
	mux.HandleFunc("PUT /experiments/{id}", a.updateExperiment)
	mux.HandleFunc("DELETE /experiments/{id}", a.deleteExperiment)
	mux.HandleFunc("PUT /experiments/{id}/variants", a.putVariants)
	mux.HandleFunc("PUT /experiments/{id}/targeting", a.putTargeting)
	mux.HandleFunc("POST /experiments/{id}/start", a.start)
	mux.HandleFunc("POST /experiments/{id}/stop", a.stop)
	mux.HandleFunc("POST /experiments/{id}/ramp", a.ramp)
	mux.HandleFunc("PUT /experiments/{id}/guardrail-settings", a.guardrailSettings)
	mux.HandleFunc("GET /experiments/{id}/guardrails", a.getGuardrails)
	mux.HandleFunc("PUT /experiments/{id}/guardrails", a.putGuardrails)

	mux.HandleFunc("GET /holdouts", a.listHoldouts)
	mux.HandleFunc("POST /holdouts", a.createHoldout)
	mux.HandleFunc("POST /holdouts/{id}/deactivate", a.deactivateHoldout)

	mux.HandleFunc("GET /config/latest", a.latestConfig)
	mux.HandleFunc("GET /audit", a.listAudit)
	return mux
}

type api struct {
	s   *store.Store
	log *slog.Logger
}

// experimentResponse adds the published config version to mutation results.
type experimentResponse struct {
	store.Experiment
	ConfigVersion *int64 `json:"config_version,omitempty"`
}

func withVersion(e store.Experiment, p *store.Published) experimentResponse {
	r := experimentResponse{Experiment: e}
	if p != nil {
		r.ConfigVersion = &p.ConfigVersion
	}
	return r
}

func actor(r *http.Request) string {
	if a := r.Header.Get("X-Actor"); a != "" {
		return a
	}
	return "anonymous"
}

func (a *api) listLayers(w http.ResponseWriter, r *http.Request) {
	ls, err := a.s.ListLayers(r.Context())
	a.respond(w, r, http.StatusOK, ls, err)
}

func (a *api) createLayer(w http.ResponseWriter, r *http.Request) {
	var in store.Layer
	if !a.decode(w, r, &in) {
		return
	}
	l, err := a.s.CreateLayer(r.Context(), actor(r), in)
	a.respond(w, r, http.StatusCreated, l, err)
}

func (a *api) getLayer(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	l, err := a.s.GetLayer(r.Context(), id)
	a.respond(w, r, http.StatusOK, l, err)
}

func (a *api) deleteLayer(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	a.respond(w, r, http.StatusNoContent, nil, a.s.DeleteLayer(r.Context(), actor(r), id))
}

func (a *api) listExperiments(w http.ResponseWriter, r *http.Request) {
	es, err := a.s.ListExperiments(r.Context(), r.URL.Query().Get("status"))
	a.respond(w, r, http.StatusOK, es, err)
}

func (a *api) createExperiment(w http.ResponseWriter, r *http.Request) {
	var in store.ExperimentInput
	if !a.decode(w, r, &in) {
		return
	}
	e, err := a.s.CreateExperiment(r.Context(), actor(r), in)
	a.respond(w, r, http.StatusCreated, e, err)
}

func (a *api) getExperiment(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	e, err := a.s.GetExperiment(r.Context(), id)
	a.respond(w, r, http.StatusOK, e, err)
}

func (a *api) updateExperiment(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	var in store.ExperimentInput
	if !a.decode(w, r, &in) {
		return
	}
	e, pub, err := a.s.UpdateExperiment(r.Context(), actor(r), id, in)
	a.respond(w, r, http.StatusOK, withVersion(e, pub), err)
}

func (a *api) deleteExperiment(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	a.respond(w, r, http.StatusNoContent, nil, a.s.DeleteExperiment(r.Context(), actor(r), id))
}

// modify loads an experiment, applies f to its definition and saves it
// through the same validation path as PUT /experiments/{id}.
func (a *api) modify(w http.ResponseWriter, r *http.Request, f func(*store.ExperimentInput)) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	cur, err := a.s.GetExperiment(r.Context(), id)
	if err != nil {
		a.respond(w, r, 0, nil, err)
		return
	}
	in := cur.ExperimentInput
	f(&in)
	e, pub, err := a.s.UpdateExperiment(r.Context(), actor(r), id, in)
	a.respond(w, r, http.StatusOK, withVersion(e, pub), err)
}

func (a *api) putVariants(w http.ResponseWriter, r *http.Request) {
	var vs []store.Variant
	if !a.decode(w, r, &vs) {
		return
	}
	a.modify(w, r, func(in *store.ExperimentInput) { in.Variants = vs })
}

func (a *api) putTargeting(w http.ResponseWriter, r *http.Request) {
	body, err := io.ReadAll(http.MaxBytesReader(w, r.Body, maxBody))
	if err != nil {
		writeError(w, http.StatusBadRequest, err.Error())
		return
	}
	a.modify(w, r, func(in *store.ExperimentInput) { in.Targeting = body })
}

func (a *api) start(w http.ResponseWriter, r *http.Request) {
	a.transition(w, r, a.s.Start)
}

// stop accepts an optional body {"reason": {...}} that is stored in the
// audit entry (the guardrail bot sends the check and its numbers).
func (a *api) stop(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	var body struct {
		Reason json.RawMessage `json:"reason"`
	}
	if r.ContentLength != 0 && !a.decode(w, r, &body) {
		return
	}
	e, pub, err := a.s.StopWithReason(r.Context(), actor(r), id, body.Reason)
	a.respond(w, r, http.StatusOK, withVersion(e, pub), err)
}

func (a *api) guardrailSettings(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	var body store.GuardrailSettings
	if !a.decode(w, r, &body) {
		return
	}
	e, err := a.s.SetGuardrailSettings(r.Context(), actor(r), id, body)
	a.respond(w, r, http.StatusOK, e, err)
}

func (a *api) getGuardrails(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	gs, err := a.s.EffectiveGuardrails(r.Context(), id)
	a.respond(w, r, http.StatusOK, gs, err)
}

func (a *api) putGuardrails(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	var body []store.Guardrail
	if !a.decode(w, r, &body) {
		return
	}
	gs, err := a.s.PutGuardrails(r.Context(), actor(r), id, body)
	a.respond(w, r, http.StatusOK, gs, err)
}

func (a *api) transition(w http.ResponseWriter, r *http.Request,
	f func(context.Context, string, int64) (store.Experiment, *store.Published, error)) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	e, pub, err := f(r.Context(), actor(r), id)
	a.respond(w, r, http.StatusOK, withVersion(e, pub), err)
}

func (a *api) ramp(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	var body struct {
		Allocation []ramp.Range `json:"allocation"`
	}
	if !a.decode(w, r, &body) {
		return
	}
	e, pub, err := a.s.Ramp(r.Context(), actor(r), id, body.Allocation)
	a.respond(w, r, http.StatusOK, withVersion(e, pub), err)
}

func (a *api) listHoldouts(w http.ResponseWriter, r *http.Request) {
	hs, err := a.s.ListHoldouts(r.Context())
	a.respond(w, r, http.StatusOK, hs, err)
}

func (a *api) createHoldout(w http.ResponseWriter, r *http.Request) {
	var in store.Holdout
	if !a.decode(w, r, &in) {
		return
	}
	h, err := a.s.CreateHoldout(r.Context(), actor(r), in)
	a.respond(w, r, http.StatusCreated, h, err)
}

func (a *api) deactivateHoldout(w http.ResponseWriter, r *http.Request) {
	id, ok := a.id(w, r)
	if !ok {
		return
	}
	pub, err := a.s.DeactivateHoldout(r.Context(), actor(r), id)
	a.respond(w, r, http.StatusOK, pub, err)
}

func (a *api) latestConfig(w http.ResponseWriter, r *http.Request) {
	snap, err := a.s.LatestSnapshot(r.Context())
	if err != nil {
		a.respond(w, r, 0, nil, err)
		return
	}
	if snap == nil {
		writeError(w, http.StatusNotFound, "no config published yet")
		return
	}
	b, err := protojson.Marshal(snap)
	if err != nil {
		a.respond(w, r, 0, nil, err)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write(b)
}

func (a *api) listAudit(w http.ResponseWriter, r *http.Request) {
	q := r.URL.Query()
	id, _ := strconv.ParseInt(q.Get("entity_id"), 10, 64)
	limit, _ := strconv.Atoi(q.Get("limit"))
	es, err := a.s.ListAudit(r.Context(), q.Get("entity_type"), id, limit)
	a.respond(w, r, http.StatusOK, es, err)
}

// ---------------------------------------------------------------- helpers

func (a *api) id(w http.ResponseWriter, r *http.Request) (int64, bool) {
	id, err := strconv.ParseInt(r.PathValue("id"), 10, 64)
	if err != nil || id <= 0 {
		writeError(w, http.StatusBadRequest, "invalid id")
		return 0, false
	}
	return id, true
}

func (a *api) decode(w http.ResponseWriter, r *http.Request, v any) bool {
	dec := json.NewDecoder(http.MaxBytesReader(w, r.Body, maxBody))
	dec.DisallowUnknownFields()
	if err := dec.Decode(v); err != nil {
		writeError(w, http.StatusBadRequest, "invalid JSON body: "+err.Error())
		return false
	}
	return true
}

// respond maps store errors to status codes:
// not found -> 404, validation -> 400, conflict and unsafe change -> 409.
func (a *api) respond(w http.ResponseWriter, r *http.Request, okStatus int, v any, err error) {
	var verr *store.ValidationError
	var cerr *store.ConflictError
	var uerr *ramp.UnsafeChangeError
	switch {
	case err == nil:
		if okStatus == http.StatusNoContent {
			w.WriteHeader(okStatus)
			return
		}
		writeJSON(w, okStatus, v)
	case errors.Is(err, store.ErrNotFound):
		writeError(w, http.StatusNotFound, "not found")
	case errors.As(err, &verr):
		writeError(w, http.StatusBadRequest, verr.Error())
	case errors.As(err, &uerr):
		writeError(w, http.StatusConflict, uerr.Error())
	case errors.As(err, &cerr):
		writeError(w, http.StatusConflict, cerr.Error())
	default:
		a.log.Error("admin request failed", "method", r.Method, "path", r.URL.Path, "err", err)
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
