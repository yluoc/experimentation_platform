package admin

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/yluoc/experimentation_platform/assignment/internal/testdb"
	"github.com/yluoc/experimentation_platform/assignment/ramp"
	"github.com/yluoc/experimentation_platform/assignment/store"
)

func discard() *slog.Logger { return slog.New(slog.NewTextHandler(io.Discard, nil)) }

// TestErrorMapping checks the status code for every store error class
// (no database needed).
func TestErrorMapping(t *testing.T) {
	a := &api{log: discard()}
	cases := []struct {
		err  error
		want int
	}{
		{nil, 200},
		{store.ErrNotFound, 404},
		{fmt.Errorf("wrapped: %w", store.ErrNotFound), 404},
		{&store.ValidationError{Msg: "bad"}, 400},
		{&store.ConflictError{Msg: "taken"}, 409},
		{&ramp.UnsafeChangeError{Reason: "ramp-down"}, 409},
		{errors.New("db exploded"), 500},
	}
	for _, c := range cases {
		w := httptest.NewRecorder()
		a.respond(w, httptest.NewRequest("GET", "/", nil), 200, map[string]int{"x": 1}, c.err)
		if w.Code != c.want {
			t.Errorf("%v: status %d, want %d", c.err, w.Code, c.want)
		}
		if c.want == 500 && bytes.Contains(w.Body.Bytes(), []byte("exploded")) {
			t.Error("internal error details leaked to the client")
		}
	}
}

func TestDecodeRejectsUnknownFieldsAndBadIDs(t *testing.T) {
	h := Handler(nil, discard())
	for _, tc := range []struct{ method, path, body string }{
		{"POST", "/layers", `{"key":"x","colour":"red"}`},
		{"POST", "/layers", `{not json`},
		{"GET", "/experiments/abc", ``},
		{"POST", "/experiments/0/start", ``},
	} {
		w := httptest.NewRecorder()
		h.ServeHTTP(w, httptest.NewRequest(tc.method, tc.path, bytes.NewBufferString(tc.body)))
		if w.Code != 400 {
			t.Errorf("%s %s %q: status %d, want 400", tc.method, tc.path, tc.body, w.Code)
		}
	}
}

// TestRoutes exercises the routes the e2e test does not (needs Postgres).
func TestRoutes(t *testing.T) {
	srv := httptest.NewServer(Handler(store.New(testdb.New(t), 0), discard()))
	defer srv.Close()
	do := func(method, path string, body any) (int, map[string]any) {
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, srv.URL+path, r)
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		var out map[string]any
		_ = json.NewDecoder(resp.Body).Decode(&out)
		return resp.StatusCode, out
	}
	expect := func(code, want int, what string, body map[string]any) {
		t.Helper()
		if code != want {
			t.Fatalf("%s: status %d, want %d (%v)", what, code, want, body)
		}
	}

	c, l := do("POST", "/layers", map[string]any{"key": "home"})
	expect(c, 201, "create layer", l)
	layerID := int64(l["id"].(float64))
	c, b := do("POST", "/layers", map[string]any{"key": "home"})
	expect(c, 409, "duplicate layer key", b)
	c, b = do("GET", "/layers/999", nil)
	expect(c, 404, "missing layer", b)

	c, h := do("POST", "/holdouts", map[string]any{"key": "h", "buckets": map[string]int{"start": 0, "end": 100}})
	expect(c, 201, "create holdout", h)

	exp := map[string]any{
		"key": "e", "layer_id": layerID, "owner": "t",
		"variants": []map[string]any{
			{"key": "control", "is_control": true, "split": map[string]int{"start": 0, "end": 5000}},
			{"key": "treatment", "split": map[string]int{"start": 5000, "end": 10000}},
		},
		"allocation":  []map[string]int{{"start": 0, "end": 100}},
		"holdout_ids": []int64{int64(h["id"].(float64))},
	}
	c, e := do("POST", "/experiments", exp)
	expect(c, 201, "create experiment", e)
	id := int64(e["id"].(float64))

	// Draft edits: targeting and variants.
	c, b = do("PUT", fmt.Sprintf("/experiments/%d/targeting", id),
		map[string]any{"op": "OP_AND", "conditions": []map[string]any{{"attribute": "country", "operator": "OPERATOR_EQ", "values": []string{"US"}}}})
	expect(c, 200, "put targeting on draft", b)
	if b["targeting"] == nil {
		t.Fatalf("targeting not stored: %v", b)
	}
	c, b = do("PUT", fmt.Sprintf("/experiments/%d/targeting", id), map[string]any{"op": "OP_NAND"})
	expect(c, 400, "invalid targeting", b)

	c, b = do("POST", fmt.Sprintf("/experiments/%d/ramp", id), map[string]any{"allocation": []map[string]int{{"start": 0, "end": 200}}})
	expect(c, 409, "ramp a draft", b)
	c, b = do("POST", fmt.Sprintf("/experiments/%d/stop", id), nil)
	expect(c, 409, "stop a draft", b)
	c, b = do("POST", fmt.Sprintf("/experiments/%d/start", id), nil)
	expect(c, 200, "start", b)
	if b["config_version"] != float64(1) {
		t.Fatalf("start response missing config_version: %v", b)
	}
	c, b = do("PUT", fmt.Sprintf("/experiments/%d/targeting", id), map[string]any{"op": "OP_OR"})
	expect(c, 409, "targeting change while running", b)
	c, b = do("DELETE", fmt.Sprintf("/experiments/%d", id), nil)
	expect(c, 409, "delete running", b)
	c, b = do("DELETE", fmt.Sprintf("/layers/%d", layerID), nil)
	expect(c, 409, "delete layer with experiments", b)

	c, b = do("POST", fmt.Sprintf("/holdouts/%d/deactivate", int64(h["id"].(float64))), nil)
	expect(c, 200, "deactivate holdout", b)
	c, b = do("GET", "/config/latest", nil)
	expect(c, 200, "latest config", b)
	if b["version"] != "2" {
		t.Fatalf("latest version %v, want 2", b["version"])
	}
	c, b = do("GET", "/experiments?status=running", nil)
	expect(c, 200, "list running", b)
}

// TestGuardrailRoutes: settings, per-experiment guardrails, stop with a reason.
func TestGuardrailRoutes(t *testing.T) {
	srv := httptest.NewServer(Handler(store.New(testdb.New(t), 0), discard()))
	defer srv.Close()
	do := func(method, path, actor string, body any) (int, []byte) {
		var r io.Reader
		if body != nil {
			b, _ := json.Marshal(body)
			r = bytes.NewReader(b)
		}
		req, _ := http.NewRequest(method, srv.URL+path, r)
		if actor != "" {
			req.Header.Set("X-Actor", actor)
		}
		resp, err := http.DefaultClient.Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer func() { _ = resp.Body.Close() }()
		b, _ := io.ReadAll(resp.Body)
		return resp.StatusCode, b
	}
	must := func(code, want int, what string, body []byte) {
		t.Helper()
		if code != want {
			t.Fatalf("%s: status %d, want %d (%s)", what, code, want, body)
		}
	}
	c, b := do("POST", "/layers", "", map[string]any{"key": "home"})
	must(c, 201, "layer", b)
	c, b = do("POST", "/experiments", "", map[string]any{
		"key": "e", "layer_id": 1, "owner": "t",
		"variants": []map[string]any{
			{"key": "control", "is_control": true, "split": map[string]int{"start": 0, "end": 5000}},
			{"key": "treatment", "split": map[string]int{"start": 5000, "end": 10000}}},
		"allocation": []map[string]int{{"start": 0, "end": 10000}},
	})
	must(c, 201, "experiment", b)

	c, b = do("PUT", "/experiments/1/guardrail-settings", "", map[string]any{"auto_kill_enabled": true, "dry_run": true})
	must(c, 200, "settings", b)
	var e struct {
		AutoKillEnabled bool `json:"auto_kill_enabled"`
		DryRun          bool `json:"dry_run"`
	}
	if json.Unmarshal(b, &e) != nil || !e.AutoKillEnabled || !e.DryRun {
		t.Fatalf("settings response %s", b)
	}
	c, b = do("PUT", "/experiments/1/guardrail-settings", "", map[string]any{"auto_kill": true})
	must(c, 400, "unknown settings field", b)

	c, b = do("GET", "/experiments/1/guardrails", "", nil)
	must(c, 200, "get guardrails", b)
	var gs []store.Guardrail
	if json.Unmarshal(b, &gs) != nil || len(gs) != 5 {
		t.Fatalf("defaults: %s", b)
	}
	c, b = do("PUT", "/experiments/1/guardrails", "", []map[string]any{
		{"name": "error_rate", "metric": "error", "type": "rate_increase", "threshold": 0.01, "action": "alert", "enabled": true}})
	must(c, 200, "put guardrails", b)
	c, b = do("PUT", "/experiments/1/guardrails", "", []map[string]any{{"name": "x"}})
	must(c, 400, "incomplete guardrail", b)
	c, b = do("GET", "/experiments/99/guardrails", "", nil)
	must(c, 404, "missing experiment", b)

	c, b = do("POST", "/experiments/1/start", "", nil)
	must(c, 200, "start", b)
	c, b = do("POST", "/experiments/1/stop", "guardrail-bot", map[string]any{"reason": map[string]any{"check": "error_rate"}})
	must(c, 200, "stop with reason", b)
	c, b = do("POST", "/experiments/1/stop", "guardrail-bot", nil)
	must(c, 409, "second stop", b)
	c, b = do("GET", "/audit?entity_type=experiment&entity_id=1", "", nil)
	must(c, 200, "audit", b)
	if !bytes.Contains(b, []byte(`"check":"error_rate"`)) || !bytes.Contains(b, []byte(`"guardrail-bot"`)) {
		t.Fatalf("audit log lacks the stop reason: %s", b)
	}
}
