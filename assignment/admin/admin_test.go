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

	"abplatform/assignment/internal/testdb"
	"abplatform/assignment/ramp"
	"abplatform/assignment/store"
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
