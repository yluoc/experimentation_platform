package resultsapi

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

func TestWithMetrics(t *testing.T) {
	inner := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/missing" {
			http.NotFound(w, r)
			return
		}
		_, _ = io.WriteString(w, "ok")
	})
	srv := httptest.NewServer(WithMetrics(inner))
	defer srv.Close()
	for _, p := range []string{"/a", "/b", "/missing"} {
		res, err := http.Get(srv.URL + p)
		if err != nil {
			t.Fatal(err)
		}
		_ = res.Body.Close()
	}
	res, err := http.Get(srv.URL + "/metrics")
	if err != nil {
		t.Fatal(err)
	}
	defer func() { _ = res.Body.Close() }()
	b, _ := io.ReadAll(res.Body)
	body := string(b)
	for _, want := range []string{
		`abp_http_requests_total{code="200",method="get",service="resultsapi"} 2`,
		`abp_http_requests_total{code="404",method="get",service="resultsapi"} 1`,
		`abp_http_request_duration_seconds_count{code="200",method="get",service="resultsapi"} 2`,
		"go_goroutines",
	} {
		if !strings.Contains(body, want) {
			t.Errorf("/metrics lacks %q", want)
		}
	}
}
