package job

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"time"

	"github.com/yluoc/experimentation_platform/guardrails/actions"
)

// AdminStopper calls the assignment service's admin API. It can only stop.
type AdminStopper struct {
	BaseURL string // e.g. http://localhost:8090
	Actor   string // guardrail-bot
	Client  *http.Client
}

// Stop calls POST /experiments/{id}/stop with the reason. A 409 for an
// experiment that is already stopped returns actions.ErrAlreadyStopped.
func (s AdminStopper) Stop(ctx context.Context, id int64, reason []byte) (int64, error) {
	body, _ := json.Marshal(map[string]json.RawMessage{"reason": reason})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, fmt.Sprintf("%s/experiments/%d/stop", s.BaseURL, id), bytes.NewReader(body))
	if err != nil {
		return 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("X-Actor", s.Actor)
	resp, err := s.client().Do(req)
	if err != nil {
		return 0, err
	}
	defer func() { _ = resp.Body.Close() }()
	b, _ := io.ReadAll(io.LimitReader(resp.Body, 1<<20))
	switch resp.StatusCode {
	case http.StatusOK:
		var out struct {
			ConfigVersion int64 `json:"config_version"`
		}
		err := json.Unmarshal(b, &out)
		return out.ConfigVersion, err
	case http.StatusConflict:
		if st, err := s.status(ctx, id); err == nil && st != "running" {
			return 0, actions.ErrAlreadyStopped
		}
	}
	return 0, fmt.Errorf("stop experiment %d: HTTP %d: %s", id, resp.StatusCode, bytes.TrimSpace(b))
}

func (s AdminStopper) status(ctx context.Context, id int64) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, fmt.Sprintf("%s/experiments/%d", s.BaseURL, id), nil)
	if err != nil {
		return "", err
	}
	resp, err := s.client().Do(req)
	if err != nil {
		return "", err
	}
	defer func() { _ = resp.Body.Close() }()
	var e struct {
		Status string `json:"status"`
	}
	err = json.NewDecoder(resp.Body).Decode(&e)
	return e.Status, err
}

func (s AdminStopper) client() *http.Client {
	if s.Client != nil {
		return s.Client
	}
	return &http.Client{Timeout: 10 * time.Second}
}

// Webhook POSTs alerts as JSON (orchestration/webhook.py locally). An empty
// URL only logs.
type Webhook struct {
	URL    string
	Client *http.Client
}

// Alert posts one alert.
func (w Webhook) Alert(ctx context.Context, payload map[string]any) error {
	if w.URL == "" {
		return nil
	}
	b, err := json.Marshal(payload)
	if err != nil {
		return err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, w.URL, bytes.NewReader(b))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	c := w.Client
	if c == nil {
		c = &http.Client{Timeout: 5 * time.Second}
	}
	resp, err := c.Do(req)
	if err != nil {
		return err
	}
	_ = resp.Body.Close()
	if resp.StatusCode >= 300 {
		return fmt.Errorf("webhook: HTTP %d", resp.StatusCode)
	}
	return nil
}
