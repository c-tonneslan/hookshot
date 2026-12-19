package api_test

import (
	"encoding/json"
	"fmt"
	"io"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/promhttp"

	"github.com/c-tonneslan/hookshot/internal/api"
	"github.com/c-tonneslan/hookshot/internal/metrics"
	"github.com/c-tonneslan/hookshot/internal/store"
	"github.com/c-tonneslan/hookshot/internal/testdb"
)

type client struct {
	t   *testing.T
	url string
	key string
}

func newServer(t *testing.T, apiKey string) (*client, *api.Server) {
	t.Helper()
	db, _ := testdb.New(t)
	reg := prometheus.NewRegistry()
	srv := api.New(store.New(db), metrics.New(reg), slog.New(slog.NewTextHandler(io.Discard, nil)), apiKey)
	ts := httptest.NewServer(srv.Handler(promhttp.HandlerFor(reg, promhttp.HandlerOpts{})))
	t.Cleanup(ts.Close)
	return &client{t: t, url: ts.URL, key: apiKey}, srv
}

func (c *client) do(method, path, body string, headers ...string) (int, map[string]any) {
	c.t.Helper()
	req, err := http.NewRequest(method, c.url+path, strings.NewReader(body))
	if err != nil {
		c.t.Fatal(err)
	}
	if c.key != "" {
		req.Header.Set("Authorization", "Bearer "+c.key)
	}
	for i := 0; i+1 < len(headers); i += 2 {
		req.Header.Set(headers[i], headers[i+1])
	}
	resp, err := http.DefaultClient.Do(req)
	if err != nil {
		c.t.Fatal(err)
	}
	defer resp.Body.Close()
	var out map[string]any
	_ = json.NewDecoder(resp.Body).Decode(&out)
	return resp.StatusCode, out
}

func TestEndpointValidation(t *testing.T) {
	c, _ := newServer(t, "")
	tests := []struct {
		body string
		want int
	}{
		{`{"url":"https://example.com/hook"}`, http.StatusCreated},
		{`{"url":"ftp://example.com"}`, http.StatusBadRequest},
		{`{"url":"not a url"}`, http.StatusBadRequest},
		{`{"url":"https://example.com","max_concurrency":-1}`, http.StatusBadRequest},
		{`{"url":"https://example.com","unknown":1}`, http.StatusBadRequest},
		{`{`, http.StatusBadRequest},
	}
	for _, tt := range tests {
		if code, out := c.do("POST", "/v1/endpoints", tt.body); code != tt.want {
			t.Errorf("POST %s: got %d (%v), want %d", tt.body, code, out, tt.want)
		}
	}
}

func TestEndpointGeneratesSecret(t *testing.T) {
	c, _ := newServer(t, "")
	_, out := c.do("POST", "/v1/endpoints", `{"url":"https://example.com/hook"}`)
	if s, _ := out["secret"].(string); !strings.HasPrefix(s, "whsec_") {
		t.Fatalf("secret = %v", out["secret"])
	}
}

func TestEventLifecycle(t *testing.T) {
	c, _ := newServer(t, "")
	c.do("POST", "/v1/endpoints", `{"url":"https://example.com/hook","secret":"s"}`)

	event := `{"type":"order.created","payload":{"id":1}}`
	if code, _ := c.do("POST", "/v1/events", event); code != http.StatusBadRequest {
		t.Fatalf("missing Idempotency-Key: got %d, want 400", code)
	}

	code, first := c.do("POST", "/v1/events", event, "Idempotency-Key", "abc")
	if code != http.StatusAccepted {
		t.Fatalf("create event: got %d %v", code, first)
	}
	code, dup := c.do("POST", "/v1/events", event, "Idempotency-Key", "abc")
	if code != http.StatusOK || dup["id"] != first["id"] {
		t.Fatalf("duplicate: got %d %v, want 200 with id %v", code, dup, first["id"])
	}

	ids := first["delivery_ids"].([]any)
	if len(ids) != 1 {
		t.Fatalf("delivery_ids = %v", ids)
	}
	path := fmt.Sprintf("/v1/deliveries/%.0f", ids[0].(float64))
	code, d := c.do("GET", path, "")
	if code != http.StatusOK || d["status"] != "pending" {
		t.Fatalf("GET delivery: %d %v", code, d)
	}
	if code, _ := c.do("POST", path+"/replay", ""); code != http.StatusConflict {
		t.Fatalf("replay pending: got %d, want 409", code)
	}
	if code, _ := c.do("GET", "/v1/deliveries/999999", ""); code != http.StatusNotFound {
		t.Fatalf("missing delivery: got %d, want 404", code)
	}
	if code, _ := c.do("GET", "/v1/deliveries/abc", ""); code != http.StatusBadRequest {
		t.Fatalf("bad id: got %d, want 400", code)
	}
}

func TestEventValidation(t *testing.T) {
	c, _ := newServer(t, "")
	for _, body := range []string{`{"payload":{}}`, `{"type":"x"}`, `{"type":"x","payload":null}`} {
		if code, _ := c.do("POST", "/v1/events", body, "Idempotency-Key", "k"); code != http.StatusBadRequest {
			t.Errorf("%s: got %d, want 400", body, code)
		}
	}
}

func TestAPIKey(t *testing.T) {
	c, _ := newServer(t, "letmein")
	if code, _ := c.do("POST", "/v1/endpoints", `{"url":"https://example.com"}`); code != http.StatusCreated {
		t.Fatalf("with key: got %d", code)
	}
	c.key = "wrong"
	if code, _ := c.do("POST", "/v1/endpoints", `{"url":"https://example.com"}`); code != http.StatusUnauthorized {
		t.Fatalf("wrong key: got %d, want 401", code)
	}
	// Health checks and metrics stay open for probes and scrapers.
	if code, _ := c.do("GET", "/healthz", ""); code != http.StatusOK {
		t.Fatalf("healthz: %d", code)
	}
}

func TestReadiness(t *testing.T) {
	c, srv := newServer(t, "")
	if code, _ := c.do("GET", "/readyz", ""); code != http.StatusOK {
		t.Fatalf("readyz: %d", code)
	}
	srv.SetDraining()
	if code, _ := c.do("GET", "/readyz", ""); code != http.StatusServiceUnavailable {
		t.Fatalf("readyz while draining: %d, want 503", code)
	}
}
