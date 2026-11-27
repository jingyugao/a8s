package harnesshttp_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/jingyugao/a8s/platform"
	h "github.com/jingyugao/a8s/platform/harnesshttp"
)

func token(context.Context) (string, error) { return "test-auth", nil }
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func TestProtocolRoutesAndPayloads(t *testing.T) {
	receipt := `{"runId":"run","workspaceId":"ws","sessionId":"session","agentVersionId":"version","status":"running"}`
	expected := []struct{ method, path, body, response string }{
		{"GET", "/healthz", "", `{"ok":true}`},
		{"POST", "/v1/workspaces/prepare", `{"workspaceId":"ws","box":{"endpoint":"http://box","token":"box-token"},"contentRoot":"/content","sessionRoot":"/sessions"}`, `{"workspaceId":"ws","status":"ready"}`},
		{"POST", "/v1/versions/sync", `{"workspaceId":"ws","version":{"id":"version","digest":"digest","sourcePath":"/content/versions/digest"}}`, `{"workspaceId":"ws","agentVersionId":"version","status":"available"}`},
		{"POST", "/v1/sessions", `{"workspaceId":"ws","sessionId":"session","agentVersion":{"id":"version","digest":"digest","sourcePath":"/content/versions/digest"}}`, `{"workspaceId":"ws","sessionId":"session","agentVersionId":"version"}`},
		{"POST", "/v1/runs", `{"workspaceId":"ws","sessionId":"session","runId":"run","requestKey":"key","text":"hello"}`, receipt},
		{"GET", "/v1/runs/run", "", receipt},
		{"POST", "/v1/runs/run/cancel", `{}`, strings.Replace(receipt, "running", "cancelled", 1)},
		{"GET", "/v1/events?after=9&workspaceId=ws", "", `{"events":[{"id":10,"workspaceId":"ws","runId":"run","sessionId":"session","agentVersionId":"version","type":"run.cancelled","createdAt":"2026-01-01T00:00:00Z","payload":{}}]}`},
		{"POST", "/v1/workspaces/drain", `{"workspaceId":"ws"}`, `{"workspaceId":"ws","status":"drained"}`},
	}
	var index atomic.Int32
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		i := int(index.Add(1)) - 1
		if i >= len(expected) {
			t.Error("extra call")
			w.WriteHeader(500)
			return
		}
		e := expected[i]
		b, err := io.ReadAll(r.Body)
		if err != nil || r.Method != e.method || r.URL.RequestURI() != e.path || string(b) != e.body || r.Header.Get("Authorization") != "Bearer test-auth" {
			t.Errorf("request %d: %s %s %q (%v)", i, r.Method, r.URL.RequestURI(), b, err)
		}
		if r.Method == "POST" && r.Header.Get("Content-Type") != "application/json" {
			t.Error("missing JSON content type")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, e.response)
	}))
	defer server.Close()
	ctx := context.Background()
	c, err := h.New(server.URL, h.Options{Token: token})
	must(t, err)
	ver := p.HarnessVersion{ID: "version", Digest: "digest", SourcePath: "/content/versions/digest"}
	must(t, c.Health(ctx))
	must(t, c.Prepare(ctx, p.PrepareRequest{WorkspaceID: "ws", Box: p.BoxConnection{Endpoint: "http://box", Token: "box-token"}, ContentRoot: "/content", SessionRoot: "/sessions"}))
	must(t, c.SyncVersion(ctx, "ws", ver))
	must(t, c.CreateSession(ctx, "ws", "session", ver))
	run, err := c.StartRun(ctx, p.StartRunRequest{WorkspaceID: "ws", SessionID: "session", RunID: "run", RequestKey: "key", Text: "hello"})
	must(t, err)
	if run.ID != "run" || run.Status != p.RunRunning {
		t.Fatal(run)
	}
	r, err := c.GetRun(ctx, run.ID)
	must(t, err)
	if r != run {
		t.Fatal(r)
	}
	r, err = c.CancelRun(ctx, run.ID)
	must(t, err)
	if r.Status != p.RunCancelled {
		t.Fatal(r)
	}
	es, err := c.Events(ctx, "ws", 9)
	must(t, err)
	if len(es) != 1 || es[0].ID != 10 || !json.Valid(es[0].Payload) {
		t.Fatal(es)
	}
	drained, err := c.Drain(ctx, "ws")
	must(t, err)
	if !drained {
		t.Fatal("not drained")
	}
	if int(index.Load()) != len(expected) {
		t.Fatal(index.Load())
	}
}

func TestBoundedAndSanitizedFailures(t *testing.T) {
	for _, tc := range []struct {
		name string
		code int
		body string
		want error
	}{
		{"rejected", 409, `{"error":{"code":"CONFLICT","message":"message-with-secret"}}`, p.ErrRejected},
		{"not-structured", 409, `conflict message-with-secret`, p.ErrOutcomeUnknown},
		{"gateway", 502, `{"error":{"code":"INVALID_ARGUMENT","message":"message-with-secret"}}`, p.ErrOutcomeUnknown},
		{"malformed", 200, `{"status":`, p.ErrOutcomeUnknown},
		{"oversized", 200, strings.Repeat("x", 129), p.ErrOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
				w.WriteHeader(tc.code)
				_, _ = io.WriteString(w, tc.body)
			}))
			defer srv.Close()
			c, err := h.New(srv.URL, h.Options{Token: token, MaxResponseBytes: 128})
			must(t, err)
			_, err = c.StartRun(context.Background(), p.StartRunRequest{})
			if !errors.Is(err, tc.want) || strings.Contains(err.Error(), "message-with-secret") {
				t.Fatal(err)
			}
		})
	}
	var hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		if r.URL.Path == "/v1/runs" {
			http.Redirect(w, r, "/never", http.StatusTemporaryRedirect)
			return
		}
		t.Error("redirect or invalid path reached")
	}))
	defer srv.Close()
	c, err := h.New(srv.URL, h.Options{Token: token})
	must(t, err)
	_, err = c.StartRun(context.Background(), p.StartRunRequest{})
	if !errors.Is(err, p.ErrOutcomeUnknown) {
		t.Fatal(err)
	}
	_, err = c.GetRun(context.Background(), "../never")
	if !errors.Is(err, p.ErrInvalid) {
		t.Fatal(err)
	}
	if hits.Load() != 1 {
		t.Fatal(hits.Load())
	}
	c, err = h.New(srv.URL, h.Options{Token: func(context.Context) (string, error) { return "", fmt.Errorf("message-with-secret") }})
	must(t, err)
	_, err = c.StartRun(context.Background(), p.StartRunRequest{})
	if !errors.Is(err, p.ErrRejected) || strings.Contains(err.Error(), "message-with-secret") || hits.Load() != 1 {
		t.Fatal(err)
	}
}

func TestBodyDeadlineDoesNotReplay(t *testing.T) {
	var hits atomic.Int32
	done := make(chan struct{})
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		hits.Add(1)
		_, _ = io.Copy(io.Discard, r.Body)
		w.WriteHeader(http.StatusAccepted)
		w.(http.Flusher).Flush()
		select {
		case <-r.Context().Done():
		case <-done:
		}
	}))
	defer srv.Close()
	defer close(done)
	c, err := h.New(srv.URL, h.Options{Token: token, Timeout: 80 * time.Millisecond})
	must(t, err)
	_, err = c.StartRun(context.Background(), p.StartRunRequest{})
	if !errors.Is(err, p.ErrOutcomeUnknown) || !errors.Is(err, context.DeadlineExceeded) || hits.Load() != 1 {
		t.Fatalf("calls %d, error %v", hits.Load(), err)
	}
}
