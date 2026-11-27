package platform_test

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"
	"time"

	p "github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/harnesshttp"
	"github.com/jingyugao/a8s/storage"
)

// Exercises the Go assembly against the current private Node JSON shapes, not
// the real Pi worker or model. Contract smoke with Node remains an integration step.
func TestVerticalHTTPFlow(t *testing.T) {
	ctx := context.Background()
	mux := http.NewServeMux()
	var mu sync.Mutex
	journal := []p.HarnessEvent{}
	write := func(w http.ResponseWriter, value any) {
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(value)
	}
	emit := func(event p.HarnessEvent) {
		mu.Lock()
		defer mu.Unlock()
		event.ID = uint64(len(journal)) + 1
		event.CreatedAt = time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC)
		event.WorkspaceID = "dev"
		journal = append(journal, event)
	}
	mux.HandleFunc("POST /v1/workspaces/prepare", func(w http.ResponseWriter, r *http.Request) {
		var input p.PrepareRequest
		if err := json.NewDecoder(r.Body).Decode(&input); err != nil || input.WorkspaceID != "dev" || input.Box.ID != "box-dev" || input.Box.Epoch != 1 || input.Box.Token != "test-box" {
			t.Error("prepare did not carry the pinned Box")
		}
		write(w, map[string]any{"workspaceId": "dev", "status": "ready"})
	})
	mux.HandleFunc("POST /v1/versions/sync", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			Version p.HarnessVersion `json:"version"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Version.SourcePath != "/content/versions/"+digest("b") {
			t.Error("invalid version wire payload")
		}
		emit(p.HarnessEvent{Type: "agent.version_activated", AgentVersionID: in.Version.ID})
		write(w, map[string]any{"workspaceId": "dev", "status": "available", "agentVersionId": in.Version.ID})
	})
	mux.HandleFunc("POST /v1/sessions", func(w http.ResponseWriter, r *http.Request) {
		var in struct {
			SessionID    string           `json:"sessionId"`
			AgentVersion p.HarnessVersion `json:"agentVersion"`
		}
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.AgentVersion.ID != "v1" {
			t.Error("session did not use available version")
		}
		write(w, map[string]any{"workspaceId": "dev", "sessionId": in.SessionID, "agentVersionId": in.AgentVersion.ID})
	})
	mux.HandleFunc("POST /v1/runs", func(w http.ResponseWriter, r *http.Request) {
		var in p.StartRunRequest
		if err := json.NewDecoder(r.Body).Decode(&in); err != nil || in.Text != "hello" {
			t.Error("wrong input")
		}
		e := p.HarnessEvent{RunID: in.RunID, SessionID: in.SessionID, AgentVersionID: "v1"}
		e.Type = "run.accepted"
		emit(e)
		e.Type = "run.started"
		emit(e)
		e.Type = "message.delta"
		e.Payload = json.RawMessage(`{"text":"hi"}`)
		emit(e)
		e.Type = "run.completed"
		e.Payload = nil
		emit(e)
		write(w, receipt(in, "v1", p.RunAccepted))
	})
	mux.HandleFunc("GET /v1/events", func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Query().Get("workspaceId") != "dev" || r.URL.Query().Get("after") != "0" {
			t.Error("incorrect event cursor")
		}
		mu.Lock()
		defer mu.Unlock()
		write(w, map[string]any{"events": journal, "nextAfter": len(journal), "hasMore": false})
	})
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Header.Get("Authorization") != "Bearer test-harness" {
			w.WriteHeader(401)
			return
		}
		mux.ServeHTTP(w, r)
	}))
	defer server.Close()
	h, err := harnesshttp.New(server.URL, harnesshttp.Options{Token: func(context.Context) (string, error) { return "test-harness", nil }})
	must(t, err)
	svc, err := p.NewService(new(storage.PlatformMemory), func(context.Context, p.Workspace) (p.Runtime, error) {
		return p.Runtime{Harness: h, BoxToken: "test-box", ContentRoot: "/content", SessionRoot: "/sessions"}, nil
	}, time.Second)
	must(t, err)
	_, err = svc.PublishAgent(ctx, publish("v1"))
	must(t, err)
	req := workspace("dev")
	req.Harness.Endpoint = server.URL
	w, err := svc.CreateWorkspace(ctx, req)
	must(t, err)
	session, err := svc.CreateSession(ctx, p.CreateSessionRequest{Workspace: w.Key, RequestKey: "session"})
	must(t, err)
	run, err := svc.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "run", Text: "hello"})
	must(t, err)
	if run.Status != p.RunAccepted {
		t.Fatal(run)
	}
	n, err := svc.SyncEvents(ctx, w.Key)
	must(t, err)
	if n != 4 {
		t.Fatal(n)
	}
	all, err := svc.QueryEvents(ctx, p.EventQuery{Workspace: w.Key})
	must(t, err)
	if len(all) != 5 || all[1].Type != "agent.version_activated" || all[1].SessionID != "" || all[4].Type != "run.completed" {
		t.Fatal(all)
	}
	run, err = svc.GetRun(ctx, w.Key, run.ID)
	must(t, err)
	if run.Status != p.RunCompleted || run.FinishedAt.IsZero() || run.StartedAt.IsZero() {
		t.Fatal(run)
	}
}
