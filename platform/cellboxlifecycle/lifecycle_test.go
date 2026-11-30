package cellboxlifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"time"

	"github.com/jingyugao/a8s/platform"
	cellbox "github.com/jingyugao/cell-box/sdk/go"
)

func TestLifecycleUsesCellboxGenerationAndAuthenticatedHealth(t *testing.T) {
	var mu sync.Mutex
	phase, generation := "running", uint64(10)
	var mutations []string
	healthReads := 0
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		defer mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if r.URL.Path == "/healthz" {
			if r.Header.Get("Authorization") != "Bearer test-box-token" {
				t.Error("missing Box authorization")
			}
			healthReads++
			if phase != "running" || (generation == 11 && healthReads == 3) {
				w.WriteHeader(503)
				return
			}
			_ = json.NewEncoder(w).Encode(map[string]any{"healthy": true, "workspaceId": "dev"})
			return
		}
		if r.Header.Get("Authorization") != "Bearer cellbox-token" {
			t.Error("missing Cellbox authorization")
		}
		info := func() *cellbox.SandboxInfo {
			return &cellbox.SandboxInfo{ID: "my-box", OwnerKey: "workspace", Phase: phase, Generation: generation,
				Capabilities: cellbox.Capabilities{Suspend: "same-node-checkpoint"}}
		}
		if r.Method == http.MethodGet && r.URL.Path == "/v1/boxes/my-box" {
			_ = json.NewEncoder(w).Encode(info())
			return
		}
		if r.Method != http.MethodPost {
			t.Errorf("unexpected call: %s %s", r.Method, r.URL.Path)
			w.WriteHeader(404)
			return
		}
		var body struct {
			ExpectedGeneration uint64 `json:"expectedGeneration"`
			WaitPorts          []int  `json:"waitPorts"`
		}
		if err := json.NewDecoder(r.Body).Decode(&body); err != nil || body.ExpectedGeneration != generation {
			t.Errorf("wrong lifecycle generation: %#v, %v", body, err)
		}
		mutations = append(mutations, r.URL.Path)
		switch r.URL.Path {
		case "/v1/boxes/my-box:suspend":
			phase = "suspended"
		case "/v1/boxes/my-box:resume":
			if !reflect.DeepEqual(body.WaitPorts, []int{8091}) {
				t.Errorf("wrong wait ports: %v", body.WaitPorts)
			}
			phase, generation = "running", generation+1
		default:
			t.Errorf("unexpected mutation: %s", r.URL.Path)
		}
		w.WriteHeader(http.StatusAccepted)
		_ = json.NewEncoder(w).Encode(cellbox.Operation{ID: "op", Status: "succeeded", Box: info()})
	}))
	defer server.Close()
	client, err := cellbox.NewClient(cellbox.Config{BaseURL: server.URL, ClientID: "tenant", Token: "cellbox-token"})
	if err != nil {
		t.Fatal(err)
	}
	l, err := New(client, "my-box", "workspace", "dev", server.URL, "test-box-token", 8091)
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	for _, f := range []func(context.Context) error{l.VerifyAwake, l.Suspend, l.EnsureRunning, l.Suspend} {
		if err := f(ctx); err != nil {
			t.Fatal(err)
		}
	}
	mu.Lock()
	defer mu.Unlock()
	if !reflect.DeepEqual(mutations, []string{"/v1/boxes/my-box:suspend", "/v1/boxes/my-box:resume", "/v1/boxes/my-box:suspend"}) || healthReads != 5 {
		t.Fatalf("mutations %v, health reads %d", mutations, healthReads)
	}
}

func TestLifecycleRejectsOtherOwnerAndIndependentHTTPAutoscaler(t *testing.T) {
	for _, info := range []cellbox.SandboxInfo{
		{ID: "my-box", OwnerKey: "other", Phase: "running", Generation: 1, Capabilities: cellbox.Capabilities{Suspend: "same-node-checkpoint"}},
		{ID: "my-box", OwnerKey: "workspace", Phase: "running", Generation: 1, Capabilities: cellbox.Capabilities{Suspend: "same-node-checkpoint"}, HTTPService: &cellbox.HTTPService{Port: 8091}},
		{ID: "my-box", OwnerKey: "workspace", Phase: "running", Generation: 1},
	} {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if r.Method != http.MethodGet || r.URL.Path != "/v1/boxes/my-box" {
				t.Errorf("unexpected call: %s %s", r.Method, r.URL.Path)
			}
			_ = json.NewEncoder(w).Encode(info)
		}))
		client, _ := cellbox.NewClient(cellbox.Config{BaseURL: server.URL})
		l, err := New(client, "my-box", "workspace", "dev", server.URL, "test-box-token", 8091)
		if err != nil {
			t.Fatal(err)
		}
		err = l.Suspend(context.Background())
		server.Close()
		if !errors.Is(err, platform.ErrNotReady) {
			t.Fatalf("got %v", err)
		}
	}
}
