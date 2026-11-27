package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	rpc "github.com/jingyugao/a8s/api/gen/a8s/platform/v1/platformv1connect"
	"github.com/jingyugao/a8s/storage"
)

func TestDebugHandler(t *testing.T) {
	h := debugHandler(new(storage.PlatformMemory))
	for _, tt := range []struct{ path, key, want string }{{"/healthz", "status", "ok"}, {"/debug/status", "mode", "loopback-memory-development"}, {"/debug/status", "postgres", "not configured"}, {"/debug/status", "provisioning", "not configured"}} {
		r := httptest.NewRecorder()
		h.ServeHTTP(r, httptest.NewRequest("GET", tt.path, nil))
		var out map[string]any
		if err := json.Unmarshal(r.Body.Bytes(), &out); err != nil || r.Code != 200 || out[tt.key] != tt.want || r.Header().Get("Cache-Control") != "no-store" {
			t.Fatalf("%s: %s %v", tt.path, r.Body, err)
		}
	}
	if err := run(context.Background(), []string{"-listen", "0.0.0.0:0"}); err == nil {
		t.Fatal("debug server allowed non-loopback binding")
	}
}

func TestDevelopmentConnectAssembly(t *testing.T) {
	h, err := developmentHandler(new(storage.PlatformMemory))
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(h)
	defer srv.Close()
	scope := &pb.Scope{TenantId: "dev", ProjectId: "local"}
	agent := rpc.NewAgentServiceClient(srv.Client(), srv.URL)
	workspace := rpc.NewWorkspaceServiceClient(srv.Client(), srv.URL)
	digest := "sha256:" + strings.Repeat("a", 64)
	_, err = agent.PublishAgent(context.Background(), connect.NewRequest(&pb.PublishAgentRequest{Scope: scope, Name: "dev", PackageRef: "example.com/agent@" + digest, PackageDigest: digest, ManifestDigest: digest, RequestKey: "publish"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "package loading not configured") {
		t.Fatal(err)
	}
	_, err = workspace.CreateWorkspace(context.Background(), connect.NewRequest(&pb.CreateWorkspaceRequest{Scope: scope, Name: "local", AgentId: "dev", RequestKey: "create"}))
	if connect.CodeOf(err) != connect.CodeFailedPrecondition || !strings.Contains(err.Error(), "provisioning not configured") {
		t.Fatal(err)
	}
}
