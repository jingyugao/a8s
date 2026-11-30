package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	"github.com/jingyugao/a8s/agentpkg"
	"github.com/jingyugao/a8s/platform/platformconnect"
)

func testEnv() map[string]string {
	return map[string]string{
		"A8S_PI_DATABASE_URL":     "postgres://test:dsn-secret@stay-local/test",
		"A8S_TENANT":              "tenant",
		"A8S_PROJECT":             "project",
		"A8S_PI_WORKSPACE_ID":     "workspace",
		"A8S_PI_GATEWAY_TOKEN":    "gateway-secret",
		"A8S_PI_CURSOR_KEY":       strings.Repeat("ae", 32),
		"A8S_PI_AGENT_ID":         "agent",
		"A8S_PI_AGENT_VERSION_ID": "version",
		"A8S_PI_PACKAGE_LAYOUT":   "/tmp/layout",
		"A8S_PI_PACKAGE_REF":      "registry.example/agent",
		"A8S_PI_PACKAGE_DIGEST":   "sha256:" + strings.Repeat("a", 64),
		"A8S_PI_MANIFEST_DIGEST":  "sha256:" + strings.Repeat("b", 64),
		"A8S_BOX_ID":              "the-box",
		"A8S_BOX_URL":             "http://BOX:80/",
		"A8S_BOX_TOKEN":           "box-secret",
		"A8S_PI_WORKER_ID":        "the-worker",
		"A8S_PI_CONTENT_ROOT":     "/tmp/content",
		"A8S_PI_STATE_ROOT":       "/tmp/state",
		"A8S_PI_SCRIPT":           "/tmp/dist/durable-main.js",
		"A8S_MODEL_PROVIDER":      "provider",
		"A8S_MODEL_ID":            "model",
		"A8S_MODEL_API_KEY":       "model-secret",
	}
}

func TestReadConfigRolesAndSecrets(t *testing.T) {
	env := testEnv()
	get := func(key string) string { return env[key] }
	env["A8S_PI_AGENT_ID"] = ""
	cfg, err := readConfig("gateway", "127.0.0.1:0", get)
	if err != nil || !cfg.gateway() || cfg.workers() || len(cfg.cursorKey) != 32 {
		t.Fatal("gateway configuration should require only database, Workspace and gateway credentials")
	}
	env["A8S_PI_AGENT_ID"] = "agent"
	env["A8S_PI_HEARTBEAT"] = "2s"
	env["A8S_PI_LEASE"] = "8s"
	cfg, err = readConfig("both", "127.0.0.1:0", get)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.box.Endpoint != "http://box" || cfg.box.Epoch != 1 || cfg.worker.Heartbeat != 2*time.Second || cfg.worker.Lease != 8*time.Second {
		t.Fatal("unexpected box binding or worker timeouts")
	}
	env["A8S_PI_LEASE"] = "malformed-with-dsn-secret"
	_, err = readConfig("both", "127.0.0.1:0", get)
	if err == nil || !strings.Contains(err.Error(), "A8S_PI_LEASE") || strings.Contains(err.Error(), "dsn-secret") {
		t.Fatal("invalid durations must return a sanitized configuration error")
	}
	env["A8S_PI_RUN_ID"] = "run-1"
	_, err = readConfig("confirm-isolation", "", get)
	if err == nil {
		t.Fatal("isolation confirmation must require evidence")
	}
	env["A8S_PI_ISOLATION_EVIDENCE"] = "box reconciled by operator"
	if _, err := readConfig("confirm-isolation", "", get); err != nil {
		t.Fatal(err)
	}
}

func TestBearerAuthorizer(t *testing.T) {
	authorize := bearerAuthorizer("gateway-secret")
	auth := platformconnect.Authorization{Header: make(http.Header)}
	for _, values := range [][]string{nil, {"Bearer bad"}, {"Basic gateway-secret"}, {"Bearer gateway-secret", "Bearer gateway-secret"}} {
		auth.Header["Authorization"] = values
		if err := authorize(context.Background(), auth); connect.CodeOf(err) != connect.CodeUnauthenticated || strings.Contains(err.Error(), "gateway-secret") {
			t.Fatal("unexpected authorization result")
		}
	}
	auth.Header["Authorization"] = []string{"bearer gateway-secret"}
	if err := authorize(context.Background(), auth); err != nil {
		t.Fatal(err)
	}
}

func TestVerifyBoxMatchesWorkspaceAndDoesNotRedirect(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	env := testEnv()
	cfg, err := readConfig("register", "", func(key string) string { return env[key] })
	if err != nil {
		t.Fatal(err)
	}
	var redirected atomic.Bool
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch r.URL.Path {
		case "/healthz":
			if r.Header.Get("Authorization") != "Bearer box-secret" {
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			fmt.Fprint(w, `{"healthy":true,"workspaceId":"workspace"}`)
		case "/redirect/healthz":
			http.Redirect(w, r, "/redirected", http.StatusTemporaryRedirect)
		default:
			redirected.Store(true)
			fmt.Fprint(w, `{"healthy":true,"workspaceId":"workspace"}`)
		}
	}))
	defer srv.Close()
	cfg.box.Endpoint = srv.URL
	if err := verifyBox(ctx, cfg); err != nil {
		t.Fatal(err)
	}
	cfg.workspace.ID = "other-workspace"
	if err := verifyBox(ctx, cfg); err == nil {
		t.Fatal("Box identity mismatch accepted")
	}
	cfg.workspace.ID = "workspace"
	cfg.box.Endpoint += "/redirect"
	if err := verifyBox(ctx, cfg); err == nil || redirected.Load() {
		t.Fatal("Box verification followed a redirect")
	}
}

func TestLoadVersionVerifiesExistingContent(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	env := testEnv()
	source := t.TempDir()
	output, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "AGENTS.md"), []byte("# Agent\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "sandbox.yaml"), []byte("serviceKind: pod\nimage: alpine:3\n"), 0644); err != nil {
		t.Fatal(err)
	}
	env["A8S_PI_PACKAGE_LAYOUT"] = filepath.Join(output, "layout")
	env["A8S_PI_CONTENT_ROOT"] = output
	built, err := agentpkg.Build(ctx, source, env["A8S_PI_PACKAGE_LAYOUT"])
	if err != nil {
		t.Fatal(err)
	}
	env["A8S_PI_PACKAGE_DIGEST"], env["A8S_PI_MANIFEST_DIGEST"] = built.Package.Digest, built.Package.ManifestDigest
	cfg, err := readConfig("worker", "", func(key string) string { return env[key] })
	if err != nil {
		t.Fatal(err)
	}
	destination := filepath.Join(output, "versions", cfg.version.ManifestDigest)
	t.Cleanup(func() { _ = os.Chmod(destination, 0755) })
	for range 2 {
		version, err := loadVersion(ctx, cfg)
		if err != nil || version.Sandbox.Image != "alpine:3" {
			t.Fatalf("verified version unavailable: %v", err)
		}
	}
	instructions := filepath.Join(destination, "AGENTS.md")
	if err := os.Chmod(instructions, 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(instructions, []byte("# Alter\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(instructions, 0444); err != nil {
		t.Fatal(err)
	}
	if _, err := loadVersion(ctx, cfg); err == nil {
		t.Fatal("tampered content accepted")
	}
}
