//go:build linux

package box

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/unix"
)

const testToken = "box-test-token-not-a-secret"

func testConfig(t *testing.T) Config {
	t.Helper()
	t.Setenv(TokenEnv, testToken)
	base := t.TempDir()
	cfg := DefaultConfig()
	cfg.WorkspaceID = "workspace-test"
	cfg.WorkRoot = filepath.Join(base, "work")
	cfg.ContentRoot = filepath.Join(base, "content")
	cfg.StateRoot = filepath.Join(base, "state")
	for _, p := range []string{cfg.WorkRoot, cfg.ContentRoot, cfg.StateRoot} {
		if err := os.Mkdir(p, 0700); err != nil {
			t.Fatal(err)
		}
	}
	if os.Geteuid() == 0 {
		cfg.ChildIdentity = &ChildIdentity{65534, 65534}
		for p := base; strings.HasPrefix(p, os.TempDir()+"/"); p = filepath.Dir(p) {
			if err := os.Chmod(p, 0711); err != nil {
				t.Fatal(err)
			}
		}
		if err := os.Chown(cfg.WorkRoot, 65534, 65534); err != nil {
			t.Fatal(err)
		}
		if err := os.Chmod(cfg.ContentRoot, 0755); err != nil {
			t.Fatal(err)
		}
	}
	return cfg
}

func newTestBox(t *testing.T, cfg Config) *Server {
	t.Helper()
	s, err := New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func request(t *testing.T, ctx context.Context, method, url string, value any) *http.Request {
	t.Helper()
	var body io.Reader
	if value != nil {
		raw, err := json.Marshal(value)
		if err != nil {
			t.Fatal(err)
		}
		body = bytes.NewReader(raw)
	}
	r, err := http.NewRequestWithContext(ctx, method, url, body)
	if err != nil {
		t.Fatal(err)
	}
	r.Header.Set("Authorization", "Bearer "+testToken)
	return r
}

func call(t *testing.T, s *Server, method, endpoint string, value any, want int) *httptest.ResponseRecorder {
	t.Helper()
	w := httptest.NewRecorder()
	s.ServeHTTP(w, request(t, context.Background(), method, endpoint, value))
	if w.Code != want {
		t.Fatalf("%s %s got %d want %d: %s", method, endpoint, w.Code, want, w.Body)
	}
	return w
}

func readJSON[T any](t *testing.T, r io.Reader) T {
	t.Helper()
	var out T
	if err := json.NewDecoder(r).Decode(&out); err != nil {
		t.Fatal(err)
	}
	return out
}

func put(t *testing.T, p, data string) {
	t.Helper()
	if err := os.WriteFile(p, []byte(data), 0644); err != nil {
		t.Fatal(err)
	}
}

func TestAuthenticationAndRequestLimit(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxRequestBytes = 50
	s := newTestBox(t, cfg)
	for _, p := range []string{"/healthz", "/v1/files/stat"} {
		r := httptest.NewRequest(http.MethodGet, p, nil)
		r.Header.Set("Authorization", "Bearer wrong-token")
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != 401 || strings.Contains(w.Body.String(), "wrong-token") {
			t.Fatalf("unexpected auth rejection: %d %s", w.Code, w.Body)
		}
	}
	call(t, s, "GET", "/healthz", nil, 200)
	call(t, s, "GET", "/v1/executions/./id", nil, 404)
	for _, tc := range []struct {
		auth   []string
		status int
	}{
		{[]string{"bearer " + testToken}, 200},
		{[]string{"Bearer " + testToken, "Bearer ignored"}, 401},
	} {
		r := httptest.NewRequest("GET", "/healthz", nil)
		for _, value := range tc.auth {
			r.Header.Add("Authorization", value)
		}
		w := httptest.NewRecorder()
		s.ServeHTTP(w, r)
		if w.Code != tc.status {
			t.Fatalf("unexpected auth status: %d want %d", w.Code, tc.status)
		}
	}
	call(t, s, "POST", "/v1/files/stat", pathRequest{strings.Repeat("a", 60)}, 413)
	call(t, s, "POST", "/v1/files/stat", map[string]string{"madeUp": "data"}, 400)
	call(t, s, "POST", "/v1/files/stat", json.RawMessage(`null`), 400)
	call(t, s, "POST", "/v1/mcp/stdio", nil, 404)
	call(t, s, "GET", "/v1/files/stat", nil, 404)
	if duplicate, err := New(cfg); err == nil {
		duplicate.Close()
		t.Fatal("duplicate state writer allowed")
	}
	t.Setenv(TokenEnv, "")
	if _, err := New(cfg); err == nil {
		t.Fatal("missing token accepted")
	}
}

func TestStartupRejectsSymlinkedOrOverlappingRoots(t *testing.T) {
	cfg := testConfig(t)
	bad := cfg
	bad.StateRoot = filepath.Join(cfg.WorkRoot, "state")
	if s, err := New(bad); err == nil {
		s.Close()
		t.Fatal("nested roots accepted")
	}
	parentAlias := filepath.Join(t.TempDir(), "alias")
	if err := os.Symlink(filepath.Dir(cfg.WorkRoot), parentAlias); err != nil {
		t.Fatal(err)
	}
	bad = cfg
	bad.WorkRoot = filepath.Join(parentAlias, filepath.Base(cfg.WorkRoot))
	if s, err := New(bad); err == nil {
		s.Close()
		t.Fatal("symlinked root ancestor accepted")
	}
}

func TestRootsRejectEscapeAndSpecialFiles(t *testing.T) {
	cfg := testConfig(t)
	s := newTestBox(t, cfg)
	outside := filepath.Join(filepath.Dir(cfg.WorkRoot), "work-other")
	if err := os.Mkdir(outside, 0755); err != nil {
		t.Fatal(err)
	}
	secret := filepath.Join(outside, "fixture")
	put(t, secret, "outside")
	for name, target := range map[string]string{"out": outside, "leaf": secret, "relative": "../work-other/fixture", "inside": "safe"} {
		if err := os.Symlink(target, filepath.Join(cfg.WorkRoot, name)); err != nil {
			t.Fatal(err)
		}
	}
	put(t, filepath.Join(cfg.WorkRoot, "safe"), "inside")
	if err := os.Link(secret, filepath.Join(cfg.WorkRoot, "hard")); err != nil {
		t.Fatal(err)
	}
	if err := unix.Mkfifo(filepath.Join(cfg.WorkRoot, "fifo"), 0600); err != nil {
		t.Fatal(err)
	}
	for path, want := range map[string]int{"../work-other/fixture": 400, "out/../safe": 400, secret: 403, "out/fixture": 403, "leaf": 403, "relative": 403, "inside": 403, "hard": 409, "fifo": 409, "safe\x00": 400, `out\fixture`: 400} {
		call(t, s, "POST", "/v1/files/read", pathRequest{path}, want)
	}
	call(t, s, "POST", "/v1/files/read", pathRequest{cfg.WorkRoot + "//./safe"}, 200)
	call(t, s, "POST", "/v1/files/mkdir", pathRequest{"out/new"}, 403)
	data := "eA=="
	for _, p := range []string{"out/new", "leaf"} {
		call(t, s, "POST", "/v1/files/write", writeRequest{Path: p, ContentBase64: &data}, 403)
	}
	call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "escape", Command: "pwd", CWD: "out"}, 403)
	if b, err := os.ReadFile(secret); err != nil || string(b) != "outside" {
		t.Fatalf("outside fixture changed: %q %v", b, err)
	}
}
