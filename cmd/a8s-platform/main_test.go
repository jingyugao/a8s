package main

import (
	"context"
	"encoding/json"
	"net/http/httptest"
	"testing"

	"github.com/jingyugao/a8s/storage"
)

func TestDebugHandler(t *testing.T) {
	h := debugHandler(new(storage.PlatformMemory))
	for _, tt := range []struct{ path, key, want string }{{"/healthz", "status", "ok"}, {"/debug/status", "mode", "memory-debug-only"}} {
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
