//go:build linux || darwin

package main

import (
	"bytes"
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jingyugao/a8s/agentpkg"
)

func TestCommands(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	for p, data := range map[string]string{"AGENTS.md": "# Instructions\n", "sandbox.yaml": "image: example.com/box:dev\n"} {
		if err := os.WriteFile(filepath.Join(src, p), []byte(data), 0644); err != nil {
			t.Fatal(err)
		}
	}
	invoke := func(args ...string) []byte {
		t.Helper()
		var out, diagnostics bytes.Buffer
		if err := run(ctx, args, &out, &diagnostics); err != nil {
			t.Fatalf("%v: %v (%s)", args, err, diagnostics.String())
		}
		return out.Bytes()
	}
	if data := invoke("validate", "--source", src); !strings.Contains(string(data), `"valid": true`) {
		t.Fatalf("validate output: %s", data)
	}
	layout := filepath.Join(t.TempDir(), "layout")
	var built agentpkg.BuildResult
	if err := json.Unmarshal(invoke("build", "--source", src, "--output", layout), &built); err != nil {
		t.Fatal(err)
	}
	var p agentpkg.Package
	if err := json.Unmarshal(invoke("inspect", "--layout", layout), &p); err != nil || p.Digest == "" || p.Digest != built.Package.Digest {
		t.Fatalf("inspect digest: %s vs %s (%v)", p.Digest, built.Package.Digest, err)
	}
	out := filepath.Join(t.TempDir(), "version")
	invoke("materialize", "--layout", layout, "--digest", p.Digest, "--output", out)
	t.Cleanup(func() { _ = os.Chmod(out, 0700) })
	if data, err := os.ReadFile(filepath.Join(out, "AGENTS.md")); err != nil || string(data) != "# Instructions\n" {
		t.Fatalf("materialized instructions: %q (%v)", data, err)
	}
}

func TestInvalidArguments(t *testing.T) {
	for _, args := range [][]string{
		{"publish"}, {"validate", "unexpected"}, {"build"}, {"inspect", "--digest", "abc"},
		{"inspect", "--source", ".", "--layout", "layout"}, {"materialize", "--layout", "layout", "--output", "out"},
	} {
		var out, diagnostics bytes.Buffer
		if err := run(context.Background(), args, &out, &diagnostics); err == nil || out.Len() != 0 {
			t.Fatalf("%v: expected error without result, got %v (%s)", args, err, out.String())
		}
	}
}
