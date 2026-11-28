//go:build linux || darwin

package agentpkg

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"
	"time"
)

const sandbox = `image: registry.example.com/box@sha256:0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef
resources:
  cpu: "1.0"
  memory: 2048Mi
`

const mcp = `{"mcpServers": {
  "docs": {"url":"https://docs.example.com/mcp","credentialRef":"docs-reader","exposure":"deferred"},
  "db": {"command":"database-mcp","args":["--readonly"],"credentialRef":"database-reader"}
}}`

func put(t *testing.T, root, p, s string) {
	t.Helper()
	out := filepath.Join(root, p)
	if err := os.MkdirAll(filepath.Dir(out), 0755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(out, []byte(s), 0644); err != nil {
		t.Fatal(err)
	}
}

func newSource(t *testing.T) string {
	t.Helper()
	root := t.TempDir()
	put(t, root, "AGENTS.md", "# Instructions\n")
	put(t, root, "sandbox.yaml", sandbox)
	return root
}

func chmod(t *testing.T, path string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(path, mode); err != nil {
		t.Fatal(err)
	}
}

func TestDeterministicManifest(t *testing.T) {
	ctx := context.Background()
	files := []struct{ path, data string }{
		{"AGENTS.md", "# Instructions\n"}, {"sandbox.yaml", sandbox}, {"mcp.json", mcp}, {"prompts/review.md", "Review the code\n"},
		{"skills/review/SKILL.md", "---\r\nname: code-review\r\ndescription: Review code\r\n---\r\n# Review"},
		{"skills/review/scripts/check.sh", "#!/bin/sh\ntrue\n"},
		{"skills/review/data/" + strings.Repeat("x", 120), "extra data"},
	}
	roots := []string{t.TempDir(), t.TempDir()}
	for i, root := range roots {
		for j := range files {
			file := files[j]
			if i == 1 {
				file = files[len(files)-1-j]
			}
			put(t, root, file.path, file.data)
			timestamp := time.Unix(int64(i)+1, 0)
			if err := os.Chtimes(filepath.Join(root, file.path), timestamp, timestamp); err != nil {
				t.Fatal(err)
			}
		}
	}
	chmod(t, filepath.Join(roots[0], "skills/review/scripts/check.sh"), 0710)
	chmod(t, filepath.Join(roots[1], "skills/review/scripts/check.sh"), 0755)
	chmod(t, filepath.Join(roots[1], "AGENTS.md"), 0600)
	built := make([]BuildResult, 2)
	for i, root := range roots {
		var err error
		built[i], err = Build(ctx, root, filepath.Join(t.TempDir(), "oci"))
		if err != nil {
			t.Fatal(err)
		}
	}
	if !reflect.DeepEqual(built[0].Package, built[1].Package) {
		t.Fatal("file order, timestamp or non-executable permission bits changed the package")
	}
	p, err := InspectLayout(ctx, built[0].Layout, "")
	if err != nil || !reflect.DeepEqual(p, built[0].Package) {
		t.Fatalf("inspect: %+v, %v", p, err)
	}
	d, err := p.Manifest.Digest()
	if err != nil || d != p.ManifestDigest || d == p.Digest {
		t.Fatalf("manifest digest: %v, %s vs %+v", err, d, p)
	}
	if p.Manifest.SandboxSpec.ServiceKind != "pod" || p.Manifest.SandboxSpec.Resources["cpu"] != "1" || p.Manifest.SandboxSpec.Resources["memory"] != "2Gi" || p.Manifest.MCP.Servers["db"].Execution != "box" {
		t.Fatalf("unexpected normalized config: %+v", p.Manifest)
	}
	out := filepath.Join(t.TempDir(), "version")
	materialized, err := MaterializeLayout(ctx, built[0].Layout, p.Digest, out)
	if err != nil || !reflect.DeepEqual(materialized, p) {
		t.Fatalf("materialize: %+v, %v", materialized, err)
	}
	t.Cleanup(func() { removeStage(out) })
	checkMode := func(path string, expected os.FileMode) {
		t.Helper()
		info, err := os.Stat(path)
		if err != nil || info.Mode().Perm() != expected {
			t.Fatalf("mode for %s: %v %v", path, info, err)
		}
	}
	checkMode(out, 0555)
	for _, f := range p.Manifest.Files {
		p := filepath.Join(out, f.Path)
		checkMode(p, os.FileMode(f.Mode))
		data, err := os.ReadFile(p)
		if err != nil || digestBytes(data) != f.Digest || int64(len(data)) != f.Size {
			t.Fatalf("materialized content differs: %q, %v", f.Path, err)
		}
	}
	checkMode(filepath.Join(out, ManifestFile), 0444)
	canonical, _ := p.Manifest.CanonicalJSON()
	data, err := os.ReadFile(filepath.Join(out, ManifestFile))
	if err != nil || string(data) != string(canonical) {
		t.Fatalf("materialized manifest differs: %v", err)
	}
	for i, change := range []func(){
		func() { put(t, roots[0], "AGENTS.md", "# Changed") },
		func() { chmod(t, filepath.Join(roots[0], "skills/review/scripts/check.sh"), 0644) },
	} {
		change()
		newBuild, err := Build(ctx, roots[0], filepath.Join(t.TempDir(), "changed"))
		if err != nil || newBuild.Package.Digest == p.Digest || newBuild.Package.ManifestDigest == p.ManifestDigest {
			t.Fatalf("change %d must change both digests: %v", i, err)
		}
		p = newBuild.Package
	}
}

func TestInvalidSource(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct{ name, path, value string }{
		{"bad instructions", "AGENTS.md", "\x00"},
		{"bad prompt", "prompts/review.md", "\xff"},
		{"root file", "README.md", ""},
		{"non markdown prompt", "prompts/raw.txt", ""},
		{"nested prompt", "prompts/nested/test.md", ""},
		{"extension", "skills/x/.pi/extensions/main.js", ""},
		{"invalid path", "skills/x/data:bad", ""},
		{"missing skill", "skills/x/readme.md", "data"},
		{"nested skill", "skills/x/nested/SKILL.md", ""},
		{"bad front matter", "skills/x/SKILL.md", "---\nname: [x"},
		{"duplicate YAML key", "skills/x/SKILL.md", "---\nname: x\nname: y\n---\n"},
		{"skill secret", "skills/x/SKILL.md", "---\nmeta:\n  api_key: CANARY\n---\n"},
		{"private key path", "skills/x/id_ed25519", ""},
		{"private key bytes", "skills/x/cert.pem", "-----BEGIN OPENSSH PRIVATE KEY-----"},
		{"bad service kind", "sandbox.yaml", "image: box\nserviceKind: vm\n"},
		{"missing image", "sandbox.yaml", "serviceKind: pod\n"},
		{"image credentials", "sandbox.yaml", "image: user:CANARY@registry.example.com/box:tag\n"},
		{"sandbox secret", "sandbox.yaml", "image: box\nsecret: CANARY\n"},
		{"sandbox nested secret", "sandbox.yaml", "image: box\nresources: {password: CANARY}\n"},
		{"sandbox alias", "sandbox.yaml", "image: &img box\nserviceKind: *img\n"},
		{"multiple documents", "sandbox.yaml", "image: box\n---\nimage: second\n"},
		{"bad resource", "sandbox.yaml", "image: box\nresources: {cpu: 0}\n"},
		{"unsafe exponent", "sandbox.yaml", "image: box\nresources: {cpu: 1e-2147483648}\n"},
		{"mcp no transport", "mcp.json", `{"mcpServers":{"x":{"credentialRef":"foo"}}}`},
		{"mcp mixed transport", "mcp.json", `{"mcpServers":{"x":{"command":"x","url":"https://mcp.example"}}}`},
		{"mcp host execution", "mcp.json", `{"mcpServers":{"x":{"command":"x","execution":"host"}}}`},
		{"mcp http execution", "mcp.json", `{"mcpServers":{"x":{"url":"https://mcp.example","execution":"box"}}}`},
		{"mcp relative command", "mcp.json", `{"mcpServers":{"x":{"command":"../x"}}}`},
		{"mcp shell string", "mcp.json", `{"mcpServers":{"x":{"command":"x; y"}}}`},
		{"mcp non HTTP", "mcp.json", `{"mcpServers":{"x":{"url":"file:///etc/test"}}}`},
		{"mcp invalid port", "mcp.json", `{"mcpServers":{"x":{"url":"https://mcp.example:70000"}}}`},
		{"mcp url credentials", "mcp.json", `{"mcpServers":{"x":{"url":"https://u:CANARY@mcp.example"}}}`},
		{"mcp query", "mcp.json", `{"mcpServers":{"x":{"url":"https://mcp.example?token=CANARY"}}}`},
		{"mcp headers", "mcp.json", `{"mcpServers":{"x":{"url":"https://mcp.example","headers":{"Authorization":"Bearer CANARY"}}}}`},
		{"mcp env", "mcp.json", `{"mcpServers":{"x":{"command":"x","env":{"API_KEY":"CANARY"}}}}`},
		{"mcp secret arg", "mcp.json", `{"mcpServers":{"x":{"command":"x","args":["--api-key=CANARY"]}}}`},
		{"mcp secret URL arg", "mcp.json", `{"mcpServers":{"x":{"command":"x","args":["--endpoint=https://u:CANARY@mcp.example"]}}}`},
		{"mcp null arg", "mcp.json", `{"mcpServers":{"x":{"command":"x","args":[null]}}}`},
		{"mcp duplicate key", "mcp.json", `{"mcpServers":{"x":{"command":"x","command":"y"}}}`},
		{"mcp duplicate server", "mcp.json", `{"mcpServers":{"x":{"command":"x"},"X":{"command":"y"}}}`},
		{"mcp trailing JSON", "mcp.json", `{"mcpServers":{}}{}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := newSource(t)
			put(t, root, tc.path, tc.value)
			if err := Validate(ctx, root); err == nil || strings.Contains(err.Error(), "CANARY") {
				t.Fatalf("expected sanitized validation error: %v", err)
			}
		})
	}
	t.Run("duplicate skill names across dirs", func(t *testing.T) {
		root := newSource(t)
		put(t, root, "skills/one/SKILL.md", "---\nname: same\n---\n")
		put(t, root, "skills/two/SKILL.md", "---\nname: SAME\n---\n")
		if err := Validate(ctx, root); err == nil || !strings.Contains(err.Error(), "duplicate Skill name") {
			t.Fatalf("expected duplicate error: %v", err)
		}
	})
	t.Run("empty skill dir", func(t *testing.T) {
		root := newSource(t)
		if err := os.MkdirAll(filepath.Join(root, "skills", "empty"), 0755); err != nil {
			t.Fatal(err)
		}
		if err := Validate(ctx, root); err == nil || !strings.Contains(err.Error(), "SKILL.md") {
			t.Fatalf("expected missing Skill error: %v", err)
		}
	})
	t.Run("missing required file", func(t *testing.T) {
		root := t.TempDir()
		put(t, root, "sandbox.yaml", sandbox)
		if err := Validate(ctx, root); err == nil {
			t.Fatal("accepted without AGENTS.md")
		}
	})
}

func TestSourceLimitsAndCancellation(t *testing.T) {
	t.Run("entries", func(t *testing.T) {
		root := newSource(t)
		put(t, root, "skills/x/SKILL.md", "# x")
		for i := range MaxEntries {
			if err := os.Mkdir(filepath.Join(root, "skills/x", fmt.Sprintf("%04d", i)), 0755); err != nil {
				t.Fatal(err)
			}
		}
		if err := Validate(context.Background(), root); err == nil || !strings.Contains(err.Error(), "entry count") {
			t.Fatalf("expected entry count error: %v", err)
		}
	})
	t.Run("files", func(t *testing.T) {
		root := newSource(t)
		for i := range MaxFiles {
			put(t, root, fmt.Sprintf("prompts/%04d.md", i), "")
		}
		if err := Validate(context.Background(), root); err == nil || !strings.Contains(err.Error(), "file count") {
			t.Fatalf("expected file count error: %v", err)
		}
	})
	for _, size := range []int64{MaxFileBytes, MaxFileBytes + 1} {
		t.Run(fmt.Sprintf("size-%d", size), func(t *testing.T) {
			root := newSource(t)
			put(t, root, "skills/x/SKILL.md", "# x")
			for i := range 4 {
				p := fmt.Sprintf("skills/x/asset-%d", i)
				put(t, root, p, "")
				if err := os.Truncate(filepath.Join(root, p), size); err != nil {
					t.Fatal(err)
				}
			}
			if err := Validate(context.Background(), root); err == nil || !strings.Contains(err.Error(), "size limit") {
				t.Fatalf("expected size bound: %v", err)
			}
		})
	}
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	out := filepath.Join(t.TempDir(), "out")
	if _, err := Build(ctx, newSource(t), out); !errors.Is(err, context.Canceled) {
		t.Fatalf("expected cancellation: %v", err)
	}
	if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("build exposed output after cancellation: %v", err)
	}
}

func TestPackagePaths(t *testing.T) {
	for _, p := range []string{"", ".", "../outside", "/AGENTS.md", "skills/x/../SKILL.md", "skills//x", "skills/x/./SKILL.md", `skills\x\SKILL.md`, "skills/x/hidden\rname", "skills/x/.env.local", "skills/x/deploy.env", "skills/x/AUX.txt", strings.Repeat("a", 256), strings.Repeat("a/", 32) + "x"} {
		if err := checkPath(p); err == nil {
			t.Errorf("accepted unsafe path %q", p)
		}
	}
}
