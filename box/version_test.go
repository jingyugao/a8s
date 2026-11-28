//go:build linux

package box

import (
	"encoding/json"
	"os"
	"path/filepath"
	"sort"
	"strings"
	"testing"

	"github.com/jingyugao/a8s/agentpkg"
)

func materialized(t *testing.T, cfg Config, data map[string]string) versionRequest {
	t.Helper()
	m := LocalManifest{SchemaVersion: LocalManifestSchema}
	for p, v := range data {
		mode := uint32(0444)
		if strings.HasSuffix(p, ".sh") {
			mode = 0555
		}
		m.Files = append(m.Files, LocalFile{p, digest([]byte(v)), int64(len(v)), mode})
	}
	sort.Slice(m.Files, func(i, j int) bool { return m.Files[i].Path < m.Files[j].Path })
	raw, err := json.Marshal(m)
	if err != nil {
		t.Fatal(err)
	}
	var req versionRequest
	req.WorkspaceID = cfg.WorkspaceID
	req.Version.ID = "version-1"
	req.Version.Digest = digest(raw)
	req.Version.SourcePath = filepath.Join(cfg.ContentRoot, "versions", req.Version.Digest)
	if err := os.MkdirAll(req.Version.SourcePath, 0755); err != nil {
		t.Fatal(err)
	}
	frozen := map[string]bool{req.Version.SourcePath: true}
	for _, f := range m.Files {
		p := filepath.Join(req.Version.SourcePath, f.Path)
		if err := os.MkdirAll(filepath.Dir(p), 0755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(data[f.Path]), os.FileMode(f.Mode)); err != nil {
			t.Fatal(err)
		}
		for p := filepath.Dir(p); p != req.Version.SourcePath; p = filepath.Dir(p) {
			frozen[p] = true
		}
	}
	manifest := filepath.Join(req.Version.SourcePath, LocalManifestName)
	if err := os.WriteFile(manifest, raw, 0444); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		for p := range frozen {
			_ = os.Chmod(p, 0755)
		}
	})
	for p := range frozen {
		if err := os.Chmod(p, 0555); err != nil {
			t.Fatal(err)
		}
	}
	return req
}

func TestVersionSyncOnlyVerifiedContentAvailable(t *testing.T) {
	cfg := testConfig(t)
	s := newTestBox(t, cfg)
	v := materialized(t, cfg, map[string]string{"AGENTS.md": "instructions", "skills/hello/run.sh": "#!/bin/sh\nprintf success\n"})
	logical := "/agent/versions/" + v.Version.Digest
	actual := v.Version.SourcePath
	call(t, s, "POST", "/v1/files/read", pathRequest{logical + "/AGENTS.md"}, 404)
	call(t, s, "POST", "/v1/files/read", pathRequest{actual + "/AGENTS.md"}, 404)
	call(t, s, "POST", "/v1/files/stat", pathRequest{cfg.ContentRoot}, 403)
	bad := v
	bad.Version.SourcePath = cfg.WorkRoot
	call(t, s, "POST", "/v1/versions/sync", bad, 403)
	bad.Version.SourcePath = actual + "/."
	call(t, s, "POST", "/v1/versions/sync", bad, 403)
	bad = v
	bad.WorkspaceID = "other"
	call(t, s, "POST", "/v1/versions/sync", bad, 409)
	res := readJSON[map[string]string](t, call(t, s, "POST", "/v1/versions/sync", v, 200).Body)
	if res["status"] != "available" || res["path"] != logical || res["digest"] != v.Version.Digest {
		t.Fatalf("unexpected sync: %+v", res)
	}
	call(t, s, "POST", "/v1/versions/sync", v, 200)
	for _, p := range []string{logical, actual} {
		call(t, s, "POST", "/v1/files/read", pathRequest{p + "/AGENTS.md"}, 200)
		call(t, s, "POST", "/v1/files/access", accessRequest{p + "/AGENTS.md", false}, 200)
		call(t, s, "POST", "/v1/files/access", accessRequest{p + "/AGENTS.md", true}, 403)
		call(t, s, "POST", "/v1/files/mkdir", pathRequest{p + "/new"}, 403)
		value := ""
		call(t, s, "POST", "/v1/files/write", writeRequest{p + "/AGENTS.md", &value, nil}, 403)
	}
	events := eventList(t, call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "skill", Command: "./run.sh", CWD: logical + "/skills/hello"}, 200).Body)
	if len(events) != 3 || events[1].Data != "success" || events[2].Status != "completed" {
		t.Fatalf("bad execution from content cwd: %+v", events)
	}
}

func TestVersionSyncAgentPackageV2(t *testing.T) {
	cfg := testConfig(t)
	s := newTestBox(t, cfg)
	legacy := materialized(t, cfg, map[string]string{
		"AGENTS.md": "package instructions", "sandbox.yaml": "image: example.com/box:latest\n",
		"skills/review/SKILL.md": "review instructions",
	})
	dir := legacy.Version.SourcePath
	var old LocalManifest
	raw, err := os.ReadFile(filepath.Join(dir, LocalManifestName))
	if err != nil || json.Unmarshal(raw, &old) != nil {
		t.Fatal(err)
	}
	pkg := agentpkg.Manifest{SchemaVersion: agentpkg.FormatVersion, SandboxSpec: agentpkg.SandboxSpec{ServiceKind: "pod", Image: "example.com/box:latest"}}
	for _, f := range old.Files {
		pkg.Files = append(pkg.Files, agentpkg.File{Path: f.Path, Mode: int64(f.Mode), Size: f.Size, Digest: f.Digest})
	}
	raw, err = json.Marshal(pkg)
	if err != nil {
		t.Fatal(err)
	}
	thaw(t, dir, 0755)
	if err := os.WriteFile(filepath.Join(dir, agentpkg.ManifestFile), raw, 0444); err != nil {
		t.Fatal(err)
	}
	if err := os.Remove(filepath.Join(dir, LocalManifestName)); err != nil {
		t.Fatal(err)
	}
	newDigest := digest(raw)
	target := filepath.Join(cfg.ContentRoot, "versions", newDigest)
	if err := os.Rename(dir, target); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		_ = filepath.WalkDir(target, func(path string, entry os.DirEntry, err error) error {
			if err == nil && entry.IsDir() {
				return os.Chmod(path, 0755)
			}
			return err
		})
	})
	thaw(t, target, 0555)
	legacy.Version.Digest = newDigest
	legacy.Version.SourcePath = target
	res := readJSON[map[string]string](t, call(t, s, "POST", "/v1/versions/sync", legacy, 200).Body)
	if res["status"] != "available" || res["digest"] != newDigest {
		t.Fatalf("unexpected package sync: %+v", res)
	}
	call(t, s, "POST", "/v1/files/read", pathRequest{"/agent/versions/" + newDigest + "/AGENTS.md"}, 200)
}

func thaw(t *testing.T, file string, mode os.FileMode) {
	t.Helper()
	if err := os.Chmod(file, mode); err != nil {
		t.Fatal(err)
	}
}

func TestVersionRejectsInvalidMaterialization(t *testing.T) {
	for _, name := range []string{"manifest hash", "file hash", "extra file", "missing file", "symlink file", "symlink source", "symlink versions", "hard link", "mode", "credential name", "private key"} {
		t.Run(name, func(t *testing.T) {
			cfg := testConfig(t)
			files := map[string]string{"AGENTS.md": "old"}
			if name == "credential name" {
				files[".env"] = "placeholder"
			}
			if name == "private key" {
				files["test.txt"] = "PRIVATE KEY----- (dummy marker)"
			}
			v := materialized(t, cfg, files)
			dir := v.Version.SourcePath
			target := filepath.Join(dir, "AGENTS.md")
			outside := filepath.Join(filepath.Dir(cfg.WorkRoot), "outside")
			put(t, outside, "old")
			thaw(t, dir, 0755)
			switch name {
			case "manifest hash", "file hash":
				if name == "manifest hash" {
					target = filepath.Join(dir, LocalManifestName)
				}
				thaw(t, target, 0644)
				put(t, target, "new")
				thaw(t, target, 0444)
			case "extra file":
				put(t, filepath.Join(dir, "unexpected"), "unexpected")
			case "missing file", "symlink file", "hard link":
				if err := os.Remove(target); err != nil {
					t.Fatal(err)
				}
				if name == "symlink file" {
					if err := os.Symlink(outside, target); err != nil {
						t.Fatal(err)
					}
				}
				if name == "hard link" {
					thaw(t, outside, 0444)
					if err := os.Link(outside, target); err != nil {
						t.Fatal(err)
					}
				}
			case "mode":
				thaw(t, target, 0644)
			}
			thaw(t, dir, 0555)
			if name == "symlink source" || name == "symlink versions" {
				from := dir
				if name == "symlink versions" {
					from = filepath.Dir(dir)
				}
				to := filepath.Join(filepath.Dir(cfg.WorkRoot), "disallowed")
				if name == "symlink source" {
					thaw(t, from, 0755) // moving a directory across parents updates ..
				}
				if err := os.Rename(from, to); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink(to, from); err != nil {
					t.Fatal(err)
				}
				t.Cleanup(func() {
					_ = os.Remove(from)
					_ = os.Rename(to, from)
				})
			}
			s := newTestBox(t, cfg)
			call(t, s, "POST", "/v1/versions/sync", v, 422)
			call(t, s, "POST", "/v1/files/stat", pathRequest{v.Version.SourcePath}, 404)
		})
	}
}
