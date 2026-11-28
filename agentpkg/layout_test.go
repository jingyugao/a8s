//go:build linux || darwin

package agentpkg

import (
	"archive/tar"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/opencontainers/image-spec/specs-go"
	oci "github.com/opencontainers/image-spec/specs-go/v1"
	"golang.org/x/sys/unix"
	ocistore "oras.land/oras-go/v2/content/oci"
)

func TestSourceLinksAndSpecialFiles(t *testing.T) {
	outside := filepath.Join(t.TempDir(), "test.txt")
	put(t, filepath.Dir(outside), filepath.Base(outside), "test")
	for name, create := range map[string]func(root, target string) error{
		"outside symlink": func(_, target string) error { return os.Symlink(outside, target) },
		"inside symlink":  func(root, target string) error { return os.Symlink(filepath.Join(root, "AGENTS.md"), target) },
		"outside hardlink": func(_, target string) error {
			return os.Link(outside, target)
		},
		"fifo": func(_, target string) error { return unix.Mkfifo(target, 0600) },
	} {
		t.Run(name, func(t *testing.T) {
			root := newSource(t)
			put(t, root, "skills/x/SKILL.md", "# x")
			if err := create(root, filepath.Join(root, "skills/x/linked")); err != nil {
				t.Fatal(err)
			}
			if err := Validate(context.Background(), root); err == nil {
				t.Fatal("accepted link or special file")
			}
		})
	}
	root := newSource(t)
	link := filepath.Join(t.TempDir(), "link")
	if err := os.Symlink(root, link); err != nil {
		t.Fatal(err)
	}
	if err := Validate(context.Background(), link+"/"); err == nil {
		t.Fatal("accepted symlink as root")
	}
}

func TestOutputNoOverwrite(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	stage, dest, err := stageOutput(filepath.Join(parent, "out"))
	if err != nil {
		t.Fatal(err)
	}
	put(t, stage, "data", "staged content")
	if err := os.Mkdir(dest, 0755); err != nil {
		t.Fatal(err)
	}
	if err := expose(ctx, stage, dest); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected no-replace failure: %v", err)
	}
	if entries, err := os.ReadDir(dest); err != nil || len(entries) != 0 {
		t.Fatalf("destination was overwritten: %v %v", entries, err)
	}
	if _, err := Build(ctx, newSource(t), dest); !errors.Is(err, os.ErrExist) {
		t.Fatalf("expected build to fail on existing destination: %v", err)
	}
}

func TestLayoutInteropAndTampering(t *testing.T) {
	ctx := context.Background()
	parent := t.TempDir()
	b, err := Build(ctx, newSource(t), filepath.Join(parent, "layout"))
	if err != nil {
		t.Fatal(err)
	}
	store, err := ocistore.New(b.Layout)
	if err != nil {
		t.Fatal(err)
	}
	desc, err := store.Resolve(ctx, LayoutTag)
	if err != nil || desc.Digest.String() != b.Package.Digest {
		t.Fatalf("OCI store didn't resolve package tag: %v, %v", desc, err)
	}
	if _, err := MaterializeLayout(ctx, b.Layout, LayoutTag, filepath.Join(parent, "version")); err == nil {
		t.Fatal("materialize accepted a movable reference")
	}
	if _, err := InspectLayout(ctx, b.Layout, "sha256:"+strings.Repeat("0", 64)); err == nil {
		t.Fatal("inspect accepted wrong digest")
	}
	t.Run("corrupt blob", func(t *testing.T) {
		blob := filepath.Join(b.Layout, "blobs/sha256", strings.TrimPrefix(b.Package.ManifestDigest, "sha256:"))
		original, err := os.ReadFile(blob)
		if err != nil {
			t.Fatal(err)
		}
		defer func() {
			if err := os.WriteFile(blob, original, 0644); err != nil {
				t.Error(err)
			}
		}()
		put(t, filepath.Dir(blob), filepath.Base(blob), strings.Repeat("x", len(original)))
		if _, err := InspectLayout(ctx, b.Layout, LayoutTag); err == nil || !strings.Contains(err.Error(), "checksum") {
			t.Fatalf("expected checksum error: %v", err)
		}
	})
	t.Run("layout directory symlink", func(t *testing.T) {
		blobs := filepath.Join(b.Layout, "blobs")
		target := filepath.Join(parent, "moved-blobs")
		if err := os.Rename(blobs, target); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, blobs); err != nil {
			t.Fatal(err)
		}
		if _, err := InspectLayout(ctx, b.Layout, ""); err == nil {
			t.Fatal("read followed blob directory symlink")
		}
	})
}

// makeLayout sets the correct OCI digests even for malicious config and tar
// data, so failures cannot be attributed to a single corrupt outer hash.
func makeLayout(t *testing.T, m Manifest, archive []byte) (string, string) {
	t.Helper()
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, "blobs/sha256"), 0755); err != nil {
		t.Fatal(err)
	}
	blob := func(media string, data []byte) oci.Descriptor {
		t.Helper()
		desc, err := writeBlob(dir, media, data)
		if err != nil {
			t.Fatal(err)
		}
		return desc
	}
	marshal := func(v any) []byte {
		t.Helper()
		data, err := json.Marshal(v)
		if err != nil {
			t.Fatal(err)
		}
		return data
	}
	v := specs.Versioned{SchemaVersion: 2}
	image := blob(oci.MediaTypeImageManifest, marshal(oci.Manifest{
		Versioned: v, MediaType: oci.MediaTypeImageManifest, ArtifactType: ArtifactType,
		Config: blob(ConfigMediaType, marshal(m)), Layers: []oci.Descriptor{blob(LayerMediaType, archive)},
	}))
	image.Annotations = map[string]string{oci.AnnotationRefName: LayoutTag}
	put(t, dir, "index.json", string(marshal(oci.Index{Versioned: v, MediaType: oci.MediaTypeImageIndex, Manifests: []oci.Descriptor{image}})))
	put(t, dir, "oci-layout", `{"imageLayoutVersion":"1.0.0"}`)
	return dir, image.Digest.String()
}

func TestLayoutRejectsDigestConsistentUnsafeContent(t *testing.T) {
	ctx := context.Background()
	for _, tc := range []struct {
		name     string
		config   func(*Manifest)
		entry    func(*tar.Header)
		content  string
		trailing bool
	}{
		{name: "traversal in config", config: func(m *Manifest) { m.Files[0].Path = "../outside" }},
		{name: "absolute in archive", entry: func(h *tar.Header) { h.Name = "/outside" }},
		{name: "symlink in archive", entry: func(h *tar.Header) { h.Typeflag, h.Linkname, h.Size = tar.TypeSymlink, "../outside", 0 }},
		{name: "hardlink in archive", entry: func(h *tar.Header) { h.Typeflag, h.Linkname, h.Size = tar.TypeLink, "sandbox.yaml", 0 }},
		{name: "PAX metadata", entry: func(h *tar.Header) { h.PAXRecords = map[string]string{"a8s.extra": "anything"} }},
		{name: "wrong order", config: func(m *Manifest) { m.Files[0], m.Files[1] = m.Files[1], m.Files[0] }},
		{name: "wrong file checksum", config: func(m *Manifest) { m.Files[0].Digest = "sha256:" + strings.Repeat("0", 64) }},
		{name: "wrong normalized sandbox", config: func(m *Manifest) { m.SandboxSpec.Image = "different:tag" }},
		{name: "unchecked file bytes", content: "-----BEGIN PRIVATE KEY-----"},
		{name: "trailing bytes", trailing: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := newSource(t)
			manifest, err := Inspect(ctx, root)
			if err != nil {
				t.Fatal(err)
			}
			var b bytes.Buffer
			tw := tar.NewWriter(&b)
			for i, f := range manifest.Files {
				data, err := os.ReadFile(filepath.Join(root, f.Path))
				if err != nil {
					t.Fatal(err)
				}
				if i == 0 && tc.content != "" {
					data = []byte(tc.content)
					f.Size, f.Digest = int64(len(data)), digestBytes(data)
					manifest.Files[i] = f
				}
				h := &tar.Header{Name: f.Path, Size: f.Size, Mode: f.Mode, Typeflag: tar.TypeReg, Format: tar.FormatPAX}
				if i == 0 && tc.entry != nil {
					tc.entry(h)
				}
				if err := tw.WriteHeader(h); err != nil {
					t.Fatal(err)
				}
				if _, err := tw.Write(data[:h.Size]); err != nil {
					t.Fatal(err)
				}
			}
			if err := tw.Close(); err != nil {
				t.Fatal(err)
			}
			if tc.trailing {
				b.WriteByte('x')
			}
			if tc.config != nil {
				tc.config(&manifest)
			}
			layout, digest := makeLayout(t, manifest, b.Bytes())
			if _, err := InspectLayout(ctx, layout, digest); err == nil {
				t.Fatal("inspect accepted unsafe or noncanonical package")
			}
			parent := t.TempDir()
			out := filepath.Join(parent, "version")
			if _, err := MaterializeLayout(ctx, layout, digest, out); err == nil {
				t.Fatal("materialize accepted unsafe or noncanonical package")
			}
			if entries, err := os.ReadDir(parent); err != nil || len(entries) != 0 {
				t.Fatalf("failed materialize exposed output: %v, %v", entries, err)
			}
		})
	}
}
