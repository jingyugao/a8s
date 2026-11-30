package main

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jingyugao/a8s/agentpkg"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/platformconnect"
)

func TestIdleBoxRequiresExplicitCellboxBinding(t *testing.T) {
	for _, key := range []string{"A8S_BOX_IDLE_AFTER", "A8S_CELLBOX_ID", "A8S_CELLBOX_OWNER_KEY", "CELLBOX_API_URL", "CELLBOX_CLIENT_ID", "CELLBOX_CLIENT_TOKEN", "A8S_BOX_URL", "A8S_CELLBOX_WAIT_PORT"} {
		t.Setenv(key, "")
	}
	c := smokeConfig{workspace: "pi-smoke", boxURL: "http://box:8091", boxToken: "test-box-token"}
	if err := c.configureIdleBox(); err != nil || c.boxLifecycle != nil {
		t.Fatalf("default policy is not disabled: %v", err)
	}
	t.Setenv("A8S_BOX_IDLE_AFTER", "15m")
	if err := c.configureIdleBox(); err == nil {
		t.Fatal("enabled suspend for a plain Pod")
	}
	t.Setenv("A8S_CELLBOX_ID", "existing-box")
	t.Setenv("A8S_CELLBOX_OWNER_KEY", "owner")
	t.Setenv("CELLBOX_API_URL", "http://cellbox.test")
	t.Setenv("CELLBOX_CLIENT_ID", "client")
	t.Setenv("A8S_BOX_URL", c.boxURL)
	if err := c.configureIdleBox(); err != nil || c.boxLifecycle == nil || c.boxIdleAfter != 15*time.Minute || c.bindings().Box.ID != "existing-box" {
		t.Fatalf("idle policy did not configure the exact Box: %v", err)
	}
}

func TestSmokePackageVerificationAndFixedReservation(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	source := filepath.Join(dir, "source")
	if err := os.MkdirAll(source, 0755); err != nil {
		t.Fatal(err)
	}
	image := "example.com/box@sha256:" + strings.Repeat("a", 64)
	if err := os.WriteFile(filepath.Join(source, "AGENTS.md"), []byte("smoke instructions"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(source, "sandbox.yaml"), []byte("image: "+image+"\n"), 0644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "packages"), 0755); err != nil {
		t.Fatal(err)
	}
	built, err := agentpkg.Build(ctx, source, filepath.Join(dir, "packages", "v1"))
	if err != nil {
		t.Fatal(err)
	}
	set := packageSet{root: filepath.Join(dir, "packages"), reference: "local/pi-smoke", contentRoot: filepath.Join(dir, "content")}
	t.Cleanup(func() {
		_ = filepath.WalkDir(set.contentRoot, func(path string, entry os.DirEntry, err error) error {
			if err == nil && entry.IsDir() {
				return os.Chmod(path, 0755)
			}
			return err
		})
	})
	identity := platformconnect.PackageIdentity{PackageRef: "local/pi-smoke", PackageDigest: built.Package.Digest, ManifestDigest: built.Package.ManifestDigest}
	sandbox, err := set.verify(ctx, identity)
	if err != nil || sandbox.Image != image || sandbox.ServiceKind != platform.ServiceKindPod {
		t.Fatalf("verification failed: %+v %v", sandbox, err)
	}
	content := filepath.Join(dir, "content", "versions", built.Package.ManifestDigest, "AGENTS.md")
	info, err := os.Stat(content)
	if err != nil || info.Mode().Perm() != 0444 {
		t.Fatalf("materialized content is not read-only: %v %v", info, err)
	}
	if _, err := set.verify(ctx, identity); err != nil {
		t.Fatalf("repeat verification must be idempotent: %v", err)
	}
	identity.ManifestDigest = "sha256:" + strings.Repeat("b", 64)
	if _, err := set.verify(ctx, identity); !errors.Is(err, platform.ErrNotFound) {
		t.Fatalf("mismatched manifest accepted: %v", err)
	}

	cfg := smokeConfig{workspace: "pi-smoke", tenant: "default", project: "pi-smoke", boxImage: image,
		harnessURL: "http://harness:8080", boxURL: "http://box:8091"}
	key := platform.Key{Scope: cfg.scope(), ID: cfg.workspace}
	reservation, err := cfg.reserve(ctx, platformconnect.ReservationRequest{Workspace: key,
		SelectedVersion: platform.AgentVersion{Sandbox: platform.SandboxSpec{ServiceKind: "pod", Image: image}}})
	if err != nil || reservation.Harness.Epoch != 1 || reservation.Box.Epoch != 1 {
		t.Fatalf("fixed reservation failed: %+v %v", reservation, err)
	}
	if _, err := cfg.reserve(ctx, platformconnect.ReservationRequest{Workspace: platform.Key{Scope: cfg.scope(), ID: "other"},
		SelectedVersion: platform.AgentVersion{Sandbox: platform.SandboxSpec{ServiceKind: "pod", Image: image}}}); !errors.Is(err, platform.ErrNotReady) {
		t.Fatalf("unexpected workspace reservation: %v", err)
	}
}
