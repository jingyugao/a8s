package main

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"

	"github.com/jingyugao/a8s/agentpkg"
	"github.com/jingyugao/a8s/platform"
)

func loadVersion(ctx context.Context, cfg config) (platform.AgentVersion, error) {
	pkg, err := agentpkg.InspectLayout(ctx, cfg.layout, cfg.version.PackageDigest)
	if err != nil || pkg.Digest != cfg.version.PackageDigest || pkg.ManifestDigest != cfg.version.ManifestDigest {
		return platform.AgentVersion{}, errors.New("local OCI layout does not match the configured Agent Package")
	}
	if pkg.Manifest.MCP != nil && len(pkg.Manifest.MCP.Servers) != 0 {
		return platform.AgentVersion{}, errors.New("durable Pi requires an Agent Package without MCP servers")
	}
	version := cfg.version
	sandbox := pkg.Manifest.SandboxSpec
	version.Sandbox = platform.SandboxSpec{ServiceKind: sandbox.ServiceKind, Image: sandbox.Image, Resources: sandbox.Resources}
	if version.Validate() != nil {
		return platform.AgentVersion{}, errors.New("Agent Package sandbox cannot be registered")
	}
	if cfg.workers() {
		if err := materialize(ctx, cfg, pkg); err != nil {
			return platform.AgentVersion{}, err
		}
	}
	return version, nil
}

func materialize(ctx context.Context, cfg config, pkg agentpkg.Package) error {
	if real, err := filepath.EvalSymlinks(cfg.contentRoot); err != nil || real != cfg.contentRoot {
		return errors.New("A8S_PI_CONTENT_ROOT must be an existing directory without symlinks")
	}
	versions := filepath.Join(cfg.contentRoot, "versions")
	if err := os.Mkdir(versions, 0755); err != nil && !errors.Is(err, fs.ErrExist) {
		return errors.New("cannot prepare the Agent Package versions directory")
	}
	if info, err := os.Lstat(versions); err != nil || !info.IsDir() {
		return errors.New("Agent Package versions directory must be a directory without symlinks")
	}
	destination := filepath.Join(versions, pkg.ManifestDigest)
	if _, err := os.Lstat(destination); errors.Is(err, fs.ErrNotExist) {
		_, err = agentpkg.MaterializeLayout(ctx, cfg.layout, pkg.Digest, destination)
		if err == nil {
			return nil
		}
		if !errors.Is(err, fs.ErrExist) {
			return errors.New("cannot materialize the verified Agent Package")
		}
	} else if err != nil {
		return errors.New("cannot read the materialized Agent Package")
	}
	return verifyMaterialized(ctx, destination, pkg)
}

func verifyMaterialized(ctx context.Context, destination string, pkg agentpkg.Package) error {
	invalid := errors.New("materialized Agent Package does not match the pinned layout")
	if info, err := os.Lstat(destination); err != nil || !info.IsDir() {
		return invalid
	}
	root, err := os.OpenRoot(destination)
	if err != nil {
		return invalid
	}
	defer root.Close()
	manifest, err := pkg.Manifest.CanonicalJSON()
	if err != nil {
		return invalid
	}
	files := map[string]agentpkg.File{
		agentpkg.ManifestFile: {Digest: pkg.ManifestDigest, Size: int64(len(manifest)), Mode: 0444},
	}
	dirs := map[string]bool{".": true}
	for _, f := range pkg.Manifest.Files {
		files[f.Path] = f
		for dir := path.Dir(f.Path); dir != "."; dir = path.Dir(dir) {
			dirs[dir] = true
		}
	}
	err = fs.WalkDir(root.FS(), ".", func(name string, entry fs.DirEntry, err error) error {
		if err != nil || ctx.Err() != nil {
			return invalid
		}
		info, err := entry.Info()
		if err != nil {
			return invalid
		}
		if entry.IsDir() {
			if !dirs[name] || info.Mode() != fs.ModeDir|0555 {
				return invalid
			}
			return nil
		}
		f, exists := files[name]
		if !exists || info.Mode() != fs.FileMode(f.Mode) || info.Size() != f.Size {
			return invalid
		}
		file, err := root.Open(name)
		if err != nil {
			return invalid
		}
		hash := sha256.New()
		n, err := io.Copy(hash, io.LimitReader(file, f.Size+1))
		closeErr := file.Close()
		if err != nil || closeErr != nil || n != f.Size || fmt.Sprintf("sha256:%x", hash.Sum(nil)) != f.Digest {
			return invalid
		}
		delete(files, name)
		return nil
	})
	if err != nil || len(files) != 0 {
		return invalid
	}
	return nil
}
