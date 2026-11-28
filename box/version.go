//go:build linux

package box

import (
	"bytes"
	"context"
	"encoding/json"
	"io"
	"os"
	"path"
	"strings"
	"syscall"

	"github.com/jingyugao/a8s/agentpkg"
	"golang.org/x/sys/unix"
)

const LocalManifestName = "a8s-box-version.json"
const LocalManifestSchema = "a8s.box.materialized/v1"
const maxLocalManifestBytes = 4 << 20
const maxSyncedVersions = 128

type LocalManifest struct {
	SchemaVersion string      `json:"schemaVersion"`
	Files         []LocalFile `json:"files"`
}

type LocalFile struct {
	Path   string `json:"path"`
	Digest string `json:"digest"`
	Size   int64  `json:"size"`
	Mode   uint32 `json:"mode"`
}

type versionRequest struct {
	WorkspaceID string `json:"workspaceId"`
	Version     struct {
		ID         string `json:"id"`
		Digest     string `json:"digest"`
		SourcePath string `json:"sourcePath"`
	} `json:"version"`
}

type localVersion struct{ root *os.File }

func versionError() *apiError {
	return failure(422, "invalid_version_content", "materialized version does not match its immutable manifest")
}

func (s *Server) syncVersion(ctx context.Context, req versionRequest) (any, *apiError) {
	if req.WorkspaceID != s.cfg.WorkspaceID {
		return nil, failure(409, "workspace_mismatch", "request belongs to a different workspace")
	}
	v := req.Version
	if !validID.MatchString(v.ID) || !validDigest.MatchString(v.Digest) {
		return nil, failure(400, "invalid_version", "valid version id and SHA-256 digest required")
	}
	if s.content == nil {
		return nil, failure(503, "content_unavailable", "content root is not configured")
	}
	rel := path.Join("versions", v.Digest)
	if v.SourcePath != path.Join(s.cfg.ContentRoot, rel) {
		return nil, failure(403, "invalid_version_source", "version source must be the configured directory for this digest")
	}
	// Serialize verification and publication. Do not publish a partial tree.
	s.versionMu.Lock()
	defer s.versionMu.Unlock()
	_, already := s.versions[v.Digest]
	if !already && len(s.versions) >= maxSyncedVersions {
		return nil, failure(503, "version_capacity", "synced version capacity reached")
	}
	for _, parent := range []string{".", "versions"} {
		info, err := infoWithin(s.content, parent)
		if err != nil || !info.IsDir() || !s.trustedContentOwner(info) {
			return nil, versionError()
		}
	}
	root, err := openWithin(s.content, rel, unix.O_DIRECTORY|unix.O_RDONLY)
	if err != nil {
		if !skipWalkError(err) {
			return nil, fileError(err)
		}
		return nil, versionError()
	}
	keep := false
	defer func() {
		if !keep {
			root.Close()
		}
	}()
	info, err := root.Stat()
	if err != nil || !s.immutableContent(info) || info.Mode().Perm() != 0555 || (already && !sameDirectory(s.versions[v.Digest].root, info)) {
		return nil, versionError()
	}
	if err := s.validateVersion(ctx, root, v.Digest); err != nil {
		return nil, err
	}
	if !already {
		s.versions[v.Digest] = localVersion{root}
		keep = true
	}
	return map[string]string{"id": v.ID, "digest": v.Digest, "status": "available", "path": "/agent/" + rel}, nil
}

func sameDirectory(f *os.File, info os.FileInfo) bool {
	old, err := f.Stat()
	return err == nil && os.SameFile(old, info)
}

func (s *Server) trustedContentOwner(info os.FileInfo) bool {
	if s.cfg.ChildIdentity == nil {
		return true // trusted same-UID local mode; requires immutable provisioning
	}
	st, ok := info.Sys().(*syscall.Stat_t)
	return ok && st.Uid != s.cfg.ChildIdentity.UID && info.Mode().Perm()&0022 == 0
}

func (s *Server) immutableContent(info os.FileInfo) bool {
	return s.trustedContentOwner(info) && info.Mode()&(0222|os.ModeSetuid|os.ModeSetgid|os.ModeSticky) == 0
}

func validLocalPath(p string) bool {
	if clean, ok := cleanPath(p); !ok || clean != p || p == "." || path.IsAbs(p) || p == LocalManifestName {
		return false
	}
	for _, part := range strings.Split(strings.ToLower(p), "/") {
		switch part {
		case ".env", ".git", ".ssh", ".aws", ".kube", ".docker", ".npmrc", ".pypirc", ".netrc", "auth.json", "credentials", "credentials.json", "application_default_credentials.json", "kubeconfig", "id_rsa", "id_ed25519":
			return false
		}
		if strings.HasPrefix(part, ".env.") || strings.HasPrefix(part, ".a8s-tmp-") || strings.HasSuffix(part, ".key") || strings.HasSuffix(part, ".p12") || strings.HasSuffix(part, ".pfx") || strings.HasSuffix(part, ".kubeconfig") {
			return false
		}
	}
	return true
}

func (s *Server) readManifestFile(root *os.File, name string, maxBytes int64) ([]byte, *apiError) {
	info, err := infoWithin(root, name)
	if err != nil || !info.Mode().IsRegular() || !s.immutableContent(info) || info.Mode().Perm() != 0444 {
		return nil, versionError()
	}
	raw, err := readWithin(root, name, maxBytes)
	if err != nil {
		return nil, versionError()
	}
	return raw, nil
}

func (s *Server) versionManifest(root *os.File, expected string, maxBytes int64) (LocalManifest, *apiError) {
	raw, err := s.readManifestFile(root, LocalManifestName, maxBytes)
	name := LocalManifestName
	if err != nil {
		// Agent Package v2 is the shared Platform/Box materialization format.
		// Its canonical manifest digest is the version directory identity.
		raw, err = s.readManifestFile(root, agentpkg.ManifestFile, maxBytes)
		name = agentpkg.ManifestFile
	}
	if err != nil || digest(raw) != expected {
		return LocalManifest{}, versionError()
	}
	if name == agentpkg.ManifestFile {
		var pkg agentpkg.Manifest
		if json.Unmarshal(raw, &pkg) != nil || pkg.SchemaVersion != agentpkg.FormatVersion {
			return LocalManifest{}, versionError()
		}
		out := LocalManifest{SchemaVersion: LocalManifestSchema, Files: make([]LocalFile, 0, len(pkg.Files))}
		for _, f := range pkg.Files {
			out.Files = append(out.Files, LocalFile{Path: f.Path, Digest: f.Digest, Size: f.Size, Mode: uint32(f.Mode)})
		}
		return out, nil
	}
	d := json.NewDecoder(bytes.NewReader(raw))
	d.DisallowUnknownFields()
	var m LocalManifest
	if d.Decode(&m) != nil || d.Decode(new(any)) != io.EOF || m.SchemaVersion != LocalManifestSchema {
		return LocalManifest{}, versionError()
	}
	return m, nil
}

func (s *Server) validateVersion(ctx context.Context, root *os.File, expected string) *apiError {
	m, manifestErr := s.versionManifest(root, expected, min(s.cfg.MaxFileBytes, maxLocalManifestBytes))
	if manifestErr != nil {
		return manifestErr
	}
	if len(m.Files) == 0 || len(m.Files) >= s.cfg.MaxEntries {
		return versionError()
	}
	files := make(map[string]LocalFile, len(m.Files))
	dirs := make(map[string]bool)
	last := ""
	var size int64
	for _, file := range m.Files {
		if file.Path <= last || !validLocalPath(file.Path) || strings.Count(file.Path, "/") >= maxWalkDepth || !validDigest.MatchString(file.Digest) || file.Size < 0 || file.Size > s.cfg.MaxFileBytes || (file.Mode != 0444 && file.Mode != 0555) {
			return versionError()
		}
		last = file.Path
		size += file.Size
		if size > s.cfg.MaxVersionBytes {
			return versionError()
		}
		files[file.Path] = file
		for p := path.Dir(file.Path); p != "."; p = path.Dir(p) {
			dirs[p] = true
			if len(dirs)+len(m.Files)+1 > s.cfg.MaxEntries {
				return versionError()
			}
		}
	}
	left := s.cfg.MaxEntries
	var walk func(string) bool
	walk = func(rel string) bool {
		if ctx.Err() != nil {
			return false
		}
		dir, err := openWithin(root, rel, unix.O_DIRECTORY|unix.O_RDONLY)
		if err != nil {
			return false
		}
		entries, overflow, err := readDirBounded(dir, left)
		dir.Close()
		if overflow || err != nil {
			return false
		}
		left -= len(entries)
		for _, ent := range entries {
			if ctx.Err() != nil {
				return false
			}
			p := path.Join(rel, ent)
			if p == LocalManifestName || p == agentpkg.ManifestFile {
				continue
			}
			f, err := infoWithin(root, p)
			if err != nil || !s.immutableContent(f) {
				return false
			}
			if f.IsDir() {
				if !dirs[p] || f.Mode().Perm() != 0555 || !walk(p) {
					return false
				}
				continue
			}
			expect, ok := files[p]
			if !ok || f.Size() != expect.Size || uint32(f.Mode().Perm()) != expect.Mode {
				return false
			}
			data, err := readWithin(root, p, expect.Size)
			if err != nil || int64(len(data)) != expect.Size || digest(data) != expect.Digest || bytes.Contains(data, []byte("PRIVATE KEY-----")) {
				return false
			}
			delete(files, p)
		}
		return true
	}
	if !walk(".") || len(files) != 0 {
		if ctx.Err() != nil {
			return failure(408, "request_cancelled", "request was cancelled")
		}
		return versionError()
	}
	return nil
}
