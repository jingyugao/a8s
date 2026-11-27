// Package agentpkg validates and packages a8s.package/v2 Agent content. It
// neither executes package content nor resolves credentials or remote images.
package agentpkg

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"regexp"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"
)

const (
	FormatVersion    = "a8s.package/v2"
	ManifestFile     = "a8s-package.json"
	MaxFiles         = 2048
	MaxEntries       = 4096 // Files and directories, including empty directories.
	MaxFileBytes     = 16 << 20
	MaxPackageBytes  = 64 << 20
	MaxConfigBytes   = 256 << 10 // sandbox.yaml, mcp.json and Skill front matter.
	MaxManifestBytes = 4 << 20
)

// Manifest is the canonical OCI config. Files are sorted bytewise by relative
// slash-separated path. File digests cover the exact source bytes.
type Manifest struct {
	SchemaVersion string      `json:"schemaVersion"`
	Files         []File      `json:"files"`
	SandboxSpec   SandboxSpec `json:"sandboxSpec"`
	MCP           *MCPConfig  `json:"mcp,omitempty"`
}

type File struct {
	Path   string `json:"path"`
	Mode   int64  `json:"mode"` // 0444 or 0555 (numeric, not an octal string).
	Size   int64  `json:"size"`
	Digest string `json:"digest"`
}

func (m Manifest) CanonicalJSON() ([]byte, error) { return json.Marshal(m) }

func (m Manifest) Digest() (string, error) {
	data, err := m.CanonicalJSON()
	if err != nil {
		return "", err
	}
	return digestBytes(data), nil
}

func digestBytes(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

var (
	digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)
	namePattern   = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9._-]{0,127}$`)
)

// Validate checks the entire source tree without writing a package.
func Validate(ctx context.Context, directory string) error {
	_, err := Inspect(ctx, directory)
	return err
}

// Inspect returns the manifest for a validated source directory.
func Inspect(ctx context.Context, directory string) (Manifest, error) {
	return scanSource(ctx, directory, nil)
}

func checkPath(p string) error {
	if !fs.ValidPath(p) || p == "." || len(p) > 1024 || strings.Count(p, "/") >= 32 ||
		strings.ContainsAny(p, `\:<>"|?*`) || strings.ContainsFunc(p, unicode.IsControl) {
		return fmt.Errorf("invalid package path %q", p)
	}
	for part := range strings.SplitSeq(strings.ToLower(p), "/") {
		if len(part) > 255 || strings.TrimSpace(part) != part || strings.HasSuffix(part, ".") {
			return fmt.Errorf("invalid package path component in %q", p)
		}
		base, _, _ := strings.Cut(part, ".")
		if base == "con" || base == "prn" || base == "aux" || base == "nul" ||
			(len(base) == 4 && (strings.HasPrefix(base, "com") || strings.HasPrefix(base, "lpt")) && base[3] >= '0' && base[3] <= '9') {
			return fmt.Errorf("reserved filename in %q", p)
		}
		switch part {
		case ".git", ".pi", ".ssh", ".aws", ".kube", ".docker", ".npmrc", ".pypirc", ".netrc", "auth.json", "credentials", "credentials.json", "application_default_credentials.json", "kubeconfig", "id_rsa", "id_ed25519", ".env":
			return fmt.Errorf("private configuration or reserved path %q", p)
		}
		for _, suffix := range []string{".env", ".key", ".p12", ".pfx", ".kubeconfig"} {
			if strings.HasSuffix(part, suffix) || strings.HasPrefix(part, ".env.") {
				return fmt.Errorf("private configuration path %q", p)
			}
		}
	}
	return nil
}

// pathKind enforces the entire v2 source tree, not an allowlist that silently
// ignores unexpected root files. Within a Skill, regular assets can be nested.
func pathKind(p string, dir bool) error {
	if err := checkPath(p); err != nil {
		return err
	}
	parts := strings.Split(p, "/")
	switch parts[0] {
	case "AGENTS.md", "sandbox.yaml", "mcp.json":
		if len(parts) == 1 && !dir {
			return nil
		}
	case "prompts":
		if (len(parts) == 1 && dir) || (len(parts) == 2 && !dir && path.Ext(p) == ".md" && len(parts[1]) > 3) {
			return nil
		}
	case "skills":
		if len(parts) == 1 && dir {
			return nil
		}
		if len(parts) >= 2 && namePattern.MatchString(parts[1]) {
			if len(parts) == 2 && dir {
				return nil
			}
			if len(parts) >= 3 && (!strings.EqualFold(parts[len(parts)-1], "SKILL.md") || (len(parts) == 3 && parts[2] == "SKILL.md" && !dir)) {
				return nil
			}
		}
	}
	return fmt.Errorf("unexpected package path %q", p)
}

func scanSource(ctx context.Context, directory string, emit func(File, []byte) error) (Manifest, error) {
	if err := ctx.Err(); err != nil {
		return Manifest{}, err
	}
	root, err := openDirectory(directory)
	if err != nil {
		return Manifest{}, err
	}
	defer root.Close()

	var paths []string
	var skillDirs []string
	pathsFold := map[string]bool{}
	var walk func(*os.File, string) error
	walk = func(dir *os.File, prefix string) error {
		for {
			entries, err := dir.ReadDir(64)
			if err != nil && err != io.EOF {
				return err
			}
			for _, entry := range entries {
				if err := ctx.Err(); err != nil {
					return err
				}
				// Do not clean untrusted names before validation.
				p := prefix + entry.Name()
				if err := pathKind(p, entry.IsDir()); err != nil {
					return err
				}
				fold := strings.ToLower(p)
				if pathsFold[fold] {
					return fmt.Errorf("duplicate or case-colliding package path %q", p)
				}
				pathsFold[fold] = true
				if len(pathsFold) > MaxEntries {
					return errors.New("package exceeds entry count limit")
				}
				if entry.IsDir() {
					if strings.HasPrefix(p, "skills/") && strings.Count(p, "/") == 1 {
						skillDirs = append(skillDirs, p)
					}
					child, err := openAt(dir, entry.Name(), true)
					if err != nil {
						return err
					}
					err = walk(child, p+"/")
					child.Close()
					if err != nil {
						return err
					}
					continue
				}
				if !entry.Type().IsRegular() {
					return fmt.Errorf("symlink or special file forbidden: %q", p)
				}
				paths = append(paths, p)
				if len(paths) > MaxFiles {
					return errors.New("package exceeds file count limit")
				}
			}
			if err == io.EOF {
				return nil
			}
		}
	}
	if err := walk(root, ""); err != nil {
		return Manifest{}, err
	}
	slices.Sort(paths)
	c := newCollector()
	for _, p := range paths {
		if err := ctx.Err(); err != nil {
			return Manifest{}, err
		}
		data, mode, err := readAt(root, p, min(fileLimit(p), MaxPackageBytes-c.total))
		if err != nil {
			return Manifest{}, err
		}
		f := File{Path: p, Mode: mode, Size: int64(len(data)), Digest: digestBytes(data)}
		if err := c.add(f, data); err != nil {
			return Manifest{}, err
		}
		if emit != nil {
			if err := emit(f, data); err != nil {
				return Manifest{}, err
			}
		}
	}
	for _, skillDir := range skillDirs {
		if !c.index.files[skillDir+"/SKILL.md"] {
			return Manifest{}, fmt.Errorf("%q is missing SKILL.md", skillDir)
		}
	}
	return c.finish()
}

func fileLimit(p string) int64 {
	if p == "mcp.json" || p == "sandbox.yaml" {
		return MaxConfigBytes
	}
	return MaxFileBytes
}

// fileIndex is shared by source and OCI validation. It checks collisions and
// implied parent directories, even when those directories aren't tar entries.
type fileIndex struct {
	paths map[string]indexedPath
	files map[string]bool
}

type indexedPath struct {
	name string
	dir  bool
}

func newIndex() fileIndex { return fileIndex{map[string]indexedPath{}, map[string]bool{}} }

func (idx fileIndex) add(p string) error {
	if err := pathKind(p, false); err != nil {
		return err
	}
	for q := p; q != "."; q = path.Dir(q) {
		fold := strings.ToLower(q)
		dir := q != p
		if old, exists := idx.paths[fold]; exists && (!dir || !old.dir || old.name != q) {
			return fmt.Errorf("duplicate or conflicting package path %q", q)
		}
		idx.paths[fold] = indexedPath{q, dir}
		if len(idx.paths) > MaxEntries {
			return errors.New("package exceeds entry count limit")
		}
	}
	idx.files[p] = true
	return nil
}

func (idx fileIndex) finish() error {
	if !idx.files["AGENTS.md"] || !idx.files["sandbox.yaml"] {
		return errors.New("package requires AGENTS.md and sandbox.yaml")
	}
	for _, entry := range idx.paths {
		p := entry.name
		if entry.dir && strings.HasPrefix(p, "skills/") && strings.Count(p, "/") == 1 && !idx.files[p+"/SKILL.md"] {
			return fmt.Errorf("%q is missing SKILL.md", p)
		}
	}
	return nil
}

type collector struct {
	manifest Manifest
	index    fileIndex
	skills   map[string]bool
	total    int64
}

func newCollector() *collector {
	return &collector{manifest: Manifest{SchemaVersion: FormatVersion}, index: newIndex(), skills: map[string]bool{}}
}

func (c *collector) add(f File, data []byte) error {
	p := f.Path
	if err := c.index.add(p); err != nil {
		return err
	}
	if bytes.Contains(data, []byte("PRIVATE KEY-----")) {
		return fmt.Errorf("private-key content forbidden in %q", p)
	}
	var err error
	switch {
	case p == "sandbox.yaml":
		c.manifest.SandboxSpec, err = parseSandbox(data)
	case p == "mcp.json":
		c.manifest.MCP, err = parseMCP(data)
	case strings.HasPrefix(p, "skills/") && path.Base(p) == "SKILL.md":
		var name string
		name, err = skillName(data, path.Base(path.Dir(p)))
		if err == nil {
			name = strings.ToLower(name)
			if c.skills[name] {
				err = errors.New("duplicate Skill name")
			}
			c.skills[name] = true
		}
	case p == "AGENTS.md" || strings.HasPrefix(p, "prompts/"):
		if !isText(data) {
			err = errors.New("Markdown must be UTF-8 text")
		}
	}
	if err != nil {
		return fmt.Errorf("%s: %w", p, err)
	}
	c.total += f.Size
	c.manifest.Files = append(c.manifest.Files, f)
	return nil
}

func (c *collector) finish() (Manifest, error) {
	if err := c.index.finish(); err != nil {
		return Manifest{}, err
	}
	return c.manifest, nil
}

func isText(data []byte) bool { return utf8.Valid(data) && !bytes.ContainsRune(data, 0) }
