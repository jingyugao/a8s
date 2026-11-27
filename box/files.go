//go:build linux

package box

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"net/http"
	"os"
	"path"
	"sort"
	"strings"
	"time"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

func openRoot(p string) (*os.File, error) {
	// Configured roots may be mount points, but no component may be a link.
	fd, err := unix.Openat2(unix.AT_FDCWD, p, &unix.OpenHow{
		Flags:   unix.O_RDONLY | unix.O_DIRECTORY | unix.O_CLOEXEC,
		Resolve: unix.RESOLVE_NO_SYMLINKS,
	})
	if errors.Is(err, unix.ENOSYS) || errors.Is(err, unix.EPERM) {
		return nil, errors.New("Box requires Linux openat2 and a compatible seccomp profile")
	}
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), p), nil
}

func openWithin(root *os.File, rel string, flags int) (*os.File, error) {
	fd, err := unix.Openat2(int(root.Fd()), rel, &unix.OpenHow{
		Flags:   uint64(flags | unix.O_CLOEXEC),
		Resolve: unix.RESOLVE_BENEATH | unix.RESOLVE_NO_SYMLINKS | unix.RESOLVE_NO_XDEV,
	})
	if err != nil {
		return nil, err
	}
	return os.NewFile(uintptr(fd), rel), nil
}

func fdPath(f *os.File) string { return fmt.Sprintf("/proc/self/fd/%d", f.Fd()) }

type location struct {
	root *os.File
	rel  string
}

func cleanPath(p string) (string, bool) {
	if p == "" || len(p) > 4096 || strings.ContainsAny(p, "\\\x00") || !utf8.ValidString(p) {
		return "", false
	}
	for _, part := range strings.Split(p, "/") {
		if part == ".." || len(part) > 255 {
			return "", false
		}
	}
	return path.Clean(p), true
}

func relative(root, p string) string {
	if root == p {
		return "."
	}
	return strings.TrimPrefix(p, root+"/")
}

func (s *Server) locate(raw string, write bool) (location, *apiError) {
	p, ok := cleanPath(raw)
	if !ok {
		return location{}, failure(400, "invalid_path", "invalid path")
	}
	if !path.IsAbs(p) || containsPath(s.cfg.WorkRoot, p) {
		rel := relative(s.cfg.WorkRoot, p)
		for _, component := range strings.Split(rel, "/") {
			if strings.HasPrefix(component, ".a8s-tmp-") {
				return location{}, failure(403, "path_forbidden", "path is reserved for atomic writes")
			}
		}
		return location{s.work, rel}, nil
	}
	var rel string
	switch {
	case s.content != nil && containsPath(s.cfg.ContentRoot, p):
		rel = relative(s.cfg.ContentRoot, p)
	case s.content != nil && containsPath("/agent", p):
		rel = relative("/agent", p)
	}
	if rel == "" {
		return location{}, failure(403, "path_forbidden", "path is outside configured roots")
	}
	if write {
		return location{}, failure(403, "read_only", "content is read-only")
	}
	parts := strings.SplitN(rel, "/", 3)
	if len(parts) < 2 || parts[0] != "versions" || !validDigest.MatchString(parts[1]) {
		return location{}, failure(403, "path_forbidden", "only synced version directories are accessible")
	}
	s.versionMu.RLock()
	v, ok := s.versions[parts[1]]
	s.versionMu.RUnlock()
	if !ok {
		return location{}, failure(404, "version_not_found", "version has not been synced")
	}
	rel = "."
	if len(parts) == 3 {
		rel = parts[2]
	}
	return location{v.root, rel}, nil
}

var errFileType = errors.New("unsupported file type")
var errTooLarge = errors.New("file too large")

func fileError(err error) *apiError {
	switch {
	case errors.Is(err, os.ErrNotExist), errors.Is(err, unix.ENOTDIR):
		return failure(404, "not_found", "path not found")
	case errors.Is(err, unix.ELOOP), errors.Is(err, unix.EXDEV), errors.Is(err, unix.EAGAIN), errors.Is(err, os.ErrPermission), errors.Is(err, unix.EROFS):
		return failure(403, "path_forbidden", "path is not accessible")
	case errors.Is(err, errFileType), errors.Is(err, unix.EISDIR), errors.Is(err, os.ErrExist):
		return failure(409, "invalid_file_type", "path has an unsupported type for this operation")
	case errors.Is(err, errTooLarge):
		return failure(413, "file_too_large", "file exceeds size limit")
	default:
		return failure(500, "filesystem_error", "filesystem operation failed")
	}
}

func infoWithin(root *os.File, rel string) (os.FileInfo, error) {
	f, err := openWithin(root, rel, unix.O_PATH)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	return safeInfo(f)
}

func safeInfo(f *os.File) (os.FileInfo, error) {
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if info.IsDir() {
		return info, nil
	}
	if !info.Mode().IsRegular() {
		return nil, errFileType
	}
	var st unix.Stat_t
	if err := unix.Fstat(int(f.Fd()), &st); err != nil {
		return nil, err
	}
	if st.Nlink != 1 {
		return nil, errFileType
	}
	return info, nil
}

func readWithin(root *os.File, rel string, maxBytes int64) ([]byte, error) {
	// Resolve with O_PATH, then open the checked inode so special files and
	// file-to-symlink replacements cannot trigger side effects on open.
	ref, err := openWithin(root, rel, unix.O_PATH)
	if err != nil {
		return nil, err
	}
	defer ref.Close()
	info, err := safeInfo(ref)
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, errFileType
	}
	if info.Size() > maxBytes {
		return nil, errTooLarge
	}
	file, err := os.Open(fdPath(ref))
	if err != nil {
		return nil, err
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, maxBytes+1))
	if err == nil && int64(len(data)) > maxBytes {
		return nil, errTooLarge
	}
	return data, err
}

func digest(data []byte) string { return fmt.Sprintf("sha256:%x", sha256.Sum256(data)) }

type pathRequest struct {
	Path string `json:"path"`
}

type readResult struct {
	ContentBase64 string `json:"contentBase64"`
	MIMEType      string `json:"mimeType,omitempty"`
	Digest        string `json:"digest"`
}

func (s *Server) readFile(_ context.Context, req pathRequest) (any, *apiError) {
	loc, e := s.locate(req.Path, false)
	if e != nil {
		return nil, e
	}
	data, err := readWithin(loc.root, loc.rel, s.cfg.MaxFileBytes)
	if err != nil {
		return nil, fileError(err)
	}
	return readResult{base64.StdEncoding.EncodeToString(data), http.DetectContentType(data), digest(data)}, nil
}

type writeRequest struct {
	Path           string  `json:"path"`
	ContentBase64  *string `json:"contentBase64"`
	ExpectedDigest *string `json:"expectedDigest,omitempty"`
}

func (s *Server) writeFile(ctx context.Context, req writeRequest) (any, *apiError) {
	loc, e := s.locate(req.Path, true)
	if e != nil {
		return nil, e
	}
	if loc.rel == "." || req.ContentBase64 == nil || (req.ExpectedDigest != nil && !validDigest.MatchString(*req.ExpectedDigest)) {
		return nil, failure(400, "invalid_request", "path, contentBase64 and optional SHA-256 expectedDigest must be valid")
	}
	if len(*req.ContentBase64) > base64.StdEncoding.EncodedLen(int(s.cfg.MaxFileBytes)) {
		return nil, fileError(errTooLarge)
	}
	data, err := base64.StdEncoding.Strict().DecodeString(*req.ContentBase64)
	if err != nil {
		return nil, failure(400, "invalid_request", "contentBase64 is not valid base64")
	}
	if int64(len(data)) > s.cfg.MaxFileBytes {
		return nil, fileError(errTooLarge)
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if ctx.Err() != nil {
		return nil, failure(408, "request_cancelled", "request was cancelled")
	}
	parent, err := openWithin(loc.root, path.Dir(loc.rel), unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return nil, fileError(err)
	}
	defer parent.Close()
	base := path.Base(loc.rel)
	mode := os.FileMode(0644)
	if info, err := infoWithin(parent, base); err == nil {
		if !info.Mode().IsRegular() {
			return nil, fileError(errFileType)
		}
		mode = info.Mode().Perm()
	} else if !errors.Is(err, os.ErrNotExist) {
		return nil, fileError(err)
	}
	if req.ExpectedDigest != nil {
		old, err := readWithin(parent, base, s.cfg.MaxFileBytes)
		if errors.Is(err, os.ErrNotExist) || (err == nil && digest(old) != *req.ExpectedDigest) {
			return nil, failure(409, "digest_conflict", "file no longer matches expectedDigest")
		}
		if err != nil {
			return nil, fileError(err)
		}
	}
	if err := atomicFile(parent, base, data, mode, s.cfg.ChildIdentity); err != nil {
		return nil, fileError(err)
	}
	return map[string]string{"digest": digest(data)}, nil
}

// atomicFile stages on the destination filesystem, syncs bytes, then publishes
// with a single rename. If syncing the directory fails, the rename may have
// happened. In split-UID mode a private staging directory keeps the child
// from replacing the temporary inode even when it can write the parent.
func atomicFile(dir *os.File, name string, data []byte, mode os.FileMode, owner *ChildIdentity) error {
	var suffix [16]byte
	rand.Read(suffix[:])
	tmp := fmt.Sprintf(".a8s-tmp-%x", suffix)
	dfd, stageFD := int(dir.Fd()), int(dir.Fd())
	if owner != nil {
		if err := unix.Mkdirat(dfd, tmp, 0700); err != nil {
			return err
		}
		defer unix.Unlinkat(dfd, tmp, unix.AT_REMOVEDIR)
		stage, err := openWithin(dir, tmp, unix.O_DIRECTORY|unix.O_RDONLY)
		if err != nil {
			return err
		}
		defer stage.Close()
		stageFD = int(stage.Fd())
		var info unix.Stat_t
		if err := unix.Fstat(stageFD, &info); err != nil {
			return err
		}
		if info.Uid != uint32(os.Geteuid()) || info.Mode&0777 != 0700 {
			return unix.EACCES
		}
		tmp = "content"
	}
	fd, err := unix.Openat(stageFD, tmp, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY|unix.O_CLOEXEC|unix.O_NOFOLLOW, 0600)
	if err != nil {
		return err
	}
	defer unix.Unlinkat(stageFD, tmp, 0)
	f := os.NewFile(uintptr(fd), tmp)
	if _, err = f.Write(data); err == nil && owner != nil {
		err = f.Chown(int(owner.UID), int(owner.GID))
	}
	if err == nil {
		err = f.Chmod(mode)
	}
	if err == nil {
		err = f.Sync()
	}
	if err := errors.Join(err, f.Close()); err != nil {
		return err
	}
	if err := unix.Renameat(stageFD, tmp, dfd, name); err != nil {
		return err
	}
	return dir.Sync()
}

func (s *Server) mkdir(_ context.Context, req pathRequest) (any, *apiError) {
	loc, e := s.locate(req.Path, true)
	if e != nil {
		return nil, e
	}
	s.writeMu.Lock()
	defer s.writeMu.Unlock()
	if loc.rel == "." {
		return map[string]bool{"ok": true}, nil
	}
	prefix := "."
	for _, component := range strings.Split(loc.rel, "/") {
		parent, err := openWithin(loc.root, prefix, unix.O_RDONLY|unix.O_DIRECTORY)
		if err != nil {
			return nil, fileError(err)
		}
		err = unix.Mkdirat(int(parent.Fd()), component, 0755)
		if err == nil && s.cfg.ChildIdentity != nil {
			child, openErr := openWithin(parent, component, unix.O_PATH|unix.O_DIRECTORY)
			if openErr == nil {
				openErr = unix.Fchownat(int(child.Fd()), "", int(s.cfg.ChildIdentity.UID), int(s.cfg.ChildIdentity.GID), unix.AT_EMPTY_PATH)
				child.Close()
			}
			if openErr != nil {
				parent.Close()
				return nil, fileError(openErr)
			}
		} else if errors.Is(err, unix.EEXIST) {
			child, openErr := openWithin(parent, component, unix.O_PATH|unix.O_DIRECTORY)
			if child != nil {
				child.Close()
			}
			err = openErr
		}
		parent.Close()
		if err != nil {
			return nil, fileError(err)
		}
		prefix = path.Join(prefix, component)
	}
	return map[string]bool{"ok": true}, nil
}

type accessRequest struct {
	Path     string `json:"path"`
	Writable bool   `json:"writable,omitempty"`
}

func (s *Server) access(_ context.Context, req accessRequest) (any, *apiError) {
	loc, e := s.locate(req.Path, req.Writable)
	if e != nil {
		return nil, e
	}
	f, err := openWithin(loc.root, loc.rel, unix.O_PATH)
	if err != nil {
		return nil, fileError(err)
	}
	defer f.Close()
	if _, err = safeInfo(f); err != nil {
		return nil, fileError(err)
	}
	mode := uint32(unix.R_OK)
	if req.Writable {
		mode = unix.W_OK
	}
	if err := unix.Faccessat2(int(f.Fd()), "", mode, unix.AT_EMPTY_PATH|unix.AT_EACCESS); err != nil {
		return nil, fileError(err)
	}
	return map[string]bool{"ok": true}, nil
}

type fileInfo struct {
	Name       string    `json:"name"`
	Type       string    `json:"type"`
	Size       int64     `json:"size"`
	Mode       uint32    `json:"mode"`
	ModifiedAt time.Time `json:"modifiedAt"`
}

func describe(name string, f os.FileInfo) fileInfo {
	kind := "file"
	if f.IsDir() {
		kind = "directory"
	}
	return fileInfo{name, kind, f.Size(), uint32(f.Mode().Perm()), f.ModTime().UTC()}
}

func (s *Server) stat(_ context.Context, req pathRequest) (any, *apiError) {
	loc, e := s.locate(req.Path, false)
	if e != nil {
		return nil, e
	}
	f, err := infoWithin(loc.root, loc.rel)
	if err != nil {
		return nil, fileError(err)
	}
	return describe(path.Base(path.Clean(req.Path)), f), nil
}

type listRequest struct {
	Path  string `json:"path"`
	Limit int    `json:"limit,omitempty"`
}

type listResult struct {
	Entries   []fileInfo `json:"entries"`
	Truncated bool       `json:"truncated"`
}

func (s *Server) resultLimit(n int) (int, *apiError) {
	if n < 0 || n > s.cfg.MaxResults {
		return 0, failure(400, "invalid_limit", "result limit is outside the configured range")
	}
	if n == 0 {
		n = s.cfg.MaxResults
	}
	return n, nil
}

func readDirBounded(dir *os.File, n int) ([]string, bool, error) {
	entries, err := dir.Readdirnames(n + 1)
	if errors.Is(err, io.EOF) {
		err = nil
	}
	overflow := len(entries) > n
	if overflow {
		entries = entries[:n]
	}
	sort.Strings(entries)
	return entries, overflow, err
}

func skipEntry(name string) bool {
	return !utf8.ValidString(name) || strings.Contains(name, "\\") || strings.HasPrefix(name, ".a8s-tmp-")
}

func (s *Server) list(_ context.Context, req listRequest) (any, *apiError) {
	loc, e := s.locate(req.Path, false)
	if e != nil {
		return nil, e
	}
	limit, e := s.resultLimit(req.Limit)
	if e != nil {
		return nil, e
	}
	dir, err := openWithin(loc.root, loc.rel, unix.O_RDONLY|unix.O_DIRECTORY)
	if err != nil {
		return nil, fileError(err)
	}
	defer dir.Close()
	entries, overflow, err := readDirBounded(dir, s.cfg.MaxEntries)
	if err != nil {
		return nil, fileError(err)
	}
	result := listResult{Entries: []fileInfo{}, Truncated: overflow}
	for _, ent := range entries {
		if skipEntry(ent) {
			continue
		}
		info, err := infoWithin(dir, ent)
		if err != nil {
			if skipWalkError(err) {
				continue
			}
			return nil, fileError(err)
		}
		if len(result.Entries) == limit {
			result.Truncated = true
			break
		}
		result.Entries = append(result.Entries, describe(ent, info))
	}
	return result, nil
}
