//go:build linux

// Package box implements the internal execution API for one Workspace.
package box

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"os"
	"path"
	"path/filepath"
	"regexp"
	"strings"
	"sync"
	"time"

	"golang.org/x/sys/unix"
)

const TokenEnv = "A8S_BOX_TOKEN"

// Config contains trusted startup settings. The roots must already exist,
// be canonical absolute directories and not overlap. ContentRoot may be empty.
type Config struct {
	WorkspaceID, WorkRoot, ContentRoot, StateRoot    string
	MaxRequestBytes, MaxFileBytes, MaxOutputBytes    int64
	MaxSearchBytes, MaxVersionBytes                  int64
	MaxTimeout                                       time.Duration
	MaxProcesses, MaxRecords, MaxEntries, MaxResults int
	// ReceiptRetention is the minimum time to keep a terminal, time-scoped receipt.
	// A zero duration retains these receipts indefinitely.
	ReceiptRetention time.Duration
	// ExecEnv lists request-supplied env keys. Nothing is inherited from Box.
	ExecEnv []string
	// ChildIdentity optionally drops privileges for shell and MCP children.
	// Without it, only trusted local callers/commands are supported.
	ChildIdentity *ChildIdentity
}

type ChildIdentity struct{ UID, GID uint32 }

func DefaultConfig() Config {
	return Config{
		MaxRequestBytes: 12 << 20, MaxFileBytes: 8 << 20, MaxOutputBytes: 1 << 20,
		MaxSearchBytes: 32 << 20, MaxVersionBytes: 128 << 20,
		MaxTimeout: 10 * time.Minute, MaxProcesses: 8, MaxRecords: 1024,
		ReceiptRetention: 24 * time.Hour,
		MaxEntries:       10000, MaxResults: 1000,
		ExecEnv: []string{"LANG", "LC_ALL", "TERM", "TZ", "CI"},
	}
}

var validID = regexp.MustCompile(`^[a-zA-Z0-9][a-zA-Z0-9_.-]{0,127}$`)
var validDigest = regexp.MustCompile(`^sha256:[a-f0-9]{64}$`)
var validEnv = regexp.MustCompile(`^[a-zA-Z_][a-zA-Z0-9_]{0,127}$`)

func (c Config) validate() error {
	if !validID.MatchString(c.WorkspaceID) {
		return errors.New("valid workspace ID is required")
	}
	for _, n := range []int64{c.MaxRequestBytes, c.MaxFileBytes, c.MaxOutputBytes, c.MaxSearchBytes, c.MaxVersionBytes} {
		if n < 1 || n > 1<<30 {
			return errors.New("byte limits must be between 1 and 1 GiB")
		}
	}
	if c.MaxTimeout < time.Second || c.MaxTimeout > 24*time.Hour || c.MaxTimeout%time.Second != 0 || c.ReceiptRetention < 0 || c.MaxProcesses < 1 || c.MaxProcesses > 256 ||
		c.MaxRecords < 1 || c.MaxRecords > 100000 || c.MaxEntries < 1 || c.MaxEntries > 100000 ||
		c.MaxResults < 1 || c.MaxResults > 10000 {
		return errors.New("invalid timeout or count limit")
	}
	if c.ChildIdentity != nil && (os.Geteuid() != 0 || c.ChildIdentity.UID == 0 || c.ChildIdentity.GID == 0 || c.ChildIdentity.UID == ^uint32(0) || c.ChildIdentity.GID == ^uint32(0)) {
		return errors.New("child identity requires a privileged Box and a non-root UID/GID")
	}
	if c.ChildIdentity == nil && os.Geteuid() == 0 {
		return errors.New("a root Box requires an unprivileged child identity")
	}
	for _, key := range c.ExecEnv {
		if !permittedEnvKey(key) {
			return errors.New("invalid shell environment allowlist")
		}
	}
	var roots []string
	for i, p := range []string{c.WorkRoot, c.StateRoot, c.ContentRoot} {
		if i == 2 && p == "" {
			continue
		}
		if !filepath.IsAbs(p) || p == "/" || p != filepath.Clean(p) || (i != 2 && (containsPath(p, "/agent") || containsPath("/agent", p))) {
			return errors.New("roots must be canonical absolute directories; / is forbidden and /agent is reserved for content")
		}
		for _, other := range roots {
			if containsPath(other, p) || containsPath(p, other) {
				return errors.New("configured roots must not overlap")
			}
		}
		roots = append(roots, p)
	}
	return nil
}

func containsPath(root, p string) bool { return p == root || strings.HasPrefix(p, root+"/") }

type Server struct {
	cfg                  Config
	auth                 [sha256.Size]byte
	work, content, state *os.File
	exec                 *executions
	mcp                  *ProcessManager
	writeMu              sync.Mutex
	versionMu            sync.RWMutex
	versions             map[string]localVersion
	life                 sync.RWMutex
	closed               bool
	closeOnce            sync.Once
	handler              http.Handler
}

// New reads the bearer token exclusively from the environment. Call Close to
// stop managed processes and release the execution store lease.
func New(cfg Config) (*Server, error) {
	token := os.Getenv(TokenEnv)
	if len(token) < 16 || len(token) > 4096 || strings.IndexFunc(token, func(c rune) bool { return c <= ' ' || c >= 127 }) >= 0 {
		return nil, errors.New("A8S_BOX_TOKEN must contain 16 to 4096 visible ASCII bytes")
	}
	if err := cfg.validate(); err != nil {
		return nil, err
	}
	if cfg.ChildIdentity != nil {
		id := *cfg.ChildIdentity
		cfg.ChildIdentity = &id
	}
	cfg.ExecEnv = append([]string(nil), cfg.ExecEnv...)
	s := &Server{cfg: cfg, auth: sha256.Sum256([]byte("Bearer " + token)), versions: make(map[string]localVersion)}
	ok := false
	defer func() {
		if !ok {
			s.closeRoots()
		}
	}()
	var err error
	if s.work, err = openRoot(cfg.WorkRoot); err != nil {
		return nil, err
	}
	if cfg.ContentRoot != "" {
		if s.content, err = openRoot(cfg.ContentRoot); err != nil {
			return nil, err
		}
	}
	if s.state, err = openRoot(cfg.StateRoot); err != nil {
		return nil, err
	}
	stateInfo, err := s.state.Stat()
	if err != nil || stateInfo.Mode().Perm() != 0700 || (cfg.ChildIdentity != nil && !s.trustedContentOwner(stateInfo)) {
		return nil, errors.New("state root must be private (0700) and not owned by the child")
	}
	if err = unix.Flock(int(s.state.Fd()), unix.LOCK_EX|unix.LOCK_NB); err != nil {
		return nil, errors.New("execution state is already in use or does not support locking")
	}
	// Probe the Linux path resolver at startup, rather than silently falling
	// back to string-based checks on older kernels or an incompatible seccomp profile.
	probe, err := openWithin(s.work, ".", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return nil, errors.New("Box requires Linux openat2 and a compatible seccomp profile")
	}
	if err := unix.Faccessat2(int(probe.Fd()), "", unix.F_OK, unix.AT_EMPTY_PATH|unix.AT_EACCESS); err != nil {
		probe.Close()
		return nil, errors.New("Box requires Linux faccessat2 and a compatible seccomp profile")
	}
	probe.Close()
	slots := make(chan struct{}, cfg.MaxProcesses)
	if s.exec, err = newExecutions(s, slots); err != nil {
		return nil, err
	}
	s.mcp = newProcessManager(s, slots)
	s.handler = s.routes()
	ok = true
	return s, nil
}

func (s *Server) closeRoots() {
	for _, root := range []*os.File{s.work, s.content, s.state} {
		if root != nil {
			_ = root.Close()
		}
	}
}

// ProcessManager exposes the internal stdio lifecycle API, not an HTTP bridge.
func (s *Server) ProcessManager() *ProcessManager { return s.mcp }

func (s *Server) Close() {
	s.closeOnce.Do(func() {
		s.exec.close()
		s.mcp.Close()
		s.life.Lock()
		defer s.life.Unlock()
		s.closed = true
		for _, version := range s.versions {
			_ = version.root.Close()
		}
		s.closeRoots()
	})
}

func (s *Server) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	values := r.Header.Values("Authorization")
	value := r.Header.Get("Authorization")
	if len(value) >= len("Bearer ") && strings.EqualFold(value[:len("Bearer ")], "Bearer ") {
		value = "Bearer " + value[len("Bearer "):]
	}
	got := sha256.Sum256([]byte(value))
	if len(values) != 1 || subtle.ConstantTimeCompare(got[:], s.auth[:]) != 1 {
		w.Header().Set("WWW-Authenticate", "Bearer")
		respond(w, nil, failure(401, "unauthorized", "bearer authentication required"))
		return
	}
	s.life.RLock()
	defer s.life.RUnlock()
	if s.closed {
		respond(w, nil, failure(503, "unavailable", "Box is closing"))
		return
	}
	w.Header().Set("Cache-Control", "no-store")
	s.handler.ServeHTTP(w, r)
}

func (s *Server) routes() http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		respond(w, struct {
			Healthy     bool   `json:"healthy"`
			WorkspaceID string `json:"workspaceId"`
		}{true, s.cfg.WorkspaceID}, nil)
	})
	mux.HandleFunc("POST /v1/execute", s.executeHTTP)
	mux.HandleFunc("GET /v1/executions/{id}", s.executionHTTP)
	mux.HandleFunc("POST /v1/executions/{id}/cancel", s.cancelHTTP)
	mux.HandleFunc("POST /v1/files/read", endpoint(s, s.readFile))
	mux.HandleFunc("POST /v1/files/write", endpoint(s, s.writeFile))
	mux.HandleFunc("POST /v1/files/mkdir", endpoint(s, s.mkdir))
	mux.HandleFunc("POST /v1/files/access", endpoint(s, s.access))
	mux.HandleFunc("POST /v1/files/stat", endpoint(s, s.stat))
	mux.HandleFunc("POST /v1/files/list", endpoint(s, s.list))
	mux.HandleFunc("POST /v1/files/glob", endpoint(s, s.glob))
	mux.HandleFunc("POST /v1/files/grep", endpoint(s, s.grep))
	mux.HandleFunc("POST /v1/versions/sync", endpoint(s, s.syncVersion))
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// Suppress ServeMux's path-cleaning redirects and plain text errors.
		endpointPath := r.URL.EscapedPath()
		if endpointPath == path.Clean(endpointPath) {
			if _, pattern := mux.Handler(r); pattern != "" {
				mux.ServeHTTP(w, r)
				return
			}
		}
		respond(w, nil, failure(404, "not_found", "endpoint not found"))
	})
}

type apiError struct {
	status  int
	Code    string `json:"code"`
	Message string `json:"message"`
}

func failure(status int, code, msg string) *apiError { return &apiError{status, code, msg} }

func respond(w http.ResponseWriter, value any, err *apiError) {
	w.Header().Set("Content-Type", "application/json")
	if err != nil {
		w.WriteHeader(err.status)
		value = map[string]*apiError{"error": err}
	}
	_ = json.NewEncoder(w).Encode(value)
}

func decode(w http.ResponseWriter, r *http.Request, maxBytes int64, into any) *apiError {
	r.Body = http.MaxBytesReader(w, r.Body, maxBytes)
	d := json.NewDecoder(r.Body)
	d.DisallowUnknownFields()
	err := d.Decode(into)
	if err == nil {
		err = d.Decode(new(json.RawMessage))
		if err == io.EOF {
			return nil
		}
	}
	// If the first value fit but trailing data exceeded the limit, the body
	// still isn't an acceptable single JSON object.
	var tooLarge *http.MaxBytesError
	if errors.As(err, &tooLarge) {
		return failure(413, "request_too_large", "request exceeds size limit")
	}
	return failure(400, "invalid_request", "invalid JSON request")
}

func endpoint[T any](s *Server, f func(context.Context, T) (any, *apiError)) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		var input *T
		if err := decode(w, r, s.cfg.MaxRequestBytes, &input); err != nil {
			respond(w, nil, err)
			return
		}
		if input == nil {
			respond(w, nil, failure(400, "invalid_request", "JSON object required"))
			return
		}
		value, err := f(r.Context(), *input)
		respond(w, value, err)
	}
}
