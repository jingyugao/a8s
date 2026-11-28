//go:build linux

package box

import (
	"errors"
	"io"
	"os"
	"path/filepath"
	"sync"

	"golang.org/x/sys/unix"
)

// ProcessKey identifies one stdio server in a particular session and immutable
// agent version. Two sessions never share pipes or a child process.
type ProcessKey struct {
	SessionID, AgentVersion, Server string
}

type mcpServerKey struct{ version, name string }

// MCPServerConfig is supplied by trusted Box-side code, not by HTTP requests or
// directly from agent package content. Argv[0] must be an absolute executable.
// Env values are explicit; only keys on EnvAllowlist are permitted.
type MCPServerConfig struct {
	Argv         []string
	EnvAllowlist []string
	Env          map[string]string
}

// MCPProcess exposes stdio to an in-process consumer. The consumer must call
// Stop when done, even after EOF. An exited handle is never restarted implicitly.
type MCPProcess struct {
	Stdin    io.WriteCloser
	Stdout   io.ReadCloser
	manager  *ProcessManager
	key      ProcessKey
	stop     chan struct{}
	done     chan struct{}
	stopOnce sync.Once
}

func (p *MCPProcess) Done() <-chan struct{} { return p.done }
func (p *MCPProcess) Stop()                 { p.manager.stop(p.key, p) }

func (p *MCPProcess) signal() {
	p.stopOnce.Do(func() {
		close(p.stop)
		_ = p.Stdin.Close()
		_ = p.Stdout.Close()
	})
}

// ProcessManager is independent of the execution receipt store. It is not a
// public HTTP stream transport or a credential resolver.
type ProcessManager struct {
	s       *Server
	mu      sync.Mutex
	slots   chan struct{}
	closed  bool
	configs map[mcpServerKey]MCPServerConfig
	active  map[ProcessKey]*MCPProcess
}

func newProcessManager(s *Server, slots chan struct{}) *ProcessManager {
	return &ProcessManager{s: s, slots: slots, configs: make(map[mcpServerKey]MCPServerConfig), active: make(map[ProcessKey]*MCPProcess)}
}

// Register freezes the argv and environment for a version/server. The caller
// owns the executable and must keep it immutable and on a trusted path.
func (m *ProcessManager) Register(version, name string, cfg MCPServerConfig) error {
	if !validDigest.MatchString(version) || !validID.MatchString(name) || len(cfg.Argv) < 1 || len(cfg.Argv) > 64 ||
		!filepath.IsAbs(cfg.Argv[0]) || filepath.Clean(cfg.Argv[0]) != cfg.Argv[0] || len(cfg.EnvAllowlist) > 32 || len(cfg.Env) > 32 {
		return errors.New("invalid MCP server config")
	}
	for _, arg := range cfg.Argv {
		if !validEnvValue(arg) {
			return errors.New("invalid MCP argument")
		}
	}
	allow := make(map[string]bool, len(cfg.EnvAllowlist))
	for _, key := range cfg.EnvAllowlist {
		if !permittedEnvKey(key) {
			return errors.New("invalid MCP environment allowlist")
		}
		allow[key] = true
	}
	// Copy configuration to prevent mutation between validation and start.
	clean := MCPServerConfig{Argv: append([]string(nil), cfg.Argv...), Env: make(map[string]string, len(cfg.Env))}
	for key, value := range cfg.Env {
		if !allow[key] || !validEnvValue(value) {
			return errors.New("MCP environment key or value is not allowed")
		}
		clean.Env[key] = value
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed || len(m.configs) >= 1024 {
		return errors.New("MCP registration unavailable")
	}
	key := mcpServerKey{version, name}
	if _, exists := m.configs[key]; exists {
		return errors.New("MCP server already configured for version")
	}
	m.configs[key] = clean
	return nil
}

// Start uses only registered argv/env and the configured Workspace cwd.
func (m *ProcessManager) Start(key ProcessKey) (*MCPProcess, error) {
	if !validID.MatchString(key.SessionID) || !validDigest.MatchString(key.AgentVersion) || !validID.MatchString(key.Server) {
		return nil, errors.New("invalid MCP process key")
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.closed {
		return nil, errors.New("MCP manager is closed")
	}
	if p := m.active[key]; p != nil {
		return p, nil
	}
	cfg, ok := m.configs[mcpServerKey{key.AgentVersion, key.Server}]
	if !ok {
		return nil, errors.New("MCP server is not configured for version")
	}
	if len(m.active) >= m.s.cfg.MaxProcesses || !takeSlot(m.slots) {
		return nil, errors.New("MCP process capacity reached")
	}
	ok = false
	defer func() {
		if !ok {
			<-m.slots
		}
	}()
	dir, err := openWithin(m.s.work, ".", unix.O_PATH|unix.O_DIRECTORY)
	if err != nil {
		return nil, errors.New("MCP working directory is not available")
	}
	defer dir.Close()
	stdinR, stdinW, err := os.Pipe()
	if err != nil {
		return nil, errors.New("could not open MCP stdin")
	}
	defer stdinR.Close()
	stdoutR, stdoutW, err := os.Pipe()
	if err != nil {
		stdinW.Close()
		return nil, errors.New("could not open MCP stdout")
	}
	defer stdoutW.Close()
	p := &MCPProcess{Stdin: stdinW, Stdout: stdoutR, manager: m, key: key, stop: make(chan struct{}), done: make(chan struct{})}
	cmd := m.s.command(cfg.Argv, dir, cfg.Env)
	cmd.Stdin, cmd.Stdout = stdinR, stdoutW
	// Never relay stderr, which may contain non-protocol data or secrets.
	if err := startManaged(cmd, p.stop, 0, func(processResult) {
		_ = stdinW.Close()
		<-m.slots
		close(p.done)
	}); err != nil {
		p.signal()
		return nil, errors.New("could not start MCP process")
	}
	ok = true
	m.active[key] = p
	return p, nil
}

func (m *ProcessManager) stop(key ProcessKey, p *MCPProcess) {
	p.signal()
	<-p.done
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.active[key] == p {
		delete(m.active, key)
	}
}

// StopSession stops all currently managed servers for the session. Callers
// must close admission for that session before cleanup.
func (m *ProcessManager) StopSession(sessionID string) {
	m.mu.Lock()
	var processes []*MCPProcess
	for key, p := range m.active {
		if key.SessionID == sessionID {
			processes = append(processes, p)
		}
	}
	m.mu.Unlock()
	for _, p := range processes {
		p.signal()
	}
	for _, p := range processes {
		p.Stop()
	}
}

func (m *ProcessManager) Close() {
	m.mu.Lock()
	m.closed = true
	var processes []*MCPProcess
	for _, p := range m.active {
		processes = append(processes, p)
	}
	m.mu.Unlock()
	for _, p := range processes {
		p.signal()
	}
	for _, p := range processes {
		p.Stop()
	}
}
