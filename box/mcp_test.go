//go:build linux

package box

import (
	"bufio"
	"io"
	"strconv"
	"strings"
	"testing"
	"time"
)

func awaitClose(t *testing.T, p *MCPProcess) {
	t.Helper()
	select {
	case <-p.Done():
	case <-time.After(5 * time.Second):
		t.Fatal("MCP process did not stop")
	}
}

func TestMCPRegisteredArgvEnvAndSessionCleanup(t *testing.T) {
	cfg := testConfig(t)
	cfg.MaxProcesses = 2
	s := newTestBox(t, cfg)
	m := s.ProcessManager()
	version := digest([]byte("mcp-version"))
	t.Setenv("BOX_TEST_AMBIENT", "not passed")
	key := ProcessKey{"session-1", version, "test"}
	if _, err := m.Start(key); err == nil {
		t.Fatal("unregistered server started")
	}
	if err := m.Register(version, "invalid", MCPServerConfig{Argv: []string{"cat"}}); err == nil {
		t.Fatal("relative argv accepted")
	}
	if err := m.Register(version, "invalid", MCPServerConfig{Argv: []string{"/bin/true"}, Env: map[string]string{"DENIED": "yes"}}); err == nil {
		t.Fatal("unlisted environment key accepted")
	}
	if err := m.Register(version, "invalid", MCPServerConfig{Argv: []string{"/bin/true"}, EnvAllowlist: []string{TokenEnv}}); err == nil {
		t.Fatal("bearer environment key accepted")
	}
	// Test-only fixed fixture: reads stdio and leaves a group member to reap.
	arg := []string{"/bin/bash", "-c", `sleep 30 & printf '%s %s %s %s\n' "$!" "$VALUE" "${A8S_BOX_TOKEN-unset}" "${BOX_TEST_AMBIENT-unset}"; while IFS= read -r line; do printf '%s\n' "$line"; done`, "fixture"}
	env := map[string]string{"VALUE": "explicit"}
	if err := m.Register(version, key.Server, MCPServerConfig{Argv: arg, EnvAllowlist: []string{"VALUE"}, Env: env}); err != nil {
		t.Fatal(err)
	}
	arg[0] = "/bin/false"
	env["VALUE"] = "changed"
	p1, err := m.Start(key)
	if err != nil {
		t.Fatal(err)
	}
	if duplicate, err := m.Start(key); err != nil || duplicate != p1 {
		t.Fatalf("duplicate key did not return original process: %v", err)
	}
	p2, err := m.Start(ProcessKey{"session-2", version, key.Server})
	if err != nil || p2 == p1 {
		t.Fatalf("independent session start failed: %v", err)
	}
	call(t, s, "POST", "/v1/execute", executeRequest{ExecutionID: "capacity", Command: "true"}, 429)
	readPID := func(p *MCPProcess) (int, *bufio.Reader) {
		t.Helper()
		r := bufio.NewReader(p.Stdout)
		line, err := r.ReadString('\n')
		fields := strings.Fields(line)
		if err != nil || len(fields) != 4 || strings.Join(fields[1:], " ") != "explicit unset unset" {
			t.Fatalf("invalid MCP environment fixture output: %q %v", line, err)
		}
		pid, err := strconv.Atoi(fields[0])
		if err != nil {
			t.Fatal(err)
		}
		return pid, r
	}
	pid1, r1 := readPID(p1)
	pid2, _ := readPID(p2)
	if _, err := io.WriteString(p1.Stdin, "literal ; $(echo example)\n"); err != nil {
		t.Fatal(err)
	}
	if line, err := r1.ReadString('\n'); err != nil || line != "literal ; $(echo example)\n" {
		t.Fatalf("broken stdio: %q %v", line, err)
	}
	m.StopSession(key.SessionID)
	awaitClose(t, p1)
	assertStopped(t, pid1)
	select {
	case <-p2.Done():
		t.Fatal("unrelated session stopped")
	default:
	}
	s.Close()
	awaitClose(t, p2)
	assertStopped(t, pid2)
	if _, err := m.Start(key); err == nil {
		t.Fatal("manager admitted a process after close")
	}
}

func TestMCPNaturalExitDoesNotRestartImplicitly(t *testing.T) {
	s := newTestBox(t, testConfig(t))
	m := s.ProcessManager()
	key := ProcessKey{"session", digest([]byte("version")), "echo"}
	if err := m.Register(key.AgentVersion, key.Server, MCPServerConfig{Argv: []string{"/bin/echo", "a;literal"}}); err != nil {
		t.Fatal(err)
	}
	p, err := m.Start(key)
	if err != nil {
		t.Fatal(err)
	}
	awaitClose(t, p)
	if out, err := io.ReadAll(p.Stdout); err != nil || string(out) != "a;literal\n" {
		t.Fatalf("bad argv or stdout not drainable after exit: %q %v", out, err)
	}
	if old, err := m.Start(key); err != nil || old != p {
		t.Fatalf("exited process restarted implicitly: %v", err)
	}
	p.Stop()
	if fresh, err := m.Start(key); err != nil || fresh == p {
		t.Fatalf("could not explicitly reopen process: %v", err)
	}
}
