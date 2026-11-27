package storage_test

import (
	"context"
	"errors"
	"strings"
	"testing"
	"time"

	p "github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/storage"
)

func TestPlatformMemoryCASAndInvariants(t *testing.T) {
	ctx := context.Background()
	s := new(storage.PlatformMemory)
	scope := p.Scope{TenantID: "tenant", ProjectID: "project"}
	key := func(id string) p.Key { return p.Key{Scope: scope, ID: id} }
	dg := "sha256:" + strings.Repeat("a", 64)
	v := p.AgentVersion{Agent: key("agent"), ID: "v1", PackageRef: "registry.test/agent@" + dg, PackageDigest: dg, ManifestDigest: dg, Sandbox: p.SandboxSpec{ServiceKind: "pod", Image: "registry.test/box@" + dg, Resources: map[string]string{"cpu": "1"}}, CreatedAt: time.Now()}
	a := p.AgentState{Agent: p.Agent{Key: v.Agent, Name: "agent", DesiredVersionID: v.ID, Revision: 1}, Versions: map[string]p.AgentVersion{v.ID: v}}
	must := func(err error) {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
	}
	conflict := func(err error) {
		t.Helper()
		if !errors.Is(err, p.ErrConflict) {
			t.Fatalf("want conflict, got %v", err)
		}
	}
	must(s.SaveAgent(ctx, a, 0))
	conflict(s.SaveAgent(ctx, a, 0))
	a2, err := s.LoadAgent(ctx, a.Agent.Key)
	must(err)
	a2.Versions[v.ID].Sandbox.Resources["cpu"] = "9"
	a2.Agent.Revision++
	conflict(s.SaveAgent(ctx, a2, 1))
	w := p.Workspace{Key: key("ws"), AgentID: a.Agent.ID, ServiceKind: "pod", VersionPolicy: p.FollowLatest, DesiredVersionID: v.ID, AvailableVersionID: v.ID, BoxVersionID: v.ID, Harness: p.Binding{ID: "h", Endpoint: "http://h", Epoch: 1}, Box: p.Binding{ID: "b", Endpoint: "http://b", Epoch: 1}, DesiredState: p.Online, Status: p.WorkspaceReady, Revision: 1}
	session := p.Session{ID: "session", Workspace: w.Key, AgentVersionID: v.ID, Status: p.SessionReady, CreatedAt: time.Now()}
	run := p.Run{ID: "r", Workspace: w.Key, SessionID: session.ID, RequestKey: "request", AgentVersionID: v.ID, Harness: w.Harness, Box: w.Box, Status: p.RunRunning, CreatedAt: time.Now(), UpdatedAt: time.Now()}
	st := p.WorkspaceState{Workspace: w, Sessions: map[string]p.Session{session.ID: session}, Runs: map[string]p.Run{run.ID: run}}
	must(s.SaveWorkspace(ctx, st, 0))
	conflict(s.SaveWorkspace(ctx, st, 0))
	v2 := v
	v2.ID = "v2"
	a.Versions[v2.ID] = v2
	a.Agent.DesiredVersionID = v2.ID
	a.Agent.Revision++
	must(s.SaveAgent(ctx, a, 1))
	stale := st.Clone()
	stale.Workspace.Revision++
	conflict(s.SaveWorkspace(ctx, stale, 1))
	after, err := s.LoadWorkspace(ctx, w.Key)
	must(err)
	if after.Workspace.Revision != 2 || after.Workspace.DesiredVersionID != v2.ID || after.Workspace.AvailableVersionID != v.ID {
		t.Fatal(after.Workspace)
	}
	mutations := []func(*p.WorkspaceState){
		func(ws *p.WorkspaceState) { ws.Workspace.Box.Epoch++ },
		func(ws *p.WorkspaceState) { r := ws.Runs[run.ID]; r.AgentVersionID = v2.ID; ws.Runs[run.ID] = r },
		func(ws *p.WorkspaceState) { r := run; r.ID = "r2"; r.RequestKey = "second"; ws.Runs[r.ID] = r },
		func(ws *p.WorkspaceState) {
			ws.Operations = map[string]p.Operation{"a": {ID: "a", Status: p.OperationRunning}, "b": {ID: "b", Status: p.OperationRunning}}
		},
	}
	for _, mutate := range mutations {
		n := after.Clone()
		n.Workspace.Revision++
		mutate(&n)
		conflict(s.SaveWorkspace(ctx, n, 2))
	}
	found, err := s.WorkspaceForSession(ctx, scope, session.ID)
	must(err)
	if found != w.Key {
		t.Fatal(found)
	}
	_, err = s.WorkspaceForSession(ctx, p.Scope{TenantID: "other", ProjectID: scope.ProjectID}, session.ID)
	if !errors.Is(err, p.ErrNotFound) {
		t.Fatal(err)
	}
}
