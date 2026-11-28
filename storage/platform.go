package storage

import (
	"context"
	"encoding/json"
	"fmt"
	"reflect"
	"sort"
	"sync"

	"github.com/jingyugao/a8s/platform"
)

// PlatformMemory implements the single-process Platform store. Restarting the
// process loses its contents; use it for tests and local integration only.
// The zero value is ready to use.
type PlatformMemory struct {
	mu         sync.RWMutex
	agents     map[platform.Key]platform.AgentState
	workspaces map[platform.Key]platform.WorkspaceState
}

var _ platform.Store = (*PlatformMemory)(nil)

// PlatformCounts contains no resource identifiers or backend connection details.
type PlatformCounts struct{ Agents, Workspaces, Sessions, Runs int }

func (s *PlatformMemory) Counts() PlatformCounts {
	s.mu.RLock()
	defer s.mu.RUnlock()
	counts := PlatformCounts{Agents: len(s.agents), Workspaces: len(s.workspaces)}
	for _, w := range s.workspaces {
		counts.Sessions += len(w.Sessions)
		counts.Runs += len(w.Runs)
	}
	return counts
}

func (s *PlatformMemory) LoadAgent(ctx context.Context, key platform.Key) (platform.AgentState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return platform.AgentState{}, err
	}
	state, ok := s.agents[key]
	if !ok {
		return state, platform.ErrNotFound
	}
	return state.Clone(), nil
}

func conflict(what string) error { return fmt.Errorf("%w: %s", platform.ErrConflict, what) }

func (s *PlatformMemory) SaveAgent(ctx context.Context, state platform.AgentState, expected uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	a := state.Agent
	if err := a.Key.Validate(); err != nil {
		return err
	}
	prior := s.agents[a.Key]
	if prior.Agent.Revision != expected || expected+1 != a.Revision || a.Revision == 0 {
		return conflict("agent revision changed")
	}
	if _, ok := state.Versions[a.DesiredVersionID]; !ok {
		return conflict("desired agent version is missing")
	}
	for id, v := range state.Versions {
		if id != v.ID || v.Agent != a.Key {
			return conflict("agent version identity changed")
		}
		if err := v.Validate(); err != nil {
			return err
		}
	}
	for id, old := range prior.Versions {
		if !reflect.DeepEqual(old, state.Versions[id]) {
			return conflict("agent version is immutable")
		}
	}
	if !keepRequests(prior.Requests, state.Requests) {
		return conflict("agent request history changed")
	}
	for _, r := range state.Requests {
		if _, ok := state.Versions[r.ResourceID]; !ok {
			return conflict("agent receipt refers to missing version")
		}
	}
	if prior.Agent.Revision > 0 && prior.Agent.Name != a.Name {
		return conflict("agent name is immutable")
	}
	for key, other := range s.agents {
		if key != a.Key && key.Scope == a.Scope && other.Agent.Name == a.Name {
			return conflict("agent name already exists in scope")
		}
	}
	if s.agents == nil {
		s.agents = make(map[platform.Key]platform.AgentState)
	}
	s.agents[a.Key] = state.Clone()
	for k, ws := range s.workspaces {
		w := &ws.Workspace
		if k.Scope == a.Scope && w.AgentID == a.ID && w.VersionPolicy == platform.FollowLatest && w.DesiredVersionID != a.DesiredVersionID {
			w.DesiredVersionID = a.DesiredVersionID
			w.Revision++
			s.workspaces[k] = ws
		}
	}
	return nil
}

func (s *PlatformMemory) LoadWorkspace(ctx context.Context, key platform.Key) (platform.WorkspaceState, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return platform.WorkspaceState{}, err
	}
	state, ok := s.workspaces[key]
	if !ok {
		return state, platform.ErrNotFound
	}
	return state.Clone(), nil
}

func (s *PlatformMemory) ListWorkspaceKeys(ctx context.Context, agent platform.Key) ([]platform.Key, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	var keys []platform.Key
	for key, ws := range s.workspaces {
		if key.Scope == agent.Scope && ws.Workspace.AgentID == agent.ID {
			keys = append(keys, key)
		}
	}
	sort.Slice(keys, func(i, j int) bool { return keys[i].ID < keys[j].ID })
	return keys, nil
}

func (s *PlatformMemory) WorkspaceForSession(ctx context.Context, scope platform.Scope, id string) (platform.Key, error) {
	return s.findWorkspace(ctx, scope, func(st platform.WorkspaceState) bool { _, ok := st.Sessions[id]; return ok })
}

func (s *PlatformMemory) WorkspaceForRun(ctx context.Context, scope platform.Scope, id string) (platform.Key, error) {
	return s.findWorkspace(ctx, scope, func(st platform.WorkspaceState) bool { _, ok := st.Runs[id]; return ok })
}

func (s *PlatformMemory) findWorkspace(ctx context.Context, scope platform.Scope, match func(platform.WorkspaceState) bool) (platform.Key, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if err := ctx.Err(); err != nil {
		return platform.Key{}, err
	}
	for key, ws := range s.workspaces {
		if key.Scope == scope && match(ws) {
			return key, nil
		}
	}
	return platform.Key{}, platform.ErrNotFound
}

func keepRequests(old, next map[platform.RequestID]platform.RequestRecord) bool {
	for key, r := range old {
		n, ok := next[key]
		if !ok || n.Fingerprint != r.Fingerprint || n.ResourceID != r.ResourceID || (r.Status != platform.OperationRunning && n.Status != r.Status) {
			return false
		}
	}
	return true
}

func (s *PlatformMemory) SaveWorkspace(ctx context.Context, state platform.WorkspaceState, expected uint64) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if err := ctx.Err(); err != nil {
		return err
	}
	w := state.Workspace
	prior := s.workspaces[w.Key]
	old := prior.Workspace
	if old.Revision != expected || expected+1 != w.Revision || w.Revision == 0 {
		return conflict("workspace revision changed")
	}
	if err := w.Validate(); err != nil {
		return err
	}
	versions := s.agents[platform.Key{Scope: w.Scope, ID: w.AgentID}]
	hasVersion := func(id string) bool { _, ok := versions.Versions[id]; return ok }
	if !hasVersion(w.DesiredVersionID) || !hasVersion(w.BoxVersionID) || w.AvailableVersionID != "" && !hasVersion(w.AvailableVersionID) {
		return conflict("workspace version does not belong to its agent")
	}
	if w.VersionPolicy == platform.FollowLatest && versions.Agent.DesiredVersionID != w.DesiredVersionID {
		return conflict("followLatest selection changed")
	}
	if expected == 0 {
		h, _ := platform.CanonicalEndpoint(w.Harness.Endpoint)
		b, _ := platform.CanonicalEndpoint(w.Box.Endpoint)
		for _, current := range s.workspaces {
			nw := current.Workspace
			oh, _ := platform.CanonicalEndpoint(nw.Harness.Endpoint)
			ob, _ := platform.CanonicalEndpoint(nw.Box.Endpoint)
			if w.Harness.ID == nw.Harness.ID || w.Box.ID == nw.Box.ID || h == oh || h == ob || b == ob || b == oh {
				return conflict("Harness or Box already belongs to a workspace")
			}
		}
	} else if old.Harness != w.Harness || old.Box != w.Box || old.AgentID != w.AgentID || old.ServiceKind != w.ServiceKind || old.BoxVersionID != w.BoxVersionID {
		return conflict("workspace binding or pinned selection is immutable")
	}
	if !keepRequests(prior.Requests, state.Requests) || state.HarnessAfter < prior.HarnessAfter {
		return conflict("workspace request or cursor history changed")
	}
	activeOp := ""
	for id, op := range state.Operations {
		if op.ID != id {
			return conflict("operation identity changed")
		}
		if op.Status == platform.OperationRunning {
			if activeOp != "" {
				return conflict("only one active workspace operation is allowed")
			}
			activeOp = id
		}
	}
	if _, ok := state.Operations[w.OperationID]; w.OperationID != "" && !ok || activeOp != "" && w.OperationID != activeOp {
		return conflict("workspace points to the wrong operation")
	}
	for id, op := range prior.Operations {
		next, ok := state.Operations[id]
		if !ok || next.Kind != op.Kind || next.VersionID != op.VersionID || next.StartedAt != op.StartedAt || op.Status != platform.OperationRunning && next != op {
			return conflict("operation history changed")
		}
	}
	for id, session := range state.Sessions {
		if _, exists := prior.Sessions[id]; !exists {
			for key, ws := range s.workspaces {
				if _, other := ws.Sessions[id]; key != w.Key && key.Scope == w.Scope && other {
					return conflict("session ID already belongs to another workspace")
				}
			}
		}
		if id != session.ID || session.Workspace != w.Key || !hasVersion(session.AgentVersionID) || session.Validate() != nil {
			return conflict("invalid session ownership or version")
		}
	}
	for id, session := range prior.Sessions {
		next, ok := state.Sessions[id]
		if !ok || next.CreatedAt != session.CreatedAt {
			return conflict("session history changed")
		}
	}
	active := make(map[string]bool)
	runKeys := make(map[[2]string]bool)
	for id, run := range state.Runs {
		if _, exists := prior.Runs[id]; !exists {
			for key, ws := range s.workspaces {
				if _, other := ws.Runs[id]; key != w.Key && key.Scope == w.Scope && other {
					return conflict("run ID already belongs to another workspace")
				}
			}
		}
		if id != run.ID || run.Workspace != w.Key || run.Harness != w.Harness || run.Box != w.Box || !hasVersion(run.AgentVersionID) || run.Validate() != nil {
			return conflict("invalid run ownership or version")
		}
		if session, ok := state.Sessions[run.SessionID]; !ok || session.Status != platform.SessionReady {
			return conflict("run session was not opened")
		}
		pair := [2]string{run.SessionID, run.RequestKey}
		if runKeys[pair] {
			return conflict("request key already used by another run")
		}
		runKeys[pair] = true
		if run.Active() {
			if active[run.SessionID] {
				return conflict("only one active run per session is allowed")
			}
			active[run.SessionID] = true
		}
	}
	for id, run := range prior.Runs {
		next, ok := state.Runs[id]
		if !ok || next.SessionID != run.SessionID || next.RequestKey != run.RequestKey || next.AgentVersionID != run.AgentVersionID || next.CreatedAt != run.CreatedAt || (run.LocallyFinished && !next.LocallyFinished) || (run.Status.Terminal() && !run.Unresolved && (next.Status != run.Status || next.Unresolved)) {
			return conflict("run identity, pinned version or final outcome changed")
		}
	}
	if len(state.Events) < len(prior.Events) {
		return conflict("events are append-only")
	}
	for i, e := range state.Events {
		if i < len(prior.Events) && !reflect.DeepEqual(e, prior.Events[i]) {
			return conflict("event history changed")
		}
		if i >= len(prior.Events) {
			run, ok := state.Runs[e.RunID]
			_, hasSession := state.Sessions[e.SessionID]
			wrongRun := e.RunID != "" && (!ok || e.SessionID != run.SessionID || e.AgentVersionID != run.AgentVersionID)
			if wrongRun || (!hasSession && !(e.SessionID == "" && e.RunID == "" && e.Type == "agent.version_activated")) || !hasVersion(e.AgentVersionID) || e.ID != uint64(i)+1 || e.Workspace != w.Key || e.Type == "" || e.CreatedAt.IsZero() || len(e.Payload) > 64<<10 || len(e.Payload) > 0 && !json.Valid(e.Payload) {
				return conflict("invalid event sequence or ownership")
			}
		}
	}
	for id, r := range state.Requests {
		switch id.Kind {
		case platform.RequestCreateWorkspace, platform.RequestWorkspaceState:
			if r.ResourceID == "" && id.Kind == platform.RequestWorkspaceState {
				continue
			}
			if _, ok := state.Operations[r.ResourceID]; !ok {
				return conflict("request operation is missing")
			}
		case platform.RequestWorkspaceVersion:
			if !hasVersion(r.ResourceID) {
				return conflict("request version is missing")
			}
		case platform.RequestCreateSession:
			if _, ok := state.Sessions[r.ResourceID]; !ok {
				return conflict("request session is missing")
			}
		case platform.RequestSend, platform.RequestCancel:
			run, ok := state.Runs[r.ResourceID]
			if !ok || (id.Kind == platform.RequestSend && (id.Owner != run.SessionID || id.Key != run.RequestKey)) || (id.Kind == platform.RequestCancel && id.Owner != run.ID) {
				return conflict("request does not match its run")
			}
		default:
			return conflict("unknown workspace request kind")
		}
	}
	if s.workspaces == nil {
		s.workspaces = make(map[platform.Key]platform.WorkspaceState)
	}
	s.workspaces[w.Key] = state.Clone()
	return nil
}
