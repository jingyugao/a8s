package platform

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"maps"
	"slices"
	"time"
)

type RequestKind string

const (
	RequestPublish          RequestKind = "publish"
	RequestRollback         RequestKind = "rollback"
	RequestCreateWorkspace  RequestKind = "create_workspace"
	RequestWorkspaceVersion RequestKind = "workspace_version"
	RequestWorkspaceState   RequestKind = "workspace_state"
	RequestCreateSession    RequestKind = "create_session"
	RequestSend             RequestKind = "send"
	RequestCancel           RequestKind = "cancel"
)

// RequestID is scoped to an Agent or Workspace aggregate. Owner further
// scopes send keys to Session and cancel keys to Run.
type RequestID struct {
	Kind       RequestKind
	Owner, Key string
}

// RequestRecord identifies the original result without storing prompt text or credentials.
type RequestRecord struct {
	Fingerprint, ResourceID string
	Status                  OperationStatus // for commands without a separate Operation record
}

type AgentState struct {
	Agent    Agent
	Versions map[string]AgentVersion
	Requests map[RequestID]RequestRecord
}

type WorkspaceState struct {
	Workspace    Workspace
	Operations   map[string]Operation
	Sessions     map[string]Session
	Runs         map[string]Run
	Requests     map[RequestID]RequestRecord
	Events       []Event
	HarnessAfter uint64 // separate from platform Event.ID; scoped to this binding
}

// Store commits detached snapshots by CAS. expected=0 means insert. A save
// increments the revision by exactly one. ErrConflict indicates a stale CAS or
// an invariant violation; an ambiguous commit must not let Service dispatch.
//
// SaveAgent must atomically advance desired version on all followLatest
// Workspaces of that Agent, bumping their revisions when changed. An insert in
// SaveWorkspace must check the Agent selection in the same transaction, so a
// concurrent publish cannot miss a new follower. The single writer per
// Workspace is enforced by globally exclusive Harness and Box identities and
// endpoints. Receipts, events and fixed bindings are never expired or retargeted.
// Load results must have initialized maps (or nil only where never mutated).
// Session and Run IDs are unique within a scope, independent of Workspace.
type Store interface {
	LoadAgent(ctx context.Context, key Key) (AgentState, error)
	SaveAgent(ctx context.Context, state AgentState, expected uint64) error
	LoadWorkspace(ctx context.Context, key Key) (WorkspaceState, error)
	SaveWorkspace(ctx context.Context, state WorkspaceState, expected uint64) error
	ListWorkspaceKeys(ctx context.Context, agent Key) ([]Key, error)
	WorkspaceForSession(ctx context.Context, scope Scope, sessionID string) (Key, error)
	WorkspaceForRun(ctx context.Context, scope Scope, runID string) (Key, error)
}

func (a AgentState) Clone() AgentState {
	a.Versions = maps.Clone(a.Versions)
	for k, v := range a.Versions {
		v.Sandbox.Resources = maps.Clone(v.Sandbox.Resources)
		a.Versions[k] = v
	}
	a.Requests = maps.Clone(a.Requests)
	return a
}

func (w WorkspaceState) Clone() WorkspaceState {
	w.Operations = maps.Clone(w.Operations)
	w.Sessions = maps.Clone(w.Sessions)
	w.Runs = maps.Clone(w.Runs)
	w.Requests = maps.Clone(w.Requests)
	w.Events = slices.Clone(w.Events)
	for i := range w.Events {
		w.Events[i].Payload = slices.Clone(w.Events[i].Payload)
	}
	return w
}

func fingerprint(request any) (string, error) {
	b, err := json.Marshal(request)
	if err != nil {
		return "", fmt.Errorf("%w: request cannot be fingerprinted", ErrInvalid)
	}
	h := sha256.Sum256(b)
	return hex.EncodeToString(h[:]), nil
}

func replay(records map[RequestID]RequestRecord, request RequestID, hash string) (RequestRecord, bool, error) {
	record, found := records[request]
	if found && record.Fingerprint != hash {
		return RequestRecord{}, false, fmt.Errorf("%w: request key used with different content", ErrConflict)
	}
	return record, found, nil
}

func (w *WorkspaceState) appendEvent(run Run, kind string, payload json.RawMessage, at time.Time) {
	w.Events = append(w.Events, Event{ID: uint64(len(w.Events)) + 1, Workspace: w.Workspace.Key, SessionID: run.SessionID, RunID: run.ID, AgentVersionID: run.AgentVersionID, Type: kind, Payload: payload, CreatedAt: at})
}
