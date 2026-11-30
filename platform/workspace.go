package platform

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"path/filepath"
	"strings"
)

type CreateWorkspaceRequest struct {
	Workspace, Agent Key
	VersionPolicy    VersionPolicy
	FixedVersionID   string
	// Binding identities are allocated by the host, not supplied by an end user.
	Harness, Box Binding
	RequestKey   string
}

func selectWorkspaceVersion(a AgentState, policy VersionPolicy, fixed string) (AgentVersion, error) {
	id := fixed
	switch policy {
	case FollowLatest:
		if fixed != "" {
			return AgentVersion{}, ErrInvalid
		}
		id = a.Agent.DesiredVersionID
	case Fixed:
		if err := checkIDs(fixed); err != nil {
			return AgentVersion{}, err
		}
	default:
		return AgentVersion{}, ErrInvalid
	}
	v, ok := a.Versions[id]
	if !ok {
		return v, ErrNotFound
	}
	return v, nil
}

func (s *Service) CreateWorkspace(ctx context.Context, req CreateWorkspaceRequest) (Workspace, error) {
	if err := req.Workspace.Validate(); err != nil {
		return Workspace{}, err
	}
	if err := req.Agent.Validate(); err != nil {
		return Workspace{}, err
	}
	if req.Workspace.Scope != req.Agent.Scope {
		return Workspace{}, ErrInvalid
	}
	if err := checkRequestKey(req.RequestKey); err != nil {
		return Workspace{}, err
	}
	if req.VersionPolicy == "" {
		req.VersionPolicy = FollowLatest
	}
	for _, b := range []*Binding{&req.Harness, &req.Box} {
		origin, err := CanonicalEndpoint(b.Endpoint)
		if err != nil {
			return Workspace{}, err
		}
		b.Endpoint = origin
		if b.Epoch == 0 {
			b.Epoch = 1
		}
		if b.Epoch != 1 {
			return Workspace{}, fmt.Errorf("%w: initial epoch must be 1", ErrInvalid)
		}
	}
	hash, err := fingerprint(req)
	if err != nil {
		return Workspace{}, err
	}
	rid := RequestID{Kind: RequestCreateWorkspace, Key: req.RequestKey}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for range maxCASAttempts {
		old, err := s.store.LoadWorkspace(ctx, req.Workspace)
		if err == nil {
			prev, found, err := replay(old.Requests, rid, hash)
			if err != nil {
				return Workspace{}, err
			}
			if !found {
				return Workspace{}, fmt.Errorf("%w: workspace ID already reserved", ErrConflict)
			}
			return old.Workspace, operationError(old.Operations[prev.ResourceID].Status)
		}
		if !errors.Is(err, ErrNotFound) {
			return Workspace{}, err
		}
		agent, err := s.store.LoadAgent(ctx, req.Agent)
		if err != nil {
			return Workspace{}, err
		}
		version, err := selectWorkspaceVersion(agent, req.VersionPolicy, req.FixedVersionID)
		if err != nil {
			return Workspace{}, err
		}
		w := Workspace{Key: req.Workspace, AgentID: req.Agent.ID, ServiceKind: ServiceKindPod, VersionPolicy: req.VersionPolicy, DesiredVersionID: version.ID, BoxVersionID: version.ID, Harness: req.Harness, Box: req.Box, DesiredState: Online, Status: WorkspaceCreating, Revision: 1}
		if err := w.Validate(); err != nil {
			return Workspace{}, err
		}
		rt, err := s.runtime(ctx, w)
		if err != nil {
			return Workspace{}, err
		}
		if !validRuntimeRoots(rt.ContentRoot, rt.SessionRoot) || !ValidBearerToken(rt.BoxToken) {
			return Workspace{}, fmt.Errorf("%w: separate session/content roots and Box token are required", ErrNotReady)
		}
		content, err := rt.content(version)
		if err != nil {
			return Workspace{}, err
		}
		st := WorkspaceState{Workspace: w, Operations: map[string]Operation{}, Sessions: map[string]Session{}, Runs: map[string]Run{}, Requests: map[RequestID]RequestRecord{}}
		op := startOperation(&st, OperationPrepare, version.ID)
		st.Requests[rid] = RequestRecord{Fingerprint: hash, ResourceID: op.ID}
		if err := s.store.SaveWorkspace(ctx, st, 0); errors.Is(err, ErrConflict) {
			// Binding conflicts remain conflicts. Retry only if a new desired version
			// or a concurrently committed workspace could have invalidated the create.
			if _, e := s.store.LoadWorkspace(ctx, w.Key); e == nil {
				continue
			}
			after, e := s.store.LoadAgent(ctx, req.Agent)
			if e == nil && after.Agent.DesiredVersionID != agent.Agent.DesiredVersionID {
				continue
			}
			return Workspace{}, err
		} else if err != nil {
			return Workspace{}, err
		}
		callErr := rt.Harness.Prepare(ctx, PrepareRequest{WorkspaceID: w.ID, Box: BoxConnection{Endpoint: w.Box.Endpoint, Token: rt.BoxToken, ID: w.Box.ID, Epoch: w.Box.Epoch, ContentRoot: rt.BoxContentRoot}, ContentRoot: filepath.Clean(rt.ContentRoot), SessionRoot: filepath.Clean(rt.SessionRoot)})
		baseline := uint64(0)
		if callErr == nil {
			// A fixed-binding smoke Platform may be recreated against an existing
			// Harness journal. Historical Runs do not belong to the new Store, so
			// begin at the committed cursor rather than importing unknown resources.
			baseline, callErr = harnessEventCursor(ctx, rt.Harness, w.ID)
		}
		if callErr == nil {
			callErr = rt.Harness.SyncVersion(ctx, w.ID, content)
		}
		return s.finishOperation(ctx, w.Key, op, callErr, baseline)
	}
	return Workspace{}, ErrConflict
}

func validRuntimeRoots(content, session string) bool {
	inside := func(root, path string) bool {
		return root == path || strings.HasPrefix(path, root+string(filepath.Separator))
	}
	if !filepath.IsAbs(content) || !filepath.IsAbs(session) {
		return false
	}
	base := string(filepath.Separator)
	content, session = filepath.Clean(content), filepath.Clean(session)
	return content != base && session != base && !inside(content, session) && !inside(session, content) && !inside("/workspace", content) && !inside("/workspace", session)
}

func harnessEventCursor(ctx context.Context, h Harness, workspaceID string) (uint64, error) {
	var cursor uint64
	for range 10_000 {
		events, err := h.Events(ctx, workspaceID, cursor)
		if err != nil {
			return 0, err
		}
		if len(events) == 0 {
			return cursor, nil
		}
		next := events[len(events)-1].ID
		if next <= cursor {
			return 0, ErrUnavailable
		}
		cursor = next
	}
	return 0, ErrUnavailable
}

func startOperation(st *WorkspaceState, kind OperationKind, version string) Operation {
	t := now()
	op := Operation{ID: newID("op-"), Kind: kind, Status: OperationRunning, VersionID: version, StartedAt: t, UpdatedAt: t}
	st.Operations[op.ID] = op
	st.Workspace.OperationID = op.ID
	return op
}

func operationError(state OperationStatus) error {
	switch state {
	case OperationUnknown:
		return ErrOutcomeUnknown
	case OperationFailed:
		return ErrRejected
	}
	return nil
}

func operationStatus(err error) OperationStatus {
	if err == nil {
		return OperationSucceeded
	}
	if errors.Is(err, ErrRejected) {
		return OperationFailed
	}
	return OperationUnknown
}

func (s *Service) finishOperation(ctx context.Context, key Key, op Operation, callErr error, eventBaseline ...uint64) (Workspace, error) {
	ctx, cancel := s.writeContext(ctx)
	defer cancel()
	result := operationStatus(callErr)
	state, err := s.update(ctx, key, func(st *WorkspaceState) (bool, error) {
		w := &st.Workspace
		if w.OperationID != op.ID || st.Operations[op.ID].Status != OperationRunning {
			return false, ErrOutcomeUnknown
		}
		op.Status, op.UpdatedAt = result, now()
		st.Operations[op.ID] = op
		switch op.Kind {
		case OperationPrepare:
			if len(eventBaseline) != 0 {
				st.HarnessAfter = eventBaseline[0]
			}
			w.Status = WorkspaceBlocked
			if result == OperationSucceeded {
				w.AvailableVersionID, w.Status = op.VersionID, WorkspaceReady
			}
		case OperationSync:
			if result == OperationSucceeded {
				w.AvailableVersionID = op.VersionID
			}
			// Unknown sync may have activated the desired version. Old content is
			// retained, but no new dispatch is safe until the version is confirmed.
			w.VersionUncertain = result == OperationUnknown
		case OperationSuspend, OperationResume:
			switch result {
			case OperationSucceeded:
				w.BoxPower = BoxAwake
				if op.Kind == OperationSuspend {
					w.BoxPower = BoxSuspended
				}
			case OperationUnknown:
				w.BoxPower = BoxUnknown
			}
		case OperationDrain:
			w.Status = WorkspaceBlocked
			if result == OperationSucceeded {
				w.Status = WorkspaceDrained
			}
		}
		return true, nil
	})
	if err != nil {
		return state.Workspace, ErrOutcomeUnknown
	}
	return state.Workspace, operationError(result)
}

func sandboxEqual(left, right SandboxSpec) bool {
	return left.ServiceKind == right.ServiceKind && left.Image == right.Image && maps.Equal(left.Resources, right.Resources)
}

// ReconcileWorkspace makes one content-sync attempt on the same binding. Only
// an explicit reconcile may retry a definite rejection. An ambiguous sync
// does not allow admission or retry without external evidence.
func (s *Service) ReconcileWorkspace(ctx context.Context, key Key) (Workspace, error) {
	return s.reconcileWorkspace(ctx, key, true)
}

// ReconcilePendingVersion is safe for a host poller: it only attempts a new
// desired version, never retries a recorded rejection or unknown dispatch.
func (s *Service) ReconcilePendingVersion(ctx context.Context, key Key) (Workspace, error) {
	return s.reconcileWorkspace(ctx, key, false)
}

func (s *Service) reconcileWorkspace(ctx context.Context, key Key, retryRejected bool) (Workspace, error) {
	if err := key.Validate(); err != nil {
		return Workspace{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for range maxCASAttempts {
		st, err := s.store.LoadWorkspace(ctx, key)
		if err != nil {
			return Workspace{}, err
		}
		w := st.Workspace
		if w.VersionUncertain {
			return w, ErrOutcomeUnknown
		}
		if w.Status != WorkspaceReady || w.DesiredState != Online {
			return w, ErrNotReady
		}
		if w.DesiredVersionID == w.AvailableVersionID {
			return w, nil
		}
		if w.BoxPower != BoxAwake {
			return w, ErrNotReady // publishing content does not wake an idle Box
		}
		prior := st.Operations[w.OperationID]
		if prior.Status == OperationRunning || pendingAdmission(st) {
			return w, ErrNotReady
		}
		if !retryRejected && prior.Kind == OperationSync && prior.VersionID == w.DesiredVersionID && prior.Status == OperationFailed {
			return w, ErrRejected
		}
		version, err := s.version(ctx, w, w.DesiredVersionID)
		if err != nil {
			return w, err
		}
		boxVersion, err := s.version(ctx, w, w.BoxVersionID)
		if err != nil {
			return w, err
		}
		if !sandboxEqual(version.Sandbox, boxVersion.Sandbox) {
			return w, errors.Join(ErrNotReady, ErrSandboxChanged)
		}
		rt, err := s.runtime(ctx, w)
		if err != nil {
			return w, err
		}
		content, err := rt.content(version)
		if err != nil {
			return w, err
		}
		op := startOperation(&st, OperationSync, version.ID)
		if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
			continue
		} else if err != nil {
			return w, err
		}
		return s.finishOperation(ctx, key, op, rt.Harness.SyncVersion(ctx, w.ID, content))
	}
	return Workspace{}, ErrConflict
}

func pendingAdmission(st WorkspaceState) bool {
	for _, run := range st.Runs {
		if run.Unresolved {
			return true
		}
	}
	for _, session := range st.Sessions {
		if session.Status == SessionCreating {
			return true
		}
	}
	return false
}

func (st WorkspaceState) checkAdmission() error {
	w := st.Workspace
	if w.Status != WorkspaceReady || w.DesiredState != Online || w.BoxPower != BoxAwake || w.AvailableVersionID == "" || w.VersionUncertain || st.Operations[w.OperationID].Status == OperationRunning {
		return ErrNotReady
	}
	return nil
}

type UpdateWorkspaceVersionRequest struct {
	Workspace                  Key
	VersionPolicy              VersionPolicy
	FixedVersionID, RequestKey string
}

// UpdateWorkspaceVersion changes only the selection. It cannot rebind a Box or
// silently upgrade its sandbox. Reconciliation preserves the old available
// version if the selected content cannot be synced safely.
func (s *Service) UpdateWorkspaceVersion(ctx context.Context, req UpdateWorkspaceVersionRequest) (Workspace, error) {
	if err := req.Workspace.Validate(); err != nil {
		return Workspace{}, err
	}
	if err := checkRequestKey(req.RequestKey); err != nil {
		return Workspace{}, err
	}
	hash, err := fingerprint(req)
	if err != nil {
		return Workspace{}, err
	}
	rid := RequestID{Kind: RequestWorkspaceVersion, Key: req.RequestKey}
	for range maxCASAttempts {
		st, err := s.store.LoadWorkspace(ctx, req.Workspace)
		if err != nil {
			return Workspace{}, err
		}
		w := &st.Workspace
		if _, found, err := replay(st.Requests, rid, hash); found || err != nil {
			return *w, err
		}
		a, err := s.store.LoadAgent(ctx, Key{Scope: w.Scope, ID: w.AgentID})
		if err != nil {
			return *w, err
		}
		version, err := selectWorkspaceVersion(a, req.VersionPolicy, req.FixedVersionID)
		if err != nil {
			return *w, err
		}
		w.VersionPolicy, w.DesiredVersionID = req.VersionPolicy, version.ID
		st.Requests[rid] = RequestRecord{Fingerprint: hash, ResourceID: version.ID}
		if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
			continue
		} else if err != nil {
			return *w, err
		}
		if w.Status == WorkspaceReady {
			if updated, _ := s.ReconcilePendingVersion(ctx, req.Workspace); updated.ID != "" {
				return updated, nil
			}
		}
		w.Revision++
		return *w, nil
	}
	return Workspace{}, ErrConflict
}

type SetWorkspaceStateRequest struct {
	Workspace    Key
	DesiredState DesiredState
	RequestKey   string
}

// SetWorkspaceDesiredState supports explicit admission closure and drain. It
// does not claim process stop or writer release, or reopen a drained runtime.
func (s *Service) SetWorkspaceDesiredState(ctx context.Context, req SetWorkspaceStateRequest) (Workspace, error) {
	if err := req.Workspace.Validate(); err != nil {
		return Workspace{}, err
	}
	if err := checkRequestKey(req.RequestKey); err != nil {
		return Workspace{}, err
	}
	if req.DesiredState != Offline && req.DesiredState != Online {
		return Workspace{}, ErrInvalid
	}
	hash, err := fingerprint(req)
	if err != nil {
		return Workspace{}, err
	}
	rid := RequestID{Kind: RequestWorkspaceState, Key: req.RequestKey}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for range maxCASAttempts {
		st, err := s.store.LoadWorkspace(ctx, req.Workspace)
		if err != nil {
			return Workspace{}, err
		}
		w := st.Workspace
		if prev, found, err := replay(st.Requests, rid, hash); found || err != nil {
			if err != nil {
				return w, err
			}
			return w, operationError(st.Operations[prev.ResourceID].Status)
		}
		if (req.DesiredState == Online && w.Status == WorkspaceReady && w.DesiredState == Online) || (req.DesiredState == Offline && w.Status == WorkspaceDrained) {
			st.Requests[rid] = RequestRecord{Fingerprint: hash}
			if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
				continue
			} else if err != nil {
				return w, err
			}
			w.Revision++
			return w, nil
		}
		if req.DesiredState == Online || w.Status != WorkspaceReady || w.BoxPower != BoxAwake || st.Operations[w.OperationID].Status == OperationRunning || pendingAdmission(st) {
			return w, ErrNotReady
		}
		for _, run := range st.Runs {
			if run.Active() {
				return w, ErrNotReady
			}
		}
		rt, err := s.runtime(ctx, w)
		if err != nil {
			return w, err
		}
		st.Workspace.DesiredState, st.Workspace.Status = Offline, WorkspaceDraining
		op := startOperation(&st, OperationDrain, "")
		st.Requests[rid] = RequestRecord{Fingerprint: hash, ResourceID: op.ID}
		if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
			continue
		} else if err != nil {
			return w, err
		}
		drained, callErr := rt.Harness.Drain(ctx, w.ID)
		if callErr == nil && !drained {
			callErr = ErrOutcomeUnknown
		}
		return s.finishOperation(ctx, w.Key, op, callErr)
	}
	return Workspace{}, ErrConflict
}
