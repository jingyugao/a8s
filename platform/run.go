package platform

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"strings"
	"time"
	"unicode/utf8"
)

const maxHarnessRequestBody = 256 << 10

type SendMessageRequest struct {
	Workspace                   Key
	SessionID, RequestKey, Text string
	// ActorID comes from trusted host authentication, when available.
	ActorID string `json:"ActorID,omitempty"`
}

func (s *Service) GetRun(ctx context.Context, key Key, runID string) (Run, error) {
	if err := key.Validate(); err != nil {
		return Run{}, err
	}
	st, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return Run{}, err
	}
	run, ok := st.Runs[runID]
	if !ok {
		return run, ErrNotFound
	}
	return run, nil
}

// LookupRun is a store-only query. RefreshRun can reconcile live status at the
// original Harness without ever reissuing a StartRun.
func (s *Service) LookupRun(ctx context.Context, key Key, sessionID, requestKey string) (Run, error) {
	if err := key.Validate(); err != nil {
		return Run{}, err
	}
	if err := checkIDs(sessionID); err != nil {
		return Run{}, err
	}
	if err := checkRequestKey(requestKey); err != nil {
		return Run{}, err
	}
	st, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return Run{}, err
	}
	receipt, ok := st.Requests[sendKey(sessionID, requestKey)]
	if !ok {
		return Run{}, ErrNotFound
	}
	return st.Runs[receipt.ResourceID], nil
}

func sendKey(session, key string) RequestID {
	return RequestID{Kind: RequestSend, Owner: session, Key: key}
}

func (s *Service) SendMessage(ctx context.Context, req SendMessageRequest) (Run, error) {
	if err := req.Workspace.Validate(); err != nil {
		return Run{}, err
	}
	if err := checkIDs(req.SessionID); err != nil {
		return Run{}, err
	}
	if err := checkRequestKey(req.RequestKey); err != nil {
		return Run{}, err
	}
	if len(req.Text) > 128<<10 || strings.TrimSpace(req.Text) == "" || !utf8.ValidString(req.Text) || strings.ContainsRune(req.Text, 0) {
		return Run{}, fmt.Errorf("%w: text must contain 1..131072 bytes of nonblank UTF-8", ErrInvalid)
	}
	hash, err := fingerprint(req)
	if err != nil {
		return Run{}, err
	}
	rid := sendKey(req.SessionID, req.RequestKey)
	id := newID("run-")
	afterWake := false
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for range maxCASAttempts {
		st, err := s.store.LoadWorkspace(ctx, req.Workspace)
		if err != nil {
			return Run{}, err
		}
		if prev, found, err := replay(st.Requests, rid, hash); found || err != nil {
			if err != nil {
				return Run{}, err
			}
			return sendResult(st, prev)
		}
		session, ok := st.Sessions[req.SessionID]
		if !ok {
			return Run{}, ErrNotFound
		}
		if session.Status != SessionReady {
			return Run{}, ErrNotReady
		}
		for _, r := range st.Runs {
			if r.SessionID == req.SessionID && r.Active() {
				return Run{}, fmt.Errorf("%w: session has an active or unresolved run", ErrConflict)
			}
		}
		reload, err := s.wakeForAdmission(ctx, st, afterWake)
		if err != nil {
			return Run{}, err
		}
		if reload {
			afterWake = true
			continue
		}
		w := st.Workspace
		rt, err := s.runtime(ctx, w)
		if err != nil {
			return Run{}, err
		}
		t := now()
		run := Run{ID: id, Workspace: w.Key, SessionID: session.ID, RequestKey: req.RequestKey, AgentVersionID: w.AvailableVersionID, Harness: w.Harness, Box: w.Box, Status: RunAccepted, Unresolved: true, CreatedAt: t, UpdatedAt: t}
		start := StartRunRequest{WorkspaceID: w.ID, SessionID: session.ID, RunID: id, RequestKey: req.RequestKey, Text: req.Text}
		encoded, err := json.Marshal(start)
		if err != nil || len(encoded) > maxHarnessRequestBody {
			return Run{}, fmt.Errorf("%w: encoded input exceeds the Harness request limit", ErrInvalid)
		}
		st.Runs[id] = run
		st.Requests[rid] = RequestRecord{Fingerprint: hash, ResourceID: id, Status: OperationRunning}
		st.appendEvent(run, "run.accepted", nil, t)
		if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
			continue
		} else if err != nil {
			return Run{}, err
		}
		receipt, callErr := rt.Harness.StartRun(ctx, start)
		if callErr == nil && !receipt.matches(run) {
			callErr = ErrOutcomeUnknown
		}
		writeCtx, done := s.writeContext(ctx)
		defer done()
		state, err := s.update(writeCtx, w.Key, func(st *WorkspaceState) (bool, error) {
			r := st.Runs[id]
			// A concurrently ingested receipt supersedes a lost response.
			if !r.Unresolved || r.LocallyFinished {
				return false, nil
			}
			if callErr == nil {
				applyRunReceipt(st, r, receipt)
			} else if errors.Is(callErr, ErrRejected) {
				r.Status, r.Unresolved, r.LocallyFinished, r.UpdatedAt = RunFailed, false, true, now()
				r.FinishedAt, r.Outcome = r.UpdatedAt, Outcome{Code: "HARNESS_REJECTED"}
				st.Runs[id] = r
				st.appendEvent(r, "run.failed", nil, r.UpdatedAt)
				recorded := st.Requests[rid]
				recorded.Status = OperationFailed
				st.Requests[rid] = recorded
			} else if r.Status != RunOutcomeUnknown {
				// A transport timeout is provisional. Do not append a terminal
				// event before the original Harness journal can be read.
				r.Status, r.UpdatedAt = RunOutcomeUnknown, now()
				st.Runs[id] = r
			} else {
				return false, nil
			}
			return true, nil
		})
		if err != nil {
			return run, ErrOutcomeUnknown
		}
		return sendResult(state, state.Requests[rid])
	}
	return Run{}, ErrConflict
}

func sendResult(st WorkspaceState, record RequestRecord) (Run, error) {
	run := st.Runs[record.ResourceID]
	if run.Unresolved || record.Status == OperationUnknown {
		return run, ErrOutcomeUnknown
	}
	return run, operationError(record.Status)
}

func (r RunReceipt) matches(run Run) bool {
	return r.ID == run.ID && r.WorkspaceID == run.Workspace.ID && r.SessionID == run.SessionID && r.AgentVersionID == run.AgentVersionID && r.Status.Valid()
}

// Status observations do not create events. The harness journal is the source
// of normal ordered events; synthesizing a terminal event here could place it
// before older deltas that have not been ingested. Local finalization and
// local rejection are exceptions because no remote terminal event is expected.
func applyRunReceipt(st *WorkspaceState, run Run, receipt RunReceipt) bool {
	return applyRunObservation(st, run, receipt.Status, receipt.StartTime, receipt.FinishTime, receipt.Outcome)
}

func applyRunObservation(st *WorkspaceState, run Run, status RunStatus, started, finished time.Time, outcome Outcome) bool {
	if run.LocallyFinished || run.Status.Terminal() && !run.Unresolved && run.Status != status || run.Status == RunRunning && status == RunAccepted {
		return false
	}
	prior := run
	run.Status, run.Unresolved = status, false
	if !started.IsZero() && run.StartedAt.IsZero() {
		run.StartedAt = started
	}
	if status.Terminal() {
		run.CancelPending = false
		if !finished.IsZero() && run.FinishedAt.IsZero() {
			run.FinishedAt = finished
		}
		if run.Outcome.Code == "" {
			run.Outcome.Code = safeOutcomeCode(outcome.Code)
		}
	}
	if run == prior {
		return false
	}
	run.UpdatedAt = now()
	if prior.Unresolved { // first confirmed admission, not a historical observation
		session := st.Sessions[run.SessionID]
		session.AgentVersionID = run.AgentVersionID
		st.Sessions[run.SessionID] = session
	}
	st.Runs[run.ID] = run
	completeSendReceipt(st, run, OperationSucceeded)
	return true
}

func completeSendReceipt(st *WorkspaceState, run Run, status OperationStatus) {
	id := sendKey(run.SessionID, run.RequestKey)
	if receipt := st.Requests[id]; receipt.Status == OperationRunning {
		receipt.Status = status
		st.Requests[id] = receipt
	}
}

func safeOutcomeCode(code string) string {
	switch code {
	case "HARNESS_RESTART", "TOOL_OUTCOME_UNKNOWN", "CANCEL_REQUESTED", "PROMPT_OR_SESSION_FAILED", "PROMPT_INCOMPLETE", "PROMPT_NOT_SETTLED":
		return code
	default:
		return ""
	}
}

// RefreshRun reads the original binding and reconciles the stored projection.
// A missing receipt is not proof of non-execution and never releases admission.
func (s *Service) RefreshRun(ctx context.Context, key Key, id string) (Run, error) {
	run, err := s.GetRun(ctx, key, id)
	if err != nil || !run.Active() {
		return run, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	st, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return run, err
	}
	if !bindingMatches(st.Workspace, run) {
		return run, ErrOutcomeUnknown
	}
	rt, err := s.runtime(ctx, st.Workspace)
	if err != nil {
		return run, ErrOutcomeUnknown
	}
	receipt, err := rt.Harness.GetRun(ctx, id)
	if err != nil || !receipt.matches(run) {
		return run, ErrOutcomeUnknown
	}
	writeCtx, done := s.writeContext(ctx)
	defer done()
	state, err := s.update(writeCtx, key, func(st *WorkspaceState) (bool, error) { return applyRunReceipt(st, st.Runs[id], receipt), nil })
	if err != nil {
		return run, err
	}
	return state.Runs[id], nil
}

func bindingMatches(w Workspace, r Run) bool { return w.Harness == r.Harness && w.Box == r.Box }

type CancelRunRequest struct {
	Workspace         Key
	RunID, RequestKey string
}

func (s *Service) CancelRun(ctx context.Context, req CancelRunRequest) (Run, error) {
	if err := req.Workspace.Validate(); err != nil {
		return Run{}, err
	}
	if err := checkIDs(req.RunID); err != nil {
		return Run{}, err
	}
	if err := checkRequestKey(req.RequestKey); err != nil {
		return Run{}, err
	}
	hash, err := fingerprint(req)
	if err != nil {
		return Run{}, err
	}
	rid := RequestID{Kind: RequestCancel, Owner: req.RunID, Key: req.RequestKey}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	for range maxCASAttempts {
		st, err := s.store.LoadWorkspace(ctx, req.Workspace)
		if err != nil {
			return Run{}, err
		}
		run, ok := st.Runs[req.RunID]
		if !ok {
			return run, ErrNotFound
		}
		if prev, found, err := replay(st.Requests, rid, hash); found || err != nil {
			if err != nil || !run.Active() {
				return run, err
			}
			return run, operationError(prev.Status)
		}
		if !run.Active() {
			return run, nil
		}
		if run.Unresolved || !bindingMatches(st.Workspace, run) {
			return run, ErrOutcomeUnknown
		}
		if run.CancelPending {
			return run, ErrConflict
		}
		rt, err := s.runtime(ctx, st.Workspace)
		if err != nil {
			return run, err
		}
		run.CancelPending = true
		st.Runs[run.ID] = run
		st.Requests[rid] = RequestRecord{Fingerprint: hash, ResourceID: run.ID, Status: OperationRunning}
		if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
			continue
		} else if err != nil {
			return run, err
		}
		receipt, callErr := rt.Harness.CancelRun(ctx, run.ID)
		if callErr == nil && !receipt.matches(run) {
			callErr = ErrOutcomeUnknown
		}
		result := operationStatus(callErr)
		writeCtx, done := s.writeContext(ctx)
		defer done()
		state, err := s.update(writeCtx, req.Workspace, func(st *WorkspaceState) (bool, error) {
			record := st.Requests[rid]
			if record.Status != OperationRunning {
				return false, nil
			}
			r := st.Runs[run.ID]
			if callErr == nil {
				applyRunReceipt(st, r, receipt)
			}
			if result == OperationFailed {
				r.CancelPending = false
				st.Runs[r.ID] = r
			}
			record.Status = result
			st.Requests[rid] = record
			return true, nil
		})
		if err != nil {
			return run, ErrOutcomeUnknown
		}
		r := state.Runs[run.ID]
		if !r.Active() {
			return r, nil
		}
		return r, operationError(result)
	}
	return Run{}, ErrConflict
}

// FinalizeLostBinding is an administrative/observer callback. The caller must
// have confirmed loss of this exact binding; timeouts and 404s are not evidence.
// It closes admission and never transfers writer ownership. Tool outcome
// uncertainty survives as a final outcome rather than causing a replay.
func (s *Service) FinalizeLostBinding(ctx context.Context, key Key, harness, box Binding, toolOutcomeUnknown bool) (Workspace, error) {
	if err := key.Validate(); err != nil {
		return Workspace{}, err
	}
	st, err := s.update(ctx, key, func(st *WorkspaceState) (bool, error) {
		w := &st.Workspace
		if w.Harness != harness || w.Box != box {
			return false, ErrConflict
		}
		changed := w.Status != WorkspaceBlocked
		w.Status = WorkspaceBlocked
		op := st.Operations[w.OperationID]
		if op.Status == OperationRunning {
			op.Status, op.UpdatedAt = OperationUnknown, now()
			st.Operations[op.ID] = op
			changed = true
		}
		ids := make([]string, 0, len(st.Runs))
		for id, r := range st.Runs {
			if r.Active() {
				ids = append(ids, id)
			}
		}
		sort.Strings(ids) // deterministic order for a single atomic completion batch
		for _, id := range ids {
			r := st.Runs[id]
			r.Status = RunInterrupted
			if toolOutcomeUnknown || r.Unresolved {
				r.Status = RunOutcomeUnknown
			}
			r.Unresolved, r.CancelPending, r.LocallyFinished, r.UpdatedAt = false, false, true, now()
			r.FinishedAt, r.Outcome = r.UpdatedAt, Outcome{Code: "BINDING_LOST"}
			st.Runs[id] = r
			completeSendReceipt(st, r, OperationUnknown)
			st.appendEvent(r, "run."+string(r.Status), nil, r.UpdatedAt)
			changed = true
		}
		for id, session := range st.Sessions {
			if session.Status == SessionCreating {
				session.Status = SessionUnknown
				st.Sessions[id] = session
				changed = true
			}
		}
		return changed, nil
	})
	return st.Workspace, err
}
