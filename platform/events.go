package platform

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"sort"
	"time"
)

const maxEventPayload = 64 << 10

// EventQuery selects all Workspace events, or a single Session or Run. After
// is exclusive and must be zero or an ID from the selected event stream.
type EventQuery struct {
	Workspace        Key
	SessionID, RunID string
	After            uint64
	Limit            int
}

// QueryEvents only reads stored events; it never contacts/wakes the runtime.
func (s *Service) QueryEvents(ctx context.Context, q EventQuery) ([]Event, error) {
	if err := q.Workspace.Validate(); err != nil {
		return nil, err
	}
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.Limit < 1 || q.Limit > 500 || (q.SessionID != "" && q.RunID != "") {
		return nil, ErrInvalid
	}
	st, err := s.store.LoadWorkspace(ctx, q.Workspace)
	if err != nil {
		return nil, err
	}
	if q.RunID != "" {
		if _, ok := st.Runs[q.RunID]; !ok {
			return nil, ErrNotFound
		}
	}
	if q.SessionID != "" {
		if _, ok := st.Sessions[q.SessionID]; !ok {
			return nil, ErrNotFound
		}
	}
	matches := func(e Event) bool {
		return (q.RunID == "" || e.RunID == q.RunID) && (q.SessionID == "" || e.SessionID == q.SessionID)
	}
	if q.After > uint64(len(st.Events)) || q.After != 0 && !matches(st.Events[q.After-1]) {
		return nil, fmt.Errorf("%w: cursor does not belong to the requested event stream", ErrInvalid)
	}
	out := make([]Event, 0, min(q.Limit, len(st.Events)-int(q.After)))
	for _, e := range st.Events[q.After:] {
		if matches(e) {
			out = append(out, e)
			if len(out) == q.Limit {
				break
			}
		}
	}
	return out, nil
}

// SyncEvents reads a bounded batch from the original Harness and atomically
// commits its cursor, events and Run projections. Concurrent polls are safe;
// they either use a fresh cursor or skip the already committed prefix.
// Hosts should schedule this without relying on a connected public subscriber.
func (s *Service) SyncEvents(ctx context.Context, key Key) (int, error) {
	if err := key.Validate(); err != nil {
		return 0, err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	base, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return 0, err
	}
	w := base.Workspace
	rt, err := s.runtime(ctx, w)
	if err != nil {
		return 0, err
	}
	entries, err := rt.Harness.Events(ctx, w.ID, base.HarnessAfter)
	if err != nil {
		return 0, ErrUnavailable
	}
	if len(entries) == 0 {
		return 0, nil
	}
	// Store IDs represent ingestion order. Do not trust HTTP array order.
	sort.Slice(entries, func(i, j int) bool { return entries[i].ID < entries[j].ID })
	for i, e := range entries {
		if e.ID != base.HarnessAfter+uint64(i)+1 || e.WorkspaceID != w.ID || e.CreatedAt.IsZero() {
			return 0, fmt.Errorf("%w: invalid Harness event sequence or workspace", ErrUnavailable)
		}
	}
	writeCtx, done := s.writeContext(ctx)
	defer done()
	count := 0
	_, err = s.update(writeCtx, key, func(st *WorkspaceState) (bool, error) {
		if st.Workspace.Harness != w.Harness || st.Workspace.Box != w.Box {
			return false, ErrConflict
		}
		count = 0
		advanced := false
		for _, e := range entries {
			if e.ID <= st.HarnessAfter {
				continue
			}
			if e.ID != st.HarnessAfter+1 {
				return false, ErrUnavailable
			}
			added, err := ingest(st, e)
			if err != nil {
				return false, err
			}
			if added {
				count++
			}
			st.HarnessAfter = e.ID
			advanced = true
		}
		return advanced, nil
	})
	if err != nil {
		return 0, err
	}
	return count, nil
}

func ingest(st *WorkspaceState, e HarnessEvent) (bool, error) {
	run, hasRun := st.Runs[e.RunID]
	if e.RunID != "" && (!hasRun || run.SessionID != e.SessionID || run.AgentVersionID != e.AgentVersionID) {
		return false, fmt.Errorf("%w: Harness event does not match its Run binding", ErrUnavailable)
	}
	_, hasSession := st.Sessions[e.SessionID]
	if e.SessionID != "" && !hasSession {
		return false, fmt.Errorf("%w: Harness event references an unknown Session", ErrUnavailable)
	}
	var payload json.RawMessage
	switch e.Type {
	case "run.accepted":
		// Already recorded before dispatch. Still resolve admission from evidence.
		if !hasRun {
			return false, ErrUnavailable
		}
		applyRunObservation(st, run, RunAccepted, time.Time{}, time.Time{}, Outcome{})
		return false, nil
	case "run.started", "run.completed", "run.failed", "run.cancelled", "run.interrupted", "run.outcome_unknown":
		if !hasRun {
			return false, ErrUnavailable
		}
		if run.LocallyFinished {
			return false, nil
		}
		status := RunStatus(e.Type[len("run."):])
		if e.Type == "run.started" {
			status = RunRunning
		}
		if status.Terminal() && run.Status.Terminal() && !run.Unresolved && run.Status != status {
			return false, ErrUnavailable
		}
		var observed struct {
			Outcome Outcome `json:"outcome"`
		}
		if len(e.Payload) > maxEventPayload || len(e.Payload) > 0 && json.Unmarshal(e.Payload, &observed) != nil {
			return false, ErrUnavailable
		}
		var started, finished time.Time
		if status == RunRunning {
			started = e.CreatedAt
		}
		if status.Terminal() {
			finished = e.CreatedAt
		}
		// An already completed projection may still be missing its start time
		// when it came from a status lookup before the journal was ingested.
		if status == RunRunning && run.Status.Terminal() && !run.Unresolved && run.StartedAt.IsZero() {
			run.StartedAt = started
			st.Runs[run.ID] = run
		} else {
			applyRunObservation(st, run, status, started, finished, observed.Outcome)
		}
		// Stable run events use the stored projection. Never store raw error text.
	case "message.delta", "message.completed", "tool.started", "tool.output", "tool.completed", "interaction.requested", "interaction.resolved", "usage.recorded":
		if !hasRun {
			return false, ErrUnavailable
		}
		payload = e.Payload
	case "agent.version_activated":
		if checkIDs(e.AgentVersionID) != nil {
			return false, ErrUnavailable
		}
		// Activation is emitted at Workspace scope after Box sync. Session
		// versions advance on admission receipts, not on historical activations.
	case "session.compacted":
		if !hasSession || checkIDs(e.AgentVersionID) != nil {
			return false, ErrUnavailable
		}
		payload = e.Payload
	default:
		// The projection is intentionally not a passthrough of Pi-native events.
		return false, nil
	}
	if hasRun && run.LocallyFinished {
		return false, nil
	}
	if len(payload) > maxEventPayload || len(payload) > 0 && !jsonObject(payload) {
		return false, fmt.Errorf("%w: invalid Harness event payload", ErrUnavailable)
	}
	st.Events = append(st.Events, Event{ID: uint64(len(st.Events)) + 1, Workspace: st.Workspace.Key, SessionID: e.SessionID, RunID: e.RunID, AgentVersionID: e.AgentVersionID, Type: e.Type, Payload: payload, CreatedAt: e.CreatedAt})
	return true, nil
}

func jsonObject(data []byte) bool {
	data = bytes.TrimSpace(data)
	return len(data) > 0 && data[0] == '{' && json.Valid(data)
}

// ReconcileExecution ingests events and checks remaining active Runs using GET
// only. A read failure never proves loss; use FinalizeLostBinding with evidence.
func (s *Service) ReconcileExecution(ctx context.Context, key Key) error {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	_, eventErr := s.SyncEvents(ctx, key)
	st, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return errors.Join(eventErr, err)
	}
	ids := make([]string, 0, len(st.Runs))
	for id, r := range st.Runs {
		if r.Active() {
			ids = append(ids, id)
		}
	}
	sort.Strings(ids)
	errs := []error{eventErr}
	for _, id := range ids {
		if ctx.Err() != nil {
			errs = append(errs, ctx.Err())
			break
		}
		_, err := s.RefreshRun(ctx, key, id)
		if err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
