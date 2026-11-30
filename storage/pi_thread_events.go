package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

func appendThreadEvents(ctx context.Context, tx pgx.Tx, w durableWorkspace, r platform.Run,
	private bool, clock time.Time, events []thread.Event) error {
	args := workspaceArgs(w.Key)
	batch := &pgx.Batch{}
	for i, event := range events {
		batch.Queue(`INSERT INTO a8s_pi_events
(tenant_id,project_id,workspace_id,id,session_id,run_id,agent_version_id,type,payload,created_at,private)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11)`,
			append(args, w.lastEventID+int64(i)+1, r.SessionID, r.ID, r.AgentVersionID,
				event.Kind, event.Payload, clock, private)...)
	}
	batch.Queue(`UPDATE a8s_pi_workspaces SET last_event_id=$4 WHERE (tenant_id,project_id,id)=($1,$2,$3)`,
		append(args, w.lastEventID+int64(len(events)))...)
	return tx.SendBatch(ctx, batch).Close()
}

func projectedThreadEvent(e thread.Event) (thread.Event, error) {
	switch e.Kind {
	case "message.delta", "message.completed", "tool.started", "tool.output", "tool.completed",
		"tool.outcome_unknown", "usage.recorded", "session.compacted":
	default:
		return e, platform.ErrInvalid
	}
	if len(e.Payload) > thread.MaxEventSize || !json.Valid(e.Payload) {
		return e, platform.ErrInvalid
	}
	// Encode valid JSONB text. Pi tool output can include a NUL or a split
	// surrogate from a provider's delta. Public fields are decoded by Connect.
	var fields map[string]any
	decoder := json.NewDecoder(bytes.NewReader(e.Payload))
	decoder.UseNumber()
	if err := decoder.Decode(&fields); err != nil || fields == nil {
		return e, platform.ErrInvalid
	}
	for name, value := range fields {
		if text, ok := value.(string); ok {
			fields[name] = strings.ReplaceAll(text, "\x00", "\ufffd")
		}
	}
	payload, err := json.Marshal(fields)
	return thread.Event{Kind: e.Kind, Payload: payload}, err
}

func (s *PIThreads) Append(ctx context.Context, claim thread.Claim, events []thread.Event) error {
	if len(events) == 0 || len(events) > 64 {
		return platform.ErrInvalid
	}
	normalized := make([]thread.Event, len(events))
	for i, event := range events {
		projected, err := projectedThreadEvent(event)
		if err != nil {
			return err
		}
		normalized[i] = projected
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, r, clock, err := lockClaim(ctx, tx, claim)
		if err != nil {
			return err
		}
		return appendThreadEvents(ctx, tx, w, r.Run, false, clock, normalized)
	})
}

func (s *PIThreads) QueryEventPage(ctx context.Context, q platform.EventQuery) ([]platform.Event, platform.WorkspaceState, error) {
	st := platform.WorkspaceState{}
	if q.Workspace.Validate() != nil || q.After > math.MaxInt64 ||
		(q.SessionID != "" && (q.RunID != "" || platform.ValidateID(q.SessionID) != nil)) ||
		(q.RunID != "" && platform.ValidateID(q.RunID) != nil) {
		return nil, st, platform.ErrInvalid
	}
	if q.Limit == 0 {
		q.Limit = 100
	}
	if q.Limit < 1 || q.Limit > 500 {
		return nil, st, platform.ErrInvalid
	}
	workspace, err := s.Workspace(ctx, q.Workspace)
	if err != nil {
		return nil, st, err
	}
	st.Workspace = workspace
	st.Sessions, st.Runs = make(map[string]platform.Session), make(map[string]platform.Run)
	args := append(workspaceArgs(q.Workspace), int64(q.After))
	const eventScope = ` WHERE (e.tenant_id,e.project_id,e.workspace_id)=($1,$2,$3) AND NOT e.private`
	filter := eventScope
	switch {
	case q.SessionID != "":
		if _, err := scanThreadSession(s.pool.QueryRow(ctx, sessionSelect+" AND id=$4",
			append(workspaceArgs(q.Workspace), q.SessionID)...), q.Workspace); err != nil {
			return nil, st, err
		}
		filter += " AND e.session_id=$5"
		args = append(args, q.SessionID)
	case q.RunID != "":
		if _, err := s.GetRun(ctx, q.Workspace, q.RunID); err != nil {
			return nil, st, err
		}
		filter += " AND e.run_id=$5"
		args = append(args, q.RunID)
	}
	if q.After > 0 {
		var present bool
		err := s.pool.QueryRow(ctx, "SELECT EXISTS (SELECT 1 FROM a8s_pi_events e"+filter+" AND e.id=$4)", args...).Scan(&present)
		if err != nil {
			return nil, st, err
		}
		if !present {
			return nil, st, platform.ErrInvalid
		}
	}
	query := `SELECT e.id,e.session_id,e.run_id,e.agent_version_id,e.type,e.payload,e.created_at,
  r.status,r.request_key,r.created_at,r.updated_at,r.started_at,r.finished_at,COALESCE(r.outcome_code,''),
  s.status,s.agent_version_id,s.created_at
FROM a8s_pi_events e
JOIN a8s_pi_runs r ON (r.tenant_id,r.project_id,r.workspace_id,r.id)=(e.tenant_id,e.project_id,e.workspace_id,e.run_id)
JOIN a8s_pi_sessions s ON (s.tenant_id,s.project_id,s.workspace_id,s.id)=(e.tenant_id,e.project_id,e.workspace_id,e.session_id)` +
		filter + fmt.Sprintf(" AND e.id>$4 ORDER BY e.id LIMIT $%d", len(args)+1)
	rows, err := s.pool.Query(ctx, query, append(args, q.Limit)...)
	if err != nil {
		return nil, st, err
	}
	defer rows.Close()
	out := make([]platform.Event, 0, q.Limit)
	for rows.Next() {
		e := platform.Event{Workspace: q.Workspace}
		r := platform.Run{Workspace: q.Workspace, Box: workspace.Box}
		s := platform.Session{Workspace: q.Workspace}
		var started, finished *time.Time
		if err := rows.Scan(&e.ID, &e.SessionID, &e.RunID, &e.AgentVersionID, &e.Type, &e.Payload, &e.CreatedAt,
			&r.Status, &r.RequestKey, &r.CreatedAt, &r.UpdatedAt, &started, &finished, &r.Outcome.Code,
			&s.Status, &s.AgentVersionID, &s.CreatedAt); err != nil {
			return nil, st, err
		}
		r.ID, r.SessionID, r.AgentVersionID = e.RunID, e.SessionID, e.AgentVersionID
		if started != nil {
			r.StartedAt = *started
		}
		if finished != nil {
			r.FinishedAt = *finished
		}
		s.ID = e.SessionID
		st.Runs[r.ID], st.Sessions[s.ID] = r, s
		out = append(out, e)
	}
	return out, st, rows.Err()
}
