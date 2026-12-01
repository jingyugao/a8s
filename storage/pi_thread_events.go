package storage

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

const chunkExpiryCutoff = `statement_timestamp() - interval '10 minutes'`

// reserveThreadSequences is called with the Workspace row locked. Both
// counters advance in the same transaction as the records using the range.
func reserveThreadSequences(ctx context.Context, tx pgx.Tx, key platform.Key, sessionID string, count int) (lastWorkspaceID, lastStreamSeq int64, err error) {
	if count <= 0 {
		return 0, 0, platform.ErrInvalid
	}
	err = tx.QueryRow(ctx, `WITH workspace AS (
  UPDATE a8s_pi_workspaces SET last_event_id=last_event_id+$5::bigint
  WHERE (tenant_id,project_id,id)=($1,$2,$3) AND durable
  RETURNING last_event_id
)
UPDATE a8s_pi_sessions s SET last_stream_seq=s.last_stream_seq+$5::bigint
FROM workspace
WHERE (s.tenant_id,s.project_id,s.workspace_id,s.id)=($1,$2,$3,$4)
RETURNING workspace.last_event_id,s.last_stream_seq`, append(workspaceArgs(key), sessionID, int64(count))...).
		Scan(&lastWorkspaceID, &lastStreamSeq)
	return lastWorkspaceID, lastStreamSeq, err
}

type threadEventFields struct {
	ID         string `json:"id"`
	MessageID  string `json:"messageId"`
	CallID     string `json:"callId"`
	ToolCallID string `json:"toolCallId"`
	Text       string `json:"text"`
}

func readThreadEventFields(event thread.Event) (threadEventFields, error) {
	var fields threadEventFields
	if len(event.Payload) != 0 && json.Unmarshal(event.Payload, &fields) != nil {
		return fields, platform.ErrInvalid
	}
	if event.Kind == "message.completed" && fields.ID != "" {
		// Use the same message identity as the public Connect projection.
		fields.MessageID = fields.ID
	}
	if fields.ToolCallID != "" {
		fields.CallID = fields.ToolCallID
	}
	if (event.Kind == "message.delta" || fields.MessageID != "") && platform.ValidateID(fields.MessageID) != nil {
		return fields, platform.ErrInvalid
	}
	return fields, nil
}

func appendThreadEvents(ctx context.Context, tx pgx.Tx, w durableWorkspace, r platform.Run,
	private bool, clock time.Time, events []thread.Event) error {
	lastID, lastSeq, err := reserveThreadSequences(ctx, tx, w.Key, r.SessionID, len(events))
	if err != nil {
		return err
	}
	args := workspaceArgs(w.Key)
	batch := &pgx.Batch{}
	for i, event := range events {
		fields, err := readThreadEventFields(event)
		if err != nil {
			return err
		}
		back := int64(len(events) - 1 - i)
		id, seq := lastID-back, lastSeq-back
		if event.Kind == "message.delta" && !private {
			batch.Queue(`INSERT INTO a8s_pi_event_chunks
(tenant_id,project_id,workspace_id,id,session_id,stream_seq,run_id,message_id,delta,created_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10)`,
				append(args, id, r.SessionID, seq, r.ID, fields.MessageID, fields.Text, clock)...)
			continue
		}
		batch.Queue(`INSERT INTO a8s_pi_events
(tenant_id,project_id,workspace_id,id,session_id,stream_seq,run_id,agent_version_id,type,payload,created_at,private,message_id,call_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8,$9,$10,$11,$12,NULLIF($13,''),NULLIF($14,''))`,
			append(args, id, r.SessionID, seq, r.ID, r.AgentVersionID, event.Kind, event.Payload, clock, private,
				fields.MessageID, fields.CallID)...)
	}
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
	w, err := readDurableWorkspace(ctx, s.pool, q.Workspace, "")
	if err != nil {
		return nil, st, err
	}
	st.Workspace = w.Workspace
	st.Sessions, st.Runs = make(map[string]platform.Session), make(map[string]platform.Run)
	if err := s.validateEventCursor(ctx, w.lastEventID, q); err != nil {
		return nil, st, err
	}
	args := append(workspaceArgs(q.Workspace), int64(q.After))
	const eventScope = ` WHERE (e.tenant_id,e.project_id,e.workspace_id)=($1,$2,$3) AND e.id>$4`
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
	// Bound both index scans before merging. Chunk visibility is decided in
	// the same statement snapshot as the final messages and Run statuses.
	endPage := fmt.Sprintf(" ORDER BY e.id LIMIT $%d", len(args)+1)
	query := `WITH page AS (
  SELECT * FROM (
    (SELECT e.id,e.session_id,e.run_id,e.agent_version_id,e.type,e.payload,e.created_at
     FROM a8s_pi_events e` + filter + ` AND NOT e.private` + endPage + `)
    UNION ALL
    (SELECT e.id,e.session_id,e.run_id,owner.agent_version_id,'message.delta'::text,
       jsonb_build_object('messageId',e.message_id,'text',e.delta),e.created_at
     FROM a8s_pi_event_chunks e
     JOIN a8s_pi_runs owner
       ON (owner.tenant_id,owner.project_id,owner.workspace_id,owner.id)
         =(e.tenant_id,e.project_id,e.workspace_id,e.run_id)` + filter + `
       AND (owner.finished_at IS NULL OR owner.finished_at > ` + chunkExpiryCutoff + `)
       AND NOT EXISTS (
         SELECT 1 FROM a8s_pi_events f
         WHERE (f.tenant_id,f.project_id,f.workspace_id,f.session_id,f.run_id,f.message_id)
           =(e.tenant_id,e.project_id,e.workspace_id,e.session_id,e.run_id,e.message_id)
           AND f.type='message.completed' AND NOT f.private
       )` + endPage + `)
  ) e` + endPage + `
)
SELECT e.id,e.session_id,e.run_id,e.agent_version_id,e.type,e.payload,e.created_at,
  r.status,r.request_key,r.created_at,r.updated_at,r.started_at,r.finished_at,COALESCE(r.outcome_code,''),
  s.status,s.agent_version_id,s.created_at
FROM page e
JOIN a8s_pi_runs r ON (r.tenant_id,r.project_id,r.workspace_id,r.id)=($1,$2,$3,e.run_id)
JOIN a8s_pi_sessions s ON (s.tenant_id,s.project_id,s.workspace_id,s.id)=($1,$2,$3,e.session_id)
ORDER BY e.id`
	rows, err := s.pool.Query(ctx, query, append(args, q.Limit)...)
	if err != nil {
		return nil, st, err
	}
	defer rows.Close()
	out := make([]platform.Event, 0, q.Limit)
	for rows.Next() {
		e := platform.Event{Workspace: q.Workspace}
		r := platform.Run{Workspace: q.Workspace, Box: w.Box}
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

func (s *PIThreads) validateEventCursor(ctx context.Context, lastEventID int64, q platform.EventQuery) error {
	if q.After == 0 {
		return nil
	}
	if int64(q.After) > lastEventID {
		return platform.ErrInvalid
	}
	var sessionID, runID string
	var private bool
	err := s.pool.QueryRow(ctx, `SELECT COALESCE(session_id,''),COALESCE(run_id,''),private
FROM a8s_pi_events WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)
UNION ALL
SELECT session_id,run_id,false FROM a8s_pi_event_chunks
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)`,
		append(workspaceArgs(q.Workspace), int64(q.After))...).Scan(&sessionID, &runID, &private)
	if errors.Is(err, pgx.ErrNoRows) {
		// Missing allocated positions are pruned chunks. Connect already
		// authenticated its cursor's scope and target with its signing key.
		return nil
	}
	if err != nil {
		return threadDBError(err)
	}
	if private || q.SessionID != "" && q.SessionID != sessionID || q.RunID != "" && q.RunID != runID {
		return platform.ErrInvalid
	}
	return nil
}

// PruneChunks removes one bounded batch of expired terminal Run chunks. It
// does not lock the Workspace or rewind either of its sequence counters.
func (s *PIThreads) PruneChunks(ctx context.Context, key platform.Key) error {
	if key.Validate() != nil {
		return platform.ErrInvalid
	}
	_, err := s.pool.Exec(ctx, `WITH expired AS (
  SELECT c.id
  FROM a8s_pi_event_chunks c
  JOIN a8s_pi_runs r ON (r.tenant_id,r.project_id,r.workspace_id,r.id)=(c.tenant_id,c.project_id,c.workspace_id,c.run_id)
  WHERE (c.tenant_id,c.project_id,c.workspace_id)=($1,$2,$3)
    AND r.status IN ('completed','failed','cancelled','interrupted','outcome_unknown')
    AND r.finished_at <= `+chunkExpiryCutoff+`
  ORDER BY c.id LIMIT 512 FOR UPDATE OF c SKIP LOCKED
)
DELETE FROM a8s_pi_event_chunks c USING expired
WHERE (c.tenant_id,c.project_id,c.workspace_id,c.id)=($1,$2,$3,expired.id)`, workspaceArgs(key)...)
	return threadDBError(err)
}
