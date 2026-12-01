package storage

import (
	"context"
	"encoding/json"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

// Step and chunk persistence for the v3 store. steps is an append-only dispatch
// record; step_state is the narrow mutable row; chunks are ephemeral SSE deltas
// linked to an llm step. Content (final text / tool results) lives in
// context_entries, committed on turn success — never duplicated here.

func nextStepSeq(ctx context.Context, tx pgx.Tx, turnKey int64) (int, error) {
	var seq int
	err := tx.QueryRow(ctx, `SELECT COALESCE(max(seq),0)+1 FROM a8s_pi_steps WHERE turn_key=$1`, turnKey).Scan(&seq)
	return seq, err
}

func insertV3Step(ctx context.Context, tx pgx.Tx, turnKey int64, kind, callID, messageID, toolName, executionID string,
	toolInput json.RawMessage, timeoutS int, model string, clock time.Time) (int64, error) {
	seq, err := nextStepSeq(ctx, tx, turnKey)
	if err != nil {
		return 0, err
	}
	var stepKey int64
	err = tx.QueryRow(ctx, `INSERT INTO a8s_pi_steps
(turn_key,seq,kind,call_id,message_id,tool_name,tool_input,execution_id,timeout_s,model,created_at)
VALUES ($1,$2,$3,NULLIF($4,''),NULLIF($5,''),NULLIF($6,''),$7,NULLIF($8,''),NULLIF($9,0),NULLIF($10,''),$11)
RETURNING step_key`, turnKey, seq, kind, callID, messageID, toolName, toolInput, executionID, timeoutS, model, clock).Scan(&stepKey)
	if err != nil {
		return 0, err
	}
	_, err = tx.Exec(ctx, `INSERT INTO a8s_pi_step_state (step_key,status,started_at) VALUES ($1,'pending',$2)`, stepKey, clock)
	return stepKey, err
}

// BeforeDispatch durably records a tool step BEFORE the command leaves for Box.
// This is the v3 form of the dispatch pre-commit: the step row carries the
// execution id and timeout used for recovery.
func (s *PIThreadsV3) BeforeDispatch(ctx context.Context, claim thread.ClaimV3, dispatch thread.Dispatch) error {
	if platform.ValidateID(dispatch.ID) != nil || strings.TrimSpace(dispatch.ToolCallID) == "" || len(dispatch.ToolCallID) > 2048 ||
		dispatch.TimeoutSeconds <= 0 || dispatch.TimeoutSeconds > 3600 {
		return platform.ErrInvalid
	}
	switch dispatch.Kind {
	case "execute", "file.write", "file.mkdir":
	default:
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, t, clock, err := s.lockClaimV3(ctx, tx, claim)
		if err != nil {
			return err
		}
		if t.cancelPending || t.deadline == nil || !clock.Before(*t.deadline) {
			return platform.ErrNotReady
		}
		stepKey, err := insertV3Step(ctx, tx, t.turnKey, "tool", dispatch.ToolCallID, "", dispatch.Kind, dispatch.ID, nil, dispatch.TimeoutSeconds, "", clock)
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE a8s_pi_step_state SET status='dispatched' WHERE step_key=$1`, stepKey); err != nil {
			return err
		}
		payload, _ := json.Marshal(map[string]any{"toolCallId": dispatch.ToolCallID, "executionId": dispatch.ID, "stepKey": stepKey})
		return appendV3EventsStep(ctx, tx, w, t.threadKey, t.turnKey, stepKey, clock, []thread.Event{{Kind: "tool.started", Payload: payload}})
	})
}

type v3Delta struct {
	MessageID string `json:"messageId"`
	Text      string `json:"text"`
}

func (s *PIThreadsV3) llmStepFor(ctx context.Context, tx pgx.Tx, turnKey int64, messageID string, clock time.Time) (int64, error) {
	var stepKey int64
	err := tx.QueryRow(ctx, `SELECT step_key FROM a8s_pi_steps WHERE turn_key=$1 AND kind='llm' AND message_id=$2`, turnKey, messageID).Scan(&stepKey)
	if err == nil {
		return stepKey, nil
	}
	return insertV3Step(ctx, tx, turnKey, "llm", "", messageID, "", "", nil, 0, "", clock)
}

// Append persists a batch of runtime events: SSE deltas become chunks under an
// llm step; completion events finalize step_state; everything is also recorded as
// a thin public event. Final message bodies are NOT stored here.
func (s *PIThreadsV3) Append(ctx context.Context, claim thread.ClaimV3, events []thread.Event) error {
	if len(events) == 0 || len(events) > 64 {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, t, clock, err := s.lockClaimV3(ctx, tx, claim)
		if err != nil {
			return err
		}
		for _, ev := range events {
			if len(ev.Payload) > thread.MaxEventSize {
				return platform.ErrInvalid
			}
			switch ev.Kind {
			case "message.delta":
				var d v3Delta
				if json.Unmarshal(ev.Payload, &d) != nil || platform.ValidateID(d.MessageID) != nil {
					return platform.ErrInvalid
				}
				stepKey, err := s.llmStepFor(ctx, tx, t.turnKey, d.MessageID, clock)
				if err != nil {
					return err
				}
				lastID, lastSeq, err := reserveV3Sequences(ctx, tx, w.workspaceKey, t.threadKey, 1)
				if err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `INSERT INTO a8s_pi_chunks (workspace_key,id,step_key,stream_seq,delta,created_at)
VALUES ($1,$2,$3,$4,$5,$6)`, w.workspaceKey, lastID, stepKey, lastSeq, d.Text, clock); err != nil {
					return err
				}
			case "message.completed":
				var fields struct {
					ID string `json:"id"`
				}
				if json.Unmarshal(ev.Payload, &fields) != nil || platform.ValidateID(fields.ID) != nil {
					return platform.ErrInvalid
				}
				stepKey, err := s.llmStepFor(ctx, tx, t.turnKey, fields.ID, clock)
				if err != nil {
					return err
				}
				if _, err := tx.Exec(ctx, `UPDATE a8s_pi_step_state SET status='completed', finished_at=$2 WHERE step_key=$1`, stepKey, clock); err != nil {
					return err
				}
				if err := appendV3EventsStep(ctx, tx, w, t.threadKey, t.turnKey, stepKey, clock, []thread.Event{ev}); err != nil {
					return err
				}
			case "tool.completed", "tool.outcome_unknown":
				var fields struct {
					ToolCallID string `json:"toolCallId"`
					IsError    bool   `json:"isError"`
				}
				if json.Unmarshal(ev.Payload, &fields) != nil {
					return platform.ErrInvalid
				}
				var stepKey int64
				err := tx.QueryRow(ctx, `SELECT step_key FROM a8s_pi_steps WHERE turn_key=$1 AND kind='tool' AND call_id=$2`, t.turnKey, fields.ToolCallID).Scan(&stepKey)
				if err != nil {
					return threadDBError(err)
				}
				status := "completed"
				if ev.Kind == "tool.outcome_unknown" {
					status = "outcome_unknown"
				}
				if _, err := tx.Exec(ctx, `UPDATE a8s_pi_step_state SET status=$2, is_error=$3, finished_at=$4 WHERE step_key=$1`,
					stepKey, status, fields.IsError, clock); err != nil {
					return err
				}
				if err := appendV3EventsStep(ctx, tx, w, t.threadKey, t.turnKey, stepKey, clock, []thread.Event{ev}); err != nil {
					return err
				}
			default:
				if err := appendV3EventsStep(ctx, tx, w, t.threadKey, t.turnKey, 0, clock, []thread.Event{ev}); err != nil {
					return err
				}
			}
		}
		return nil
	})
}

// PruneChunks removes one bounded batch of chunks belonging to terminal turns
// older than the expiry cutoff. It never rewinds the sequence counters.
func (s *PIThreadsV3) PruneChunks(ctx context.Context, key platform.Key) error {
	if key.Validate() != nil {
		return platform.ErrInvalid
	}
	w, err := readV3Workspace(ctx, s.pool, key, "")
	if err != nil {
		return err
	}
	_, err = s.pool.Exec(ctx, `WITH expired AS (
  SELECT c.id FROM a8s_pi_chunks c
  JOIN a8s_pi_steps st ON st.step_key=c.step_key
  JOIN a8s_pi_turns t ON t.turn_key=st.turn_key
  WHERE c.workspace_key=$1 AND t.status IN ('completed','failed','cancelled','interrupted','outcome_unknown')
    AND t.finished_at <= `+chunkExpiryCutoff+`
  ORDER BY c.id LIMIT 512 FOR UPDATE OF c SKIP LOCKED
)
DELETE FROM a8s_pi_chunks c USING expired WHERE c.workspace_key=$1 AND c.id=expired.id`, w.workspaceKey)
	return threadDBError(err)
}
