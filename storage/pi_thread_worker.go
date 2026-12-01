package storage

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

const piRunCleanupGrace = time.Minute

func (s *PIThreads) Claim(ctx context.Context, key platform.Key, workerID string, lease, runTimeout time.Duration) (claim thread.Claim, err error) {
	if key.Validate() != nil || platform.ValidateID(workerID) != nil || lease < time.Millisecond || runTimeout < time.Millisecond {
		return claim, platform.ErrInvalid
	}
	err = s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readDurableWorkspace(ctx, tx, key, " FOR UPDATE OF w SKIP LOCKED")
		if err != nil {
			return err
		}
		if !w.ready() || w.occupiedRunID != "" {
			return platform.ErrNotFound
		}
		args := workspaceArgs(key)
		r, err := scanDurableRun(tx.QueryRow(ctx, runSelect+`
AND status='accepted' AND worker_id IS NULL ORDER BY created_at,id LIMIT 1`, args...), key)
		if err != nil {
			return err
		}
		if r.AgentVersionID != w.AvailableVersionID {
			return platform.ErrNotReady
		}
		claim = thread.Claim{Run: r.Run, WorkerID: workerID, Epoch: w.epoch + 1}
		claim.Run.Box = w.Box
		claim.Text = r.text
		if err := tx.QueryRow(ctx, `SELECT context_generation, context_revision FROM a8s_pi_sessions
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)`, append(args, r.SessionID)...).
			Scan(&claim.ContextGeneration, &claim.ContextRevision); err != nil {
			return err
		}
		leaseMillis := min(lease.Milliseconds(), runTimeout.Milliseconds()+piRunCleanupGrace.Milliseconds())
		if err := tx.QueryRow(ctx, `UPDATE a8s_pi_runs
SET status='running', worker_id=$5, execution_epoch=$6, started_at=statement_timestamp(), updated_at=statement_timestamp(),
    lease_until=statement_timestamp()+$7::bigint*interval '1 millisecond',
    deadline_at=statement_timestamp()+$8::bigint*interval '1 millisecond'
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4) RETURNING started_at`,
			append(args, r.ID, claim.WorkerID, claim.Epoch, leaseMillis, runTimeout.Milliseconds())...).
			Scan(&claim.Run.StartedAt); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET occupied_run_id=$4,execution_epoch=$5
WHERE (tenant_id,project_id,id)=($1,$2,$3)`, append(args, r.ID, claim.Epoch)...); err != nil {
			return err
		}
		claim.Run.Status, claim.Run.UpdatedAt = platform.RunRunning, claim.Run.StartedAt
		return appendThreadEvents(ctx, tx, w, claim.Run, false, claim.Run.StartedAt, []thread.Event{{Kind: "run.started"}})
	})
	return claim, err
}

// Prepare performs the potentially large read after claiming and outside the
// Workspace lock. The Worker starts heartbeats before it reads the context.
func (s *PIThreads) Prepare(ctx context.Context, claim thread.Claim) (thread.Claim, error) {
	k := claim.Run.Workspace
	queryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var agentID string
	err := s.pool.QueryRow(queryCtx, `SELECT w.agent_id,s.context_leaf_id
FROM a8s_pi_workspaces w
JOIN a8s_pi_runs r ON (r.tenant_id,r.project_id,r.workspace_id,r.id)=(w.tenant_id,w.project_id,w.id,w.occupied_run_id)
JOIN a8s_pi_sessions s ON (s.tenant_id,s.project_id,s.workspace_id,s.id)=(r.tenant_id,r.project_id,r.workspace_id,r.session_id)
WHERE (w.tenant_id,w.project_id,w.id)=($1,$2,$3) AND w.durable AND r.id=$4 AND r.worker_id=$5
AND r.execution_epoch=$6 AND w.execution_epoch=$6 AND r.status='running'
AND r.lease_until>clock_timestamp() AND r.deadline_at>clock_timestamp() AND NOT r.cancel_pending
AND s.context_revision=$7 AND s.context_generation=$8`,
		append(workspaceArgs(k), claim.Run.ID, claim.WorkerID, claim.Epoch, claim.ContextRevision, claim.ContextGeneration)...).
		Scan(&agentID, &claim.Snapshot.LeafID)
	if errors.Is(err, pgx.ErrNoRows) {
		return claim, thread.ErrLeaseLost
	}
	if err != nil {
		return claim, err
	}
	if err := s.readNativeContext(queryCtx, &claim); err != nil {
		return claim, err
	}
	claim.Version, err = readPinnedVersion(queryCtx, s.pool, platform.Key{Scope: k.Scope, ID: agentID}, claim.Run.AgentVersionID)
	if err != nil {
		return claim, err
	}
	claim.RecoveryNote, err = s.recoveryNote(queryCtx, claim)
	return claim, err
}

func (s *PIThreads) recoveryNote(ctx context.Context, claim thread.Claim) (string, error) {
	args := append(workspaceArgs(claim.Run.Workspace), claim.Run.SessionID, claim.Run.ID, claim.ContextRevision)
	var oldID, input, status string
	err := s.pool.QueryRow(ctx, `SELECT r.id,left(r.input_text,1024),r.status FROM a8s_pi_runs r
WHERE (r.tenant_id,r.project_id,r.workspace_id,r.session_id)=($1,$2,$3,$4) AND r.id<>$5
AND r.started_at>COALESCE((
  SELECT max(committed.started_at) FROM a8s_pi_runs committed
  WHERE (committed.tenant_id,committed.project_id,committed.workspace_id,committed.session_id)=($1,$2,$3,$4)
  AND committed.committed_context_revision=$6
), '-infinity'::timestamptz)
AND r.committed_context_revision IS NULL
AND (r.status='outcome_unknown' OR EXISTS (
  SELECT 1 FROM a8s_pi_events e
  WHERE (e.tenant_id,e.project_id,e.workspace_id,e.run_id)=(r.tenant_id,r.project_id,r.workspace_id,r.id)
  AND e.type='box.dispatch'
))
ORDER BY r.started_at DESC,r.id DESC LIMIT 1`, args...).Scan(&oldID, &input, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	rows, err := s.pool.Query(ctx, `SELECT type,left(COALESCE(payload->>'toolCallId',''),128),
left(COALESCE(payload->>'id',payload->>'executionId',''),128),
left(COALESCE(payload->>'kind',payload->>'toolName',''),128),COALESCE(payload->>'isError','')
FROM a8s_pi_events WHERE (tenant_id,project_id,workspace_id,run_id)=($1,$2,$3,$4)
AND type IN ('box.dispatch','tool.completed','tool.outcome_unknown') ORDER BY id DESC LIMIT 24`,
		append(workspaceArgs(claim.Run.Workspace), oldID)...)
	if err != nil {
		return "", err
	}
	defer rows.Close()
	type observation struct {
		Event, ToolCall, OperationID, Tool, Error string
	}
	var observed []observation
	for rows.Next() {
		entry := observation{}
		if err := rows.Scan(&entry.Event, &entry.ToolCall, &entry.OperationID, &entry.Tool, &entry.Error); err != nil {
			return "", err
		}
		observed = append(observed, entry)
	}
	if err := rows.Err(); err != nil {
		return "", err
	}
	uncertain := status == string(platform.RunOutcomeUnknown)
	if len(observed) == 0 && !uncertain {
		return "", nil
	}
	goal, _ := json.Marshal(input)
	receipts, _ := json.Marshal(observed)
	note := fmt.Sprintf("The previous Run, %s, ended as %s before committing Pi context. Its user input (quoted data) was %s. "+
		"Recent tool observations, newest first: %s. Box dispatch records are intents. "+
		"Tool completion records describe what Pi observed.",
		oldID, status, goal, receipts)
	if uncertain {
		note += " One or more execution outcomes are unknown."
	}
	return note + " Inspect current Workspace files and verify any relevant receipts before taking further action. Do not automatically replay previous tools or input.", nil
}

func (r durableRun) cleanupDeadline() time.Time {
	// For a running Run, updated_at records the first cancellation when cancel_pending is set.
	start := r.UpdatedAt
	if r.deadline != nil && (!r.CancelPending || r.deadline.Before(start)) {
		start = *r.deadline
	}
	return start.Add(piRunCleanupGrace)
}

func lockClaim(ctx context.Context, tx pgx.Tx, claim thread.Claim) (durableWorkspace, durableRun, time.Time, error) {
	k := claim.Run.Workspace
	w, err := readDurableWorkspace(ctx, tx, k, " FOR UPDATE OF w")
	var r durableRun
	var clock time.Time
	if err != nil {
		return w, r, clock, err
	}
	if w.occupiedRunID != claim.Run.ID || w.epoch != claim.Epoch || !w.ready() {
		return w, r, clock, thread.ErrLeaseLost
	}
	r, err = scanDurableRun(tx.QueryRow(ctx, runSelect+" AND id=$4", append(workspaceArgs(k), claim.Run.ID)...), k)
	if err != nil {
		return w, r, clock, err
	}
	if r.Status != platform.RunRunning || r.epoch != claim.Epoch || r.worker != claim.WorkerID || r.leaseUntil == nil {
		return w, r, clock, thread.ErrLeaseLost
	}
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&clock); err != nil {
		return w, r, clock, err
	}
	if !clock.Before(*r.leaseUntil) || !clock.Before(r.cleanupDeadline()) {
		return w, r, clock, thread.ErrLeaseLost
	}
	return w, r, clock, nil
}

func (s *PIThreads) Renew(ctx context.Context, claim thread.Claim, lease time.Duration) (requested bool, err error) {
	if lease < time.Millisecond {
		return false, platform.ErrInvalid
	}
	err = s.transaction(ctx, func(tx pgx.Tx) error {
		w, r, clock, err := lockClaim(ctx, tx, claim)
		if err != nil {
			return err
		}
		requested = r.CancelPending || r.deadline == nil || !clock.Before(*r.deadline)
		leaseUntil := clock.Add(lease)
		if cutoff := r.cleanupDeadline(); cutoff.Before(leaseUntil) {
			leaseUntil = cutoff
		}
		_, err = tx.Exec(ctx, `UPDATE a8s_pi_runs SET lease_until=$5
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)`,
			append(workspaceArgs(w.Key), r.ID, leaseUntil)...)
		return err
	})
	return requested, err
}

func (s *PIThreads) BeforeDispatch(ctx context.Context, claim thread.Claim, dispatch thread.Dispatch) error {
	if platform.ValidateID(dispatch.ID) != nil || strings.TrimSpace(dispatch.ToolCallID) == "" || len(dispatch.ToolCallID) > 2048 ||
		dispatch.TimeoutSeconds <= 0 || dispatch.TimeoutSeconds > 3600 {
		return platform.ErrInvalid
	}
	switch dispatch.Kind {
	case "execute", "file.write", "file.mkdir":
	default:
		return platform.ErrInvalid
	}
	payload, err := json.Marshal(dispatch)
	if err != nil {
		return err
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, r, clock, err := lockClaim(ctx, tx, claim)
		if err != nil {
			return err
		}
		if r.CancelPending || r.deadline == nil || !clock.Before(*r.deadline) {
			return platform.ErrNotReady
		}
		return appendThreadEvents(ctx, tx, w, r.Run, true, clock, []thread.Event{{Kind: "box.dispatch", Payload: payload}})
	})
}

func (s *PIThreads) CancelRun(ctx context.Context, req platform.CancelRunRequest) (result platform.Run, err error) {
	if req.Workspace.Validate() != nil || platform.ValidateID(req.RunID) != nil || platform.ValidateRequestKey(req.RequestKey) != nil {
		return result, platform.ErrInvalid
	}
	err = s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readDurableWorkspace(ctx, tx, req.Workspace, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		args := append(workspaceArgs(w.Key), req.RunID)
		r, err := scanDurableRun(tx.QueryRow(ctx, runSelect+" AND id=$4", args...), w.Key)
		if err != nil {
			return err
		}
		r.Box = w.Box
		result = r.Run
		switch r.Status {
		case platform.RunAccepted:
			var clock time.Time
			if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&clock); err != nil {
				return err
			}
			result, err = finishThreadRun(ctx, tx, w, r.Run, platform.RunCancelled, "CANCEL_REQUESTED", true, nil, clock)
			return err
		case platform.RunRunning:
			if !r.CancelPending {
				result.CancelPending = true
				return tx.QueryRow(ctx, `UPDATE a8s_pi_runs
SET cancel_pending=true, updated_at=statement_timestamp(),
    lease_until=CASE WHEN lease_until IS NOT NULL THEN
        LEAST(lease_until, LEAST(deadline_at, statement_timestamp())+$5::bigint*interval '1 millisecond') END
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4) RETURNING updated_at`,
					append(args, piRunCleanupGrace.Milliseconds())...).Scan(&result.UpdatedAt)
			}
		}
		return nil
	})
	return result, err
}

// Finish advances Pi context only for a completed Run. A cancelled/failed
// clean execution can release the Workspace without advancing the Thread.
func (s *PIThreads) Finish(ctx context.Context, claim thread.Claim, result thread.Result) error {
	if !result.Status.Terminal() || !result.Quiescent && result.Status != platform.RunOutcomeUnknown ||
		(result.Code != "" && platform.ValidateID(result.Code) != nil) {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, r, clock, err := lockClaim(ctx, tx, claim)
		if err != nil {
			return err
		}
		status, code := result.Status, result.Code
		if status != platform.RunOutcomeUnknown {
			switch {
			case r.CancelPending:
				status, code = platform.RunCancelled, "CANCEL_REQUESTED"
			case r.deadline == nil || !clock.Before(*r.deadline):
				status, code = platform.RunInterrupted, "RUN_TIMEOUT"
			}
		}
		var revision *int64
		if status == platform.RunCompleted {
			if err := appendNativeContext(ctx, tx, r.Run, claim, result.Snapshot, clock); err != nil {
				return err
			}
			next := claim.ContextRevision + 1
			revision = &next
		}
		_, err = finishThreadRun(ctx, tx, w, r.Run, status, code, result.Quiescent, revision, clock)
		return err
	})
}

func finishThreadRun(ctx context.Context, tx pgx.Tx, w durableWorkspace, run platform.Run, status platform.RunStatus,
	code string, quiescent bool, contextRevision *int64, clock time.Time) (platform.Run, error) {
	run.Status, run.Outcome.Code = status, code
	run.UpdatedAt, run.FinishedAt = clock, clock
	run.Unresolved, run.CancelPending, run.LocallyFinished = !quiescent, false, quiescent
	args := workspaceArgs(w.Key)
	_, err := tx.Exec(ctx, `UPDATE a8s_pi_runs SET status=$5,unresolved=$6,cancel_pending=false,locally_finished=$7,
updated_at=$8,finished_at=$8,outcome_code=$9,lease_until=NULL,committed_context_revision=$10
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)`, append(args, run.ID, run.Status, run.Unresolved,
		run.LocallyFinished, clock, code, contextRevision)...)
	if err != nil {
		return run, err
	}
	if w.occupiedRunID == run.ID {
		if quiescent {
			_, err = tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET occupied_run_id=NULL
WHERE (tenant_id,project_id,id)=($1,$2,$3)`, args...)
		} else {
			_, err = tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET status='blocked'
WHERE (tenant_id,project_id,id)=($1,$2,$3)`, args...)
		}
		if err != nil {
			return run, err
		}
	}
	return run, appendThreadEvents(ctx, tx, w, run, false, clock, []thread.Event{{Kind: "run." + string(status)}})
}

func (s *PIThreads) Completed(ctx context.Context, claim thread.Claim, result thread.Result) (bool, error) {
	k := claim.Run.Workspace
	r, err := scanDurableRun(s.pool.QueryRow(ctx, runSelect+" AND id=$4", append(workspaceArgs(k), claim.Run.ID)...), k)
	if err != nil {
		return false, err
	}
	if r.worker != claim.WorkerID || r.epoch != claim.Epoch || r.Outcome.Code == "LEASE_EXPIRED" {
		return false, thread.ErrLeaseLost
	}
	if !r.Status.Terminal() {
		return false, nil
	}
	cancelled := r.Status == platform.RunCancelled && r.Outcome.Code == "CANCEL_REQUESTED"
	timedOut := r.Status == platform.RunInterrupted && r.Outcome.Code == "RUN_TIMEOUT"
	if r.Status != result.Status && !cancelled && !timedOut {
		return false, platform.ErrConflict
	}
	if r.Status == platform.RunCompleted &&
		(r.committedContextRevision == nil || *r.committedContextRevision != claim.ContextRevision+1) {
		return false, platform.ErrConflict
	}
	return true, nil
}

func (s *PIThreads) Expire(ctx context.Context, key platform.Key) error {
	if key.Validate() != nil {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readDurableWorkspace(ctx, tx, key, " FOR UPDATE OF w SKIP LOCKED")
		if errors.Is(err, platform.ErrNotFound) {
			return nil
		}
		if err != nil || w.occupiedRunID == "" || w.Status == platform.WorkspaceBlocked {
			return err
		}
		// Also enforce the cutoff for leases written by an older Worker.
		run, err := scanDurableRun(tx.QueryRow(ctx, runSelect+`
AND id=$4 AND status='running' AND LEAST(lease_until,
    LEAST(COALESCE(deadline_at, updated_at), CASE WHEN cancel_pending THEN updated_at END)
        +$5::bigint*interval '1 millisecond') <= clock_timestamp()`,
			append(workspaceArgs(key), w.occupiedRunID, piRunCleanupGrace.Milliseconds())...), key)
		if errors.Is(err, platform.ErrNotFound) {
			return nil
		}
		if err != nil {
			return err
		}
		var clock time.Time
		if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&clock); err != nil {
			return err
		}
		_, err = finishThreadRun(ctx, tx, w, run.Run, platform.RunOutcomeUnknown, "LEASE_EXPIRED", false, nil, clock)
		return err
	})
}

// ConfirmIsolation is an operator action. The caller must have trusted proof
// that the old executor is stopped/isolated and accepted Box writes cannot
// continue. The evidence is private, and release preserves the unknown outcome.
func (s *PIThreads) ConfirmIsolation(ctx context.Context, key platform.Key, runID, evidence string) error {
	if key.Validate() != nil || platform.ValidateID(runID) != nil ||
		strings.TrimSpace(evidence) == "" || len(evidence) > 4096 || strings.ContainsRune(evidence, 0) {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readDurableWorkspace(ctx, tx, key, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		if w.occupiedRunID != runID || w.Status != platform.WorkspaceBlocked {
			return platform.ErrConflict
		}
		args := workspaceArgs(key)
		tag, err := tx.Exec(ctx, `UPDATE a8s_pi_runs SET unresolved=false,locally_finished=true,isolation_evidence=$5,updated_at=clock_timestamp()
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4) AND status='outcome_unknown' AND unresolved`,
			append(args, runID, evidence)...)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return platform.ErrConflict
		}
		_, err = tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET occupied_run_id=NULL,status='ready'
WHERE (tenant_id,project_id,id)=($1,$2,$3)`, args...)
		return err
	})
}
