package storage

import (
	"context"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

func (s *PIThreads) readNativeContext(ctx context.Context, claim *thread.Claim) error {
	if claim.ContextRevision == 0 {
		return nil
	}
	rows, err := s.pool.Query(ctx, `SELECT e.context_entry_order, e.native_entry
FROM a8s_pi_events e
JOIN a8s_pi_runs r ON (r.tenant_id,r.project_id,r.workspace_id,r.id,r.session_id)
    = (e.tenant_id,e.project_id,e.workspace_id,e.run_id,e.session_id)
WHERE (e.tenant_id,e.project_id,e.workspace_id,e.session_id)=($1,$2,$3,$4)
  AND e.private AND e.type='pi.context_entry' AND e.context_generation=$5
  AND e.context_revision <= $6 AND r.status='completed'
  AND r.committed_context_revision=e.context_revision
ORDER BY e.context_entry_order`,
		append(workspaceArgs(claim.Run.Workspace), claim.Run.SessionID, claim.ContextGeneration, claim.ContextRevision)...)
	if err != nil {
		return err
	}
	defer rows.Close()
	var next int64 = 1
	var jsonl []byte
	for rows.Next() {
		var entryOrder int64
		var content []byte
		if err := rows.Scan(&entryOrder, &content); err != nil {
			return err
		}
		if entryOrder != next || len(content) == 0 || len(content) > thread.MaxNativeRecordBytes ||
			len(jsonl)+len(content) > thread.MaxSnapshotBytes {
			return fmt.Errorf("%w: invalid persisted Pi context", platform.ErrUnavailable)
		}
		jsonl = append(jsonl, content...)
		next++
	}
	if err := rows.Err(); err != nil {
		return err
	}
	if len(jsonl) == 0 || jsonl[len(jsonl)-1] != '\n' {
		return fmt.Errorf("%w: committed Pi context is incomplete", platform.ErrUnavailable)
	}
	claim.Snapshot.JSONL = jsonl
	claim.ContextEntryCount = next - 1
	return nil
}

func appendNativeContext(ctx context.Context, tx pgx.Tx, run platform.Run, claim thread.Claim,
	next thread.Snapshot, clock time.Time) error {
	if (next.LeafID != nil && platform.ValidateID(*next.LeafID) != nil) ||
		(claim.ContextRevision > 0 && (claim.ContextGeneration == 0 || claim.ContextEntryCount == 0 || len(claim.Snapshot.JSONL) == 0)) {
		return platform.ErrInvalid
	}
	rewrite, entries, err := thread.NativeDiff(claim.Snapshot.JSONL, next.JSONL)
	if err != nil {
		return fmt.Errorf("%w: %v", platform.ErrInvalid, err)
	}
	generation, baseOrder := claim.ContextGeneration, claim.ContextEntryCount
	if rewrite {
		generation++
		baseOrder = 0
	}
	revision := claim.ContextRevision + 1
	key := run.Workspace
	args := append(workspaceArgs(key), run.SessionID, claim.ContextGeneration, claim.ContextRevision,
		generation, revision, next.LeafID, run.AgentVersionID)
	tag, err := tx.Exec(ctx, `UPDATE a8s_pi_sessions
SET context_generation=$7,context_revision=$8,context_leaf_id=$9,agent_version_id=$10
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)
  AND context_generation=$5 AND context_revision=$6`, args...)
	if err != nil {
		return err
	}
	if tag.RowsAffected() != 1 {
		return platform.ErrConflict
	}
	if len(entries) == 0 {
		return nil
	}
	lastID, lastStreamSeq, err := reserveThreadSequences(ctx, tx, key, run.SessionID, len(entries))
	if err != nil {
		return err
	}
	count, err := tx.CopyFrom(ctx, pgx.Identifier{"a8s_pi_events"},
		[]string{"tenant_id", "project_id", "workspace_id", "id", "session_id", "stream_seq",
			"run_id", "agent_version_id", "type", "created_at", "private",
			"context_generation", "context_revision", "context_entry_order", "native_entry"},
		pgx.CopyFromSlice(len(entries), func(i int) ([]any, error) {
			offset := int64(i + 1 - len(entries))
			return []any{key.Scope.TenantID, key.Scope.ProjectID, key.ID, lastID + offset, run.SessionID, lastStreamSeq + offset,
				run.ID, run.AgentVersionID, "pi.context_entry", clock, true,
				generation, revision, baseOrder + int64(i) + 1, entries[i]}, nil
		}))
	if err != nil {
		return err
	}
	if count != int64(len(entries)) {
		return platform.ErrUnavailable
	}
	return nil
}
