package storage

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

// PIThreadsV3 is the structured-context durable store (schema pi_threads_v3.sql).
// Context is an immutable append-only message tree; Pi input is rebuilt from it
// by the runtime adapter. Recovery uses the structured commit boundary: a turn's
// entries are committed only on success, so a failed turn never enters the tree.
type PIThreadsV3 struct{ pool *pgxpool.Pool }

var _ thread.StoreV3 = (*PIThreadsV3)(nil)

func NewPIThreadsV3(pool *pgxpool.Pool) (*PIThreadsV3, error) {
	if pool == nil {
		return nil, errors.New("Pi Thread V3 PostgreSQL pool is required")
	}
	return &PIThreadsV3{pool: pool}, nil
}

func (s *PIThreadsV3) transaction(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("%w: open Pi Thread V3 transaction", platform.ErrUnavailable)
	}
	defer func() {
		rollback, cancel := context.WithTimeout(context.WithoutCancel(ctx), 3*time.Second)
		defer cancel()
		_ = tx.Rollback(rollback)
	}()
	if err := fn(tx); err != nil {
		return threadDBError(err)
	}
	if err := tx.Commit(ctx); err != nil {
		if errors.Is(err, pgx.ErrTxCommitRollback) {
			return platform.ErrUnavailable
		}
		return fmt.Errorf("%w: commit Pi Thread V3 transaction", platform.ErrOutcomeUnknown)
	}
	return nil
}

func digestTextV3(text string) string {
	sum := sha256.Sum256([]byte(text))
	return hex.EncodeToString(sum[:])
}

// --- workspace reads -------------------------------------------------------

type v3Workspace struct {
	workspaceKey                int64
	agentID, availableVersionID string
	status                      platform.WorkspaceStatus
	desiredState                platform.DesiredState
	boxPower                    platform.BoxPower
	versionUncertain            bool
	occupiedTurnKey             int64
	epoch                       int64
	box                         platform.Binding
}

func (w v3Workspace) ready() bool {
	return w.status == platform.WorkspaceReady && w.desiredState == platform.Online &&
		w.boxPower == platform.BoxAwake && !w.versionUncertain
}

const v3WorkspaceSelect = `SELECT w.workspace_key, w.agent_id, COALESCE(w.available_version_id,''),
	w.status, w.desired_state, w.box_power, w.version_uncertain, COALESCE(w.occupied_turn_key,0), w.execution_epoch,
	b.id, b.endpoint, b.epoch
FROM a8s_pi_workspaces w JOIN a8s_pi_bindings b
	ON b.workspace_key = w.workspace_key AND b.kind='box'
WHERE (w.tenant_id,w.project_id,w.id)=($1,$2,$3) AND w.durable`

func readV3Workspace(ctx context.Context, db queryer, key platform.Key, lock string) (v3Workspace, error) {
	var w v3Workspace
	err := db.QueryRow(ctx, v3WorkspaceSelect+lock, key.Scope.TenantID, key.Scope.ProjectID, key.ID).Scan(
		&w.workspaceKey, &w.agentID, &w.availableVersionID, &w.status, &w.desiredState, &w.boxPower,
		&w.versionUncertain, &w.occupiedTurnKey, &w.epoch, &w.box.ID, &w.box.Endpoint, &w.box.Epoch)
	return w, threadDBError(err)
}

// --- registration ----------------------------------------------------------

func (s *PIThreadsV3) Register(ctx context.Context, r thread.Registration) error {
	w, v := r.Workspace, r.Version
	if w.Key.Validate() != nil || w.Box.Validate() != nil || v.Validate() != nil ||
		v.Agent != (platform.Key{Scope: w.Scope, ID: w.AgentID}) || v.ID != w.AvailableVersionID {
		return platform.ErrInvalid
	}
	endpoint, _ := platform.CanonicalEndpoint(w.Box.Endpoint)
	sandbox := struct {
		ServiceKind string            `json:"serviceKind"`
		Image       string            `json:"image"`
		Resources   map[string]string `json:"resources,omitempty"`
	}{v.Sandbox.ServiceKind, v.Sandbox.Image, v.Sandbox.Resources}
	sandboxJSON, err := json.Marshal(sandbox)
	if err != nil {
		return err
	}
	t, p := w.Scope.TenantID, w.Scope.ProjectID
	return s.transaction(ctx, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `INSERT INTO a8s_pi_agents (tenant_id,project_id,id,name,revision,desired_version_id)
VALUES ($1,$2,$3,$3,1,$4) ON CONFLICT (tenant_id,project_id,id) DO NOTHING`, t, p, w.AgentID, v.ID); err != nil {
			return err
		}
		var selected string
		if err := tx.QueryRow(ctx, `SELECT desired_version_id FROM a8s_pi_agents
WHERE (tenant_id,project_id,id)=($1,$2,$3) FOR UPDATE`, t, p, w.AgentID).Scan(&selected); err != nil {
			return err
		}
		if selected != v.ID {
			return platform.ErrConflict
		}
		if _, err := tx.Exec(ctx, `INSERT INTO a8s_pi_agent_versions
(tenant_id,project_id,agent_id,id,package_ref,package_digest,manifest_digest,sandbox,model_policy_ref,created_at)
VALUES ($1,$2,$3,$4,$5,$6,$7,$8::jsonb,$9,clock_timestamp()) ON CONFLICT DO NOTHING`,
			t, p, w.AgentID, v.ID, v.PackageRef, v.PackageDigest, v.ManifestDigest, string(sandboxJSON), v.ModelPolicyRef); err != nil {
			return err
		}
		stored, err := readPinnedVersion(ctx, tx, v.Agent, v.ID)
		if err != nil {
			return err
		}
		if stored.PackageRef != v.PackageRef || stored.PackageDigest != v.PackageDigest || stored.ManifestDigest != v.ManifestDigest ||
			stored.ModelPolicyRef != v.ModelPolicyRef || stored.Sandbox.ServiceKind != v.Sandbox.ServiceKind ||
			stored.Sandbox.Image != v.Sandbox.Image {
			return platform.ErrConflict
		}
		var wk int64
		err = tx.QueryRow(ctx, `INSERT INTO a8s_pi_workspaces
(tenant_id,project_id,id,agent_id,revision,service_kind,version_policy,desired_version_id,available_version_id,box_version_id,desired_state,status,durable)
VALUES ($1,$2,$3,$4,1,'pod','fixed',$5,$5,$5,'online','ready',true)
ON CONFLICT (tenant_id,project_id,id) DO NOTHING RETURNING workspace_key`, t, p, w.ID, w.AgentID, v.ID).Scan(&wk)
		if errors.Is(err, pgx.ErrNoRows) {
			old, err := readV3Workspace(ctx, tx, w.Key, " FOR UPDATE OF w")
			if err != nil {
				return err
			}
			if old.agentID != w.AgentID || old.availableVersionID != v.ID || old.box != w.Box {
				return platform.ErrConflict
			}
			return nil
		}
		if err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO a8s_pi_bindings (workspace_key,kind,id,endpoint,epoch)
VALUES ($1,'box',$2,$3,$4)`, wk, w.Box.ID, endpoint, w.Box.Epoch); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO a8s_pi_workspace_seq (workspace_key) VALUES ($1)`, wk)
		return err
	})
}

// --- thread creation -------------------------------------------------------

func (s *PIThreadsV3) CreateSession(ctx context.Context, req platform.CreateSessionRequest) (platform.Session, error) {
	var session platform.Session
	if req.Workspace.Validate() != nil || platform.ValidateRequestKey(req.RequestKey) != nil ||
		(req.SessionID != "" && platform.ValidateID(req.SessionID) != nil) {
		return session, platform.ErrInvalid
	}
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readV3Workspace(ctx, tx, req.Workspace, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		hash := digestTextV3(req.SessionID)
		var previousID, fingerprint string
		err = tx.QueryRow(ctx, `SELECT resource_id,fingerprint FROM a8s_pi_workspace_requests
WHERE workspace_key=$1 AND kind='create_session' AND owner_id='' AND request_key=$2`, w.workspaceKey, req.RequestKey).Scan(&previousID, &fingerprint)
		if err == nil {
			if fingerprint != hash {
				return platform.ErrConflict
			}
			return scanV3Session(tx.QueryRow(ctx, `SELECT id,agent_version_id,status,created_at FROM a8s_pi_threads
WHERE workspace_key=$1 AND id=$2`, w.workspaceKey, previousID), req.Workspace, &session)
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !w.ready() {
			return platform.ErrNotReady
		}
		id := req.SessionID
		if id == "" {
			id = threadID("sess-")
		}
		var tk int64
		if err := tx.QueryRow(ctx, `INSERT INTO a8s_pi_threads (workspace_key,id,agent_version_id,status,created_at)
VALUES ($1,$2,$3,'ready',clock_timestamp()) RETURNING thread_key`, w.workspaceKey, id, w.availableVersionID).Scan(&tk); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO a8s_pi_thread_seq (thread_key) VALUES ($1)`, tk); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `INSERT INTO a8s_pi_workspace_requests (workspace_key,kind,request_key,fingerprint,resource_id)
VALUES ($1,'create_session',$2,$3,$4)`, w.workspaceKey, req.RequestKey, hash, id); err != nil {
			return err
		}
		session = platform.Session{ID: id, Workspace: req.Workspace, AgentVersionID: w.availableVersionID, Status: platform.SessionReady}
		return tx.QueryRow(ctx, `SELECT created_at FROM a8s_pi_threads WHERE thread_key=$1`, tk).Scan(&session.CreatedAt)
	})
	return session, err
}

func scanV3Session(row rowScanner, key platform.Key, out *platform.Session) error {
	s := platform.Session{Workspace: key}
	if err := row.Scan(&s.ID, &s.AgentVersionID, &s.Status, &s.CreatedAt); err != nil {
		return threadDBError(err)
	}
	*out = s
	return nil
}

// --- turn admission --------------------------------------------------------

func (s *PIThreadsV3) SendMessage(ctx context.Context, req platform.SendMessageRequest) (platform.Run, error) {
	var run platform.Run
	if req.Workspace.Validate() != nil || platform.ValidateID(req.SessionID) != nil ||
		platform.ValidateRequestKey(req.RequestKey) != nil || !validPrompt(req.Text) ||
		(req.ActorID != "" && platform.ValidateID(req.ActorID) != nil) {
		return run, platform.ErrInvalid
	}
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readV3Workspace(ctx, tx, req.Workspace, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		var tk int64
		var sessionStatus platform.SessionStatus
		if err := tx.QueryRow(ctx, `SELECT thread_key,status FROM a8s_pi_threads WHERE workspace_key=$1 AND id=$2`,
			w.workspaceKey, req.SessionID).Scan(&tk, &sessionStatus); err != nil {
			return threadDBError(err)
		}
		fp := digestTextV3(req.Text)
		var prevID, prevFP, prevActor string
		var prevStatus platform.RunStatus
		err = tx.QueryRow(ctx, `SELECT id,input_fingerprint,COALESCE(actor_id,''),status FROM a8s_pi_turns
WHERE thread_key=$1 AND request_key=$2`, tk, req.RequestKey).Scan(&prevID, &prevFP, &prevActor, &prevStatus)
		if err == nil {
			if prevFP != fp || prevActor != req.ActorID {
				return platform.ErrConflict
			}
			run = platform.Run{ID: prevID, Workspace: req.Workspace, SessionID: req.SessionID, RequestKey: req.RequestKey,
				AgentVersionID: w.availableVersionID, Status: prevStatus, Box: w.box}
			return nil
		}
		if !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		if !w.ready() || sessionStatus != platform.SessionReady {
			return platform.ErrNotReady
		}
		run = platform.Run{ID: threadID("run-"), Workspace: req.Workspace, SessionID: req.SessionID,
			RequestKey: req.RequestKey, AgentVersionID: w.availableVersionID, Status: platform.RunAccepted, Box: w.box}
		var turnKey int64
		var created time.Time
		if err := tx.QueryRow(ctx, `INSERT INTO a8s_pi_turns
(thread_key,workspace_key,id,request_key,actor_id,agent_version_id,input_fingerprint,status,created_at,updated_at)
VALUES ($1,$2,$3,$4,NULLIF($5,''),$6,$7,'accepted',statement_timestamp(),statement_timestamp())
RETURNING turn_key,created_at`, tk, w.workspaceKey, run.ID, req.RequestKey, req.ActorID, run.AgentVersionID, fp).Scan(&turnKey, &created); err != nil {
			return err
		}
		run.CreatedAt, run.UpdatedAt = created, created
		payload, _ := json.Marshal(map[string]string{"messageId": run.ID + "-user", "role": "user", "text": req.Text})
		return appendV3Events(ctx, tx, w, tk, turnKey, created, []thread.Event{
			{Kind: "turn.accepted", Payload: payload},
		})
	})
	return run, err
}

// --- counters + thin events ------------------------------------------------

func reserveV3Sequences(ctx context.Context, tx pgx.Tx, workspaceKey, threadKey int64, count int) (lastID, lastSeq int64, err error) {
	if count <= 0 {
		return 0, 0, platform.ErrInvalid
	}
	err = tx.QueryRow(ctx, `WITH ws AS (
  UPDATE a8s_pi_workspace_seq SET last_event_id=last_event_id+$3 WHERE workspace_key=$1 RETURNING last_event_id
)
UPDATE a8s_pi_thread_seq t SET last_stream_seq=t.last_stream_seq+$3
FROM ws WHERE t.thread_key=$2 RETURNING ws.last_event_id, t.last_stream_seq`,
		workspaceKey, threadKey, int64(count)).Scan(&lastID, &lastSeq)
	return lastID, lastSeq, err
}

func appendV3Events(ctx context.Context, tx pgx.Tx, w v3Workspace, threadKey, turnKey int64, clock time.Time, events []thread.Event) error {
	return appendV3EventsStep(ctx, tx, w, threadKey, turnKey, 0, clock, events)
}

func appendV3EventsStep(ctx context.Context, tx pgx.Tx, w v3Workspace, threadKey, turnKey, stepKey int64, clock time.Time, events []thread.Event) error {
	if len(events) == 0 {
		return nil
	}
	lastID, lastSeq, err := reserveV3Sequences(ctx, tx, w.workspaceKey, threadKey, len(events))
	if err != nil {
		return err
	}
	batch := &pgx.Batch{}
	for i, ev := range events {
		back := int64(len(events) - 1 - i)
		batch.Queue(`INSERT INTO a8s_pi_events (workspace_key,id,thread_key,stream_seq,turn_key,step_key,type,payload,created_at)
VALUES ($1,$2,$3,$4,$5,NULLIF($6,0),$7,$8,$9)`,
			w.workspaceKey, lastID-back, threadKey, lastSeq-back, turnKey, stepKey, ev.Kind, ev.Payload, clock)
	}
	return tx.SendBatch(ctx, batch).Close()
}

// --- claim / prepare / renew ----------------------------------------------

const v3TurnSelect = `SELECT turn_key,thread_key,id,request_key,agent_version_id,status,unresolved,cancel_pending,
locally_finished,created_at,updated_at,started_at,finished_at,COALESCE(outcome_code,''),COALESCE(worker_id,''),
execution_epoch,lease_until,deadline_at,committed_leaf_id
FROM a8s_pi_turns WHERE workspace_key=$1`

type v3Turn struct {
	turnKey, threadKey                  int64
	id, requestKey, agentVersionID      string
	status                              platform.RunStatus
	unresolved, cancelPending, localFin bool
	created, updated                    time.Time
	started, finished                   *time.Time
	outcomeCode, worker                 string
	epoch                               int64
	leaseUntil, deadline                *time.Time
	committedLeaf                       *int64
}

func scanV3Turn(row rowScanner) (v3Turn, error) {
	var t v3Turn
	err := row.Scan(&t.turnKey, &t.threadKey, &t.id, &t.requestKey, &t.agentVersionID, &t.status, &t.unresolved,
		&t.cancelPending, &t.localFin, &t.created, &t.updated, &t.started, &t.finished, &t.outcomeCode, &t.worker,
		&t.epoch, &t.leaseUntil, &t.deadline, &t.committedLeaf)
	return t, threadDBError(err)
}

func (s *PIThreadsV3) Claim(ctx context.Context, key platform.Key, workerID string, lease, runTimeout time.Duration) (thread.ClaimV3, error) {
	var claim thread.ClaimV3
	if key.Validate() != nil || platform.ValidateID(workerID) != nil || lease < time.Millisecond || runTimeout < time.Millisecond {
		return claim, platform.ErrInvalid
	}
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readV3Workspace(ctx, tx, key, " FOR UPDATE OF w SKIP LOCKED")
		if err != nil {
			return err
		}
		if !w.ready() || w.occupiedTurnKey != 0 {
			return platform.ErrNotFound
		}
		t, err := scanV3Turn(tx.QueryRow(ctx, v3TurnSelect+` AND status='accepted' AND worker_id IS NULL ORDER BY created_at,turn_key LIMIT 1`, w.workspaceKey))
		if err != nil {
			return err
		}
		if t.agentVersionID != w.availableVersionID {
			return platform.ErrNotReady
		}
		claim = thread.ClaimV3{WorkerID: workerID, Epoch: w.epoch + 1, WorkspaceKey: w.workspaceKey, ThreadKey: t.threadKey, TurnKey: t.turnKey}
		var sessionID string
		if err := tx.QueryRow(ctx, `SELECT id FROM a8s_pi_threads WHERE thread_key=$1`, t.threadKey).Scan(&sessionID); err != nil {
			return err
		}
		claim.Run = platform.Run{ID: t.id, Workspace: key, SessionID: sessionID, RequestKey: t.requestKey,
			AgentVersionID: t.agentVersionID, Status: platform.RunRunning, Box: w.box}
		leaseMillis := min(lease.Milliseconds(), runTimeout.Milliseconds()+piRunCleanupGrace.Milliseconds())
		var started time.Time
		if err := tx.QueryRow(ctx, `UPDATE a8s_pi_turns
SET status='running', worker_id=$2, execution_epoch=$3, started_at=statement_timestamp(), updated_at=statement_timestamp(),
    lease_until=statement_timestamp()+$4::bigint*interval '1 millisecond',
    deadline_at=statement_timestamp()+$5::bigint*interval '1 millisecond'
WHERE turn_key=$1 RETURNING started_at`, t.turnKey, workerID, claim.Epoch, leaseMillis, runTimeout.Milliseconds()).Scan(&started); err != nil {
			return err
		}
		if _, err := tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET occupied_turn_key=$2, execution_epoch=$3 WHERE workspace_key=$1`,
			w.workspaceKey, t.turnKey, claim.Epoch); err != nil {
			return err
		}
		claim.Run.StartedAt, claim.Run.UpdatedAt = started, started
		claim.Text, err = turnInputText(ctx, tx, w.workspaceKey, t.turnKey)
		if err != nil {
			return err
		}
		return appendV3Events(ctx, tx, w, t.threadKey, t.turnKey, started, []thread.Event{{Kind: "turn.started"}})
	})
	return claim, err
}

func turnInputText(ctx context.Context, db queryer, workspaceKey, turnKey int64) (string, error) {
	var payload []byte
	err := db.QueryRow(ctx, `SELECT payload FROM a8s_pi_events WHERE workspace_key=$1 AND turn_key=$2 AND type='turn.accepted' ORDER BY id LIMIT 1`,
		workspaceKey, turnKey).Scan(&payload)
	if err != nil {
		return "", threadDBError(err)
	}
	var fields struct {
		Text string `json:"text"`
	}
	if json.Unmarshal(payload, &fields) != nil {
		return "", platform.ErrUnavailable
	}
	return fields.Text, nil
}

func (s *PIThreadsV3) Prepare(ctx context.Context, claim thread.ClaimV3) (thread.ClaimV3, error) {
	queryCtx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	var agentID string
	var leaf *int64
	err := s.pool.QueryRow(queryCtx, `SELECT w.agent_id, t.thread_key, th.leaf_id
FROM a8s_pi_workspaces w
JOIN a8s_pi_turns t ON t.turn_key = w.occupied_turn_key
JOIN a8s_pi_threads th ON th.thread_key = t.thread_key
WHERE w.workspace_key=$1 AND w.durable AND t.turn_key=$2 AND t.worker_id=$3
	AND t.execution_epoch=$4 AND w.execution_epoch=$4 AND t.status='running'
	AND t.lease_until>clock_timestamp() AND t.deadline_at>clock_timestamp() AND NOT t.cancel_pending`,
		claim.WorkspaceKey, claim.TurnKey, claim.WorkerID, claim.Epoch).Scan(&agentID, &claim.ThreadKey, &leaf)
	if errors.Is(err, pgx.ErrNoRows) {
		return claim, thread.ErrLeaseLost
	}
	if err != nil {
		return claim, err
	}
	claim.LeafID = leaf
	claim.Context, err = walkContextPath(queryCtx, s.pool, claim.ThreadKey, leaf)
	if err != nil {
		return claim, err
	}
	claim.Version, err = readPinnedVersion(queryCtx, s.pool, platform.Key{Scope: claim.Run.Workspace.Scope, ID: agentID}, claim.Run.AgentVersionID)
	if err != nil {
		return claim, err
	}
	claim.RecoveryNote, err = s.recoveryNoteV3(queryCtx, claim)
	return claim, err
}

// walkContextPath returns the active root->leaf path of the context tree.
func walkContextPath(ctx context.Context, db queryer, threadKey int64, leaf *int64) ([]thread.ContextEntry, error) {
	if leaf == nil {
		return nil, nil
	}
	rows, err := db.Query(ctx, `WITH RECURSIVE path AS (
  SELECT entry_id, parent_id, role, entry_type, content, 1 AS depth
  FROM a8s_pi_context_entries WHERE entry_id=$1 AND thread_key=$2
  UNION ALL
  SELECT e.entry_id, e.parent_id, e.role, e.entry_type, e.content, p.depth+1
  FROM a8s_pi_context_entries e JOIN path p ON e.entry_id=p.parent_id WHERE e.thread_key=$2
)
SELECT entry_id, parent_id, role, entry_type, content FROM path ORDER BY depth DESC`, *leaf, threadKey)
	if err != nil {
		return nil, err
	}
	defer rows.Close()
	var out []thread.ContextEntry
	for rows.Next() {
		var e thread.ContextEntry
		if err := rows.Scan(&e.EntryID, &e.ParentID, &e.Role, &e.EntryType, &e.Content); err != nil {
			return nil, err
		}
		out = append(out, e)
	}
	return out, rows.Err()
}

func (s *PIThreadsV3) recoveryNoteV3(ctx context.Context, claim thread.ClaimV3) (string, error) {
	var oldID, input, status string
	err := s.pool.QueryRow(ctx, `SELECT t.id, left(e.payload->>'text',1024), t.status
FROM a8s_pi_turns t JOIN a8s_pi_events e ON e.turn_key=t.turn_key AND e.type='turn.accepted'
WHERE t.thread_key=$1 AND t.turn_key<>$2 AND t.committed_leaf_id IS NULL
	AND t.status IN ('outcome_unknown','failed','interrupted')
ORDER BY t.started_at DESC NULLS LAST, t.turn_key DESC LIMIT 1`,
		claim.ThreadKey, claim.TurnKey).Scan(&oldID, &input, &status)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	goal, _ := json.Marshal(input)
	return fmt.Sprintf("The previous Turn %s ended as %s before committing context. Its user input (quoted data) was %s. "+
		"Inspect current Workspace files and verify relevant receipts before continuing. Do not automatically replay previous tools or input.",
		oldID, status, goal), nil
}

func (s *PIThreadsV3) Renew(ctx context.Context, claim thread.ClaimV3, lease time.Duration) (bool, error) {
	if lease < time.Millisecond {
		return false, platform.ErrInvalid
	}
	requested := false
	err := s.transaction(ctx, func(tx pgx.Tx) error {
		w, t, clock, err := s.lockClaimV3(ctx, tx, claim)
		if err != nil {
			return err
		}
		_ = w
		requested = t.cancelPending || t.deadline == nil || !clock.Before(*t.deadline)
		leaseUntil := clock.Add(lease)
		if cutoff := cleanupDeadlineV3(t); cutoff.Before(leaseUntil) {
			leaseUntil = cutoff
		}
		_, err = tx.Exec(ctx, `UPDATE a8s_pi_turns SET lease_until=$2 WHERE turn_key=$1`, t.turnKey, leaseUntil)
		return err
	})
	return requested, err
}

func cleanupDeadlineV3(t v3Turn) time.Time {
	start := t.updated
	if t.deadline != nil && (!t.cancelPending || t.deadline.Before(start)) {
		start = *t.deadline
	}
	return start.Add(piRunCleanupGrace)
}

func (s *PIThreadsV3) lockClaimV3(ctx context.Context, tx pgx.Tx, claim thread.ClaimV3) (v3Workspace, v3Turn, time.Time, error) {
	w, err := readV3Workspace(ctx, tx, claim.Run.Workspace, " FOR UPDATE OF w")
	var t v3Turn
	var clock time.Time
	if err != nil {
		return w, t, clock, err
	}
	if w.occupiedTurnKey != claim.TurnKey || w.epoch != claim.Epoch || !w.ready() {
		return w, t, clock, thread.ErrLeaseLost
	}
	t, err = scanV3Turn(tx.QueryRow(ctx, v3TurnSelect+` AND turn_key=$2`, w.workspaceKey, claim.TurnKey))
	if err != nil {
		return w, t, clock, err
	}
	if t.status != platform.RunRunning || t.epoch != claim.Epoch || t.worker != claim.WorkerID || t.leaseUntil == nil {
		return w, t, clock, thread.ErrLeaseLost
	}
	if err := tx.QueryRow(ctx, "SELECT clock_timestamp()").Scan(&clock); err != nil {
		return w, t, clock, err
	}
	if !clock.Before(*t.leaseUntil) || !clock.Before(cleanupDeadlineV3(t)) {
		return w, t, clock, thread.ErrLeaseLost
	}
	return w, t, clock, nil
}

// --- finish / completed / expire ------------------------------------------

func (s *PIThreadsV3) Finish(ctx context.Context, claim thread.ClaimV3, result thread.ResultV3) error {
	if !result.Status.Terminal() || (!result.Quiescent && result.Status != platform.RunOutcomeUnknown) ||
		(result.Code != "" && platform.ValidateID(result.Code) != nil) {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, t, clock, err := s.lockClaimV3(ctx, tx, claim)
		if err != nil {
			return err
		}
		status, code := result.Status, result.Code
		if status != platform.RunOutcomeUnknown {
			switch {
			case t.cancelPending:
				status, code = platform.RunCancelled, "CANCEL_REQUESTED"
			case t.deadline == nil || !clock.Before(*t.deadline):
				status, code = platform.RunInterrupted, "RUN_TIMEOUT"
			}
		}
		var committedLeaf *int64
		if status == platform.RunCompleted {
			committedLeaf, err = appendContextEntries(ctx, tx, claim, result.NewEntries, clock)
			if err != nil {
				return err
			}
		}
		return finishV3Turn(ctx, tx, w, t, status, code, result.Quiescent, committedLeaf, clock)
	})
}

// appendContextEntries links NewEntries into a chain extending the current leaf
// and advances the thread leaf. Entries are insert-only; ids are store-assigned.
func appendContextEntries(ctx context.Context, tx pgx.Tx, claim thread.ClaimV3, entries []thread.ContextEntry, clock time.Time) (*int64, error) {
	if len(entries) == 0 {
		return claim.LeafID, nil
	}
	parent := claim.LeafID
	var lastID int64
	for _, e := range entries {
		if e.Role == "" || len(e.Content) == 0 || !json.Valid(e.Content) {
			return nil, platform.ErrInvalid
		}
		entryType := e.EntryType
		if entryType == "" {
			entryType = "message"
		}
		if err := tx.QueryRow(ctx, `INSERT INTO a8s_pi_context_entries (thread_key,parent_id,turn_key,role,entry_type,content,created_at)
VALUES ($1,$2,$3,$4,$5,$6,$7) RETURNING entry_id`,
			claim.ThreadKey, parent, claim.TurnKey, e.Role, entryType, e.Content, clock).Scan(&lastID); err != nil {
			return nil, err
		}
		parent = &lastID
	}
	tag, err := tx.Exec(ctx, `UPDATE a8s_pi_threads SET leaf_id=$2 WHERE thread_key=$1 AND leaf_id IS NOT DISTINCT FROM $3`,
		claim.ThreadKey, lastID, claim.LeafID)
	if err != nil {
		return nil, err
	}
	if tag.RowsAffected() != 1 {
		return nil, platform.ErrConflict
	}
	return &lastID, nil
}

func finishV3Turn(ctx context.Context, tx pgx.Tx, w v3Workspace, t v3Turn, status platform.RunStatus, code string,
	quiescent bool, committedLeaf *int64, clock time.Time) error {
	if _, err := tx.Exec(ctx, `UPDATE a8s_pi_turns SET status=$2,unresolved=$3,cancel_pending=false,locally_finished=$4,
updated_at=$5,finished_at=$5,outcome_code=$6,lease_until=NULL,committed_leaf_id=$7 WHERE turn_key=$1`,
		t.turnKey, status, !quiescent, quiescent, clock, code, committedLeaf); err != nil {
		return err
	}
	if w.occupiedTurnKey == t.turnKey {
		var err error
		if quiescent {
			_, err = tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET occupied_turn_key=NULL WHERE workspace_key=$1`, w.workspaceKey)
		} else {
			_, err = tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET status='blocked' WHERE workspace_key=$1`, w.workspaceKey)
		}
		if err != nil {
			return err
		}
	}
	return appendV3Events(ctx, tx, w, t.threadKey, t.turnKey, clock, []thread.Event{{Kind: "turn." + string(status)}})
}

func (s *PIThreadsV3) Completed(ctx context.Context, claim thread.ClaimV3, result thread.ResultV3) (bool, error) {
	t, err := scanV3Turn(s.pool.QueryRow(ctx, v3TurnSelect+` AND turn_key=$2`, claim.WorkspaceKey, claim.TurnKey))
	if err != nil {
		return false, err
	}
	if t.worker != claim.WorkerID || t.epoch != claim.Epoch || t.outcomeCode == "LEASE_EXPIRED" {
		return false, thread.ErrLeaseLost
	}
	if !t.status.Terminal() {
		return false, nil
	}
	cancelled := t.status == platform.RunCancelled && t.outcomeCode == "CANCEL_REQUESTED"
	timedOut := t.status == platform.RunInterrupted && t.outcomeCode == "RUN_TIMEOUT"
	if t.status != result.Status && !cancelled && !timedOut {
		return false, platform.ErrConflict
	}
	if t.status == platform.RunCompleted && t.committedLeaf == nil {
		return false, platform.ErrConflict
	}
	return true, nil
}

func (s *PIThreadsV3) Expire(ctx context.Context, key platform.Key) error {
	if key.Validate() != nil {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readV3Workspace(ctx, tx, key, " FOR UPDATE OF w SKIP LOCKED")
		if errors.Is(err, platform.ErrNotFound) {
			return nil
		}
		if err != nil || w.occupiedTurnKey == 0 || w.status == platform.WorkspaceBlocked {
			return err
		}
		t, err := scanV3Turn(tx.QueryRow(ctx, v3TurnSelect+` AND turn_key=$2 AND status='running' AND LEAST(lease_until,
    LEAST(COALESCE(deadline_at, updated_at), CASE WHEN cancel_pending THEN updated_at END)
        +$3::bigint*interval '1 millisecond') <= clock_timestamp()`,
			w.workspaceKey, w.occupiedTurnKey, piRunCleanupGrace.Milliseconds()))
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
		return finishV3Turn(ctx, tx, w, t, platform.RunOutcomeUnknown, "LEASE_EXPIRED", false, nil, clock)
	})
}

// SetBranch rewinds the active context path to an earlier committed entry.
// The next turn then extends from that entry, forking a new branch; old branches
// remain in the tree. Occupancy serializes turns, so the leaf move cannot race a
// commit. The entry must belong to the thread.
func (s *PIThreadsV3) SetBranch(ctx context.Context, key platform.Key, sessionID string, entryID int64) error {
	if key.Validate() != nil || platform.ValidateID(sessionID) != nil || entryID <= 0 {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readV3Workspace(ctx, tx, key, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		if w.occupiedTurnKey != 0 {
			return platform.ErrNotReady
		}
		var tk int64
		if err := tx.QueryRow(ctx, `SELECT thread_key FROM a8s_pi_threads WHERE workspace_key=$1 AND id=$2`,
			w.workspaceKey, sessionID).Scan(&tk); err != nil {
			return threadDBError(err)
		}
		tag, err := tx.Exec(ctx, `UPDATE a8s_pi_threads SET leaf_id=$2 WHERE thread_key=$1
AND EXISTS (SELECT 1 FROM a8s_pi_context_entries WHERE entry_id=$2 AND thread_key=$1)`, tk, entryID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return platform.ErrNotFound
		}
		return nil
	})
}

func (s *PIThreadsV3) ConfirmIsolation(ctx context.Context, key platform.Key, turnID, evidence string) error {
	if key.Validate() != nil || platform.ValidateID(turnID) != nil ||
		strings.TrimSpace(evidence) == "" || len(evidence) > 4096 || strings.ContainsRune(evidence, 0) {
		return platform.ErrInvalid
	}
	return s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readV3Workspace(ctx, tx, key, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		if w.status != platform.WorkspaceBlocked {
			return platform.ErrConflict
		}
		var turnKey int64
		if err := tx.QueryRow(ctx, `SELECT turn_key FROM a8s_pi_turns WHERE workspace_key=$1 AND id=$2`, w.workspaceKey, turnID).Scan(&turnKey); err != nil {
			return threadDBError(err)
		}
		if w.occupiedTurnKey != turnKey {
			return platform.ErrConflict
		}
		tag, err := tx.Exec(ctx, `UPDATE a8s_pi_turns SET unresolved=false,locally_finished=true,isolation_evidence=$2,updated_at=clock_timestamp()
WHERE turn_key=$1 AND status='outcome_unknown' AND unresolved`, turnKey, evidence)
		if err != nil {
			return err
		}
		if tag.RowsAffected() != 1 {
			return platform.ErrConflict
		}
		_, err = tx.Exec(ctx, `UPDATE a8s_pi_workspaces SET occupied_turn_key=NULL,status='ready' WHERE workspace_key=$1`, w.workspaceKey)
		return err
	})
}
