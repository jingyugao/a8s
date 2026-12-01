package storage

import (
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"maps"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

// PIThreads runs the PostgreSQL-backed, pre-provisioned Pi Thread mode. The
// caller provides an isolated Box and applies platform.sql before starting.
type PIThreads struct{ pool *pgxpool.Pool }

var _ thread.Store = (*PIThreads)(nil)

func NewPIThreads(pool *pgxpool.Pool) (*PIThreads, error) {
	if pool == nil {
		return nil, errors.New("Pi Thread PostgreSQL pool is required")
	}
	return &PIThreads{pool: pool}, nil
}

func (s *PIThreads) CheckSchema(ctx context.Context) error {
	rows, err := s.pool.Query(ctx, `SELECT w.durable, w.last_event_id, w.occupied_run_id, w.execution_epoch,
  r.input_text, r.actor_id, r.worker_id, r.execution_epoch, r.lease_until, r.deadline_at,
  r.committed_context_revision, r.isolation_evidence, s.context_generation, s.context_revision,
  s.context_leaf_id, s.last_stream_seq, e.private, e.stream_seq, e.message_id, e.call_id,
  e.context_generation, e.context_revision, e.context_entry_order, e.native_entry, c.stream_seq, c.delta
FROM a8s_pi_workspaces w CROSS JOIN a8s_pi_runs r CROSS JOIN a8s_pi_sessions s
CROSS JOIN a8s_pi_events e CROSS JOIN a8s_pi_event_chunks c LIMIT 0`)
	if err != nil {
		return threadDBError(err)
	}
	rows.Close()
	return threadDBError(rows.Err())
}

type queryer interface {
	QueryRow(context.Context, string, ...any) pgx.Row
	Query(context.Context, string, ...any) (pgx.Rows, error)
}

type rowScanner interface{ Scan(...any) error }

func threadDBError(err error) error {
	if errors.Is(err, pgx.ErrNoRows) {
		return platform.ErrNotFound
	}
	var pgErr *pgconn.PgError
	if errors.As(err, &pgErr) && pgErr.Code == "23505" {
		return fmt.Errorf("%w: Pi Thread identity is already used", platform.ErrConflict)
	}
	return err
}

func (s *PIThreads) transaction(ctx context.Context, fn func(pgx.Tx) error) error {
	tx, err := s.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("%w: open Pi Thread transaction", platform.ErrUnavailable)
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
		return fmt.Errorf("%w: commit Pi Thread transaction", platform.ErrOutcomeUnknown)
	}
	return nil
}

func workspaceArgs(k platform.Key) []any { return []any{k.Scope.TenantID, k.Scope.ProjectID, k.ID} }

type durableWorkspace struct {
	platform.Workspace
	occupiedRunID      string
	epoch, lastEventID int64
}

const workspaceSelect = `SELECT w.agent_id, w.available_version_id, w.box_version_id, w.desired_version_id,
w.status, w.desired_state, w.box_power, w.version_uncertain, w.revision,
b.id, b.endpoint, b.epoch, COALESCE(w.occupied_run_id,''), w.execution_epoch, w.last_event_id
FROM a8s_pi_workspaces w JOIN a8s_pi_bindings b
ON (b.tenant_id,b.project_id,b.workspace_id) = (w.tenant_id,w.project_id,w.id) AND b.kind='box'
WHERE (w.tenant_id,w.project_id,w.id)=($1,$2,$3) AND w.durable`

func readDurableWorkspace(ctx context.Context, db queryer, key platform.Key, lock string) (durableWorkspace, error) {
	w := durableWorkspace{Workspace: platform.Workspace{Key: key, ServiceKind: platform.ServiceKindPod, VersionPolicy: platform.Fixed}}
	err := db.QueryRow(ctx, workspaceSelect+lock, workspaceArgs(key)...).Scan(
		&w.AgentID, &w.AvailableVersionID, &w.BoxVersionID, &w.DesiredVersionID, &w.Status,
		&w.DesiredState, &w.BoxPower, &w.VersionUncertain, &w.Revision, &w.Box.ID, &w.Box.Endpoint,
		&w.Box.Epoch, &w.occupiedRunID, &w.epoch, &w.lastEventID,
	)
	return w, threadDBError(err)
}

func (w durableWorkspace) ready() bool {
	return w.Status == platform.WorkspaceReady && w.DesiredState == platform.Online &&
		w.BoxPower == platform.BoxAwake && !w.VersionUncertain
}

func (s *PIThreads) Workspace(ctx context.Context, key platform.Key) (platform.Workspace, error) {
	if err := key.Validate(); err != nil {
		return platform.Workspace{}, err
	}
	w, err := readDurableWorkspace(ctx, s.pool, key, "")
	return w.Workspace, err
}

func readPinnedVersion(ctx context.Context, db queryer, agent platform.Key, id string) (platform.AgentVersion, error) {
	v := platform.AgentVersion{ID: id, Agent: agent}
	var sandbox struct {
		ServiceKind string            `json:"serviceKind"`
		Image       string            `json:"image"`
		Resources   map[string]string `json:"resources,omitempty"`
	}
	err := db.QueryRow(ctx, `SELECT package_ref,package_digest,manifest_digest,model_policy_ref,sandbox,created_at
FROM a8s_pi_agent_versions WHERE (tenant_id,project_id,agent_id,id)=($1,$2,$3,$4)`,
		agent.Scope.TenantID, agent.Scope.ProjectID, agent.ID, id).Scan(
		&v.PackageRef, &v.PackageDigest, &v.ManifestDigest, &v.ModelPolicyRef, &sandbox, &v.CreatedAt)
	v.Sandbox = platform.SandboxSpec{ServiceKind: sandbox.ServiceKind, Image: sandbox.Image, Resources: sandbox.Resources}
	return v, threadDBError(err)
}

// Register is idempotent for an identical provisioning record. Changing a
// binding or pinned version requires a different registration, supervised by
// the host. A legacy Workspace cannot be attached to this queue.
func (s *PIThreads) Register(ctx context.Context, r thread.Registration) error {
	w, v := r.Workspace, r.Version
	if w.Key.Validate() != nil || w.Box.Validate() != nil || v.Validate() != nil ||
		v.Agent != (platform.Key{Scope: w.Scope, ID: w.AgentID}) || v.ID != w.AvailableVersionID {
		return platform.ErrInvalid
	}
	w.Box.Endpoint, _ = platform.CanonicalEndpoint(w.Box.Endpoint)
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
			stored.Sandbox.Image != v.Sandbox.Image || !maps.Equal(stored.Sandbox.Resources, v.Sandbox.Resources) {
			return platform.ErrConflict
		}
		tag, err := tx.Exec(ctx, `INSERT INTO a8s_pi_workspaces
(tenant_id,project_id,id,agent_id,revision,service_kind,version_policy,desired_version_id,available_version_id,box_version_id,desired_state,status,durable)
VALUES ($1,$2,$3,$4,1,'pod','fixed',$5,$5,$5,'online','ready',true)
ON CONFLICT (tenant_id,project_id,id) DO NOTHING`, t, p, w.ID, w.AgentID, v.ID)
		if err != nil {
			return err
		}
		if tag.RowsAffected() == 1 {
			_, err = tx.Exec(ctx, `INSERT INTO a8s_pi_bindings (tenant_id,project_id,workspace_id,kind,id,endpoint,epoch)
VALUES ($1,$2,$3,'box',$4,$5,$6)`, t, p, w.ID, w.Box.ID, w.Box.Endpoint, w.Box.Epoch)
			return err
		}
		old, err := readDurableWorkspace(ctx, tx, w.Key, " FOR UPDATE OF w")
		if errors.Is(err, platform.ErrNotFound) {
			return platform.ErrConflict
		}
		if err != nil {
			return err
		}
		if old.AgentID != w.AgentID || old.AvailableVersionID != v.ID || old.Box != w.Box {
			return platform.ErrConflict
		}
		return nil
	})
}

func threadID(prefix string) string { return prefix + strings.ToLower(rand.Text()) }
func digestText(text string) string {
	digest := sha256.Sum256([]byte(text))
	return hex.EncodeToString(digest[:])
}

func validPrompt(text string) bool {
	return len(text) <= 128<<10 && strings.TrimSpace(text) != "" &&
		utf8.ValidString(text) && !strings.ContainsRune(text, 0)
}

const sessionSelect = `SELECT id,agent_version_id,status,created_at
FROM a8s_pi_sessions WHERE (tenant_id,project_id,workspace_id)=($1,$2,$3)`

func scanThreadSession(row rowScanner, k platform.Key) (platform.Session, error) {
	s := platform.Session{Workspace: k}
	err := row.Scan(&s.ID, &s.AgentVersionID, &s.Status, &s.CreatedAt)
	return s, threadDBError(err)
}

func (s *PIThreads) CreateSession(ctx context.Context, req platform.CreateSessionRequest) (session platform.Session, err error) {
	if req.Workspace.Validate() != nil || platform.ValidateRequestKey(req.RequestKey) != nil ||
		(req.SessionID != "" && platform.ValidateID(req.SessionID) != nil) {
		return session, platform.ErrInvalid
	}
	err = s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readDurableWorkspace(ctx, tx, req.Workspace, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		args := workspaceArgs(w.Key)
		var previousID, fingerprint string
		err = tx.QueryRow(ctx, `SELECT resource_id,fingerprint FROM a8s_pi_workspace_requests
WHERE (tenant_id,project_id,workspace_id)=($1,$2,$3) AND kind='create_session' AND owner_id='' AND request_key=$4`,
			append(args, req.RequestKey)...).Scan(&previousID, &fingerprint)
		hash := digestText(req.SessionID)
		switch {
		case err == nil:
			if fingerprint != hash {
				return platform.ErrConflict
			}
			session, err = scanThreadSession(tx.QueryRow(ctx, sessionSelect+" AND id=$4", append(args, previousID)...), w.Key)
			return err
		case !errors.Is(err, pgx.ErrNoRows):
			return err
		}
		if !w.ready() {
			return platform.ErrNotReady
		}
		id := req.SessionID
		if id == "" {
			id = threadID("sess-")
		}
		session = platform.Session{ID: id, Workspace: w.Key, AgentVersionID: w.AvailableVersionID, Status: platform.SessionReady}
		if err := tx.QueryRow(ctx, `INSERT INTO a8s_pi_sessions
(tenant_id,project_id,workspace_id,id,agent_version_id,status,created_at)
VALUES ($1,$2,$3,$4,$5,'ready',clock_timestamp()) RETURNING created_at`,
			append(args, session.ID, session.AgentVersionID)...).Scan(&session.CreatedAt); err != nil {
			return err
		}
		_, err = tx.Exec(ctx, `INSERT INTO a8s_pi_workspace_requests
(tenant_id,project_id,workspace_id,kind,request_key,fingerprint,resource_id)
VALUES ($1,$2,$3,'create_session',$4,$5,$6)`, append(args, req.RequestKey, hash, session.ID)...)
		return err
	})
	return session, err
}

type durableRun struct {
	platform.Run
	text, actorID, worker    string
	epoch                    int64
	leaseUntil, deadline     *time.Time
	committedContextRevision *int64
}

const runSelect = `SELECT id,session_id,request_key,agent_version_id,status,unresolved,cancel_pending,
locally_finished,created_at,updated_at,started_at,finished_at,COALESCE(outcome_code,''),
input_text,COALESCE(actor_id,''),COALESCE(worker_id,''),execution_epoch,lease_until,deadline_at,committed_context_revision
FROM a8s_pi_runs WHERE (tenant_id,project_id,workspace_id)=($1,$2,$3) AND input_text IS NOT NULL`

func scanDurableRun(row rowScanner, key platform.Key) (durableRun, error) {
	r := durableRun{Run: platform.Run{Workspace: key}}
	var started, finished *time.Time
	err := row.Scan(&r.ID, &r.SessionID, &r.RequestKey, &r.AgentVersionID, &r.Status, &r.Unresolved, &r.CancelPending,
		&r.LocallyFinished, &r.CreatedAt, &r.UpdatedAt, &started, &finished, &r.Outcome.Code,
		&r.text, &r.actorID, &r.worker, &r.epoch, &r.leaseUntil, &r.deadline, &r.committedContextRevision)
	if started != nil {
		r.StartedAt = *started
	}
	if finished != nil {
		r.FinishedAt = *finished
	}
	return r, threadDBError(err)
}

func (s *PIThreads) SendMessage(ctx context.Context, req platform.SendMessageRequest) (run platform.Run, err error) {
	if req.Workspace.Validate() != nil || platform.ValidateID(req.SessionID) != nil ||
		platform.ValidateRequestKey(req.RequestKey) != nil || !validPrompt(req.Text) ||
		(req.ActorID != "" && platform.ValidateID(req.ActorID) != nil) {
		return run, platform.ErrInvalid
	}
	err = s.transaction(ctx, func(tx pgx.Tx) error {
		w, err := readDurableWorkspace(ctx, tx, req.Workspace, " FOR UPDATE OF w")
		if err != nil {
			return err
		}
		args := workspaceArgs(w.Key)
		previous, err := scanDurableRun(tx.QueryRow(ctx, runSelect+" AND session_id=$4 AND request_key=$5",
			append(args, req.SessionID, req.RequestKey)...), w.Key)
		if err == nil {
			if previous.text != req.Text || previous.actorID != req.ActorID {
				return platform.ErrConflict
			}
			run = previous.Run
			run.Box = w.Box
			return nil
		}
		if !errors.Is(err, platform.ErrNotFound) {
			return err
		}
		if !w.ready() {
			return platform.ErrNotReady
		}
		session, err := scanThreadSession(tx.QueryRow(ctx, sessionSelect+" AND id=$4", append(args, req.SessionID)...), w.Key)
		if err != nil {
			return err
		}
		if session.Status != platform.SessionReady {
			return platform.ErrNotReady
		}
		run = platform.Run{ID: threadID("run-"), Workspace: w.Key, Box: w.Box, SessionID: req.SessionID,
			RequestKey: req.RequestKey, AgentVersionID: w.AvailableVersionID, Status: platform.RunAccepted}
		err = tx.QueryRow(ctx, `INSERT INTO a8s_pi_runs
(tenant_id,project_id,workspace_id,id,session_id,request_key,agent_version_id,status,unresolved,cancel_pending,locally_finished,created_at,updated_at,input_text,actor_id)
VALUES ($1,$2,$3,$4,$5,$6,$7,'accepted',false,false,false,statement_timestamp(),statement_timestamp(),$8,NULLIF($9,'')) RETURNING created_at`,
			append(args, run.ID, run.SessionID, run.RequestKey, run.AgentVersionID, req.Text, req.ActorID)...).Scan(&run.CreatedAt)
		if err != nil {
			return err
		}
		run.UpdatedAt = run.CreatedAt
		userMessage, err := json.Marshal(map[string]string{"messageId": run.ID + "-user", "role": "user", "text": req.Text})
		if err != nil {
			return err
		}
		return appendThreadEvents(ctx, tx, w, run, false, run.CreatedAt,
			[]thread.Event{{Kind: "run.accepted"}, {Kind: "message.completed", Payload: userMessage}})
	})
	return run, err
}

func (s *PIThreads) GetRun(ctx context.Context, key platform.Key, id string) (platform.Run, error) {
	if key.Validate() != nil || platform.ValidateID(id) != nil {
		return platform.Run{}, platform.ErrInvalid
	}
	w, err := s.Workspace(ctx, key)
	if err != nil {
		return platform.Run{}, err
	}
	run, err := scanDurableRun(s.pool.QueryRow(ctx, runSelect+" AND id=$4", append(workspaceArgs(key), id)...), key)
	run.Box = w.Box
	return run.Run, err
}

func (s *PIThreads) LookupRun(ctx context.Context, key platform.Key, sessionID, requestKey string) (platform.Run, error) {
	if key.Validate() != nil || platform.ValidateID(sessionID) != nil || platform.ValidateRequestKey(requestKey) != nil {
		return platform.Run{}, platform.ErrInvalid
	}
	w, err := s.Workspace(ctx, key)
	if err != nil {
		return platform.Run{}, err
	}
	run, err := scanDurableRun(s.pool.QueryRow(ctx, runSelect+" AND session_id=$4 AND request_key=$5",
		append(workspaceArgs(key), sessionID, requestKey)...), key)
	run.Box = w.Box
	return run.Run, err
}

func (s *PIThreads) WorkspaceForSession(ctx context.Context, scope platform.Scope, id string) (platform.Key, error) {
	return s.childWorkspace(ctx, scope, id, `SELECT s.workspace_id FROM a8s_pi_sessions s JOIN a8s_pi_workspaces w
ON (s.tenant_id,s.project_id,s.workspace_id)=(w.tenant_id,w.project_id,w.id)
WHERE (s.tenant_id,s.project_id,s.id)=($1,$2,$3) AND w.durable`)
}

func (s *PIThreads) WorkspaceForRun(ctx context.Context, scope platform.Scope, id string) (platform.Key, error) {
	return s.childWorkspace(ctx, scope, id, `SELECT workspace_id FROM a8s_pi_runs
WHERE (tenant_id,project_id,id)=($1,$2,$3) AND input_text IS NOT NULL`)
}

func (s *PIThreads) childWorkspace(ctx context.Context, scope platform.Scope, id, query string) (platform.Key, error) {
	k := platform.Key{Scope: scope}
	if scope.Validate() != nil || platform.ValidateID(id) != nil {
		return k, platform.ErrInvalid
	}
	err := s.pool.QueryRow(ctx, query, scope.TenantID, scope.ProjectID, id).Scan(&k.ID)
	return k, threadDBError(err)
}

func (s *PIThreads) LoadThreadState(ctx context.Context, key platform.Key) (platform.WorkspaceState, error) {
	w, err := s.Workspace(ctx, key)
	st := platform.WorkspaceState{Workspace: w, Sessions: make(map[string]platform.Session), Runs: make(map[string]platform.Run)}
	if err != nil {
		return st, err
	}
	rows, err := s.pool.Query(ctx, sessionSelect, workspaceArgs(key)...)
	if err != nil {
		return st, err
	}
	for rows.Next() {
		session, err := scanThreadSession(rows, key)
		if err != nil {
			rows.Close()
			return st, err
		}
		st.Sessions[session.ID] = session
	}
	if err := rows.Err(); err != nil {
		return st, err
	}
	running, err := s.pool.Query(ctx, runSelect+" AND status='running'", workspaceArgs(key)...)
	if err != nil {
		return st, err
	}
	defer running.Close()
	for running.Next() {
		run, err := scanDurableRun(running, key)
		if err != nil {
			return st, err
		}
		st.Runs[run.ID] = run.Run
	}
	return st, running.Err()
}
