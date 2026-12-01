package storage

import (
	"bytes"
	"encoding/json"
	"errors"
	"os"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

// Run explicitly against a dedicated verification database. The routine suite
// has no database dependency and never applies migrations.
func TestPiThreadsPostgres(t *testing.T) {
	dsn := os.Getenv("A8S_PI_TEST_DATABASE_URL")
	if dsn == "" {
		t.Skip("requires a disposable local Pi Thread PostgreSQL database")
	}
	cfg, err := pgxpool.ParseConfig(dsn)
	if err != nil || cfg.ConnConfig.Host != "127.0.0.1" || cfg.ConnConfig.Database != "a8s_pi_verify" || len(cfg.ConnConfig.Fallbacks) != 0 {
		t.Fatal("test requires the dedicated local verification database")
	}
	newStore := func() *PIThreads {
		pool, err := pgxpool.NewWithConfig(t.Context(), cfg.Copy())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(pool.Close)
		store, err := NewPIThreads(pool)
		if err != nil {
			t.Fatal(err)
		}
		if err := store.CheckSchema(t.Context()); err != nil {
			t.Fatal(err)
		}
		return store
	}
	a, b := newStore(), newStore()
	ctx := t.Context()
	project := threadID("p-")
	key := platform.Key{Scope: platform.Scope{TenantID: "t", ProjectID: project}, ID: "workspace"}
	version := platform.AgentVersion{ID: "v1", Agent: platform.Key{Scope: key.Scope, ID: "agent"},
		PackageRef: "local/pi", PackageDigest: "sha256:" + strings.Repeat("a", 64), ManifestDigest: "sha256:" + strings.Repeat("b", 64),
		Sandbox: platform.SandboxSpec{ServiceKind: platform.ServiceKindPod, Image: "alpine:3"}}
	boxBinding := platform.Binding{ID: project, Endpoint: "http://" + project + ".invalid:8091", Epoch: 1}
	reg := thread.Registration{Workspace: platform.Workspace{Key: key, AgentID: version.Agent.ID, Box: boxBinding, AvailableVersionID: version.ID}, Version: version}
	must(t, a.Register(ctx, reg))
	must(t, b.Register(ctx, reg))
	other := reg
	other.Workspace.Box.Epoch++
	wantThreadError(t, b.Register(ctx, other), platform.ErrConflict)

	sessionA, err := a.CreateSession(ctx, platform.CreateSessionRequest{Workspace: key, RequestKey: "create-a"})
	must(t, err)
	sameSession, err := b.CreateSession(ctx, platform.CreateSessionRequest{Workspace: key, RequestKey: "create-a"})
	must(t, err)
	if sameSession.ID != sessionA.ID {
		t.Fatal("CreateSession replay allocated a second Thread")
	}
	sessionB, err := b.CreateSession(ctx, platform.CreateSessionRequest{Workspace: key, RequestKey: "create-b"})
	must(t, err)
	send := func(store *PIThreads, session platform.Session, requestKey, text string) platform.Run {
		t.Helper()
		run, err := store.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: session.ID,
			RequestKey: requestKey, Text: text, ActorID: "test-actor"})
		must(t, err)
		if run.Status != platform.RunAccepted || run.Box != boxBinding {
			t.Fatalf("enqueue returned %+v", run)
		}
		return run
	}
	first := send(a, sessionA, "first", "remember the initial context")
	if replay := send(b, sessionA, "first", "remember the initial context"); replay.ID != first.ID {
		t.Fatal("SendMessage replay allocated a second Run")
	}
	stored, err := scanDurableRun(a.pool.QueryRow(ctx, runSelect+" AND id=$4", append(workspaceArgs(key), first.ID)...), key)
	must(t, err)
	if stored.actorID != "test-actor" {
		t.Fatal("the trusted actor was not stored with the request")
	}
	_, err = a.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sessionA.ID, RequestKey: "first", Text: "different"})
	wantThreadError(t, err, platform.ErrConflict)
	_, err = a.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sessionA.ID, RequestKey: "first",
		Text: "remember the initial context", ActorID: "other-actor"})
	wantThreadError(t, err, platform.ErrConflict)
	_, err = b.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sessionA.ID, RequestKey: "second", Text: "another active run"})
	wantThreadError(t, err, platform.ErrConflict)
	queued := send(b, sessionB, "queue", "will cancel")
	const lease = 10 * time.Second
	const runTimeout = time.Minute

	type claimResult struct {
		claim thread.Claim
		store *PIThreads
		err   error
	}
	claims := make(chan claimResult, 2)
	var competition sync.WaitGroup
	for i, store := range []*PIThreads{a, b} {
		competition.Go(func() {
			claim, err := store.Claim(ctx, key, []string{"worker-a", "worker-b"}[i], lease, runTimeout)
			claims <- claimResult{claim: claim, store: store, err: err}
		})
	}
	competition.Wait()
	close(claims)
	var winner claimResult
	for result := range claims {
		if result.err == nil {
			if winner.store != nil {
				t.Fatal("two Workers claimed the same writable Workspace")
			}
			winner = result
		} else {
			wantThreadError(t, result.err, platform.ErrNotFound)
		}
	}
	if winner.store == nil || winner.claim.Run.ID != first.ID {
		t.Fatal("the first queued Run was not claimed")
	}
	nextStore, nextWorker := b, "worker-b"
	if winner.store == b {
		nextStore, nextWorker = a, "worker-a"
	}
	claim, err := winner.store.Prepare(ctx, winner.claim)
	must(t, err)
	if claim.ContextRevision != 0 || len(claim.Snapshot.JSONL) != 0 || claim.Version.ManifestDigest != version.ManifestDigest {
		t.Fatal("new Thread did not start with an empty context and pinned version")
	}
	cancelled, err := nextStore.CancelRun(ctx, platform.CancelRunRequest{Workspace: key, RunID: queued.ID, RequestKey: "cancel-queue"})
	must(t, err)
	if cancelled.Status != platform.RunCancelled || !cancelled.StartedAt.IsZero() {
		t.Fatal("queued cancellation started an execution")
	}
	dispatch := thread.Dispatch{ID: "box-execution", ToolCallID: "call-1", Kind: "execute", TimeoutSeconds: 10}
	stale := claim
	stale.Epoch--
	wantThreadError(t, nextStore.BeforeDispatch(ctx, stale, dispatch), thread.ErrLeaseLost)
	must(t, winner.store.BeforeDispatch(ctx, claim, dispatch))
	requested, err := winner.store.Renew(ctx, claim, lease)
	must(t, err)
	if requested {
		t.Fatal("unexpected cancellation")
	}
	must(t, winner.store.Append(ctx, claim, []thread.Event{{Kind: "message.delta", Payload: json.RawMessage(`{"messageId":"answer","text":"hel"}`)}}))
	// The active turn still owns its chunks, including on a cleanup tick.
	must(t, nextStore.PruneChunks(ctx, key))
	live, _, err := nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: first.ID})
	must(t, err)
	if len(live) != 4 || live[3].Type != "message.delta" {
		t.Fatal("the live page did not merge the active chunk")
	}
	chunkID := live[3].ID
	must(t, winner.store.Append(ctx, claim, []thread.Event{{Kind: "message.completed", Payload: json.RawMessage(`{"messageId":"answer","text":"hello"}`)}}))
	leaf := "leaf-1"
	result := thread.Result{Status: platform.RunCompleted, Quiescent: true,
		Snapshot: thread.Snapshot{JSONL: []byte("{\"type\":\"session\"}\n"), LeafID: &leaf}}
	must(t, winner.store.Finish(ctx, claim, result))
	confirmed, err := nextStore.Completed(ctx, claim, result)
	must(t, err)
	if !confirmed {
		t.Fatal("committed Run could not be reconciled")
	}
	events, projection, err := nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: first.ID, Limit: 20})
	must(t, err)
	if len(events) != 5 || events[len(events)-1].Type != "run.completed" || projection.Runs[first.ID].Status != platform.RunCompleted ||
		projection.Runs[first.ID].Box != boxBinding {
		t.Fatalf("unexpected visible event projection: %+v", events)
	}
	for _, event := range events {
		if event.Type == "box.dispatch" || event.Type == "pi.context_entry" ||
			strings.Contains(string(event.Payload), dispatch.ID) {
			t.Fatal("a private event leaked into the public event page")
		}
	}
	resumed, _, err := nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: first.ID, After: events[2].ID, Limit: 20})
	must(t, err)
	if len(resumed) != 2 {
		t.Fatal("replay skipped an event after the cursor")
	}
	_, _, err = nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: queued.ID, After: events[2].ID})
	wantThreadError(t, err, platform.ErrInvalid)
	_, _, err = nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: queued.ID, After: chunkID})
	wantThreadError(t, err, platform.ErrInvalid)
	resumed, _, err = nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: first.ID, After: chunkID})
	must(t, err)
	if len(resumed) != 2 || resumed[0].Type != "message.completed" {
		t.Fatal("resuming from a chunk did not yield the final message")
	}
	expireChunkFixture(t, nextStore, key, first.ID)
	resumed, _, err = nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: first.ID, After: chunkID})
	must(t, err)
	if len(resumed) != 2 || resumed[0].Type != "message.completed" {
		t.Fatal("a pruned chunk cursor failed to resume at the final message")
	}

	second := send(nextStore, sessionA, "second", "write a file")
	const longLease = 10 * time.Minute
	next, err := nextStore.Claim(ctx, key, nextWorker, longLease, runTimeout)
	must(t, err)
	secondArgs := append(workspaceArgs(key), second.ID)
	stored, err = scanDurableRun(a.pool.QueryRow(ctx, runSelect+" AND id=$4", secondArgs...), key)
	must(t, err)
	if stored.leaseUntil == nil || !stored.leaseUntil.Equal(next.Run.StartedAt.Add(runTimeout+piRunCleanupGrace)) {
		t.Fatalf("initial lease exceeded the cleanup deadline: %v", stored.leaseUntil)
	}
	next, err = nextStore.Prepare(ctx, next)
	must(t, err)
	if next.Run.ID != second.ID || next.WorkerID == claim.WorkerID || next.ContextRevision != 1 || next.ContextGeneration != 1 ||
		next.Snapshot.LeafID == nil || *next.Snapshot.LeafID != leaf || string(next.Snapshot.JSONL) != string(result.Snapshot.JSONL) {
		t.Fatal("cold Worker did not load the first Worker’s committed context")
	}
	must(t, nextStore.BeforeDispatch(ctx, next, dispatch))
	must(t, nextStore.Append(ctx, next, []thread.Event{{Kind: "message.delta",
		Payload: json.RawMessage(`{"messageId":"partial","text":"partial output before Worker loss"}`)}}))
	cancelReq := platform.CancelRunRequest{Workspace: key, RunID: second.ID, RequestKey: "running-cancel"}
	cancelAck, err := a.CancelRun(ctx, cancelReq)
	must(t, err)
	wantThreadError(t, nextStore.BeforeDispatch(ctx, next, dispatch), platform.ErrNotReady)
	requested, err = nextStore.Renew(ctx, next, longLease)
	must(t, err)
	if !requested {
		t.Fatal("running cancellation not visible to the owner")
	}
	replayCancel, err := a.CancelRun(ctx, cancelReq)
	must(t, err)
	stored, err = scanDurableRun(a.pool.QueryRow(ctx, runSelect+" AND id=$4", secondArgs...), key)
	must(t, err)
	if !cancelAck.UpdatedAt.Equal(replayCancel.UpdatedAt) || stored.leaseUntil == nil ||
		!stored.leaseUntil.Equal(cancelAck.UpdatedAt.Add(piRunCleanupGrace)) {
		t.Fatalf("cancel replay or renewal postponed the cleanup deadline: %v", stored.leaseUntil)
	}
	// Model a cancellation past its deadline with a lease renewed by an older Worker.
	_, err = a.pool.Exec(ctx, `UPDATE a8s_pi_runs
SET updated_at=clock_timestamp()-2*$5::bigint*interval '1 millisecond', lease_until=clock_timestamp()+interval '10 minutes'
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)`, append(secondArgs, piRunCleanupGrace.Milliseconds())...)
	must(t, err)
	_, err = nextStore.Renew(ctx, next, longLease)
	wantThreadError(t, err, thread.ErrLeaseLost)
	wantThreadError(t, nextStore.Finish(ctx, next, thread.Result{Status: platform.RunCancelled, Quiescent: true}), thread.ErrLeaseLost)
	must(t, a.Expire(ctx, key))
	unknown, err := a.GetRun(ctx, key, second.ID)
	must(t, err)
	if unknown.Status != platform.RunOutcomeUnknown || !unknown.Unresolved || unknown.Outcome.Code != "LEASE_EXPIRED" {
		t.Fatal("expired Run was not quarantined")
	}
	_, err = a.Claim(ctx, key, "worker-c", lease, runTimeout)
	wantThreadError(t, err, platform.ErrNotFound)
	_, err = a.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sessionB.ID, RequestKey: "probe", Text: "new input"})
	wantThreadError(t, err, platform.ErrNotReady)
	_, err = nextStore.Renew(ctx, next, lease)
	wantThreadError(t, err, thread.ErrLeaseLost)
	_, err = nextStore.Completed(ctx, next, result)
	wantThreadError(t, err, thread.ErrLeaseLost)
	wantThreadError(t, a.ConfirmIsolation(ctx, key, first.ID, "wrong run"), platform.ErrConflict)
	must(t, a.ConfirmIsolation(ctx, key, second.ID, "test fixture stopped and isolated its prior writer"))
	after, err := b.GetRun(ctx, key, second.ID)
	must(t, err)
	if after.Status != platform.RunOutcomeUnknown || after.Unresolved {
		t.Fatal("isolation incorrectly changed the original outcome")
	}
	recent, _, err := b.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: second.ID})
	must(t, err)
	foundPartial := false
	for _, event := range recent {
		foundPartial = foundPartial || event.Type == "message.delta"
	}
	if !foundPartial {
		t.Fatal("recent lost Worker output could not be replayed")
	}
	send(a, sessionA, "failed-preflight", "temporary preparation error")
	preflight, err := a.Claim(ctx, key, "worker-c", lease, runTimeout)
	must(t, err)
	must(t, a.Finish(ctx, preflight, thread.Result{Status: platform.RunFailed, Quiescent: true}))
	third := send(a, sessionA, "continue", "continue")
	continued, err := a.Claim(ctx, key, "worker-c", lease, runTimeout)
	must(t, err)
	continued, err = a.Prepare(ctx, continued)
	must(t, err)
	if continued.Run.ID != third.ID || continued.ContextRevision != 1 || !strings.Contains(continued.RecoveryNote, "unknown") ||
		!strings.Contains(continued.RecoveryNote, "write a file") {
		t.Fatal("continuation missed the committed context or the old unknown")
	}
	appended := append(bytes.Clone(result.Snapshot.JSONL), []byte("{\"type\":\"compaction\",\"summary\":\"retained\"}\n")...)
	must(t, a.Finish(ctx, continued, thread.Result{Status: platform.RunCompleted, Quiescent: true,
		Snapshot: thread.Snapshot{JSONL: appended, LeafID: &leaf}}))
	send(b, sessionA, "rewrite", "rewrite the native prefix")
	rewritten, err := b.Claim(ctx, key, "worker-b", lease, runTimeout)
	must(t, err)
	rewritten, err = b.Prepare(ctx, rewritten)
	must(t, err)
	if !bytes.Equal(rewritten.Snapshot.JSONL, appended) || rewritten.ContextEntryCount != 2 ||
		rewritten.ContextGeneration != 1 || rewritten.ContextRevision != 2 {
		t.Fatal("an append did not retain and extend the original generation")
	}
	replacement := []byte("{\"type\":\"session\",\"version\":2}\n{\"type\":\"message\"}\n")
	must(t, b.Finish(ctx, rewritten, thread.Result{Status: platform.RunCompleted, Quiescent: true,
		Snapshot: thread.Snapshot{JSONL: replacement, LeafID: &leaf}}))
	send(a, sessionA, "restore", "restore the new generation")
	restore, err := a.Claim(ctx, key, "worker-a", lease, runTimeout)
	must(t, err)
	restore, err = a.Prepare(ctx, restore)
	must(t, err)
	if restore.ContextGeneration != 2 || restore.ContextRevision != 3 || !bytes.Equal(restore.Snapshot.JSONL, replacement) {
		t.Fatal("the new generation included previous native entries")
	}
	must(t, a.Finish(ctx, restore, thread.Result{Status: platform.RunCancelled, Quiescent: true}))
}

func expireChunkFixture(t *testing.T, store *PIThreads, key platform.Key, runID string) {
	t.Helper()
	ctx := t.Context()
	args := append(workspaceArgs(key), runID)
	_, err := store.pool.Exec(ctx, `UPDATE a8s_pi_runs SET finished_at=clock_timestamp()-interval '11 minutes'
WHERE (tenant_id,project_id,workspace_id,id)=($1,$2,$3,$4)`, args...)
	must(t, err)
	must(t, store.PruneChunks(ctx, key))
	var chunks, longTermDeltas int
	must(t, store.pool.QueryRow(ctx, `SELECT
  (SELECT count(*) FROM a8s_pi_event_chunks WHERE (tenant_id,project_id,workspace_id,run_id)=($1,$2,$3,$4)),
  (SELECT count(*) FROM a8s_pi_events WHERE (tenant_id,project_id,workspace_id,run_id)=($1,$2,$3,$4)
   AND type='message.delta')`, args...).Scan(&chunks, &longTermDeltas))
	if chunks != 0 || longTermDeltas != 0 {
		t.Fatal("expired chunks or permanent copies of their text remained")
	}
}

func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func wantThreadError(t *testing.T, got, want error) {
	t.Helper()
	if !errors.Is(got, want) {
		t.Fatalf("got %v, want %v", got, want)
	}
}
