package storage

import (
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

// The integration runner applies platform.sql to a new local cluster. The
// routine suite has no database dependency and never applies migrations.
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
		run, err := store.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: session.ID, RequestKey: requestKey, Text: text})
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
	_, err = a.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sessionA.ID, RequestKey: "first", Text: "different"})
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
		if event.Type == "box.dispatch" || strings.Contains(string(event.Payload), dispatch.ID) {
			t.Fatal("private dispatch leaked into the public event page")
		}
	}
	resumed, _, err := nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: first.ID, After: events[2].ID, Limit: 20})
	must(t, err)
	if len(resumed) != 2 {
		t.Fatal("replay skipped an event after the cursor")
	}
	_, _, err = nextStore.QueryEventPage(ctx, platform.EventQuery{Workspace: key, RunID: queued.ID, After: events[2].ID})
	wantThreadError(t, err, platform.ErrInvalid)

	second := send(nextStore, sessionA, "second", "write a file")
	next, err := nextStore.Claim(ctx, key, nextWorker, 2*time.Second, runTimeout)
	must(t, err)
	next, err = nextStore.Prepare(ctx, next)
	must(t, err)
	if next.Run.ID != second.ID || next.WorkerID == claim.WorkerID || next.ContextRevision != 1 ||
		next.Snapshot.LeafID == nil || *next.Snapshot.LeafID != leaf || string(next.Snapshot.JSONL) != string(result.Snapshot.JSONL) {
		t.Fatal("cold Worker did not load the first Worker’s committed context")
	}
	must(t, nextStore.BeforeDispatch(ctx, next, dispatch))
	_, err = a.CancelRun(ctx, platform.CancelRunRequest{Workspace: key, RunID: second.ID, RequestKey: "running-cancel"})
	must(t, err)
	wantThreadError(t, nextStore.BeforeDispatch(ctx, next, dispatch), platform.ErrNotReady)
	requested, err = nextStore.Renew(ctx, next, 150*time.Millisecond)
	must(t, err)
	if !requested {
		t.Fatal("running cancellation not visible to the owner")
	}
	timer := time.NewTimer(200 * time.Millisecond)
	select {
	case <-timer.C:
	case <-ctx.Done():
		timer.Stop()
		t.Fatal("verification interrupted")
	}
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
