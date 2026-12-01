package thread

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/jingyugao/a8s/platform"
)

type testStore struct {
	Store
	renew     func() (bool, error)
	writes    []string
	events    []Event
	finishes  []Result
	confirmed bool
	completed int
}

func (s *testStore) Prepare(_ context.Context, c Claim) (Claim, error) { return c, nil }
func (s *testStore) Renew(context.Context, Claim, time.Duration) (bool, error) {
	return s.renew()
}
func (s *testStore) BeforeDispatch(context.Context, Claim, Dispatch) error {
	s.writes = append(s.writes, "intent")
	return nil
}
func (s *testStore) Append(_ context.Context, _ Claim, events []Event) error {
	s.events = append(s.events, events...)
	s.writes = append(s.writes, "events")
	return nil
}
func (s *testStore) Finish(_ context.Context, _ Claim, result Result) error {
	s.finishes = append(s.finishes, result)
	if len(s.finishes) == 1 {
		return platform.ErrOutcomeUnknown // COMMIT response lost
	}
	return nil
}
func (s *testStore) Completed(context.Context, Claim, Result) (bool, error) {
	s.completed++
	return s.confirmed, nil
}

type runFunc func(context.Context, Claim, Hooks) (Result, error)

func (r runFunc) Execute(ctx context.Context, claim Claim, hooks Hooks) (Result, error) {
	return r(ctx, claim, hooks)
}

func testWorker(t *testing.T, store Store, run Runner, timeout time.Duration) *Worker {
	t.Helper()
	w, err := NewWorker(store, run, Config{Workspace: platform.Key{Scope: platform.Scope{TenantID: "t", ProjectID: "p"}, ID: "w"},
		ID: "worker", RunTimeout: timeout})
	if err != nil {
		t.Fatal(err)
	}
	return w
}

func TestGateFlushesEventsBeforeDispatchAndFinalizesExactlyOnce(t *testing.T) {
	for _, tc := range []struct {
		name        string
		committed   bool
		finishCalls int
	}{{"commit confirmed", true, 1}, {"retry transaction", false, 2}} {
		t.Run(tc.name, func(t *testing.T) {
			db := &testStore{confirmed: tc.committed, renew: func() (bool, error) { return false, nil }}
			executions := 0
			run := runFunc(func(_ context.Context, _ Claim, hooks Hooks) (Result, error) {
				executions++
				for _, delta := range []string{
					`{"messageId":"first","text":"hel"}`, `{"messageId":"first","text":"lo"}`,
					`{"messageId":"next","text":"world"}`,
				} {
					if err := hooks.Event("message.delta", json.RawMessage(delta)); err != nil {
						return Result{}, err
					}
				}
				if err := hooks.BeforeDispatch(Dispatch{ID: "command"}); err != nil {
					return Result{}, err
				}
				db.writes = append(db.writes, "dispatched")
				return Result{Status: platform.RunCompleted, Quiescent: true, Snapshot: Snapshot{JSONL: []byte("snapshot\n")}}, nil
			})
			if err := testWorker(t, db, run, time.Minute).execute(t.Context(), Claim{}); err != nil {
				t.Fatal(err)
			}
			if executions != 1 || db.completed != 1 || len(db.finishes) != tc.finishCalls {
				t.Fatalf("executions=%d completed=%d finish=%d", executions, db.completed, len(db.finishes))
			}
			if !slices.Equal(db.writes, []string{"events", "intent", "dispatched"}) || len(db.events) != 2 ||
				string(db.events[0].Payload) != `{"messageId":"first","text":"hello"}` {
				t.Fatalf("writes=%v, events=%v", db.writes, db.events)
			}
		})
	}
}

func TestStopDoesNotAuthorizeMoreTools(t *testing.T) {
	for _, tc := range []struct {
		name      string
		timeout   time.Duration
		requested bool
		renewErr  error
		quiet     bool
		status    platform.RunStatus
	}{
		{"lost lease", time.Minute, false, ErrLeaseLost, false, platform.RunOutcomeUnknown},
		{"cancel request", time.Minute, true, nil, true, platform.RunCancelled},
		{"run timeout", 10 * time.Millisecond, false, nil, true, platform.RunInterrupted},
	} {
		t.Run(tc.name, func(t *testing.T) {
			db := &testStore{confirmed: true, renew: func() (bool, error) { return tc.requested, tc.renewErr }}
			run := runFunc(func(ctx context.Context, _ Claim, hooks Hooks) (Result, error) {
				<-ctx.Done()
				if err := hooks.BeforeDispatch(Dispatch{ID: "late"}); !errors.Is(err, ctx.Err()) {
					t.Fatalf("cancelled dispatch returned %v", err)
				}
				return Result{Status: platform.RunCancelled, Quiescent: tc.quiet}, nil
			})
			if err := testWorker(t, db, run, tc.timeout).execute(t.Context(), Claim{}); err != nil {
				t.Fatal(err)
			}
			if len(db.writes) != 0 || len(db.finishes) != 1 || db.finishes[0].Status != tc.status {
				t.Fatalf("writes=%v, finish=%v", db.writes, db.finishes)
			}
		})
	}
}

type expiryStore struct {
	testStore
	claimed   bool
	cleaning  <-chan struct{}
	reconcile chan struct{}
}

func (s *expiryStore) Claim(context.Context, platform.Key, string, time.Duration, time.Duration) (Claim, error) {
	if s.claimed {
		return Claim{}, platform.ErrNotFound
	}
	s.claimed = true
	return Claim{}, nil
}

func (s *expiryStore) Expire(context.Context, platform.Key) error {
	select {
	case <-s.cleaning:
		select {
		case s.reconcile <- struct{}{}:
		default:
		}
	default:
	}
	return nil
}

func (s *expiryStore) PruneChunks(context.Context, platform.Key) error { return nil }

func TestWorkerChecksExpiryWhileRunnerIsStuckInCleanup(t *testing.T) {
	cleaning, release := make(chan struct{}), make(chan struct{})
	db := &expiryStore{
		testStore: testStore{confirmed: true, renew: func() (bool, error) { return true, nil }},
		cleaning:  cleaning, reconcile: make(chan struct{}, 1),
	}
	runner := runFunc(func(ctx context.Context, _ Claim, _ Hooks) (Result, error) {
		<-ctx.Done()
		close(cleaning)
		<-release
		return Result{Status: platform.RunOutcomeUnknown}, nil
	})
	w := testWorker(t, db, runner, time.Minute)
	w.cfg.PollInterval = 5 * time.Millisecond
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	done := make(chan error, 1)
	go func() { done <- w.Serve(ctx) }()
	t.Cleanup(func() {
		cancel()
		close(release)
		if err := <-done; !errors.Is(err, ctx.Err()) {
			t.Errorf("Worker.Serve returned %v", err)
		}
	})
	select {
	case <-db.reconcile:
	case <-ctx.Done():
		t.Fatal("Worker did not check expiry while its Runner was stuck")
	}
}
