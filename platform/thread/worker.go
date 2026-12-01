package thread

import (
	"context"
	"encoding/json"
	"errors"
	"log/slog"
	"sync"
	"time"

	"github.com/jingyugao/a8s/platform"
)

var (
	ErrLeaseLost = errors.New("Pi Run lease is no longer held")
	errCancelled = errors.New("Pi Run cancellation requested")
)

const (
	writeTimeout = 4 * time.Second
	flushEvery   = 200 * time.Millisecond
	maxBatch     = 64
	maxBatchSize = 128 << 10
	MaxEventSize = 1 << 20
)

type Config struct {
	Workspace                                  platform.Key
	ID                                         string
	Heartbeat, Lease, RunTimeout, PollInterval time.Duration
}

type Worker struct {
	store  Store
	runner Runner
	cfg    Config
}

func NewWorker(store Store, runner Runner, cfg Config) (*Worker, error) {
	if cfg.Heartbeat == 0 {
		cfg.Heartbeat = 10 * time.Second
	}
	if cfg.Lease == 0 {
		cfg.Lease = 45 * time.Second
	}
	if cfg.RunTimeout == 0 {
		cfg.RunTimeout = 15 * time.Minute
	}
	if cfg.PollInterval == 0 {
		cfg.PollInterval = time.Second
	}
	if store == nil || runner == nil || cfg.Workspace.Validate() != nil || platform.ValidateID(cfg.ID) != nil ||
		cfg.Heartbeat < time.Millisecond || cfg.Lease/2 < cfg.Heartbeat || cfg.RunTimeout < time.Millisecond || cfg.PollInterval < time.Millisecond {
		return nil, platform.ErrInvalid
	}
	return &Worker{store: store, runner: runner, cfg: cfg}, nil
}

// Serve polls its provisioned Workspace. A polling failure only delays work;
// an ambiguous claim can expire in storage but never causes a local dispatch.
func (w *Worker) Serve(ctx context.Context) error {
	var maintenance sync.WaitGroup
	// A blocked Runner must leave lease expiry available to this Worker.
	maintenance.Go(func() {
		w.maintain(ctx, w.cfg.PollInterval, w.store.Expire, "Pi Worker lease expiry check failed")
	})
	maintenance.Go(func() {
		w.maintain(ctx, time.Minute, w.store.PruneChunks, "Pi Worker chunk cleanup failed")
	})
	defer maintenance.Wait()
	for ctx.Err() == nil {
		callCtx, cancel := context.WithTimeout(ctx, writeTimeout)
		claim, err := w.store.Claim(callCtx, w.cfg.Workspace, w.cfg.ID, w.cfg.Lease, w.cfg.RunTimeout)
		cancel()
		switch {
		case err == nil:
			if err := w.execute(ctx, claim); err != nil {
				slog.Warn("Pi Run finalization could not be confirmed", "run_id", claim.Run.ID)
			}
			continue
		case errors.Is(err, platform.ErrNotFound):
			// There is no eligible queued Run.
		case ctx.Err() == nil:
			slog.Warn("Pi Worker queue poll failed", "worker_id", w.cfg.ID)
		}
		timer := time.NewTimer(w.cfg.PollInterval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
		}
	}
	return ctx.Err()
}

func (w *Worker) maintain(ctx context.Context, interval time.Duration, task func(context.Context, platform.Key) error, message string) {
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for ctx.Err() == nil {
		callCtx, cancel := context.WithTimeout(ctx, writeTimeout)
		err := task(callCtx, w.cfg.Workspace)
		cancel()
		if err != nil && ctx.Err() == nil {
			slog.Warn(message, "worker_id", w.cfg.ID)
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			return
		}
	}
}

func (w *Worker) execute(ctx context.Context, claim Claim) error {
	// Preserve the lease while a cancelled child reconciles accepted Box work.
	// Store operations are bounded even during host shutdown.
	maintenance, stop := context.WithCancel(context.WithoutCancel(ctx))
	defer stop()
	deadline, end := context.WithTimeout(ctx, w.cfg.RunTimeout)
	defer end()
	run, abort := context.WithCancelCause(deadline)
	defer abort(nil)
	batch := &eventBatch{ctx: maintenance, store: w.store, claim: claim, abort: abort}
	var tasks sync.WaitGroup
	tasks.Go(func() {
		ticker := time.NewTicker(w.cfg.Heartbeat)
		defer ticker.Stop()
		for {
			callCtx, cancel := context.WithTimeout(maintenance, min(writeTimeout, w.cfg.Heartbeat))
			requested, err := w.store.Renew(callCtx, claim, w.cfg.Lease)
			cancel()
			if err != nil {
				abort(ErrLeaseLost)
				if errors.Is(err, ErrLeaseLost) {
					return
				}
			} else if requested {
				abort(errCancelled)
			}
			select {
			case <-ticker.C:
			case <-maintenance.Done():
				return
			}
		}
	})
	tasks.Go(func() {
		ticker := time.NewTicker(flushEvery)
		defer ticker.Stop()
		for {
			select {
			case <-ticker.C:
				batch.mu.Lock()
				_ = batch.flush()
				batch.mu.Unlock()
			case <-maintenance.Done():
				return
			}
		}
	})

	prepared, prepareErr := w.store.Prepare(run, claim)
	finishClaim := claim
	result := Result{Status: platform.RunFailed, Code: "PI_RUN_FAILED", Quiescent: true}
	if prepareErr == nil {
		finishClaim = prepared
		result, _ = w.runner.Execute(run, prepared, Hooks{
			Event: batch.add,
			BeforeDispatch: func(dispatch Dispatch) error {
				if err := run.Err(); err != nil {
					return err
				}
				batch.mu.Lock()
				defer batch.mu.Unlock()
				if err := batch.flush(); err != nil {
					return err
				}
				callCtx, cancel := context.WithTimeout(run, writeTimeout)
				defer cancel()
				err := w.store.BeforeDispatch(callCtx, claim, dispatch)
				if err != nil {
					abort(err)
				}
				return err
			},
		})
	}
	batch.mu.Lock()
	eventErr := batch.flush()
	batch.mu.Unlock()

	switch {
	case !result.Quiescent:
		result = Result{Status: platform.RunOutcomeUnknown, Code: "TOOL_OUTCOME_UNKNOWN"}
	case errors.Is(context.Cause(run), context.DeadlineExceeded):
		result = Result{Status: platform.RunInterrupted, Code: "RUN_TIMEOUT", Quiescent: true}
	case errors.Is(context.Cause(run), errCancelled):
		result = Result{Status: platform.RunCancelled, Code: "CANCEL_REQUESTED", Quiescent: true}
	case ctx.Err() != nil && result.Status != platform.RunCompleted:
		result = Result{Status: platform.RunInterrupted, Code: "WORKER_STOPPED", Quiescent: true}
	case eventErr != nil && result.Status == platform.RunCompleted:
		result = Result{Status: platform.RunFailed, Code: "EVENT_PERSIST_FAILED", Quiescent: true}
	case !result.Status.Terminal():
		result = Result{Status: platform.RunFailed, Code: "PI_RUN_FAILED", Quiescent: true}
	}

	// A disconnected COMMIT can still succeed. Read before retrying and keep
	// the same claim and result. The Runner is called exactly once.
	var finishErr error
	for range 2 {
		callCtx, cancel := context.WithTimeout(maintenance, writeTimeout)
		finishErr = w.store.Finish(callCtx, finishClaim, result)
		cancel()
		if finishErr == nil {
			break
		}
		checkCtx, done := context.WithTimeout(maintenance, writeTimeout)
		confirmed, err := w.store.Completed(checkCtx, claim, result)
		done()
		if confirmed && err == nil {
			finishErr = nil
			break
		}
		if err != nil || errors.Is(finishErr, ErrLeaseLost) {
			break
		}
	}
	stop()
	tasks.Wait()
	return finishErr
}

type eventBatch struct {
	mu     sync.Mutex
	ctx    context.Context
	store  Store
	claim  Claim
	abort  context.CancelCauseFunc
	events []Event
	bytes  int
	err    error
}

func (b *eventBatch) add(kind string, payload json.RawMessage) error {
	b.mu.Lock()
	defer b.mu.Unlock()
	if b.err != nil {
		return b.err
	}
	if len(payload) > MaxEventSize {
		return platform.ErrInvalid
	}
	if b.bytes+len(payload) > maxBatchSize || len(b.events) == maxBatch {
		if err := b.flush(); err != nil {
			return err
		}
	}
	if kind == "message.delta" && len(b.events) > 0 {
		last := &b.events[len(b.events)-1]
		if last.Kind == kind {
			if joined := joinDelta(last.Payload, payload); joined != nil {
				b.bytes += len(joined) - len(last.Payload)
				last.Payload = joined
				return nil
			}
		}
	}
	b.events = append(b.events, Event{Kind: kind, Payload: append(json.RawMessage(nil), payload...)})
	b.bytes += len(payload)
	return nil
}

func (b *eventBatch) flush() error {
	if b.err == nil && len(b.events) > 0 {
		callCtx, cancel := context.WithTimeout(b.ctx, writeTimeout)
		b.err = b.store.Append(callCtx, b.claim, b.events)
		cancel()
		b.events, b.bytes = nil, 0
		if b.err != nil {
			b.abort(b.err)
		}
	}
	return b.err
}

func joinDelta(first, next json.RawMessage) json.RawMessage {
	type delta struct {
		MessageID string `json:"messageId"`
		Text      string `json:"text"`
	}
	var a, b delta
	if json.Unmarshal(first, &a) != nil || json.Unmarshal(next, &b) != nil || a.MessageID == "" || a.MessageID != b.MessageID {
		return nil
	}
	a.Text += b.Text
	joined, err := json.Marshal(a)
	if err != nil || len(joined) > 64<<10 {
		return nil
	}
	return joined
}
