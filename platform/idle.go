package platform

import (
	"context"
	"errors"
	"time"
)

// boxQuiescence is an optional private Harness capability. A host without it
// must not checkpoint: a terminal Run projection alone cannot prove that
// tool cleanup and idle Session maintenance have finished.
type boxQuiescence interface {
	BoxQuiescent(context.Context, string) (bool, error)
}

// ReconcileIdleBox is a scale-to-zero policy tick for a provisioned Workspace.
// A zero duration disables the policy. Reads and event subscribers never wake
// a Box. Only admission (new Session or new Run) invokes the inverse operation.
func (s *Service) ReconcileIdleBox(ctx context.Context, key Key, idleAfter time.Duration) error {
	if idleAfter < 0 {
		return ErrInvalid
	}
	if idleAfter == 0 {
		return nil
	}
	if err := key.Validate(); err != nil {
		return err
	}
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	st, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return err
	}
	w := st.Workspace
	if w.BoxPower != BoxAwake || st.checkAdmission() != nil || w.DesiredVersionID != w.AvailableVersionID {
		return nil
	}
	lastActivity := st.Operations[w.OperationID].UpdatedAt
	for _, r := range st.Runs {
		if r.Active() || r.Status == RunOutcomeUnknown || r.CancelPending {
			return nil
		}
		if r.UpdatedAt.After(lastActivity) {
			lastActivity = r.UpdatedAt
		}
	}
	for _, session := range st.Sessions {
		if session.Status == SessionCreating || session.Status == SessionUnknown {
			return nil
		}
		if session.CreatedAt.After(lastActivity) {
			lastActivity = session.CreatedAt
		}
	}
	if lastActivity.IsZero() || now().Sub(lastActivity) < idleAfter {
		return nil
	}
	rt, err := s.runtime(ctx, w)
	if err != nil || rt.BoxLifecycle == nil {
		return err
	}
	probe, ok := rt.Harness.(boxQuiescence)
	if !ok {
		return ErrNotReady
	}
	quiet, err := probe.BoxQuiescent(ctx, w.ID)
	if err != nil || !quiet {
		return err
	}
	// Any competing admission, update, or lifecycle operation invalidates this
	// observation. Claim the same CAS revision before sending the mutation.
	op := startOperation(&st, OperationSuspend, "")
	if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
		return nil // a later policy tick can obtain a fresh observation
	} else if err != nil {
		return err
	}
	_, err = s.finishOperation(ctx, key, op, rt.BoxLifecycle.Suspend(ctx))
	return err
}

// wakeForAdmission reports whether the caller should reload the aggregate.
// Check request receipts first, so a replay does not wake a sleeping Box.
func (s *Service) wakeForAdmission(ctx context.Context, st WorkspaceState, afterWake bool) (bool, error) {
	w := st.Workspace
	if w.Status != WorkspaceReady || w.DesiredState != Online || w.VersionUncertain {
		return false, ErrNotReady
	}
	op := st.Operations[w.OperationID]
	if op.Status == OperationRunning && (op.Kind == OperationSuspend || op.Kind == OperationResume || afterWake && op.Kind == OperationSync) {
		timer := time.NewTimer(100 * time.Millisecond)
		defer timer.Stop()
		for {
			select {
			case <-ctx.Done():
				return false, ErrNotReady
			case <-timer.C:
				current, err := s.store.LoadWorkspace(ctx, w.Key)
				if err != nil {
					return false, err
				}
				if current.Operations[op.ID].Status != OperationRunning {
					return true, nil
				}
				timer.Reset(100 * time.Millisecond)
			}
		}
	}
	if w.BoxPower == BoxUnknown {
		return false, ErrNotReady
	}
	if w.BoxPower != BoxSuspended || op.Status == OperationRunning {
		if err := st.checkAdmission(); err != nil {
			return false, err
		}
		// A version published during sleep was deliberately not synced. Give
		// it one reconciliation before the first post-wake admission. The sync
		// CAS prevents another caller from dispatching during activation.
		if op.Kind == OperationResume && w.DesiredVersionID != w.AvailableVersionID {
			if _, err := s.ReconcilePendingVersion(ctx, w.Key); err == nil || errors.Is(err, ErrNotReady) && !errors.Is(err, ErrSandboxChanged) {
				return true, nil // the background reconciler may have claimed the sync
			} else if !errors.Is(err, ErrSandboxChanged) && !errors.Is(err, ErrRejected) {
				return false, err
			}
		}
		return false, nil
	}
	rt, err := s.runtime(ctx, w)
	if err != nil {
		return false, err
	}
	if rt.BoxLifecycle == nil {
		return false, ErrNotReady
	}
	op = startOperation(&st, OperationResume, "")
	if err := s.saveWorkspace(ctx, st); errors.Is(err, ErrConflict) {
		return true, nil
	} else if err != nil {
		return false, err
	}
	_, err = s.finishOperation(ctx, w.Key, op, rt.BoxLifecycle.EnsureRunning(ctx))
	if err != nil {
		// The power transition can be ambiguous, but no Session or prompt was
		// dispatched. Do not report an ambiguous prompt or replay the mutation.
		return false, ErrNotReady
	}
	return true, nil
}
