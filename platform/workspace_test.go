package platform_test

import (
	"context"
	"errors"
	"testing"
	"time"

	p "github.com/jingyugao/a8s/platform"
)

func TestRejectedSyncKeepsOldVersionAndOfflineIsExplicit(t *testing.T) {
	ctx := context.Background()
	s, store, h, w, session := ready(t)
	syncs := 0
	h.sync = func(context.Context, string, p.HarnessVersion) error { syncs++; return p.ErrRejected }
	v2 := publish("v2")
	v2.ManifestDigest = digest("d")
	out, err := s.PublishAgent(ctx, v2)
	must(t, err)
	if out.Rollout != p.RolloutBlocked || syncs != 1 {
		t.Fatalf("rollout=%s syncs=%d", out.Rollout, syncs)
	}
	_, err = s.PublishAgent(ctx, v2)
	must(t, err)
	_, err = s.ReconcilePendingVersion(ctx, w.Key)
	is(t, err, p.ErrRejected)
	current, err := s.GetWorkspace(ctx, w.Key)
	must(t, err)
	if current.DesiredVersionID != "v2" || current.AvailableVersionID != "v1" || current.Box != w.Box || syncs != 1 {
		t.Fatal(current, syncs)
	}
	h.start = func(_ context.Context, in p.StartRunRequest) (p.RunReceipt, error) {
		return receipt(in, "v1", p.RunRunning), nil
	}
	r, err := s.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "start", Text: "hello"})
	must(t, err)
	offline := p.SetWorkspaceStateRequest{Workspace: w.Key, DesiredState: p.Offline, RequestKey: "offline"}
	_, err = s.SetWorkspaceDesiredState(ctx, offline)
	is(t, err, p.ErrNotReady)
	h.cancel = func(_ context.Context, id string) (p.RunReceipt, error) {
		if id != r.ID {
			t.Error(id)
		}
		return runReceipt(r, p.RunCancelled), nil
	}
	r, err = s.CancelRun(ctx, p.CancelRunRequest{Workspace: w.Key, RunID: r.ID, RequestKey: "cancel"})
	must(t, err)
	if r.Status != p.RunCancelled {
		t.Fatal(r)
	}
	drains := 0
	h.drain = func(_ context.Context, id string) (bool, error) {
		drains++
		st, err := store.LoadWorkspace(ctx, w.Key)
		must(t, err)
		if id != w.ID || st.Workspace.DesiredState != p.Offline || st.Workspace.Status != p.WorkspaceDraining {
			t.Errorf("drain before admission closure: %#v", st.Workspace)
		}
		return true, nil
	}
	stopped, err := s.SetWorkspaceDesiredState(ctx, offline)
	must(t, err)
	replay, err := s.SetWorkspaceDesiredState(ctx, offline)
	must(t, err)
	if stopped != replay || stopped.Status != p.WorkspaceDrained || stopped.Harness != w.Harness || stopped.Box != w.Box || drains != 1 {
		t.Fatal(stopped, replay, drains)
	}
	v3 := publish("v3")
	v3.ManifestDigest = digest("e")
	_, err = s.PublishAgent(ctx, v3)
	must(t, err)
	stopped, err = s.GetWorkspace(ctx, w.Key)
	must(t, err)
	if stopped.DesiredVersionID != "v3" || stopped.Status != p.WorkspaceDrained || syncs != 1 || drains != 1 {
		t.Fatal(stopped)
	}
}

func TestLostSyncBlocksDispatchAndSandboxChangeDoesNotSync(t *testing.T) {
	t.Run("unknown", func(t *testing.T) {
		ctx := context.Background()
		s, _, h, w, session := ready(t)
		syncs := 0
		h.sync = func(context.Context, string, p.HarnessVersion) error { syncs++; return context.DeadlineExceeded }
		v2 := publish("v2")
		v2.ManifestDigest = digest("e")
		pub, err := s.PublishAgent(ctx, v2)
		must(t, err)
		ws, err := s.GetWorkspace(ctx, w.Key)
		must(t, err)
		if pub.Rollout != p.RolloutBlocked || !ws.VersionUncertain || ws.AvailableVersionID != "v1" || ws.DesiredVersionID != "v2" {
			t.Fatal(pub.Rollout, ws)
		}
		_, err = s.ReconcileWorkspace(ctx, w.Key)
		is(t, err, p.ErrOutcomeUnknown)
		_, err = s.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "no", Text: "hello"})
		is(t, err, p.ErrNotReady)
		if syncs != 1 {
			t.Fatal("retried ambiguous sync")
		}
	})
	t.Run("sandbox", func(t *testing.T) {
		ctx := context.Background()
		s, _, h, w, _ := ready(t)
		h.sync = func(context.Context, string, p.HarnessVersion) error {
			t.Error("changed sandbox must not sync")
			return nil
		}
		v2 := publish("v2")
		v2.Sandbox.Image = "registry.test/other:latest"
		pub, err := s.PublishAgent(ctx, v2)
		must(t, err)
		if pub.Rollout != p.RolloutBlocked {
			t.Fatal(pub.Rollout)
		}
		ws, err := s.ReconcileWorkspace(ctx, w.Key)
		is(t, err, p.ErrSandboxChanged)
		if ws.Box != w.Box || ws.Harness != w.Harness || ws.AvailableVersionID != "v1" {
			t.Fatal(ws)
		}
	})
}

func TestConcurrentPublicationKeepsOperationSerial(t *testing.T) {
	ctx := context.Background()
	s, _, h, w, _ := ready(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	h.sync = func(c context.Context, _ string, v p.HarnessVersion) error {
		if v.ID == "v2" {
			close(entered)
			select {
			case <-release:
			case <-c.Done():
				return c.Err()
			}
		}
		return nil
	}
	done := make(chan error, 1)
	go func() { _, err := s.PublishAgent(ctx, publish("v2")); done <- err }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("sync never entered")
	}
	latest, err := s.PublishAgent(ctx, publish("v3"))
	must(t, err)
	if latest.Rollout != p.RolloutPending {
		t.Fatal(latest.Rollout)
	}
	current, err := s.GetWorkspace(ctx, w.Key)
	must(t, err)
	if current.DesiredVersionID != "v3" || current.AvailableVersionID != "v1" {
		t.Fatal(current)
	}
	_, err = s.ReconcilePendingVersion(ctx, w.Key)
	is(t, err, p.ErrNotReady)
	close(release)
	must(t, <-done)
	current, err = s.GetWorkspace(ctx, w.Key)
	must(t, err)
	if current.DesiredVersionID != "v3" || current.AvailableVersionID != "v2" {
		t.Fatal(current)
	}
	current, err = s.ReconcilePendingVersion(ctx, w.Key)
	must(t, err)
	if current.AvailableVersionID != "v3" {
		t.Fatal(current)
	}
}

func TestCreateSessionAndRejectedRunReplay(t *testing.T) {
	ctx := context.Background()
	s, _, h, w, _ := ready(t)
	var creates int
	h.create = func(context.Context, string, string, p.HarnessVersion) error {
		creates++
		return context.DeadlineExceeded
	}
	req := p.CreateSessionRequest{Workspace: w.Key, RequestKey: "unknown"}
	session, err := s.CreateSession(ctx, req)
	is(t, err, p.ErrOutcomeUnknown)
	same, err := s.CreateSession(ctx, req)
	is(t, err, p.ErrOutcomeUnknown)
	if same != session || same.Status != p.SessionUnknown || creates != 1 {
		t.Fatal(same, creates)
	}
	req.SessionID = "other"
	_, err = s.CreateSession(ctx, req)
	is(t, err, p.ErrConflict)
	h.create = func(context.Context, string, string, p.HarnessVersion) error { return nil }
	req.RequestKey = "new"
	current, err := s.CreateSession(ctx, req)
	must(t, err)
	var starts int
	h.start = func(context.Context, p.StartRunRequest) (p.RunReceipt, error) {
		starts++
		return p.RunReceipt{}, errors.Join(p.ErrRejected, errors.New("private error"))
	}
	input := p.SendMessageRequest{Workspace: w.Key, SessionID: current.ID, RequestKey: "run", Text: "hello"}
	first, err := s.SendMessage(ctx, input)
	is(t, err, p.ErrRejected)
	if err != p.ErrRejected || first.Active() || first.Status != p.RunFailed || first.Outcome.Code != "HARNESS_REJECTED" {
		t.Fatal(first, err)
	}
	repeated, err := s.SendMessage(ctx, input)
	is(t, err, p.ErrRejected)
	if repeated != first || starts != 1 {
		t.Fatal(repeated, starts)
	}
	input.RequestKey = "another"
	_, err = s.SendMessage(ctx, input)
	is(t, err, p.ErrRejected)
	if starts != 2 {
		t.Fatal(starts)
	}
}
