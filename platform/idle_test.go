package platform_test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/jingyugao/a8s/platform"
)

type boxPowerFake struct {
	suspend, resume func(context.Context) error
}

func (b boxPowerFake) Suspend(c context.Context) error       { return b.suspend(c) }
func (b boxPowerFake) EnsureRunning(c context.Context) error { return b.resume(c) }

func TestIdleBoxWakePreservesSessionBindingAndAppliesContent(t *testing.T) {
	ctx := context.Background()
	s, store, h, w, session := ready(t)
	var sleeps, wakes, starts int
	h.quiet = func(context.Context, string) (bool, error) { return true, nil }
	h.power = boxPowerFake{
		suspend: func(context.Context) error { sleeps++; return nil },
		resume:  func(context.Context) error { wakes++; return nil },
	}
	h.start = func(_ context.Context, req p.StartRunRequest) (p.RunReceipt, error) {
		starts++
		return receipt(req, "v2", p.RunCompleted), nil
	}
	must(t, s.ReconcileIdleBox(ctx, w.Key, 0))
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Hour))
	if sleeps != 0 {
		t.Fatal("disabled or recently active Box was suspended")
	}
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond))
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond))
	if sleeps != 1 {
		t.Fatalf("suspensions = %d", sleeps)
	}
	published, err := s.PublishAgent(ctx, publish("v2"))
	must(t, err)
	if published.Rollout == p.RolloutAvailable {
		t.Fatal("sleeping Box reported content activated")
	}
	_, err = s.QueryEvents(ctx, p.EventQuery{Workspace: w.Key, SessionID: session.ID})
	must(t, err)
	_, err = s.CreateSession(ctx, p.CreateSessionRequest{Workspace: w.Key, RequestKey: "session"})
	must(t, err)
	if wakes != 0 {
		t.Fatal("a read or a replay woke the Box")
	}
	req := p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "wake", Text: "hello"}
	run, err := s.SendMessage(ctx, req)
	must(t, err)
	st, err := store.LoadWorkspace(ctx, w.Key)
	must(t, err)
	if wakes != 1 || starts != 1 || st.Workspace.BoxPower != p.BoxAwake || run.Box != w.Box || run.Harness != w.Harness || run.SessionID != session.ID || run.AgentVersionID != "v2" {
		t.Fatalf("wrong resumed Run: %#v, power %s, wakes %d, starts %d", run, st.Workspace.BoxPower, wakes, starts)
	}
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond))
	_, err = s.SendMessage(ctx, req)
	must(t, err)
	if wakes != 1 || starts != 1 {
		t.Fatal("Run replay woke or dispatched")
	}
}

func TestIdleBoxCASDoesNotRaceAdmission(t *testing.T) {
	ctx := context.Background()
	s, _, h, w, session := ready(t)
	sleeps := 0
	h.power = boxPowerFake{suspend: func(context.Context) error { sleeps++; return nil }}
	h.start = func(_ context.Context, req p.StartRunRequest) (p.RunReceipt, error) {
		return receipt(req, "v1", p.RunRunning), nil
	}
	h.quiet = func(context.Context, string) (bool, error) {
		_, err := s.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "race", Text: "hello"})
		return true, err
	}
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond))
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond))
	if sleeps != 0 {
		t.Fatal("checkpoint raced an active Run")
	}
}

func TestIdleBoxConcurrentWakeAndUnknownTransition(t *testing.T) {
	for _, unknown := range []bool{false, true} {
		name := "success"
		if unknown {
			name = "unknown"
		}
		t.Run(name, func(t *testing.T) {
			ctx := context.Background()
			s, store, h, w, session := ready(t)
			h.quiet = func(context.Context, string) (bool, error) { return true, nil }
			var wakes, starts atomic.Int32
			h.power = boxPowerFake{
				suspend: func(context.Context) error { return nil },
				resume: func(c context.Context) error {
					wakes.Add(1)
					if unknown {
						return p.ErrOutcomeUnknown
					}
					return nil
				},
			}
			h.start = func(_ context.Context, req p.StartRunRequest) (p.RunReceipt, error) {
				starts.Add(1)
				return receipt(req, "v1", p.RunCompleted), nil
			}
			must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond))
			req := p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "msg", Text: "text"}
			done := make(chan error, 2)
			for range 2 {
				go func() { _, err := s.SendMessage(ctx, req); done <- err }()
			}
			for range 2 {
				err := <-done
				if unknown {
					is(t, err, p.ErrNotReady)
				} else if err != nil {
					is(t, err, p.ErrOutcomeUnknown)
				} // a duplicate may see the first admission pending
			}
			st, err := store.LoadWorkspace(ctx, w.Key)
			must(t, err)
			if wakes.Load() != 1 {
				t.Fatalf("wake dispatch count %d", wakes.Load())
			}
			if unknown {
				if starts.Load() != 0 || len(st.Runs) != 0 || st.Workspace.BoxPower != p.BoxUnknown {
					t.Fatal("unknown wake admitted work or failed open")
				}
			} else if starts.Load() != 1 || len(st.Runs) != 1 {
				t.Fatal("prompt not dispatched exactly once")
			}
		})
	}
}

func TestIdleBoxRequiresQuiescenceAndBlocksUnknownToolOutcome(t *testing.T) {
	ctx := context.Background()
	s, _, h, w, session := ready(t)
	h.power = boxPowerFake{suspend: func(context.Context) error { t.Fatal("unexpected suspend"); return nil }}
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond)) // Harness reports busy.
	h.quiet = func(context.Context, string) (bool, error) { return true, nil }
	h.start = func(_ context.Context, req p.StartRunRequest) (p.RunReceipt, error) {
		return receipt(req, "v1", p.RunOutcomeUnknown), nil
	}
	_, err := s.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "unknown", Text: "text"})
	must(t, err)
	must(t, s.ReconcileIdleBox(ctx, w.Key, time.Nanosecond))
}
