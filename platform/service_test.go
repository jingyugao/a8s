package platform_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	p "github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/storage"
)

type harnessFake struct {
	prepare func(context.Context, p.PrepareRequest) error
	sync    func(context.Context, string, p.HarnessVersion) error
	create  func(context.Context, string, string, p.HarnessVersion) error
	start   func(context.Context, p.StartRunRequest) (p.RunReceipt, error)
	get     func(context.Context, string) (p.RunReceipt, error)
	cancel  func(context.Context, string) (p.RunReceipt, error)
	events  func(context.Context, string, uint64) ([]p.HarnessEvent, error)
	drain   func(context.Context, string) (bool, error)
	quiet   func(context.Context, string) (bool, error)
	power   p.BoxLifecycle
}

func (h *harnessFake) BoxQuiescent(ctx context.Context, id string) (bool, error) {
	if h.quiet == nil {
		return false, nil
	}
	return h.quiet(ctx, id)
}

func (h *harnessFake) Prepare(c context.Context, r p.PrepareRequest) error { return h.prepare(c, r) }
func (h *harnessFake) SyncVersion(c context.Context, w string, v p.HarnessVersion) error {
	return h.sync(c, w, v)
}
func (h *harnessFake) CreateSession(c context.Context, w, s string, v p.HarnessVersion) error {
	return h.create(c, w, s, v)
}
func (h *harnessFake) StartRun(c context.Context, r p.StartRunRequest) (p.RunReceipt, error) {
	return h.start(c, r)
}
func (h *harnessFake) GetRun(c context.Context, id string) (p.RunReceipt, error) { return h.get(c, id) }
func (h *harnessFake) CancelRun(c context.Context, id string) (p.RunReceipt, error) {
	return h.cancel(c, id)
}
func (h *harnessFake) Events(c context.Context, id string, after uint64) ([]p.HarnessEvent, error) {
	return h.events(c, id, after)
}
func (h *harnessFake) Drain(c context.Context, id string) (bool, error) { return h.drain(c, id) }

var scope = p.Scope{TenantID: "tenant", ProjectID: "project"}

func key(id string) p.Key    { return p.Key{Scope: scope, ID: id} }
func digest(c string) string { return "sha256:" + strings.Repeat(c, 64) }
func publish(id string) p.PublishRequest {
	return p.PublishRequest{Agent: key("agent"), VersionID: id, RequestKey: id, PackageRef: "registry.test/agent", PackageDigest: digest("a"), ManifestDigest: digest("b"), Sandbox: p.SandboxSpec{Image: "registry.test/box@" + digest("c"), Resources: map[string]string{"cpu": "1"}}}
}
func workspace(id string) p.CreateWorkspaceRequest {
	return p.CreateWorkspaceRequest{Workspace: key(id), Agent: key("agent"), RequestKey: "create", Harness: p.Binding{ID: "harness-" + id, Endpoint: "http://harness-" + id}, Box: p.Binding{ID: "box-" + id, Endpoint: "http://box-" + id}}
}
func setup(t *testing.T) (*p.Service, *storage.PlatformMemory, *harnessFake) {
	t.Helper()
	store := new(storage.PlatformMemory)
	h := &harnessFake{
		prepare: func(context.Context, p.PrepareRequest) error { return nil },
		sync:    func(context.Context, string, p.HarnessVersion) error { return nil },
		create:  func(context.Context, string, string, p.HarnessVersion) error { return nil },
		events:  func(context.Context, string, uint64) ([]p.HarnessEvent, error) { return nil, nil },
	}
	s, err := p.NewService(store, func(context.Context, p.Workspace) (p.Runtime, error) {
		return p.Runtime{Harness: h, BoxLifecycle: h.power, BoxToken: "local-test", ContentRoot: "/content", SessionRoot: "/sessions"}, nil
	}, time.Second)
	must(t, err)
	return s, store, h
}
func must(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}
func is(t *testing.T, err, want error) {
	t.Helper()
	if !errors.Is(err, want) {
		t.Fatalf("got %v, want %v", err, want)
	}
}
func ready(t *testing.T) (*p.Service, *storage.PlatformMemory, *harnessFake, p.Workspace, p.Session) {
	t.Helper()
	ctx := context.Background()
	s, store, h := setup(t)
	_, err := s.PublishAgent(ctx, publish("v1"))
	must(t, err)
	w, err := s.CreateWorkspace(ctx, workspace("dev"))
	must(t, err)
	session, err := s.CreateSession(ctx, p.CreateSessionRequest{Workspace: w.Key, RequestKey: "session"})
	must(t, err)
	return s, store, h, w, session
}
func receipt(r p.StartRunRequest, version string, status p.RunStatus) p.RunReceipt {
	return p.RunReceipt{ID: r.RunID, WorkspaceID: r.WorkspaceID, SessionID: r.SessionID, AgentVersionID: version, Status: status}
}
func runReceipt(r p.Run, status p.RunStatus) p.RunReceipt {
	return p.RunReceipt{ID: r.ID, WorkspaceID: r.Workspace.ID, SessionID: r.SessionID, AgentVersionID: r.AgentVersionID, Status: status}
}

func TestPublicationReplayAndOneToOne(t *testing.T) {
	ctx := context.Background()
	s, store, h := setup(t)
	req := publish("v1")
	req.VersionID = "" // replay resolves the generated ID
	first, err := s.PublishAgent(ctx, req)
	must(t, err)
	replay, err := s.PublishAgent(ctx, req)
	must(t, err)
	if replay.Version.ID != first.Version.ID {
		t.Fatal("changed immutable Version ID")
	}
	changed := req
	changed.ManifestDigest = digest("d")
	_, err = s.PublishAgent(ctx, changed)
	is(t, err, p.ErrConflict)
	first.Version.Sandbox.Resources["cpu"] = "mutated"
	v, err := s.GetAgentVersion(ctx, req.Agent, first.Version.ID)
	must(t, err)
	if v.Sandbox.Resources["cpu"] != "1" {
		t.Fatal("version mutated through detached result")
	}
	var prepares int
	h.prepare = func(_ context.Context, input p.PrepareRequest) error {
		prepares++
		if input.WorkspaceID != "dev" || input.Box.Endpoint != "http://box-dev" || input.Box.Token != "local-test" {
			t.Errorf("wrong prepare request: %#v", input)
		}
		st, err := store.LoadWorkspace(ctx, key("dev"))
		must(t, err)
		if st.Workspace.Status != p.WorkspaceCreating {
			t.Error("prepare before workspace reservation")
		}
		return nil
	}
	create := workspace("dev")
	create.Box.Endpoint = "http://BOX-dev:80/"
	w, err := s.CreateWorkspace(ctx, create)
	must(t, err)
	out, err := s.CreateWorkspace(ctx, create)
	must(t, err)
	if out != w || w.Status != p.WorkspaceReady || w.ServiceKind != p.ServiceKindPod || w.Box.Epoch != 1 || prepares != 1 {
		t.Fatalf("workspace %#v, replay %#v, prepares %d", w, out, prepares)
	}
	create.Agent.ID = "other"
	_, err = s.CreateWorkspace(ctx, create)
	is(t, err, p.ErrConflict)
	for _, f := range []func(*p.CreateWorkspaceRequest){
		func(r *p.CreateWorkspaceRequest) { r.Harness.ID = w.Harness.ID },
		func(r *p.CreateWorkspaceRequest) { r.Box.ID = w.Box.ID },
		func(r *p.CreateWorkspaceRequest) { r.Harness.Endpoint = "http://BOX-dev./" },
		func(r *p.CreateWorkspaceRequest) { r.Box.Endpoint = w.Box.Endpoint },
	} {
		other := workspace("other")
		f(&other)
		_, err = s.CreateWorkspace(ctx, other)
		is(t, err, p.ErrConflict)
	}
	if prepares != 1 {
		t.Fatal("conflicting binding was dispatched")
	}
}

func TestCreateWorkspaceUsesExistingHarnessCursor(t *testing.T) {
	s, store, h := setup(t)
	ctx := context.Background()
	_, err := s.PublishAgent(ctx, publish("v1"))
	must(t, err)
	h.events = func(_ context.Context, _ string, after uint64) ([]p.HarnessEvent, error) {
		if after == 0 {
			return []p.HarnessEvent{{ID: 7, WorkspaceID: "dev", Type: "agent.version_activated", CreatedAt: time.Now()}}, nil
		}
		if after == 7 {
			return nil, nil
		}
		return nil, fmt.Errorf("unexpected cursor %d", after)
	}
	_, err = s.CreateWorkspace(ctx, workspace("dev"))
	must(t, err)
	state, err := store.LoadWorkspace(ctx, key("dev"))
	must(t, err)
	if state.HarnessAfter != 7 {
		t.Fatalf("historical Harness cursor was not committed: %#v", state.HarnessAfter)
	}
}

func TestContentRolloutPinsRunAndDoesNotDrain(t *testing.T) {
	ctx := context.Background()
	s, store, h, w, session := ready(t)
	fixedReq := workspace("fixed")
	fixedReq.VersionPolicy = p.Fixed
	fixedReq.FixedVersionID = "v1"
	fixed, err := s.CreateWorkspace(ctx, fixedReq)
	must(t, err)
	selected := "v1"
	h.start = func(_ context.Context, input p.StartRunRequest) (p.RunReceipt, error) {
		st, err := store.LoadWorkspace(ctx, w.Key)
		must(t, err)
		if st.Runs[input.RunID].AgentVersionID != selected {
			t.Errorf("Run not pinned before dispatch: %#v", st.Runs[input.RunID])
		}
		return receipt(input, selected, p.RunRunning), nil
	}
	req := p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "message", Text: "hello"}
	old, err := s.SendMessage(ctx, req)
	must(t, err)
	h.sync = func(_ context.Context, id string, v p.HarnessVersion) error {
		if id != w.ID || v.ID != "v2" || v.SourcePath != "/content/versions/"+digest("d") {
			t.Errorf("unexpected sync: %s %#v", id, v)
		}
		st, err := store.LoadWorkspace(ctx, w.Key)
		must(t, err)
		if st.Workspace.DesiredVersionID != "v2" || st.Workspace.AvailableVersionID != "v1" || st.Runs[old.ID].Status != p.RunRunning {
			t.Error("sync did not preserve running version")
		}
		return nil
	}
	v2 := publish("v2")
	v2.ManifestDigest = digest("d")
	publication, err := s.PublishAgent(ctx, v2)
	must(t, err)
	if publication.Rollout != p.RolloutAvailable {
		t.Fatal(publication.Rollout)
	}
	same, err := s.SendMessage(ctx, req)
	must(t, err)
	if same.ID != old.ID || same.AgentVersionID != "v1" {
		t.Fatal("replayed run changed")
	}
	changed := req
	changed.Text = "different"
	_, err = s.SendMessage(ctx, changed)
	is(t, err, p.ErrConflict)
	req.RequestKey = "second"
	_, err = s.SendMessage(ctx, req)
	is(t, err, p.ErrConflict)
	current, err := s.GetWorkspace(ctx, w.Key)
	must(t, err)
	pinned, err := s.GetWorkspace(ctx, fixed.Key)
	must(t, err)
	if current.AvailableVersionID != "v2" || current.Box != w.Box || current.Harness != w.Harness || pinned != fixed {
		t.Fatalf("bad rollout: %#v, %#v", current, pinned)
	}
	h.get = func(context.Context, string) (p.RunReceipt, error) { return runReceipt(old, p.RunCompleted), nil }
	_, err = s.RefreshRun(ctx, w.Key, old.ID)
	must(t, err)
	selected = "v2"
	next, err := s.SendMessage(ctx, req)
	must(t, err)
	if next.AgentVersionID != "v2" || next.Box != old.Box {
		t.Fatalf("bad new run: %#v", next)
	}
	original, err := s.GetRun(ctx, w.Key, old.ID)
	must(t, err)
	if original.AgentVersionID != "v1" {
		t.Fatal("old pin changed")
	}
}

func TestStartTimeoutNeverRedispatchesAndMismatchedEvidenceIsIgnored(t *testing.T) {
	ctx := context.Background()
	s, store, h, w, session := ready(t)
	var calls int
	h.start = func(c context.Context, r p.StartRunRequest) (p.RunReceipt, error) {
		calls++
		<-c.Done()
		return p.RunReceipt{}, c.Err()
	}
	req := p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "once", Text: "do not repeat"}
	deadline, cancel := context.WithTimeout(ctx, 45*time.Millisecond)
	defer cancel()
	run, err := s.SendMessage(deadline, req)
	is(t, err, p.ErrOutcomeUnknown)
	if run.Status != p.RunOutcomeUnknown || !run.Unresolved {
		t.Fatalf("unknown outcome not committed: %#v", run)
	}
	replay, err := s.SendMessage(ctx, req)
	is(t, err, p.ErrOutcomeUnknown)
	if replay.ID != run.ID || calls != 1 {
		t.Fatal("request executed twice")
	}
	ref, err := store.WorkspaceForRun(ctx, w.Scope, run.ID)
	must(t, err)
	if ref != w.Key {
		t.Fatal(ref)
	}
	looked, err := s.LookupRun(ctx, w.Key, session.ID, req.RequestKey)
	must(t, err)
	if looked.ID != run.ID {
		t.Fatal(looked)
	}
	h.get = func(context.Context, string) (p.RunReceipt, error) { return p.RunReceipt{}, p.ErrNotFound }
	_, err = s.RefreshRun(ctx, w.Key, run.ID)
	is(t, err, p.ErrOutcomeUnknown)
	h.get = func(context.Context, string) (p.RunReceipt, error) {
		r := runReceipt(run, p.RunCompleted)
		r.AgentVersionID = "another"
		return r, nil
	}
	_, err = s.RefreshRun(ctx, w.Key, run.ID)
	is(t, err, p.ErrOutcomeUnknown)
	req.RequestKey = "other"
	_, err = s.SendMessage(ctx, req)
	is(t, err, p.ErrConflict)
	h.get = func(context.Context, string) (p.RunReceipt, error) { return runReceipt(run, p.RunCompleted), nil }
	reconciled, err := s.RefreshRun(ctx, w.Key, run.ID)
	must(t, err)
	if reconciled.Active() || reconciled.Status != p.RunCompleted || calls != 1 {
		t.Fatal(reconciled)
	}
}

func TestConcurrentRequestsAndCancel(t *testing.T) {
	ctx := context.Background()
	s, _, h, w, session := ready(t)
	entered := make(chan struct{})
	release := make(chan struct{})
	defer func() {
		select {
		case <-release:
		default:
			close(release)
		}
	}()
	var calls atomic.Int32
	h.start = func(_ context.Context, input p.StartRunRequest) (p.RunReceipt, error) {
		if calls.Add(1) == 1 {
			close(entered)
			<-release
		}
		return receipt(input, "v1", p.RunRunning), nil
	}
	req := p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "key", Text: "hello"}
	type result struct {
		run p.Run
		err error
	}
	resultCh := make(chan result, 1)
	go func() { r, e := s.SendMessage(ctx, req); resultCh <- result{r, e} }()
	select {
	case <-entered:
	case <-time.After(time.Second):
		t.Fatal("dispatch not entered")
	}
	replay, err := s.SendMessage(ctx, req)
	is(t, err, p.ErrOutcomeUnknown)
	different := req
	different.Text = "different"
	_, err = s.SendMessage(ctx, different)
	is(t, err, p.ErrConflict)
	other, err := s.CreateSession(ctx, p.CreateSessionRequest{Workspace: w.Key, RequestKey: "other"})
	must(t, err)
	otherReq := req
	otherReq.SessionID = other.ID
	separate, err := s.SendMessage(ctx, otherReq)
	must(t, err)
	if separate.ID == replay.ID {
		t.Fatal("keys leaked between sessions")
	}
	close(release)
	out := <-resultCh
	must(t, out.err)
	if out.run.ID != replay.ID || calls.Load() != 2 {
		t.Fatal("incorrect concurrent replay")
	}
	cancelCalls := 0
	h.cancel = func(context.Context, string) (p.RunReceipt, error) {
		cancelCalls++
		return p.RunReceipt{}, context.DeadlineExceeded
	}
	cancelReq := p.CancelRunRequest{Workspace: w.Key, RunID: out.run.ID, RequestKey: "cancel"}
	_, err = s.CancelRun(ctx, cancelReq)
	is(t, err, p.ErrOutcomeUnknown)
	_, err = s.CancelRun(ctx, cancelReq)
	is(t, err, p.ErrOutcomeUnknown)
	cancelReq.RequestKey = "another-cancel"
	_, err = s.CancelRun(ctx, cancelReq)
	is(t, err, p.ErrConflict)
	if cancelCalls != 1 {
		t.Fatal("cancel replay dispatched again")
	}
}

func TestEventOrderAndAbnormalFinalization(t *testing.T) {
	ctx := context.Background()
	s, _, h, w, session := ready(t)
	h.start = func(_ context.Context, input p.StartRunRequest) (p.RunReceipt, error) {
		return receipt(input, "v1", p.RunAccepted), nil
	}
	r, err := s.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "one", Text: "hello"})
	must(t, err)
	event := func(id uint64, typ string) p.HarnessEvent {
		return p.HarnessEvent{ID: id, WorkspaceID: w.ID, SessionID: session.ID, RunID: r.ID, AgentVersionID: r.AgentVersionID, Type: typ, CreatedAt: time.Now(), Payload: json.RawMessage(`{"text":"ok"}`)}
	}
	h.get = func(context.Context, string) (p.RunReceipt, error) { return runReceipt(r, p.RunCompleted), nil }
	_, err = s.RefreshRun(ctx, w.Key, r.ID)
	must(t, err)
	initial := []p.HarnessEvent{event(4, "run.completed"), event(1, "run.accepted"), event(3, "message.delta"), event(2, "run.started")}
	h.events = func(_ context.Context, _ string, after uint64) ([]p.HarnessEvent, error) {
		switch after {
		case 0:
			return append([]p.HarnessEvent(nil), initial...), nil
		case 4:
			return nil, nil
		default:
			return nil, fmt.Errorf("wrong remote cursor: %d", after)
		}
	}
	n, err := s.SyncEvents(ctx, w.Key)
	must(t, err)
	if n != 3 {
		t.Fatal(n)
	}
	n, err = s.SyncEvents(ctx, w.Key)
	must(t, err)
	if n != 0 {
		t.Fatal(n)
	}
	es, err := s.QueryEvents(ctx, p.EventQuery{Workspace: w.Key, RunID: r.ID, After: 1, Limit: 2})
	must(t, err)
	if len(es) != 2 || es[0].ID != 2 || es[0].Type != "run.started" || es[1].ID != 3 || es[1].Type != "message.delta" {
		t.Fatal(es)
	}
	es[1].Payload[0] = 'x'
	es, err = s.QueryEvents(ctx, p.EventQuery{Workspace: w.Key, After: 2})
	must(t, err)
	if len(es) != 2 || !json.Valid(es[0].Payload) || es[1].Type != "run.completed" {
		t.Fatal(es)
	}
	_, err = s.QueryEvents(ctx, p.EventQuery{Workspace: w.Key, After: 999})
	is(t, err, p.ErrInvalid)
	h.events = func(context.Context, string, uint64) ([]p.HarnessEvent, error) {
		return []p.HarnessEvent{event(6, "tool.started")}, nil
	}
	_, err = s.SyncEvents(ctx, w.Key)
	is(t, err, p.ErrUnavailable)
	h.events = func(context.Context, string, uint64) ([]p.HarnessEvent, error) {
		e := event(5, "tool.started")
		e.AgentVersionID = "other"
		return []p.HarnessEvent{e}, nil
	}
	_, err = s.SyncEvents(ctx, w.Key)
	is(t, err, p.ErrUnavailable)
	next, err := s.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "two", Text: "more"})
	must(t, err)
	_, err = s.QueryEvents(ctx, p.EventQuery{Workspace: w.Key, RunID: next.ID, After: 1})
	is(t, err, p.ErrInvalid)
	wrong := w.Box
	wrong.Epoch++
	_, err = s.FinalizeLostBinding(ctx, w.Key, w.Harness, wrong, true)
	is(t, err, p.ErrConflict)
	blocked, err := s.FinalizeLostBinding(ctx, w.Key, w.Harness, w.Box, true)
	must(t, err)
	r2, err := s.GetRun(ctx, w.Key, next.ID)
	must(t, err)
	if blocked.Status != p.WorkspaceBlocked || r2.Status != p.RunOutcomeUnknown || r2.Active() {
		t.Fatalf("not finalized: %#v %#v", blocked, r2)
	}
	_, err = s.SendMessage(ctx, p.SendMessageRequest{Workspace: w.Key, SessionID: session.ID, RequestKey: "three", Text: "blocked"})
	is(t, err, p.ErrNotReady)
}
