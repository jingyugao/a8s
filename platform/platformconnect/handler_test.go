package platformconnect_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	rpc "github.com/jingyugao/a8s/api/gen/a8s/platform/v1/platformv1connect"
	p "github.com/jingyugao/a8s/platform"
	pc "github.com/jingyugao/a8s/platform/platformconnect"
	"github.com/jingyugao/a8s/storage"
)

const private = "secret-backend"

var publicScope = &pb.Scope{TenantId: "tenant", ProjectId: "project"}

func receive[T any](response *connect.Response[T], err error) func(*testing.T) *T {
	return func(t *testing.T) *T {
		t.Helper()
		if err != nil {
			t.Fatal(err)
		}
		return response.Msg
	}
}

func requireCode(t *testing.T, err error, code connect.Code, category string) {
	t.Helper()
	if connect.CodeOf(err) != code || err == nil || strings.Contains(err.Error(), private) {
		t.Fatalf("want safe %s; got %v", code, err)
	}
	var ce *connect.Error
	if !errors.As(err, &ce) || ce.Meta().Get("a8s-error-code") != category || len(ce.Details()) != 1 {
		t.Fatalf("expected error category and detail: %v", err)
	}
	d, detailErr := ce.Details()[0].Value()
	if detail, ok := d.(*pb.ErrorDetail); !ok || detailErr != nil || detail.Code != category || strings.Contains(detail.Message, private) {
		t.Fatalf("bad public detail: %v (%v)", d, detailErr)
	}
}

func digest(c string) string { return "sha256:" + strings.Repeat(c, 64) }

func publishRequest(s *pb.Scope, k string) *pb.PublishAgentRequest {
	return &pb.PublishAgentRequest{Scope: s, Name: "Code Assistant", PackageRef: "registry.example.com/pkg@" + digest("a"), PackageDigest: digest("a"), ManifestDigest: digest("b"), RequestKey: k, ModelPolicyRef: "model"}
}

func transparentAuth(context.Context, pc.Authorization) error { return nil }

func newOptions() pc.Options {
	return pc.Options{Store: new(storage.PlatformMemory), CursorKey: bytes.Repeat([]byte{7}, 32), Authorize: transparentAuth, EventPollInterval: time.Millisecond,
		Runtime: func(context.Context, p.Workspace) (p.Runtime, error) { return p.Runtime{}, p.ErrUnavailable }}
}

type clients struct {
	agent     rpc.AgentServiceClient
	workspace rpc.WorkspaceServiceClient
	session   rpc.SessionServiceClient
	run       rpc.RunServiceClient
}

func connectServer(t *testing.T, o pc.Options) (*p.Service, clients) {
	t.Helper()
	h, err := pc.New(o)
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	h.Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return h.Service(), clients{
		rpc.NewAgentServiceClient(srv.Client(), srv.URL), rpc.NewWorkspaceServiceClient(srv.Client(), srv.URL),
		rpc.NewSessionServiceClient(srv.Client(), srv.URL), rpc.NewRunServiceClient(srv.Client(), srv.URL),
	}
}

type testHarness struct {
	mu                                  sync.Mutex
	version                             string
	latest                              p.RunReceipt
	events                              []p.HarnessEvent
	prepares, sessions, starts, cancels atomic.Int32
}

func (h *testHarness) Prepare(_ context.Context, in p.PrepareRequest) error {
	h.prepares.Add(1)
	if in.Box.Token != private || in.Box.ID != "box-"+in.WorkspaceID || in.Box.Epoch != 1 {
		return p.ErrRejected
	}
	return nil
}
func (h *testHarness) SyncVersion(_ context.Context, _ string, v p.HarnessVersion) error {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.version = v.ID
	return nil
}
func (h *testHarness) CreateSession(context.Context, string, string, p.HarnessVersion) error {
	h.sessions.Add(1)
	return nil
}
func (h *testHarness) StartRun(_ context.Context, r p.StartRunRequest) (p.RunReceipt, error) {
	h.starts.Add(1)
	h.mu.Lock()
	defer h.mu.Unlock()
	h.latest = p.RunReceipt{ID: r.RunID, WorkspaceID: r.WorkspaceID, SessionID: r.SessionID, AgentVersionID: h.version, Status: p.RunRunning, StartTime: time.Now().UTC()}
	if r.Text == "ambiguous" {
		return p.RunReceipt{}, fmt.Errorf("%w: %s", p.ErrOutcomeUnknown, private)
	}
	return h.latest, nil
}
func (h *testHarness) GetRun(context.Context, string) (p.RunReceipt, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.latest, nil
}
func (h *testHarness) CancelRun(_ context.Context, id string) (p.RunReceipt, error) {
	h.cancels.Add(1)
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.latest.ID != id {
		return p.RunReceipt{}, p.ErrRejected
	}
	h.latest.Status, h.latest.FinishTime, h.latest.Outcome = p.RunCancelled, time.Now().UTC(), p.Outcome{Code: "CANCEL_REQUESTED"}
	return h.latest, nil
}
func (h *testHarness) Events(_ context.Context, workspace string, after uint64) ([]p.HarnessEvent, error) {
	h.mu.Lock()
	defer h.mu.Unlock()
	if after > uint64(len(h.events)) {
		return nil, p.ErrUnavailable
	}
	return append([]p.HarnessEvent{}, h.events[after:]...), nil
}
func (h *testHarness) Drain(context.Context, string) (bool, error) { return true, nil }

func TestConnectFlow(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	h, otherHarness := &testHarness{}, &testHarness{}
	o := newOptions()
	var verified, reserved atomic.Int32
	o.VerifyPackage = func(_ context.Context, i pc.PackageIdentity) (p.SandboxSpec, error) {
		verified.Add(1)
		if i.PackageRef != "registry.example.com/pkg@"+digest("a") || i.Agent.Scope.TenantID != "tenant" || i.PackageDigest != digest("a") || i.ManifestDigest != digest("b") {
			return p.SandboxSpec{}, p.ErrInvalid
		}
		return p.SandboxSpec{ServiceKind: p.ServiceKindPod, Image: "alpine:3", Resources: map[string]string{"cpu": "1"}}, nil
	}
	o.ReserveBindings = func(_ context.Context, r pc.ReservationRequest) (pc.Reservation, error) {
		reserved.Add(1)
		if r.SelectedVersion.Sandbox.Image != "alpine:3" || r.Agent != r.SelectedVersion.Agent {
			return pc.Reservation{}, p.ErrNotReady
		}
		return pc.Reservation{
			Harness: p.Binding{ID: "h-" + r.Workspace.ID, Endpoint: "http://h-" + r.Workspace.ID + "." + private},
			Box:     p.Binding{ID: "box-" + r.Workspace.ID, Endpoint: "http://box-" + r.Workspace.ID + "." + private},
		}, nil
	}
	o.Runtime = func(_ context.Context, w p.Workspace) (p.Runtime, error) {
		workers := map[string]*testHarness{"h-one": h, "h-two": otherHarness}
		worker, ok := workers[w.Harness.ID]
		if !ok {
			return p.Runtime{}, p.ErrUnavailable
		}
		return p.Runtime{Harness: worker, BoxToken: private, ContentRoot: "/content", SessionRoot: "/sessions/" + w.ID}, nil
	}
	o.DefaultWorkspace = func(ctx context.Context, agent p.Key) (string, error) {
		keys, err := o.Store.ListWorkspaceKeys(ctx, agent)
		if err != nil {
			return "", err
		}
		if len(keys) > 0 {
			return keys[0].ID, nil
		}
		return "", nil
	}
	o.ListScopeWorkspaces = func(_ context.Context, scope p.Scope) ([]p.Key, error) {
		return []p.Key{{Scope: scope, ID: "two"}, {Scope: scope, ID: "one"}}, nil
	}
	svc, c := connectServer(t, o)
	v1 := receive(c.agent.PublishAgent(ctx, connect.NewRequest(publishRequest(publicScope, "publish1"))))(t)
	agent := v1.Agent.Id
	v1id := v1.Version.Id
	if v1id == "" || v1.Version.CreatedAt == nil || !v1.Version.CreatedAt.IsValid() || v1.Version.SandboxSpec.GetResources()["cpu"] != "1" || v1.RolloutStatus != pb.RolloutStatus_ROLLOUT_STATUS_AVAILABLE {
		t.Fatal(v1)
	}
	if replay := receive(c.agent.PublishAgent(ctx, connect.NewRequest(publishRequest(publicScope, "publish1"))))(t); replay.Version.Id != v1id || verified.Load() != 1 {
		t.Fatal(replay, verified.Load())
	}
	changed := publishRequest(publicScope, "publish1")
	changed.ManifestDigest = digest("c")
	_, err := c.agent.PublishAgent(ctx, connect.NewRequest(changed))
	requireCode(t, err, connect.CodeAborted, "conflict")
	v2 := receive(c.agent.PublishAgent(ctx, connect.NewRequest(publishRequest(publicScope, "publish2"))))(t)
	if v2.Version.Id == v1id {
		t.Fatal("version not allocated")
	}
	for _, q := range []*pb.GetAgentRequest{{Scope: publicScope, Selector: &pb.GetAgentRequest_Name{Name: "Code Assistant"}}, {Scope: publicScope, Selector: &pb.GetAgentRequest_AgentId{AgentId: agent}}} {
		if got := receive(c.agent.GetAgent(ctx, connect.NewRequest(q)))(t).Agent; got.Id != agent || got.DesiredVersionId != v2.Version.Id {
			t.Fatal(got)
		}
	}
	versions := &pb.ListAgentVersionsRequest{Scope: publicScope, AgentId: agent, PageSize: 1}
	page1 := receive(c.agent.ListAgentVersions(ctx, connect.NewRequest(versions)))(t)
	versions.PageToken = page1.NextPageToken
	page2 := receive(c.agent.ListAgentVersions(ctx, connect.NewRequest(versions)))(t)
	if len(page1.Versions) != 1 || len(page2.Versions) != 1 || page1.Versions[0].Id == page2.Versions[0].Id || page1.NextPageToken == "" || page2.NextPageToken != "" {
		t.Fatal(page1, page2)
	}
	create := &pb.CreateWorkspaceRequest{Scope: publicScope, Name: "one", AgentId: agent, RequestKey: "create"}
	w := receive(c.workspace.CreateWorkspace(ctx, connect.NewRequest(create)))(t).Workspace
	if w.Status != pb.WorkspaceStatus_WORKSPACE_STATUS_READY || w.Name != "one" || w.Epoch != 1 || w.AvailableVersionId != v2.Version.Id || w.HarnessBindingId != "h-one" || w.BoxBindingId != "box-one" || strings.Contains(w.String(), private) {
		t.Fatal(w)
	}
	receive(c.workspace.CreateWorkspace(ctx, connect.NewRequest(create)))(t)
	if reserved.Load() != 1 || h.prepares.Load() != 1 {
		t.Fatal("replay re-provisioned workspace")
	}
	createTwo := &pb.CreateWorkspaceRequest{Scope: publicScope, Name: "two", AgentId: agent, RequestKey: "create2", VersionPolicy: pb.VersionPolicy_VERSION_POLICY_FIXED, FixedVersionId: v1id}
	receive(c.workspace.CreateWorkspace(ctx, connect.NewRequest(createTwo)))(t)
	if got := receive(c.workspace.GetWorkspace(ctx, connect.NewRequest(&pb.GetWorkspaceRequest{Scope: publicScope, WorkspaceId: "one"})))(t).Workspace; got.Id != w.Id || strings.Contains(got.String(), private) {
		t.Fatal(got)
	}
	for _, filter := range []string{"", agent} {
		if got := receive(c.workspace.ListWorkspaces(ctx, connect.NewRequest(&pb.ListWorkspacesRequest{Scope: publicScope, AgentId: filter})))(t).Workspaces; len(got) != 2 || got[0].Id != "one" || got[1].Id != "two" {
			t.Fatal(got)
		}
	}
	_, err = c.workspace.ListWorkspaces(ctx, connect.NewRequest(&pb.ListWorkspacesRequest{Scope: publicScope, AgentId: agent, PageToken: page1.NextPageToken}))
	requireCode(t, err, connect.CodeInvalidArgument, "invalid")
	_, err = c.workspace.UpdateWorkspaceAgent(ctx, connect.NewRequest(&pb.UpdateWorkspaceAgentRequest{Scope: publicScope, WorkspaceId: "one", VersionPolicy: 999, RequestKey: "bad"}))
	requireCode(t, err, connect.CodeInvalidArgument, "invalid")
	updated := receive(c.workspace.UpdateWorkspaceAgent(ctx, connect.NewRequest(&pb.UpdateWorkspaceAgentRequest{Scope: publicScope, WorkspaceId: "one", VersionPolicy: pb.VersionPolicy_VERSION_POLICY_FIXED, FixedVersionId: v1id, RequestKey: "fix"})))(t).Workspace
	if updated.AvailableVersionId != v1id || updated.Epoch != 1 {
		t.Fatal(updated)
	}
	rb := receive(c.agent.RollbackAgent(ctx, connect.NewRequest(&pb.RollbackAgentRequest{Scope: publicScope, AgentId: agent, VersionId: v1id, RequestKey: "rollback"})))(t)
	if rb.Agent.DesiredVersionId != v1id || rb.Version.Id != v1id || rb.Agent.DefaultWorkspaceId != "one" {
		t.Fatal(rb)
	}

	s1 := receive(c.session.CreateSession(ctx, connect.NewRequest(&pb.CreateSessionRequest{Scope: publicScope, Target: &pb.CreateSessionRequest_AgentId{AgentId: agent}, RequestKey: "session"})))(t).Session
	s1again := receive(c.session.CreateSession(ctx, connect.NewRequest(&pb.CreateSessionRequest{Scope: publicScope, Target: &pb.CreateSessionRequest_WorkspaceId{WorkspaceId: "one"}, RequestKey: "session"})))(t).Session
	if s1.Id != s1again.Id || s1.WorkspaceId != "one" || s1.CreatedAt == nil || h.sessions.Load() != 1 {
		t.Fatal(s1, s1again)
	}
	if got := receive(c.session.ListSessions(ctx, connect.NewRequest(&pb.ListSessionsRequest{Scope: publicScope, WorkspaceId: "one"})))(t).Sessions; len(got) != 1 || got[0].Status != pb.SessionStatus_SESSION_STATUS_READY {
		t.Fatal(got)
	}
	// Open an empty stream, then publish events into storage. No Harness poll
	// should be required by (or triggered from) the subscription itself.
	streamCtx, stopStream := context.WithCancel(ctx)
	defer stopStream()
	workspaceStream, err := c.run.SubscribeEvents(streamCtx, connect.NewRequest(&pb.SubscribeEventsRequest{Scope: publicScope, Target: &pb.SubscribeEventsRequest_WorkspaceId{WorkspaceId: "one"}}))
	if err != nil {
		t.Fatal(err)
	}
	defer workspaceStream.Close()
	if workspaceStream.ResponseHeader().Get("Cache-Control") != "no-store" {
		t.Fatal("empty subscription did not establish a live stream")
	}
	send := &pb.SendMessageRequest{Scope: publicScope, SessionId: s1.Id, RequestKey: "send", Text: "hello"}
	run := receive(c.run.SendMessage(ctx, connect.NewRequest(send)))(t).Run
	if run.Status != pb.RunStatus_RUN_STATUS_RUNNING || run.AcceptedAt == nil || run.StartedAt == nil || run.FinishedAt != nil || run.Outcome != nil || run.HarnessReleaseId != "" || run.BoxBindingId != "box-one" || strings.Contains(run.String(), private) {
		t.Fatal(run)
	}
	if !workspaceStream.Receive() {
		t.Fatal(workspaceStream.Err())
	}
	accepted := workspaceStream.Msg().GetEvent()
	if accepted.GetRun().GetStatus() != pb.RunStatus_RUN_STATUS_ACCEPTED || accepted.GetRun().GetStartedAt() != nil || accepted.GetRun().GetOutcome() != nil || accepted.Type != pb.EventType_EVENT_TYPE_RUN_ACCEPTED || accepted.Id == "1" || accepted.Id == "" {
		t.Fatal(accepted)
	}
	if got := receive(c.run.SendMessage(ctx, connect.NewRequest(send)))(t).Run; got.Id != run.Id || h.starts.Load() != 1 {
		t.Fatal(got)
	}
	send.Text = "changed"
	_, err = c.run.SendMessage(ctx, connect.NewRequest(send))
	requireCode(t, err, connect.CodeAborted, "conflict")
	if got := receive(c.session.GetSession(ctx, connect.NewRequest(&pb.GetSessionRequest{Scope: publicScope, SessionId: s1.Id})))(t).Session; got.Status != pb.SessionStatus_SESSION_STATUS_RUNNING {
		t.Fatal(got)
	}
	if got := receive(c.run.LookupRun(ctx, connect.NewRequest(&pb.LookupRunRequest{Scope: publicScope, SessionId: s1.Id, RequestKey: "send"})))(t).Run; got.Id != run.Id {
		t.Fatal(got)
	}
	cancelReq := &pb.CancelRunRequest{Scope: publicScope, RunId: run.Id, RequestKey: "cancel"}
	cancelled := receive(c.run.CancelRun(ctx, connect.NewRequest(cancelReq)))(t).Run
	if got := receive(c.run.CancelRun(ctx, connect.NewRequest(cancelReq)))(t).Run; got.Status != pb.RunStatus_RUN_STATUS_CANCELLED || h.cancels.Load() != 1 {
		t.Fatal(got)
	}
	if cancelled.Outcome.GetError().GetCode() != "CANCEL_REQUESTED" || cancelled.FinishedAt == nil || cancelled.Outcome.FinalMessageId != "" {
		t.Fatal(cancelled)
	}

	h.mu.Lock()
	for _, entry := range []struct{ kind, payload string }{
		{"run.started", ""}, {"message.delta", `{"text":"answer","token":"secret-backend"}`}, {"run.cancelled", `{"outcome":{"code":"CANCEL_REQUESTED","message":"secret-backend"}}`},
	} {
		at := h.latest.StartTime
		if entry.kind == "run.cancelled" {
			at = h.latest.FinishTime
		}
		h.events = append(h.events, p.HarnessEvent{ID: uint64(len(h.events)) + 1, WorkspaceID: "one", SessionID: s1.Id, RunID: run.Id, AgentVersionID: v1id, CreatedAt: at, Type: entry.kind, Payload: json.RawMessage(entry.payload)})
	}
	h.mu.Unlock()
	stopStream()
	if workspaceStream.Receive() || connect.CodeOf(workspaceStream.Err()) != connect.CodeCanceled {
		t.Fatalf("subscription did not cancel: %v", workspaceStream.Err())
	}
	if n, err := svc.SyncEvents(ctx, p.Key{Scope: p.Scope{TenantID: "tenant", ProjectID: "project"}, ID: "one"}); err != nil || n != 3 {
		t.Fatal(n, err)
	}
	resume, err := c.run.SubscribeEvents(ctx, connect.NewRequest(&pb.SubscribeEventsRequest{Scope: publicScope, Target: &pb.SubscribeEventsRequest_WorkspaceId{WorkspaceId: "one"}, AfterEventId: accepted.Id}))
	if err != nil {
		t.Fatal(err)
	}
	defer resume.Close()
	for _, kind := range []pb.EventType{pb.EventType_EVENT_TYPE_RUN_STARTED, pb.EventType_EVENT_TYPE_MESSAGE_DELTA, pb.EventType_EVENT_TYPE_RUN_CANCELLED} {
		if !resume.Receive() || resume.Msg().Event.Type != kind {
			t.Fatal(kind, resume.Err())
		}
		e := resume.Msg().Event
		if strings.Contains(e.String(), private) {
			t.Fatal("private event fields leaked")
		}
		switch kind {
		case pb.EventType_EVENT_TYPE_RUN_STARTED:
			if e.GetRun().GetStatus() != pb.RunStatus_RUN_STATUS_RUNNING || e.GetRun().GetFinishedAt() != nil {
				t.Fatal(e)
			}
		case pb.EventType_EVENT_TYPE_MESSAGE_DELTA:
			if e.GetMessageDelta().GetText() != "answer" {
				t.Fatal(e)
			}
		case pb.EventType_EVENT_TYPE_RUN_CANCELLED:
			if e.GetRun().GetOutcome().GetError().GetCode() != "CANCEL_REQUESTED" || e.GetRun().GetFinishedAt() == nil {
				t.Fatal(e)
			}
		}
	}
	runSub := &pb.SubscribeEventsRequest{Scope: publicScope, Target: &pb.SubscribeEventsRequest_RunId{RunId: run.Id}}
	runStream, err := c.run.SubscribeEvents(ctx, connect.NewRequest(runSub))
	if err != nil {
		t.Fatal(err)
	}
	defer runStream.Close()
	if !runStream.Receive() || runStream.Msg().Event.RunId != run.Id || runStream.Msg().Event.Type != pb.EventType_EVENT_TYPE_RUN_ACCEPTED || runStream.Msg().Event.Id == accepted.Id {
		t.Fatal("missing Run-specific acceptance cursor", runStream.Err())
	}
	runSub.AfterEventId = runStream.Msg().Event.Id
	resumedRun, err := c.run.SubscribeEvents(ctx, connect.NewRequest(runSub))
	if err != nil {
		t.Fatal(err)
	}
	defer resumedRun.Close()
	if !resumedRun.Receive() || resumedRun.Msg().Event.Type != pb.EventType_EVENT_TYPE_RUN_STARTED {
		t.Fatal("could not resume Run stream", resumedRun.Err())
	}
	for _, q := range []*pb.SubscribeEventsRequest{
		{Scope: publicScope, Target: &pb.SubscribeEventsRequest_RunId{RunId: run.Id}, AfterEventId: accepted.Id},
		{Scope: publicScope, Target: &pb.SubscribeEventsRequest_SessionId{SessionId: s1.Id}, AfterEventId: accepted.Id},
		{Scope: publicScope, Target: &pb.SubscribeEventsRequest_WorkspaceId{WorkspaceId: "two"}, AfterEventId: accepted.Id},
		{Scope: &pb.Scope{TenantId: "other", ProjectId: "project"}, Target: &pb.SubscribeEventsRequest_WorkspaceId{WorkspaceId: "one"}, AfterEventId: accepted.Id},
		{Scope: publicScope, Target: &pb.SubscribeEventsRequest_WorkspaceId{WorkspaceId: "one"}, AfterEventId: "1"},
	} {
		s, err := c.run.SubscribeEvents(ctx, connect.NewRequest(q))
		if err == nil {
			if s.Receive() {
				t.Fatal("wrong cursor accepted")
			}
			err = s.Err()
			s.Close()
		}
		requireCode(t, err, connect.CodeInvalidArgument, "invalid")
	}
	if got := receive(c.run.GetRun(ctx, connect.NewRequest(&pb.GetRunRequest{Scope: publicScope, RunId: run.Id})))(t).Run; got.Status != pb.RunStatus_RUN_STATUS_CANCELLED {
		t.Fatal(got)
	}
	state := &pb.SetWorkspaceDesiredStateRequest{Scope: publicScope, WorkspaceId: "one", DesiredState: pb.WorkspaceDesiredState_WORKSPACE_DESIRED_STATE_OFFLINE, RequestKey: "drain"}
	drained := receive(c.workspace.SetWorkspaceDesiredState(ctx, connect.NewRequest(state)))(t).Workspace
	if drained.Status != pb.WorkspaceStatus_WORKSPACE_STATUS_DRAINING || drained.Condition.GetCode() != "drained" {
		t.Fatal(drained)
	}
	state.DesiredState, state.RequestKey = pb.WorkspaceDesiredState_WORKSPACE_DESIRED_STATE_ONLINE, "try-reopen"
	_, err = c.workspace.SetWorkspaceDesiredState(ctx, connect.NewRequest(state))
	requireCode(t, err, connect.CodeFailedPrecondition, "not_ready")

	_, err = c.run.SendMessage(ctx, connect.NewRequest(&pb.SendMessageRequest{Scope: publicScope, SessionId: s1.Id, RequestKey: "after-drain", Text: "hello"}))
	requireCode(t, err, connect.CodeFailedPrecondition, "not_ready")
	s2 := receive(c.session.CreateSession(ctx, connect.NewRequest(&pb.CreateSessionRequest{Scope: publicScope, Target: &pb.CreateSessionRequest_WorkspaceId{WorkspaceId: "two"}, RequestKey: "session"})))(t).Session
	ambiguous := &pb.SendMessageRequest{Scope: publicScope, SessionId: s2.Id, RequestKey: "uncertain", Text: "ambiguous"}
	for range 2 {
		_, err = c.run.SendMessage(ctx, connect.NewRequest(ambiguous))
		requireCode(t, err, connect.CodeUnknown, "outcome_unknown")
	}
	if got := receive(c.run.LookupRun(ctx, connect.NewRequest(&pb.LookupRunRequest{Scope: publicScope, SessionId: s2.Id, RequestKey: "uncertain"})))(t).Run; got.Status != pb.RunStatus_RUN_STATUS_OUTCOME_UNKNOWN || got.Outcome.GetError().GetCode() != "outcome_unknown" || otherHarness.starts.Load() != 1 {
		t.Fatal(got)
	}
	other := &pb.Scope{TenantId: "other", ProjectId: "project"}
	_, err = c.run.GetRun(ctx, connect.NewRequest(&pb.GetRunRequest{Scope: other, RunId: run.Id}))
	requireCode(t, err, connect.CodeNotFound, "not_found")
}

func TestAuthorizationAndMissingCapabilities(t *testing.T) {
	o := newOptions()
	if _, err := pc.New(pc.Options{}); err == nil {
		t.Fatal("fail-open configuration")
	}
	o.Authorize = func(_ context.Context, a pc.Authorization) error {
		if a.Procedure == "" {
			t.Error("missing procedure")
		}
		switch a.Scope.TenantID {
		case "tenant":
			if a.Header.Get("X-Test-Principal") == "local" {
				return nil
			}
			return connect.NewError(connect.CodeUnauthenticated, errors.New(private))
		default:
			return errors.New(private)
		}
	}
	_, c := connectServer(t, o)
	ctx := context.Background()
	q := connect.NewRequest(publishRequest(publicScope, "publish"))
	_, err := c.agent.PublishAgent(ctx, q)
	requireCode(t, err, connect.CodeUnauthenticated, "unauthenticated")
	q.Header().Set("X-Test-Principal", "local")
	_, err = c.agent.PublishAgent(ctx, q)
	requireCode(t, err, connect.CodeFailedPrecondition, "not_ready")
	if !strings.Contains(err.Error(), "not configured") {
		t.Fatal(err)
	}
	denied := &pb.Scope{TenantId: "denied", ProjectId: "project"}
	dq := connect.NewRequest(&pb.DeleteWorkspaceRequest{Scope: denied, WorkspaceId: "one"})
	dq.Header().Set("X-Test-Principal", "local")
	_, err = c.workspace.DeleteWorkspace(ctx, dq)
	requireCode(t, err, connect.CodePermissionDenied, "forbidden")
	_, err = c.agent.PublishAgent(ctx, connect.NewRequest(&pb.PublishAgentRequest{}))
	requireCode(t, err, connect.CodeInvalidArgument, "invalid")
}

func TestUnsupportedRPCs(t *testing.T) {
	_, c := connectServer(t, newOptions())
	ctx := context.Background()
	_, err := c.workspace.DeleteWorkspace(ctx, connect.NewRequest(&pb.DeleteWorkspaceRequest{Scope: publicScope, WorkspaceId: "one"}))
	requireCode(t, err, connect.CodeUnimplemented, "unimplemented")
	_, err = c.session.ReadSession(ctx, connect.NewRequest(&pb.ReadSessionRequest{Scope: publicScope, SessionId: "s"}))
	requireCode(t, err, connect.CodeUnimplemented, "unimplemented")
	_, err = c.session.ForkSession(ctx, connect.NewRequest(&pb.ForkSessionRequest{Scope: publicScope, SessionId: "s"}))
	requireCode(t, err, connect.CodeUnimplemented, "unimplemented")
	_, err = c.run.RespondInteraction(ctx, connect.NewRequest(&pb.RespondInteractionRequest{Scope: publicScope, RunId: "r"}))
	requireCode(t, err, connect.CodeUnimplemented, "unimplemented")
}
