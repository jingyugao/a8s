package platformconnect_test

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	rpc "github.com/jingyugao/a8s/api/gen/a8s/platform/v1/platformv1connect"
	p "github.com/jingyugao/a8s/platform"
	pc "github.com/jingyugao/a8s/platform/platformconnect"
)

type durableFixture struct {
	pc.DurableThreads
	workspace p.Key
	resolves  atomic.Int32
	now       time.Time
}

func (f *durableFixture) Workspace(_ context.Context, workspace p.Key) (p.Workspace, error) {
	if workspace != f.workspace {
		return p.Workspace{}, p.ErrNotFound
	}
	return p.Workspace{Key: workspace, AgentID: "agent", Status: p.WorkspaceReady, AvailableVersionID: "v1"}, nil
}

func (f *durableFixture) CreateSession(_ context.Context, req p.CreateSessionRequest) (p.Session, error) {
	if req.Workspace != f.workspace {
		return p.Session{}, p.ErrInvalid
	}
	return p.Session{ID: "the-session", Workspace: req.Workspace, AgentVersionID: "v1", Status: p.SessionReady, CreatedAt: f.now}, nil
}

func (f *durableFixture) WorkspaceForSession(_ context.Context, scope p.Scope, id string) (p.Key, error) {
	f.resolves.Add(1)
	switch id {
	case "the-session":
		return f.workspace, nil
	case "other-session":
		return p.Key{Scope: scope, ID: "other-workspace"}, nil
	default:
		return p.Key{}, p.ErrNotFound
	}
}

func (f *durableFixture) WorkspaceForRun(_ context.Context, scope p.Scope, _ string) (p.Key, error) {
	f.resolves.Add(1)
	return p.Key{Scope: scope, ID: "other-workspace"}, nil
}

func (f *durableFixture) SendMessage(_ context.Context, req p.SendMessageRequest) (p.Run, error) {
	if req.Workspace != f.workspace || req.SessionID != "the-session" || req.RequestKey != "message-1" || req.Text != "hello" {
		return p.Run{}, p.ErrInvalid
	}
	return f.run(), nil
}

func (f *durableFixture) run() p.Run {
	return p.Run{ID: "the-run", Workspace: f.workspace, SessionID: "the-session", AgentVersionID: "v1", RequestKey: "message-1",
		Status: p.RunAccepted, CreatedAt: f.now, UpdatedAt: f.now}
}

func (f *durableFixture) QueryEventPage(_ context.Context, q p.EventQuery) ([]p.Event, p.WorkspaceState, error) {
	if q.Workspace != f.workspace || q.RunID != "" || q.Limit != 64 {
		return nil, p.WorkspaceState{}, p.ErrInvalid
	}
	if q.After != 0 && q.After != 5 && q.After != 9 {
		return nil, p.WorkspaceState{}, p.ErrInvalid
	}
	r := f.run()
	first := p.Event{ID: 5, Workspace: f.workspace, SessionID: r.SessionID, RunID: r.ID, AgentVersionID: r.AgentVersionID, Type: "run.accepted", CreatedAt: f.now}
	second := first
	second.ID, second.Type = 9, "tool.outcome_unknown"
	second.Payload = []byte(`{"toolCallId":"tool-1","executionId":"` + private + `"}`)
	var events []p.Event
	for _, event := range []p.Event{first, second} {
		if event.ID > q.After {
			events = append(events, event)
		}
	}
	return events, p.WorkspaceState{Workspace: p.Workspace{Key: f.workspace}, Runs: map[string]p.Run{r.ID: r}}, nil
}

func durableClients(t *testing.T, f *durableFixture) clients {
	t.Helper()
	h, err := pc.NewThreads(pc.ThreadOptions{
		Backend: f, Workspace: f.workspace, CursorKey: bytes.Repeat([]byte{8}, 32), EventPollInterval: time.Millisecond,
		Authorize: func(_ context.Context, a pc.Authorization) error {
			if a.Header.Get("X-Test-Identity") != "trusted" {
				return connect.NewError(connect.CodeUnauthenticated, fmt.Errorf("%s", private))
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	mux := http.NewServeMux()
	h.Register(mux)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	return clients{
		workspace: rpc.NewWorkspaceServiceClient(srv.Client(), srv.URL),
		session:   rpc.NewSessionServiceClient(srv.Client(), srv.URL),
		run:       rpc.NewRunServiceClient(srv.Client(), srv.URL),
	}
}

func trusted[T any](message *T) *connect.Request[T] {
	req := connect.NewRequest(message)
	req.Header().Set("X-Test-Identity", "trusted")
	return req
}

func TestDurableConnectWorkspaceBindingAndAuthorization(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &durableFixture{workspace: p.Key{Scope: p.Scope{TenantID: publicScope.TenantId, ProjectID: publicScope.ProjectId}, ID: "the-workspace"}, now: time.Now().UTC()}
	c := durableClients(t, f)
	get := &pb.GetSessionRequest{Scope: publicScope, SessionId: "the-session"}
	_, err := c.session.GetSession(ctx, connect.NewRequest(get))
	requireCode(t, err, connect.CodeUnauthenticated, "unauthenticated")
	_, err = c.session.GetSession(ctx, trusted(&pb.GetSessionRequest{Scope: &pb.Scope{TenantId: "other", ProjectId: f.workspace.Scope.ProjectID}, SessionId: get.SessionId}))
	requireCode(t, err, connect.CodePermissionDenied, "forbidden")
	_, err = c.session.ListSessions(ctx, trusted(&pb.ListSessionsRequest{Scope: publicScope, WorkspaceId: "other-workspace"}))
	requireCode(t, err, connect.CodePermissionDenied, "forbidden")
	if got := f.resolves.Load(); got != 0 {
		t.Fatalf("authorization consulted storage %d times", got)
	}
	_, err = c.session.GetSession(ctx, trusted(&pb.GetSessionRequest{Scope: publicScope, SessionId: "other-session"}))
	requireCode(t, err, connect.CodeNotFound, "not_found")
	_, err = c.run.GetRun(ctx, trusted(&pb.GetRunRequest{Scope: publicScope, RunId: "other-run"}))
	requireCode(t, err, connect.CodeNotFound, "not_found")
	list := receive(c.workspace.ListWorkspaces(ctx, trusted(&pb.ListWorkspacesRequest{Scope: publicScope})))(t)
	if len(list.Workspaces) != 1 || list.Workspaces[0].GetId() != f.workspace.ID {
		t.Fatalf("unexpected Workspace list %v", list)
	}
	_, err = c.workspace.GetWorkspace(ctx, trusted(&pb.GetWorkspaceRequest{Scope: publicScope, WorkspaceId: "other-workspace"}))
	requireCode(t, err, connect.CodePermissionDenied, "forbidden")
	session := receive(c.session.CreateSession(ctx, trusted(&pb.CreateSessionRequest{
		Scope: publicScope, Target: &pb.CreateSessionRequest_WorkspaceId{WorkspaceId: f.workspace.ID}, RequestKey: "session-1",
	})))(t).Session
	run := receive(c.run.SendMessage(ctx, trusted(&pb.SendMessageRequest{
		Scope: publicScope, SessionId: session.Id, RequestKey: "message-1", Text: "hello",
	})))(t).Run
	if run.GetStatus() != pb.RunStatus_RUN_STATUS_ACCEPTED || run.GetStartedAt() != nil || run.GetSessionId() != session.Id {
		t.Fatalf("unexpected first response %v", run)
	}
}

func TestDurableConnectCursorAcrossGateways(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	f := &durableFixture{workspace: p.Key{Scope: p.Scope{TenantID: publicScope.TenantId, ProjectID: publicScope.ProjectId}, ID: "the-workspace"}, now: time.Now().UTC()}
	first, second := durableClients(t, f), durableClients(t, f)
	request := &pb.SubscribeEventsRequest{Scope: publicScope, Target: &pb.SubscribeEventsRequest_SessionId{SessionId: "the-session"}}
	stream, err := first.run.SubscribeEvents(ctx, trusted(request))
	if err != nil || !stream.Receive() {
		t.Fatalf("cannot read accepted event: %v", err)
	}
	cursor := stream.Msg().GetEvent().GetId()
	if cursor == "" || stream.Msg().GetEvent().GetType() != pb.EventType_EVENT_TYPE_RUN_ACCEPTED {
		t.Fatalf("unexpected first event %v", stream.Msg())
	}
	err = stream.Close()
	if err != nil {
		t.Fatal(err)
	}
	request.AfterEventId = cursor
	stream, err = second.run.SubscribeEvents(ctx, trusted(request))
	if err != nil || !stream.Receive() {
		t.Fatalf("cannot read resumed event: %v", err)
	}
	defer stream.Close()
	event := stream.Msg().GetEvent()
	if event.GetType() != pb.EventType_EVENT_TYPE_TOOL_COMPLETED || event.GetTool().GetError().GetCode() != "tool_outcome_unknown" ||
		event.GetTool().GetToolCallId() != "tool-1" || strings.Contains(event.String(), private) {
		t.Fatalf("unexpected projected event %v", event)
	}
	misapplied, err := second.run.SubscribeEvents(ctx, trusted(&pb.SubscribeEventsRequest{
		Scope: publicScope, Target: &pb.SubscribeEventsRequest_WorkspaceId{WorkspaceId: f.workspace.ID}, AfterEventId: cursor,
	}))
	if err == nil {
		if misapplied.Receive() {
			t.Fatal("Session cursor accepted for a Workspace stream")
		}
		err = misapplied.Err()
		_ = misapplied.Close()
	}
	requireCode(t, err, connect.CodeInvalidArgument, "invalid")
}
