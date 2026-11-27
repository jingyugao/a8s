package platformv1connect_test

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"connectrpc.com/connect"
	v1 "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	"github.com/jingyugao/a8s/api/gen/a8s/platform/v1/platformv1connect"
	"google.golang.org/protobuf/encoding/protojson"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/timestamppb"
)

func TestRequestJSONContract(t *testing.T) {
	scope := &v1.Scope{TenantId: "tenant", ProjectId: "project"}
	for _, tc := range []struct {
		name     string
		msg      proto.Message
		contains []string
	}{
		{"publish", &v1.PublishAgentRequest{Scope: scope, Name: "reviewer", PackageRef: "example.test/review@sha256:" + strings.Repeat("1", 64), PackageDigest: "sha256:" + strings.Repeat("1", 64), ManifestDigest: "sha256:" + strings.Repeat("2", 64), RequestKey: "publish-1"}, []string{`"packageRef"`, `"packageDigest"`, `"manifestDigest"`, `"requestKey"`}},
		{"workspace", &v1.CreateWorkspaceRequest{Scope: scope, AgentId: "agent", VersionPolicy: v1.VersionPolicy_VERSION_POLICY_FIXED, FixedVersionId: "version-1"}, []string{`"fixedVersionId"`, `"VERSION_POLICY_FIXED"`}},
		{"default workspace", &v1.CreateSessionRequest{Scope: scope, Target: &v1.CreateSessionRequest_AgentId{AgentId: "agent"}}, []string{`"scope"`, `"agentId"`}},
		{"send", &v1.SendMessageRequest{Scope: scope, SessionId: "session", RequestKey: "key", Text: "review"}, []string{`"sessionId"`, `"requestKey"`, `"text"`}},
		{"lookup", &v1.LookupRunRequest{Scope: scope, SessionId: "session", RequestKey: "key"}, []string{`"sessionId"`, `"requestKey"`}},
		{"respond", &v1.RespondInteractionRequest{Scope: scope, RunId: "run", InteractionId: "interaction", Response: &v1.InteractionResponse{Value: &v1.InteractionResponse_Text{Text: ""}}}, []string{`"interactionId"`, `"response"`, `"text"`}},
		{"subscribe", &v1.SubscribeEventsRequest{Scope: scope, Target: &v1.SubscribeEventsRequest_RunId{RunId: "run"}, AfterEventId: "event"}, []string{`"runId"`, `"afterEventId"`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			data, err := protojson.Marshal(tc.msg)
			if err != nil {
				t.Fatal(err)
			}
			for _, field := range tc.contains {
				if !strings.Contains(string(data), field) {
					t.Errorf("missing %s in %s", field, data)
				}
			}
			result := tc.msg.ProtoReflect().New().Interface()
			if err := protojson.Unmarshal(data, result); err != nil || !proto.Equal(result, tc.msg) {
				t.Fatalf("round trip got %v (%v)", result, err)
			}
		})
	}
	for _, tc := range []struct {
		msg  proto.Message
		data string
	}{
		{&v1.SubscribeEventsRequest{}, `{"workspaceId":"w","runId":"r"}`},
		{&v1.CreateSessionRequest{}, `{"workspaceId":"w","agentId":"a"}`},
		{&v1.InteractionResponse{}, `{"text":"yes","choiceId":"approve"}`},
	} {
		if err := protojson.Unmarshal([]byte(tc.data), tc.msg); err == nil {
			t.Errorf("expected mutually exclusive fields: %s", tc.data)
		}
	}
}

// Exercise the generated Go Connect client and handler over a local test
// server, including unary requests and typed replay events. No backend here.
func TestConnectRoundTrip(t *testing.T) {
	ctx := t.Context()
	requests := make(chan proto.Message, 3)
	svc := &runService{requests: requests}
	path, handler := platformv1connect.NewRunServiceHandler(svc)
	mux := http.NewServeMux()
	mux.Handle(path, handler)
	srv := httptest.NewServer(mux)
	t.Cleanup(srv.Close)
	client := platformv1connect.NewRunServiceClient(srv.Client(), srv.URL)
	scope := &v1.Scope{TenantId: "t", ProjectId: "p"}
	send := &v1.SendMessageRequest{Scope: scope, SessionId: "session-1", RequestKey: "key-1", Text: "input"}
	accepted, err := client.SendMessage(ctx, connect.NewRequest(send))
	if err != nil {
		t.Fatal(err)
	}
	run := accepted.Msg.GetRun()
	if run.GetStatus() != v1.RunStatus_RUN_STATUS_ACCEPTED || run.GetRequestKey() != send.RequestKey || !proto.Equal(<-requests, send) {
		t.Fatalf("unexpected accepted Run: %v", run)
	}
	lookup := &v1.LookupRunRequest{Scope: scope, SessionId: send.SessionId, RequestKey: send.RequestKey}
	response, err := client.LookupRun(ctx, connect.NewRequest(lookup))
	if err != nil || response == nil || !proto.Equal(response.Msg.GetRun(), run) || !proto.Equal(<-requests, lookup) {
		t.Fatalf("unexpected lookup response: %v (%v)", response, err)
	}
	sub := &v1.SubscribeEventsRequest{Scope: scope, Target: &v1.SubscribeEventsRequest_RunId{RunId: run.Id}, AfterEventId: "prior-event"}
	stream, err := client.SubscribeEvents(ctx, connect.NewRequest(sub))
	if err != nil {
		t.Fatal(err)
	}
	defer stream.Close()
	if !stream.Receive() {
		t.Fatalf("no event: %v", stream.Err())
	}
	event := stream.Msg().GetEvent()
	if event.GetType() != v1.EventType_EVENT_TYPE_RUN_STARTED || event.GetRun().GetAgentVersionId() != "version-1" || event.GetAgentVersionId() != "version-1" || !proto.Equal(<-requests, sub) {
		t.Fatalf("unexpected event: %v", event)
	}
	if stream.Receive() || stream.Err() != nil {
		t.Fatalf("unexpected stream end: %v", stream.Err())
	}
}

type runService struct {
	platformv1connect.UnimplementedRunServiceHandler
	requests chan proto.Message
	accepted *v1.Run
}

func (s *runService) SendMessage(_ context.Context, req *connect.Request[v1.SendMessageRequest]) (*connect.Response[v1.SendMessageResponse], error) {
	s.accepted = &v1.Run{Id: "r1", WorkspaceId: "w1", SessionId: req.Msg.SessionId, RequestKey: req.Msg.RequestKey, Status: v1.RunStatus_RUN_STATUS_ACCEPTED}
	s.requests <- req.Msg
	return connect.NewResponse(&v1.SendMessageResponse{Run: s.accepted}), nil
}

func (s *runService) LookupRun(_ context.Context, req *connect.Request[v1.LookupRunRequest]) (*connect.Response[v1.LookupRunResponse], error) {
	s.requests <- req.Msg
	return connect.NewResponse(&v1.LookupRunResponse{Run: s.accepted}), nil
}

func (s *runService) SubscribeEvents(_ context.Context, req *connect.Request[v1.SubscribeEventsRequest], stream *connect.ServerStream[v1.SubscribeEventsResponse]) error {
	s.requests <- req.Msg
	if req.Msg.AfterEventId == "" || req.Msg.GetRunId() == "" {
		return connect.NewError(connect.CodeInvalidArgument, io.ErrUnexpectedEOF)
	}
	return stream.Send(&v1.SubscribeEventsResponse{Event: &v1.Event{
		Id: "next-event", Scope: req.Msg.Scope, WorkspaceId: s.accepted.WorkspaceId, SessionId: s.accepted.SessionId, RunId: req.Msg.GetRunId(), Type: v1.EventType_EVENT_TYPE_RUN_STARTED,
		AgentVersionId: "version-1", CreatedAt: timestamppb.Now(), Payload: &v1.Event_Run{Run: &v1.Run{Id: req.Msg.GetRunId(), AgentVersionId: "version-1", Status: v1.RunStatus_RUN_STATUS_RUNNING}},
	}})
}
