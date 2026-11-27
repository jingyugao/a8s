package platformconnect

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strings"
	"testing"
	"time"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	"github.com/jingyugao/a8s/platform"
)

func TestEventPayloads(t *testing.T) {
	w := key(platform.Scope{TenantID: "t", ProjectID: "p"}, "w")
	at := time.Date(2026, 11, 1, 0, 0, 0, 5, time.UTC)
	st := platform.WorkspaceState{
		Workspace: platform.Workspace{Key: w},
		Sessions:  map[string]platform.Session{"s": {ID: "s", Workspace: w, AgentVersionID: "new", CreatedAt: at, Status: platform.SessionReady}},
	}
	for _, tt := range []struct {
		kind, payload string
		want          pb.EventType
		valid         func(*pb.Event) bool
	}{
		{"message.completed", `{"text":"response", "stopReason":"secret-raw"}`, pb.EventType_EVENT_TYPE_MESSAGE_COMPLETED, func(e *pb.Event) bool {
			m := e.GetMessage()
			return m.GetRole() == pb.MessageRole_MESSAGE_ROLE_ASSISTANT && m.Text == "response" && m.RunId == "r" && m.CreatedAt.AsTime().Equal(at)
		}},
		{"tool.started", `{"toolCallId":"call", "toolName":"read", "parentToolCallId":"secret-raw"}`, pb.EventType_EVENT_TYPE_TOOL_STARTED, func(e *pb.Event) bool {
			return e.GetTool().GetName() == "read" && e.GetTool().GetToolCallId() == "call"
		}},
		{"tool.output", `{"toolCallId":"call", "text":"output", "truncated":true, "artifactId":"abc-123"}`, pb.EventType_EVENT_TYPE_TOOL_OUTPUT, func(e *pb.Event) bool {
			return e.GetTool().GetOutput() == "output" && e.GetTool().GetTruncated() && e.GetTool().GetArtifactId() == "abc-123"
		}},
		{"tool.completed", `{"toolCallId":"call", "error":{"code":"secret-raw", "message":"secret-raw"}}`, pb.EventType_EVENT_TYPE_TOOL_COMPLETED, func(e *pb.Event) bool {
			return e.GetTool().GetError().GetCode() == "tool_failed"
		}},
		{"usage.recorded", `{"input":23, "output":11, "cacheRead":9, "cacheWrite":2, "totalTokens":45}`, pb.EventType_EVENT_TYPE_USAGE_RECORDED, func(e *pb.Event) bool {
			u := e.GetUsage()
			return u.GetInputTokens() == 23 && u.OutputTokens == 11 && u.CacheReadTokens == 9 && u.CacheWriteTokens == 2
		}},
		{"interaction.requested", `{"id":"i", "prompt":"approve?", "choices":[{"id":"yes", "label":"Yes"}]}`, pb.EventType_EVENT_TYPE_INTERACTION_REQUESTED, func(e *pb.Event) bool {
			i := e.GetInteraction()
			return i.GetRunId() == "r" && len(i.Choices) == 1 && i.Response == nil
		}},
		{"interaction.resolved", `{"id":"i", "acceptsText":true, "response":{"text":""}}`, pb.EventType_EVENT_TYPE_INTERACTION_RESOLVED, func(e *pb.Event) bool {
			_, ok := e.GetInteraction().GetResponse().GetValue().(*pb.InteractionResponse_Text)
			return ok
		}},
		{"interaction.resolved", `{"id":"i", "choices":[{"id":"yes", "label":"Yes"}], "response":{"choiceId":"yes"}}`, pb.EventType_EVENT_TYPE_INTERACTION_RESOLVED, func(e *pb.Event) bool {
			return e.GetInteraction().GetResponse().GetChoiceId() == "yes"
		}},
		{"session.compacted", `{}`, pb.EventType_EVENT_TYPE_SESSION_COMPACTED, func(e *pb.Event) bool {
			s := e.GetSession()
			return s.GetId() == "s" && s.AgentVersionId == "ver" && s.Status == pb.SessionStatus_SESSION_STATUS_RUNNING
		}},
		{"agent.version_activated", ``, pb.EventType_EVENT_TYPE_AGENT_VERSION_ACTIVATED, func(e *pb.Event) bool { return e.Payload == nil && e.AgentVersionId == "ver" }},
	} {
		t.Run(tt.kind, func(t *testing.T) {
			e, err := eventMessage(platform.Event{Workspace: w, SessionID: "s", RunID: "r", AgentVersionID: "ver", CreatedAt: at, Type: tt.kind, Payload: json.RawMessage(tt.payload)}, "opaque", st)
			if err != nil || e.Type != tt.want || !tt.valid(e) || strings.Contains(e.String(), "secret-raw") {
				t.Fatalf("incorrect projection: %v (%v)", e, err)
			}
		})
	}
	bad := platform.Event{Workspace: w, CreatedAt: at, Type: "tool.output", Payload: json.RawMessage(`{"artifactId":"https://host/artifact?token=private"}`)}
	if out, err := eventMessage(bad, "opaque", st); out != nil || err == nil {
		t.Fatal("presigned URL accepted as an artifact ID")
	}
}

func TestErrorMapping(t *testing.T) {
	for _, tt := range []struct {
		err      error
		code     connect.Code
		category string
	}{
		{platform.ErrInvalid, connect.CodeInvalidArgument, "invalid"},
		{platform.ErrNotFound, connect.CodeNotFound, "not_found"},
		{platform.ErrConflict, connect.CodeAborted, "conflict"},
		{platform.ErrNotReady, connect.CodeFailedPrecondition, "not_ready"},
		{platform.ErrRejected, connect.CodeFailedPrecondition, "not_ready"},
		{platform.ErrUnavailable, connect.CodeUnavailable, "unavailable"},
		{errors.Join(platform.ErrOutcomeUnknown, context.DeadlineExceeded), connect.CodeUnknown, "outcome_unknown"},
		{context.Canceled, connect.CodeCanceled, "canceled"},
		{context.DeadlineExceeded, connect.CodeDeadlineExceeded, "deadline_exceeded"},
		{errors.New("token=private"), connect.CodeUnavailable, "unavailable"},
	} {
		e := rpcError(fmt.Errorf("http://internal: %w", tt.err)).(*connect.Error)
		if e.Code() != tt.code || e.Meta().Get("a8s-error-code") != tt.category || strings.Contains(e.Message(), "internal") || strings.Contains(e.Message(), "private") {
			t.Fatalf("unsafe or unexpected mapping for %v: %v", tt.err, e)
		}
	}
	if e := mutationError(errors.New("unexpected storage error")).(*connect.Error); e.Code() != connect.CodeUnknown || e.Meta().Get("a8s-error-code") != "outcome_unknown" {
		t.Fatal(e)
	}
}
