package platformconnect

import (
	"bytes"
	"context"
	"encoding/json"
	"log/slog"
	"strconv"
	"time"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	"github.com/jingyugao/a8s/platform"
)

const eventBatchSize = 64

func (h *Handler) SubscribeEvents(ctx context.Context, req *connect.Request[pb.SubscribeEventsRequest], stream *connect.ServerStream[pb.SubscribeEventsResponse]) error {
	m := req.Msg
	var target resource
	switch t := m.Target.(type) {
	case *pb.SubscribeEventsRequest_WorkspaceId:
		target = resource{"workspace", t.WorkspaceId}
	case *pb.SubscribeEventsRequest_SessionId:
		target = resource{"session", t.SessionId}
	case *pb.SubscribeEventsRequest_RunId:
		target = resource{"run", t.RunId}
	default:
		return rpcError(platform.ErrInvalid)
	}
	q, a, err := h.eventQuery(ctx, req, target)
	if err != nil {
		return err
	}
	stream.ResponseHeader().Set("Cache-Control", "no-store")
	first := true
	for ctx.Err() == nil {
		pageCtx, cancel := context.WithTimeout(ctx, h.o.CallTimeout)
		events, st, err := h.threads.QueryEventPage(pageCtx, q)
		if err == nil && len(events) != 0 && st.Workspace.Key != q.Workspace {
			err = platform.ErrUnavailable
		}
		cancel()
		if err != nil {
			return rpcError(err)
		}
		if first && len(events) == 0 {
			// Establish an empty live stream without sending a fake event.
			if err := stream.Send(nil); err != nil {
				return streamError(ctx)
			}
		}
		first = false
		for _, e := range events {
			if ctx.Err() != nil {
				return rpcError(ctx.Err())
			}
			if e.ID <= q.After || q.SessionID != "" && e.SessionID != q.SessionID || q.RunID != "" && e.RunID != q.RunID {
				return failure(connect.CodeDataLoss, "invalid_event", "stored event does not belong to the requested stream")
			}
			id := h.cursors.encode(a, strconv.FormatUint(e.ID, 10))
			out, err := eventMessage(e, id, st)
			if err != nil {
				slog.Warn("invalid stored Platform event", "event_type", e.Type, "workspace_cursor", e.ID)
				return failure(connect.CodeDataLoss, "invalid_event", "stored event does not match the public contract")
			}
			// Synchronous Send supplies transport backpressure. No producer
			// goroutine or growing in-memory queue follows a slow subscriber.
			if err := stream.Send(&pb.SubscribeEventsResponse{Event: out}); err != nil {
				return streamError(ctx)
			}
			q.After = e.ID
		}
		if len(events) == eventBatchSize {
			continue
		}
		timer := time.NewTimer(h.o.EventPollInterval)
		select {
		case <-timer.C:
		case <-ctx.Done():
			timer.Stop()
			return rpcError(ctx.Err())
		}
	}
	return rpcError(ctx.Err())
}

func streamError(ctx context.Context) error {
	if ctx.Err() != nil {
		return rpcError(ctx.Err())
	}
	return rpcError(platform.ErrUnavailable)
}

func (h *Handler) eventQuery(ctx context.Context, req *connect.Request[pb.SubscribeEventsRequest], target resource) (platform.EventQuery, audience, error) {
	ctx, cancel := context.WithTimeout(ctx, h.o.CallTimeout)
	defer cancel()
	q := platform.EventQuery{Limit: eventBatchSize}
	scope, err := h.authorize(ctx, req, req.Msg.Scope, target)
	if err != nil {
		return q, audience{}, err
	}
	if err := platform.ValidateID(target.id); err != nil {
		return q, audience{}, rpcError(err)
	}
	q.Workspace = key(scope, target.id)
	if target.kind != "workspace" {
		q.Workspace, err = h.childWorkspace(ctx, scope, target)
		if err != nil {
			return q, audience{}, rpcError(err)
		}
		if target.kind == "session" {
			q.SessionID = target.id
		} else {
			q.RunID = target.id
		}
	}
	a := audience{scope: scope, kind: "events/" + target.kind, id: target.id, workspaceID: q.Workspace.ID}
	pos, err := h.cursors.decode(a, req.Msg.AfterEventId)
	if err == nil && pos != "" {
		q.After, err = strconv.ParseUint(pos, 10, 64)
		if err != nil || q.After == 0 {
			err = platform.ErrInvalid
		}
	}
	return q, a, rpcError(err)
}

var runEventTypes = map[string]struct {
	kind   pb.EventType
	status platform.RunStatus
}{
	"run.accepted":        {pb.EventType_EVENT_TYPE_RUN_ACCEPTED, platform.RunAccepted},
	"run.started":         {pb.EventType_EVENT_TYPE_RUN_STARTED, platform.RunRunning},
	"run.completed":       {pb.EventType_EVENT_TYPE_RUN_COMPLETED, platform.RunCompleted},
	"run.failed":          {pb.EventType_EVENT_TYPE_RUN_FAILED, platform.RunFailed},
	"run.cancelled":       {pb.EventType_EVENT_TYPE_RUN_CANCELLED, platform.RunCancelled},
	"run.interrupted":     {pb.EventType_EVENT_TYPE_RUN_INTERRUPTED, platform.RunInterrupted},
	"run.outcome_unknown": {pb.EventType_EVENT_TYPE_RUN_OUTCOME_UNKNOWN, platform.RunOutcomeUnknown},
}

func eventMessage(e platform.Event, id string, st platform.WorkspaceState) (*pb.Event, error) {
	out := &pb.Event{Id: id, Scope: &pb.Scope{TenantId: e.Workspace.Scope.TenantID, ProjectId: e.Workspace.Scope.ProjectID}, WorkspaceId: e.Workspace.ID,
		SessionId: e.SessionID, RunId: e.RunID, AgentVersionId: e.AgentVersionID, CreatedAt: timestamp(e.CreatedAt)}
	if e.Workspace != st.Workspace.Key || out.CreatedAt == nil {
		return nil, platform.ErrInvalid
	}
	if kind, ok := runEventTypes[e.Type]; ok {
		r, ok := st.Runs[e.RunID]
		if !ok || r.SessionID != e.SessionID || r.AgentVersionID != e.AgentVersionID || r.Workspace != e.Workspace {
			return nil, platform.ErrInvalid
		}
		if kind.status.Terminal() && r.Status != kind.status && kind.status != platform.RunOutcomeUnknown {
			return nil, platform.ErrInvalid
		}
		if r.Status != kind.status {
			// Loss observed while a provisional unknown journal record already
			// exists must not attach a different terminal outcome to this event.
			r.Outcome = platform.Outcome{}
		}
		// Project the Run as of this event, not as of replay time. Never use
		// raw runtime error bodies and never attach future outcome fields.
		r.Status = kind.status
		switch r.Status {
		case platform.RunAccepted:
			r.StartedAt, r.FinishedAt = time.Time{}, time.Time{}
		case platform.RunRunning:
			r.StartedAt, r.FinishedAt = e.CreatedAt, time.Time{}
		default:
			r.FinishedAt = e.CreatedAt
			if r.StartedAt.After(e.CreatedAt) {
				r.StartedAt = time.Time{}
			}
		}
		out.Type, out.Payload = kind.kind, &pb.Event_Run{Run: runMessage(r)}
		return out, nil
	}

	// Decode only the public projection (including current private Harness
	// aliases). Do not expose arbitrary fields, source paths, error messages,
	// tool args or native runtime objects. Free text must be sanitized by the
	// trusted Harness before it writes the journal.
	switch e.Type {
	case "agent.version_activated":
		out.Type = pb.EventType_EVENT_TYPE_AGENT_VERSION_ACTIVATED // envelope carries the version ID
	case "session.compacted":
		s, ok := st.Sessions[e.SessionID]
		if !ok {
			return nil, platform.ErrInvalid
		}
		s.AgentVersionID = e.AgentVersionID
		out.Type, out.Payload = pb.EventType_EVENT_TYPE_SESSION_COMPACTED, &pb.Event_Session{Session: sessionMessage(s, e.RunID != "")}
	case "message.delta":
		var d struct{ MessageID, Text string }
		if err := decodePayload(e.Payload, &d); err != nil {
			return nil, err
		}
		out.Type, out.Payload = pb.EventType_EVENT_TYPE_MESSAGE_DELTA, &pb.Event_MessageDelta{MessageDelta: &pb.MessageDelta{MessageId: d.MessageID, Text: d.Text}}
	case "message.completed":
		var m struct{ ID, MessageID, ParentID, Text, Role string }
		if err := decodePayload(e.Payload, &m); err != nil {
			return nil, err
		}
		var role pb.MessageRole
		switch m.Role {
		case "", "assistant": // the current Harness only emits assistant messages
			role = pb.MessageRole_MESSAGE_ROLE_ASSISTANT
		case "user":
			role = pb.MessageRole_MESSAGE_ROLE_USER
		case "tool":
			role = pb.MessageRole_MESSAGE_ROLE_TOOL
		default:
			return nil, platform.ErrInvalid
		}
		if m.ID == "" {
			m.ID = m.MessageID
		}
		out.Type, out.Payload = pb.EventType_EVENT_TYPE_MESSAGE_COMPLETED, &pb.Event_Message{Message: &pb.SessionMessage{Id: m.ID, ParentId: m.ParentID, RunId: e.RunID, Text: m.Text, Role: role, CreatedAt: out.CreatedAt}}
	case "tool.started", "tool.output", "tool.completed", "tool.outcome_unknown":
		var t struct {
			ToolCallID, Name, ToolName, Output, Text, ArtifactID string
			InputSummary, Detail                                 string
			DurationMs                                           uint64
			Truncated, IsError                                   bool
			Error                                                *struct{ Code string }
		}
		if err := decodePayload(e.Payload, &t); err != nil {
			return nil, err
		}
		if t.Name == "" {
			t.Name = t.ToolName
		}
		if t.Output == "" {
			t.Output = t.Text
		}
		if t.ArtifactID != "" && platform.ValidateID(t.ArtifactID) != nil {
			return nil, platform.ErrInvalid
		}
		tool := &pb.ToolEvent{ToolCallId: t.ToolCallID, Name: t.Name, Output: t.Output, Truncated: t.Truncated, ArtifactId: t.ArtifactID,
			InputSummary: t.InputSummary, Detail: t.Detail, DurationMs: t.DurationMs}
		if t.Error != nil {
			tool.Error = outcomeDetail(t.Error.Code)
		}
		if e.Type == "tool.outcome_unknown" {
			tool.Error = &pb.ErrorDetail{Code: "tool_outcome_unknown", Message: "tool execution outcome unknown"}
		}
		if tool.Error == nil && (t.Error != nil || t.IsError) {
			tool.Error = &pb.ErrorDetail{Code: "tool_failed", Message: "tool execution failed"}
		}
		switch e.Type {
		case "tool.started":
			out.Type = pb.EventType_EVENT_TYPE_TOOL_STARTED
		case "tool.output":
			out.Type = pb.EventType_EVENT_TYPE_TOOL_OUTPUT
		case "tool.completed", "tool.outcome_unknown":
			out.Type = pb.EventType_EVENT_TYPE_TOOL_COMPLETED
		}
		out.Payload = &pb.Event_Tool{Tool: tool}
	case "usage.recorded":
		var u struct {
			Input, Output, CacheRead, CacheWrite                         uint64
			InputTokens, OutputTokens, CacheReadTokens, CacheWriteTokens *uint64
			Model                                                        string
		}
		if err := decodePayload(e.Payload, &u); err != nil {
			return nil, err
		}
		out.Type, out.Payload = pb.EventType_EVENT_TYPE_USAGE_RECORDED, &pb.Event_Usage{Usage: &pb.Usage{InputTokens: tokens(u.InputTokens, u.Input), OutputTokens: tokens(u.OutputTokens, u.Output), CacheReadTokens: tokens(u.CacheReadTokens, u.CacheRead), CacheWriteTokens: tokens(u.CacheWriteTokens, u.CacheWrite), Model: u.Model}}
	case "interaction.requested", "interaction.resolved":
		i, err := interactionMessage(e)
		if err != nil {
			return nil, err
		}
		out.Type = pb.EventType_EVENT_TYPE_INTERACTION_REQUESTED
		if e.Type == "interaction.resolved" {
			out.Type = pb.EventType_EVENT_TYPE_INTERACTION_RESOLVED
		}
		out.Payload = &pb.Event_Interaction{Interaction: i}
	default:
		return nil, platform.ErrInvalid
	}
	return out, nil
}

func decodePayload(raw json.RawMessage, out any) error {
	object := bytes.TrimSpace(raw)
	if len(object) == 0 || object[0] != '{' {
		return platform.ErrInvalid
	}
	return json.Unmarshal(object, out)
}

func tokens(value *uint64, fallback uint64) uint64 {
	if value != nil {
		return *value
	}
	return fallback
}

func interactionMessage(e platform.Event) (*pb.Interaction, error) {
	var i struct {
		ID, Prompt  string
		AcceptsText bool
		Choices     []struct{ ID, Label string }
		Response    *struct{ Text, ChoiceID *string }
	}
	if err := decodePayload(e.Payload, &i); err != nil {
		return nil, err
	}
	if i.ID == "" || i.AcceptsText == (len(i.Choices) > 0) || ((e.Type == "interaction.resolved") != (i.Response != nil)) {
		return nil, platform.ErrInvalid
	}
	out := &pb.Interaction{Id: i.ID, RunId: e.RunID, Prompt: i.Prompt, AcceptsText: i.AcceptsText}
	choices := make(map[string]bool, len(i.Choices))
	for _, c := range i.Choices {
		if c.ID == "" || choices[c.ID] {
			return nil, platform.ErrInvalid
		}
		choices[c.ID] = true
		out.Choices = append(out.Choices, &pb.InteractionChoice{Id: c.ID, Label: c.Label})
	}
	if r := i.Response; r != nil {
		out.Response = &pb.InteractionResponse{}
		switch {
		case r.Text != nil && r.ChoiceID == nil && i.AcceptsText:
			out.Response.Value = &pb.InteractionResponse_Text{Text: *r.Text}
		case r.ChoiceID != nil && r.Text == nil && choices[*r.ChoiceID]:
			out.Response.Value = &pb.InteractionResponse_ChoiceId{ChoiceId: *r.ChoiceID}
		default:
			return nil, platform.ErrInvalid
		}
	}
	return out, nil
}
