package platformconnect

import (
	"context"
	"maps"
	"slices"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	"github.com/jingyugao/a8s/platform"
)

func (h *Handler) CreateSession(ctx context.Context, req *connect.Request[pb.CreateSessionRequest]) (*connect.Response[pb.CreateSessionResponse], error) {
	m := req.Msg
	var target resource
	switch t := m.Target.(type) {
	case *pb.CreateSessionRequest_WorkspaceId:
		target = resource{"workspace", t.WorkspaceId}
	case *pb.CreateSessionRequest_AgentId:
		target = resource{"agent", t.AgentId}
	default:
		return nil, rpcError(platform.ErrInvalid)
	}
	scope, err := h.authorize(ctx, req, m.Scope, target)
	if err != nil {
		return nil, err
	}
	if platform.ValidateID(target.id) != nil || platform.ValidateRequestKey(m.RequestKey) != nil {
		return nil, rpcError(platform.ErrInvalid)
	}
	workspaceID := target.id
	if target.kind == "agent" {
		if h.service == nil {
			return nil, unsupported("durable Pi sessions require a Workspace ID")
		}
		a, err := h.service.GetAgent(ctx, key(scope, target.id))
		if err != nil {
			return nil, rpcError(err)
		}
		workspaceID, err = h.defaultWorkspace(ctx, a.Key)
		if err != nil {
			return nil, rpcError(err)
		}
		if workspaceID == "" {
			return nil, notConfigured("Agent default Workspace")
		}
		if err := h.check(ctx, req, scope, resource{"workspace", workspaceID}); err != nil {
			return nil, err
		}
	}
	s, err := h.threads.CreateSession(ctx, platform.CreateSessionRequest{Workspace: key(scope, workspaceID), RequestKey: m.RequestKey})
	if err != nil {
		return nil, mutationError(err)
	}
	return connect.NewResponse(&pb.CreateSessionResponse{Session: sessionMessage(s, false)}), nil
}

func (h *Handler) GetSession(ctx context.Context, req *connect.Request[pb.GetSessionRequest]) (*connect.Response[pb.GetSessionResponse], error) {
	m := req.Msg
	target := resource{"session", m.SessionId}
	scope, err := h.authorize(ctx, req, m.Scope, target)
	if err != nil {
		return nil, err
	}
	w, err := h.childWorkspace(ctx, scope, target)
	if err != nil {
		return nil, rpcError(err)
	}
	st, err := h.threads.LoadThreadState(ctx, w)
	if err != nil {
		return nil, rpcError(err)
	}
	s, ok := st.Sessions[m.SessionId]
	if !ok {
		return nil, rpcError(platform.ErrNotFound)
	}
	return connect.NewResponse(&pb.GetSessionResponse{Session: sessionMessage(s, runningSessions(st)[s.ID])}), nil
}

func (h *Handler) ListSessions(ctx context.Context, req *connect.Request[pb.ListSessionsRequest]) (*connect.Response[pb.ListSessionsResponse], error) {
	m := req.Msg
	scope, err := h.authorize(ctx, req, m.Scope, resource{"workspace", m.WorkspaceId})
	if err != nil {
		return nil, err
	}
	w := key(scope, m.WorkspaceId)
	if err := w.Validate(); err != nil {
		return nil, rpcError(err)
	}
	a := audience{scope: scope, kind: "sessions", id: w.ID}
	p, err := h.page(a, m.PageSize, m.PageToken)
	if err != nil {
		return nil, rpcError(err)
	}
	st, err := h.threads.LoadThreadState(ctx, w)
	if err != nil {
		return nil, rpcError(err)
	}
	ids, next := h.pageIDs(a, p, slices.Collect(maps.Keys(st.Sessions)))
	running := runningSessions(st)
	out := &pb.ListSessionsResponse{NextPageToken: next}
	for _, id := range ids {
		out.Sessions = append(out.Sessions, sessionMessage(st.Sessions[id], running[id]))
	}
	return connect.NewResponse(out), nil
}

func runningSessions(st platform.WorkspaceState) map[string]bool {
	out := make(map[string]bool)
	for _, r := range st.Runs {
		if r.Status == platform.RunRunning {
			out[r.SessionID] = true
		}
	}
	return out
}

func (h *Handler) ReadSession(ctx context.Context, req *connect.Request[pb.ReadSessionRequest]) (*connect.Response[pb.ReadSessionResponse], error) {
	if _, err := h.authorize(ctx, req, req.Msg.Scope, resource{"session", req.Msg.SessionId}); err != nil {
		return nil, err
	}
	return nil, unsupported("Session history reads are not supported by the current runtime")
}

func (h *Handler) ForkSession(ctx context.Context, req *connect.Request[pb.ForkSessionRequest]) (*connect.Response[pb.ForkSessionResponse], error) {
	if _, err := h.authorize(ctx, req, req.Msg.Scope, resource{"session", req.Msg.SessionId}); err != nil {
		return nil, err
	}
	return nil, unsupported("Session forks are not supported by the current runtime")
}

func (h *Handler) locate(ctx context.Context, req connect.AnyRequest, s *pb.Scope, target resource) (platform.Key, error) {
	scope, err := h.authorize(ctx, req, s, target)
	if err != nil {
		return platform.Key{}, err
	}
	w, err := h.childWorkspace(ctx, scope, target)
	return w, rpcError(err)
}

func (h *Handler) SendMessage(ctx context.Context, req *connect.Request[pb.SendMessageRequest]) (*connect.Response[pb.SendMessageResponse], error) {
	m := req.Msg
	w, err := h.locate(ctx, req, m.Scope, resource{"session", m.SessionId})
	if err != nil {
		return nil, err
	}
	input := platform.SendMessageRequest{Workspace: w, SessionID: m.SessionId, RequestKey: m.RequestKey, Text: m.Text}
	if h.actorID != nil {
		input.ActorID = h.actorID(ctx)
	}
	r, err := h.threads.SendMessage(ctx, input)
	if err != nil {
		return nil, mutationError(err)
	}
	return connect.NewResponse(&pb.SendMessageResponse{Run: runMessage(r)}), nil
}

func (h *Handler) GetRun(ctx context.Context, req *connect.Request[pb.GetRunRequest]) (*connect.Response[pb.GetRunResponse], error) {
	m := req.Msg
	w, err := h.locate(ctx, req, m.Scope, resource{"run", m.RunId})
	if err != nil {
		return nil, err
	}
	r, err := h.threads.GetRun(ctx, w, m.RunId)
	if err != nil {
		return nil, rpcError(err)
	}
	return connect.NewResponse(&pb.GetRunResponse{Run: runMessage(r)}), nil
}

func (h *Handler) LookupRun(ctx context.Context, req *connect.Request[pb.LookupRunRequest]) (*connect.Response[pb.LookupRunResponse], error) {
	m := req.Msg
	w, err := h.locate(ctx, req, m.Scope, resource{"session", m.SessionId})
	if err != nil {
		return nil, err
	}
	r, err := h.threads.LookupRun(ctx, w, m.SessionId, m.RequestKey)
	if err != nil {
		return nil, rpcError(err)
	}
	return connect.NewResponse(&pb.LookupRunResponse{Run: runMessage(r)}), nil
}

func (h *Handler) CancelRun(ctx context.Context, req *connect.Request[pb.CancelRunRequest]) (*connect.Response[pb.CancelRunResponse], error) {
	m := req.Msg
	w, err := h.locate(ctx, req, m.Scope, resource{"run", m.RunId})
	if err != nil {
		return nil, err
	}
	r, err := h.threads.CancelRun(ctx, platform.CancelRunRequest{Workspace: w, RunID: m.RunId, RequestKey: m.RequestKey})
	if err != nil {
		return nil, mutationError(err)
	}
	return connect.NewResponse(&pb.CancelRunResponse{Run: runMessage(r)}), nil
}

func (h *Handler) RespondInteraction(ctx context.Context, req *connect.Request[pb.RespondInteractionRequest]) (*connect.Response[pb.RespondInteractionResponse], error) {
	if _, err := h.authorize(ctx, req, req.Msg.Scope, resource{"run", req.Msg.RunId}); err != nil {
		return nil, err
	}
	return nil, unsupported("Interaction responses are not supported by the current runtime")
}
