package platformconnect

import (
	"context"
	"errors"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	"github.com/jingyugao/a8s/platform"
)

func versionSelection(value pb.VersionPolicy, fixed string, allowDefault bool) (platform.VersionPolicy, error) {
	if value == pb.VersionPolicy_VERSION_POLICY_UNSPECIFIED && allowDefault {
		value = pb.VersionPolicy_VERSION_POLICY_FOLLOW_LATEST
	}
	switch value {
	case pb.VersionPolicy_VERSION_POLICY_FOLLOW_LATEST:
		if fixed == "" {
			return platform.FollowLatest, nil
		}
	case pb.VersionPolicy_VERSION_POLICY_FIXED:
		if platform.ValidateID(fixed) == nil {
			return platform.Fixed, nil
		}
	}
	return "", platform.ErrInvalid
}

func (h *Handler) CreateWorkspace(ctx context.Context, req *connect.Request[pb.CreateWorkspaceRequest]) (*connect.Response[pb.CreateWorkspaceResponse], error) {
	m := req.Msg
	// Core Workspaces have no separate display name. The public name is the
	// stable scoped Workspace ID, including on concurrent/replayed creates.
	scope, err := h.authorize(ctx, req, m.Scope, resource{"workspace", m.Name})
	if err != nil {
		return nil, err
	}
	w, a := key(scope, m.Name), key(scope, m.AgentId)
	policy, err := versionSelection(m.VersionPolicy, m.FixedVersionId, true)
	if err != nil || w.Validate() != nil || a.Validate() != nil || platform.ValidateRequestKey(m.RequestKey) != nil {
		return nil, rpcError(platform.ErrInvalid)
	}
	if err := h.check(ctx, req, scope, resource{"agent", a.ID}); err != nil {
		return nil, err
	}
	old, err := h.service.GetWorkspace(ctx, w)
	reservation := Reservation{old.Harness, old.Box}
	if errors.Is(err, platform.ErrNotFound) {
		if h.o.ReserveBindings == nil {
			return nil, notConfigured("exclusive Workspace provisioning")
		}
		state, err := h.o.Store.LoadAgent(ctx, a)
		if err != nil {
			return nil, rpcError(err)
		}
		selectedID := m.FixedVersionId
		if policy == platform.FollowLatest {
			selectedID = state.Agent.DesiredVersionID
		}
		version, ok := state.Versions[selectedID]
		if !ok {
			return nil, rpcError(platform.ErrNotFound)
		}
		reservation, err = h.o.ReserveBindings(ctx, ReservationRequest{w, a, policy, m.FixedVersionId, m.RequestKey, version})
		if err != nil {
			return nil, mutationError(err)
		}
	} else if err != nil {
		return nil, rpcError(err)
	}
	// Existing Workspace: replay through the core using its original bindings;
	// the core checks the fingerprint and never sends a second Prepare.
	out, err := h.service.CreateWorkspace(ctx, platform.CreateWorkspaceRequest{Workspace: w, Agent: a, VersionPolicy: policy, FixedVersionID: m.FixedVersionId, Harness: reservation.Harness, Box: reservation.Box, RequestKey: m.RequestKey})
	if err != nil {
		return nil, mutationError(err)
	}
	return connect.NewResponse(&pb.CreateWorkspaceResponse{Workspace: workspaceMessage(out)}), nil
}

func (h *Handler) GetWorkspace(ctx context.Context, req *connect.Request[pb.GetWorkspaceRequest]) (*connect.Response[pb.GetWorkspaceResponse], error) {
	m := req.Msg
	scope, err := h.authorize(ctx, req, m.Scope, resource{"workspace", m.WorkspaceId})
	if err != nil {
		return nil, err
	}
	workspace := key(scope, m.WorkspaceId)
	w, err := h.threads.Workspace(ctx, workspace)
	if err != nil {
		return nil, rpcError(err)
	}
	if w.Key != workspace {
		return nil, rpcError(platform.ErrUnavailable)
	}
	return connect.NewResponse(&pb.GetWorkspaceResponse{Workspace: workspaceMessage(w)}), nil
}

func (h *Handler) ListWorkspaces(ctx context.Context, req *connect.Request[pb.ListWorkspacesRequest]) (*connect.Response[pb.ListWorkspacesResponse], error) {
	m := req.Msg
	target := resource{"scope", ""}
	if m.AgentId != "" {
		target = resource{"agent", m.AgentId}
	}
	scope, err := h.authorize(ctx, req, m.Scope, target)
	if err != nil {
		return nil, err
	}
	a := audience{scope: scope, kind: "workspaces", id: m.AgentId, workspaceID: h.workspace.ID}
	p, err := h.page(a, m.PageSize, m.PageToken)
	if err != nil {
		return nil, rpcError(err)
	}
	if h.workspace.ID != "" {
		if m.AgentId != "" && platform.ValidateID(m.AgentId) != nil {
			return nil, rpcError(platform.ErrInvalid)
		}
		w, err := h.threads.Workspace(ctx, h.workspace)
		if err != nil {
			return nil, rpcError(err)
		}
		if w.Key != h.workspace {
			return nil, rpcError(platform.ErrUnavailable)
		}
		out := &pb.ListWorkspacesResponse{}
		if p.after < w.ID && (m.AgentId == "" || m.AgentId == w.AgentID) {
			out.Workspaces = []*pb.Workspace{workspaceMessage(w)}
		}
		return connect.NewResponse(out), nil
	}
	var keys []platform.Key
	if m.AgentId == "" {
		if h.o.ListScopeWorkspaces == nil {
			return nil, notConfigured("unfiltered Workspace listing")
		}
		keys, err = h.o.ListScopeWorkspaces(ctx, scope)
	} else {
		agent := key(scope, m.AgentId)
		if err := agent.Validate(); err != nil {
			return nil, rpcError(err)
		}
		keys, err = h.o.Store.ListWorkspaceKeys(ctx, agent)
	}
	if err != nil {
		return nil, rpcError(err)
	}
	ids := make([]string, 0, len(keys))
	for _, k := range keys {
		if k.Scope != scope || k.Validate() != nil {
			return nil, rpcError(platform.ErrUnavailable)
		}
		ids = append(ids, k.ID)
	}
	ids, next := h.pageIDs(a, p, ids)
	out := &pb.ListWorkspacesResponse{NextPageToken: next}
	for _, id := range ids {
		w, err := h.service.GetWorkspace(ctx, key(scope, id))
		if err != nil {
			return nil, rpcError(err)
		}
		if w.Key != key(scope, id) || m.AgentId != "" && w.AgentID != m.AgentId {
			return nil, rpcError(platform.ErrUnavailable)
		}
		out.Workspaces = append(out.Workspaces, workspaceMessage(w))
	}
	return connect.NewResponse(out), nil
}

func (h *Handler) UpdateWorkspaceAgent(ctx context.Context, req *connect.Request[pb.UpdateWorkspaceAgentRequest]) (*connect.Response[pb.UpdateWorkspaceAgentResponse], error) {
	m := req.Msg
	scope, err := h.authorize(ctx, req, m.Scope, resource{"workspace", m.WorkspaceId})
	if err != nil {
		return nil, err
	}
	policy, err := versionSelection(m.VersionPolicy, m.FixedVersionId, false)
	if err != nil {
		return nil, rpcError(err)
	}
	w, err := h.service.UpdateWorkspaceVersion(ctx, platform.UpdateWorkspaceVersionRequest{Workspace: key(scope, m.WorkspaceId), VersionPolicy: policy, FixedVersionID: m.FixedVersionId, RequestKey: m.RequestKey})
	if err != nil {
		return nil, mutationError(err)
	}
	return connect.NewResponse(&pb.UpdateWorkspaceAgentResponse{Workspace: workspaceMessage(w)}), nil
}

func (h *Handler) SetWorkspaceDesiredState(ctx context.Context, req *connect.Request[pb.SetWorkspaceDesiredStateRequest]) (*connect.Response[pb.SetWorkspaceDesiredStateResponse], error) {
	m := req.Msg
	scope, err := h.authorize(ctx, req, m.Scope, resource{"workspace", m.WorkspaceId})
	if err != nil {
		return nil, err
	}
	var state platform.DesiredState
	switch m.DesiredState {
	case pb.WorkspaceDesiredState_WORKSPACE_DESIRED_STATE_ONLINE:
		state = platform.Online
	case pb.WorkspaceDesiredState_WORKSPACE_DESIRED_STATE_OFFLINE:
		state = platform.Offline
	default:
		return nil, rpcError(platform.ErrInvalid)
	}
	w, err := h.service.SetWorkspaceDesiredState(ctx, platform.SetWorkspaceStateRequest{Workspace: key(scope, m.WorkspaceId), DesiredState: state, RequestKey: m.RequestKey})
	if err != nil {
		return nil, mutationError(err)
	}
	return connect.NewResponse(&pb.SetWorkspaceDesiredStateResponse{Workspace: workspaceMessage(w)}), nil
}

func (h *Handler) DeleteWorkspace(ctx context.Context, req *connect.Request[pb.DeleteWorkspaceRequest]) (*connect.Response[pb.DeleteWorkspaceResponse], error) {
	if _, err := h.authorize(ctx, req, req.Msg.Scope, resource{"workspace", req.Msg.WorkspaceId}); err != nil {
		return nil, err
	}
	return nil, unsupported("Workspace deletion is not supported by the current platform")
}
