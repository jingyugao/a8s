package platformconnect

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	"github.com/jingyugao/a8s/platform"
)

func (h *Handler) agentKey(ctx context.Context, scope platform.Scope, name string) (platform.Key, error) {
	if !validAgentName(name) {
		return platform.Key{}, platform.ErrInvalid
	}
	var id string
	if h.o.AgentIDForName != nil {
		var err error
		id, err = h.o.AgentIDForName(ctx, scope, name)
		if err != nil {
			return platform.Key{}, err
		}
	} else {
		id = fmt.Sprintf("agent-%x", sha256.Sum256([]byte(name)))
	}
	a := key(scope, id)
	return a, a.Validate()
}

func (h *Handler) defaultWorkspace(ctx context.Context, agent platform.Key) (string, error) {
	if h.o.DefaultWorkspace == nil {
		return "", nil
	}
	id, err := h.o.DefaultWorkspace(ctx, agent)
	if errors.Is(err, platform.ErrNotFound) || err == nil && id == "" {
		return "", nil
	}
	if err != nil {
		return "", err
	}
	w, err := h.service.GetWorkspace(ctx, key(agent.Scope, id))
	if err != nil {
		return "", err
	}
	if w.AgentID != agent.ID || w.Key != key(agent.Scope, id) {
		return "", platform.ErrNotReady
	}
	return id, nil
}

func (h *Handler) agentMessage(ctx context.Context, a platform.Agent) (*pb.Agent, error) {
	id, err := h.defaultWorkspace(ctx, a.Key)
	if err != nil {
		return nil, err
	}
	return &pb.Agent{Id: a.ID, Name: a.Name, DesiredVersionId: a.DesiredVersionID, DefaultWorkspaceId: id}, nil
}

func (h *Handler) PublishAgent(ctx context.Context, req *connect.Request[pb.PublishAgentRequest]) (*connect.Response[pb.PublishAgentResponse], error) {
	m := req.Msg
	scope, err := h.authorize(ctx, req, m.Scope, resource{"agent_name", m.Name})
	if err != nil {
		return nil, err
	}
	if err := platform.ValidateRequestKey(m.RequestKey); err != nil {
		return nil, rpcError(err)
	}
	if err := platform.ValidatePackageIdentity(m.PackageRef, m.PackageDigest, m.ManifestDigest); err != nil {
		return nil, rpcError(err)
	}
	if m.ModelPolicyRef != "" && platform.ValidateID(m.ModelPolicyRef) != nil {
		return nil, rpcError(platform.ErrInvalid)
	}
	agent, err := h.agentKey(ctx, scope, m.Name)
	if err != nil {
		return nil, rpcError(err)
	}
	var sandbox platform.SandboxSpec
	state, err := h.o.Store.LoadAgent(ctx, agent)
	if err != nil {
		if !errors.Is(err, platform.ErrNotFound) {
			return nil, rpcError(err)
		}
		state = platform.AgentState{}
	} else if state.Agent.Key != agent {
		return nil, rpcError(platform.ErrUnavailable)
	} else if state.Agent.Name != m.Name {
		return nil, rpcError(platform.ErrConflict)
	}
	if record, ok := state.Requests[platform.RequestID{Kind: platform.RequestPublish, Key: m.RequestKey}]; ok {
		// Replay uses the existing verified metadata without re-fetching a package.
		// A changed public request conflicts even if the package is unavailable.
		v, ok := state.Versions[record.ResourceID]
		if !ok {
			return nil, rpcError(platform.ErrUnavailable)
		}
		if v.PackageRef != m.PackageRef || v.PackageDigest != m.PackageDigest || v.ManifestDigest != m.ManifestDigest || v.ModelPolicyRef != m.ModelPolicyRef {
			return nil, rpcError(platform.ErrConflict)
		}
		sandbox = v.Sandbox
	} else {
		if h.o.VerifyPackage == nil {
			return nil, notConfigured("verified Agent package loading")
		}
		sandbox, err = h.o.VerifyPackage(ctx, PackageIdentity{agent, m.PackageRef, m.PackageDigest, m.ManifestDigest})
		if err != nil {
			return nil, rpcError(err)
		}
		sandbox.Resources = maps.Clone(sandbox.Resources)
	}
	// The core allocates the version and commits it only once per request key.
	out, err := h.service.PublishAgent(ctx, platform.PublishRequest{Agent: agent, Name: m.Name, PackageRef: m.PackageRef, PackageDigest: m.PackageDigest, ManifestDigest: m.ManifestDigest, ModelPolicyRef: m.ModelPolicyRef, Sandbox: sandbox, RequestKey: m.RequestKey})
	if err != nil {
		return nil, mutationError(err)
	}
	a, err := h.agentMessage(ctx, out.Agent)
	if err != nil {
		return nil, mutationError(platform.ErrOutcomeUnknown)
	}
	return connect.NewResponse(&pb.PublishAgentResponse{Agent: a, Version: versionMessage(out.Version), RolloutStatus: rolloutStatus(out.Rollout)}), nil
}

func (h *Handler) GetAgent(ctx context.Context, req *connect.Request[pb.GetAgentRequest]) (*connect.Response[pb.GetAgentResponse], error) {
	var target resource
	switch sel := req.Msg.Selector.(type) {
	case *pb.GetAgentRequest_AgentId:
		target = resource{"agent", sel.AgentId}
	case *pb.GetAgentRequest_Name:
		target = resource{"agent_name", sel.Name}
	default:
		return nil, rpcError(platform.ErrInvalid)
	}
	scope, err := h.authorize(ctx, req, req.Msg.Scope, target)
	if err != nil {
		return nil, err
	}
	agent := key(scope, target.id)
	if target.kind == "agent_name" {
		agent, err = h.agentKey(ctx, scope, target.id)
		if err != nil {
			return nil, rpcError(err)
		}
	}
	a, err := h.service.GetAgent(ctx, agent)
	if err != nil {
		return nil, rpcError(err)
	}
	if target.kind == "agent_name" && a.Name != target.id {
		return nil, rpcError(platform.ErrNotFound)
	}
	out, err := h.agentMessage(ctx, a)
	if err != nil {
		return nil, rpcError(err)
	}
	return connect.NewResponse(&pb.GetAgentResponse{Agent: out}), nil
}

func (h *Handler) ListAgentVersions(ctx context.Context, req *connect.Request[pb.ListAgentVersionsRequest]) (*connect.Response[pb.ListAgentVersionsResponse], error) {
	m := req.Msg
	scope, err := h.authorize(ctx, req, m.Scope, resource{"agent", m.AgentId})
	if err != nil {
		return nil, err
	}
	agent := key(scope, m.AgentId)
	if err := agent.Validate(); err != nil {
		return nil, rpcError(err)
	}
	a := audience{scope: scope, kind: "versions", id: agent.ID}
	p, err := h.page(a, m.PageSize, m.PageToken)
	if err != nil {
		return nil, rpcError(err)
	}
	state, err := h.o.Store.LoadAgent(ctx, agent)
	if err != nil {
		return nil, rpcError(err)
	}
	ids, next := h.pageIDs(a, p, slices.Collect(maps.Keys(state.Versions)))
	out := &pb.ListAgentVersionsResponse{NextPageToken: next}
	for _, id := range ids {
		out.Versions = append(out.Versions, versionMessage(state.Versions[id]))
	}
	return connect.NewResponse(out), nil
}

func (h *Handler) RollbackAgent(ctx context.Context, req *connect.Request[pb.RollbackAgentRequest]) (*connect.Response[pb.RollbackAgentResponse], error) {
	m := req.Msg
	scope, err := h.authorize(ctx, req, m.Scope, resource{"agent", m.AgentId})
	if err != nil {
		return nil, err
	}
	out, err := h.service.RollbackAgent(ctx, key(scope, m.AgentId), m.VersionId, m.RequestKey)
	if err != nil {
		return nil, mutationError(err)
	}
	a, err := h.agentMessage(ctx, out.Agent)
	if err != nil {
		return nil, mutationError(platform.ErrOutcomeUnknown)
	}
	return connect.NewResponse(&pb.RollbackAgentResponse{Agent: a, Version: versionMessage(out.Version), RolloutStatus: rolloutStatus(out.Rollout)}), nil
}
