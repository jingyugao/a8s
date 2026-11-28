package platform

import (
	"context"
	"crypto/rand"
	"errors"
	"fmt"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"
)

const (
	defaultCallTimeout = 10 * time.Second
	maxCASAttempts     = 16
)

type Service struct {
	store   Store
	resolve RuntimeResolver
	timeout time.Duration
}

func NewService(store Store, resolve RuntimeResolver, timeout time.Duration) (*Service, error) {
	if store == nil || resolve == nil || timeout < 0 {
		return nil, fmt.Errorf("%w: store and runtime resolver are required", ErrInvalid)
	}
	if timeout == 0 {
		timeout = defaultCallTimeout
	}
	return &Service{store: store, resolve: resolve, timeout: timeout}, nil
}

func now() time.Time             { return time.Now().UTC() }
func newID(prefix string) string { return prefix + strings.ToLower(rand.Text()) }

// A bounded, independent write records a known remote result even after the
// caller disconnects. This never extends the lifetime of a dispatch itself.
func (s *Service) writeContext(ctx context.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(context.WithoutCancel(ctx), s.timeout)
}

func (s *Service) saveWorkspace(ctx context.Context, state WorkspaceState) error {
	expected := state.Workspace.Revision
	state.Workspace.Revision++
	return s.store.SaveWorkspace(ctx, state, expected)
}

// update retries local CAS only. Its callback must never perform a remote call.
// A change that must claim a dispatch instead does its own explicit CAS loop.
func (s *Service) update(ctx context.Context, key Key, edit func(*WorkspaceState) (bool, error)) (WorkspaceState, error) {
	for range maxCASAttempts {
		state, err := s.store.LoadWorkspace(ctx, key)
		if err != nil {
			return state, err
		}
		changed, err := edit(&state)
		if !changed || err != nil {
			return state, err
		}
		if err := s.saveWorkspace(ctx, state); !errors.Is(err, ErrConflict) {
			if err == nil {
				state.Workspace.Revision++
			}
			return state, err
		}
	}
	return WorkspaceState{}, ErrConflict
}

func (s *Service) runtime(ctx context.Context, w Workspace) (Runtime, error) {
	rt, err := s.resolve(ctx, w)
	if err != nil || rt.Harness == nil {
		return Runtime{}, ErrUnavailable
	}
	return rt, nil
}

func (s *Service) version(ctx context.Context, w Workspace, id string) (AgentVersion, error) {
	state, err := s.store.LoadAgent(ctx, Key{Scope: w.Scope, ID: w.AgentID})
	if err != nil {
		return AgentVersion{}, err
	}
	version, ok := state.Versions[id]
	if !ok {
		return AgentVersion{}, ErrNotFound
	}
	return version, nil
}

func (rt Runtime) content(v AgentVersion) (HarnessVersion, error) {
	if !filepath.IsAbs(rt.ContentRoot) || !digestPattern.MatchString(v.ManifestDigest) {
		return HarnessVersion{}, fmt.Errorf("%w: validated materialization root is required", ErrNotReady)
	}
	return HarnessVersion{ID: v.ID, Digest: v.ManifestDigest, SourcePath: filepath.Join(rt.ContentRoot, "versions", v.ManifestDigest)}, nil
}

func (s *Service) GetAgent(ctx context.Context, key Key) (Agent, error) {
	if err := key.Validate(); err != nil {
		return Agent{}, err
	}
	state, err := s.store.LoadAgent(ctx, key)
	return state.Agent, err
}

func (s *Service) GetAgentVersion(ctx context.Context, key Key, versionID string) (AgentVersion, error) {
	if err := key.Validate(); err != nil {
		return AgentVersion{}, err
	}
	return s.version(ctx, Workspace{Key: key, AgentID: key.ID}, versionID)
}

func (s *Service) GetWorkspace(ctx context.Context, key Key) (Workspace, error) {
	if err := key.Validate(); err != nil {
		return Workspace{}, err
	}
	state, err := s.store.LoadWorkspace(ctx, key)
	return state.Workspace, err
}

func (s *Service) GetOperation(ctx context.Context, key Key, id string) (Operation, error) {
	if err := key.Validate(); err != nil {
		return Operation{}, err
	}
	state, err := s.store.LoadWorkspace(ctx, key)
	if err != nil {
		return Operation{}, err
	}
	op, ok := state.Operations[id]
	if !ok {
		return op, ErrNotFound
	}
	return op, nil
}

type PublishRequest struct {
	Agent                                                     Key
	Name                                                      string
	VersionID                                                 string // optional; assigned only once for the request key
	PackageRef, PackageDigest, ManifestDigest, ModelPolicyRef string
	Sandbox                                                   SandboxSpec
	RequestKey                                                string
}

type RolloutStatus string

const (
	RolloutPending   RolloutStatus = "pending"
	RolloutAvailable RolloutStatus = "available"
	RolloutBlocked   RolloutStatus = "blocked"
)

type Publication struct {
	Agent   Agent
	Version AgentVersion
	Rollout RolloutStatus
}

// PublishAgent takes verified package metadata from the host. It commits an
// immutable version and the desired pointers before triggering bounded rollout.
// Rollout errors do not undo the release or cause replay to send it again.
func (s *Service) PublishAgent(ctx context.Context, req PublishRequest) (Publication, error) {
	if err := checkRequestKey(req.RequestKey); err != nil {
		return Publication{}, err
	}
	if req.Sandbox.ServiceKind == "" {
		req.Sandbox.ServiceKind = ServiceKindPod
	}
	if req.Name == "" {
		req.Name = req.Agent.ID
	}
	if len(req.Name) > 128 || strings.TrimSpace(req.Name) == "" || !utf8.ValidString(req.Name) || strings.ContainsAny(req.Name, "\x00\r\n") {
		return Publication{}, ErrInvalid
	}
	version := AgentVersion{ID: req.VersionID, Agent: req.Agent, PackageRef: req.PackageRef, PackageDigest: req.PackageDigest, ManifestDigest: req.ManifestDigest, ModelPolicyRef: req.ModelPolicyRef, Sandbox: req.Sandbox, CreatedAt: now()}
	if version.ID == "" {
		version.ID = newID("ver-")
	}
	if err := version.Validate(); err != nil {
		return Publication{}, err
	}
	req.Sandbox = version.Sandbox
	hash, err := fingerprint(req)
	if err != nil {
		return Publication{}, err
	}
	return s.selectVersion(ctx, req.Agent, RequestID{Kind: RequestPublish, Key: req.RequestKey}, hash, version.ID, &version, req.Name)
}

func (s *Service) RollbackAgent(ctx context.Context, key Key, versionID, requestKey string) (Publication, error) {
	if err := key.Validate(); err != nil {
		return Publication{}, err
	}
	if err := checkIDs(versionID); err != nil {
		return Publication{}, err
	}
	if err := checkRequestKey(requestKey); err != nil {
		return Publication{}, err
	}
	hash, err := fingerprint(versionID)
	if err != nil {
		return Publication{}, err
	}
	return s.selectVersion(ctx, key, RequestID{Kind: RequestRollback, Key: requestKey}, hash, versionID, nil, "")
}

func (s *Service) selectVersion(ctx context.Context, key Key, rid RequestID, hash, versionID string, version *AgentVersion, name string) (Publication, error) {
	for range maxCASAttempts {
		state, err := s.store.LoadAgent(ctx, key)
		if errors.Is(err, ErrNotFound) && version != nil {
			state = AgentState{Agent: Agent{Key: key, Name: name}, Versions: make(map[string]AgentVersion), Requests: make(map[RequestID]RequestRecord)}
		} else if err != nil {
			return Publication{}, err
		}
		previous, found, err := replay(state.Requests, rid, hash)
		if err != nil {
			return Publication{}, err
		}
		if found {
			return Publication{Agent: state.Agent, Version: state.Versions[previous.ResourceID], Rollout: s.rollout(ctx, key, previous.ResourceID, false)}, nil
		}
		if version != nil {
			if _, exists := state.Versions[versionID]; exists {
				return Publication{}, fmt.Errorf("%w: version ID already published", ErrConflict)
			}
			if state.Agent.Name != name {
				return Publication{}, fmt.Errorf("%w: agent name is immutable", ErrConflict)
			}
			state.Versions[versionID] = *version
		} else if _, exists := state.Versions[versionID]; !exists {
			return Publication{}, ErrNotFound
		}
		state.Requests[rid] = RequestRecord{Fingerprint: hash, ResourceID: versionID}
		expected := state.Agent.Revision
		state.Agent.Revision++
		state.Agent.DesiredVersionID = versionID
		if err := s.store.SaveAgent(ctx, state, expected); errors.Is(err, ErrConflict) {
			continue
		} else if err != nil {
			return Publication{}, err
		}
		return Publication{Agent: state.Agent, Version: state.Versions[versionID], Rollout: s.rollout(ctx, key, versionID, true)}, nil
	}
	return Publication{}, ErrConflict
}

func (s *Service) rollout(ctx context.Context, agent Key, versionID string, trigger bool) RolloutStatus {
	ctx, cancel := context.WithTimeout(ctx, s.timeout)
	defer cancel()
	keys, err := s.store.ListWorkspaceKeys(ctx, agent)
	if err != nil {
		return RolloutPending
	}
	status := RolloutAvailable
	for _, key := range keys {
		state, err := s.store.LoadWorkspace(ctx, key)
		if err != nil {
			return RolloutPending
		}
		w := state.Workspace
		if w.VersionPolicy != FollowLatest {
			continue
		}
		if w.DesiredVersionID != versionID {
			if status != RolloutBlocked {
				status = RolloutPending
			}
			continue
		}
		if trigger && w.Status == WorkspaceReady && w.AvailableVersionID != versionID {
			_, _ = s.reconcileWorkspace(ctx, key, false)
			state, err = s.store.LoadWorkspace(ctx, key)
			if err != nil {
				return RolloutPending
			}
			w = state.Workspace
		}
		if w.AvailableVersionID != versionID || w.VersionUncertain {
			op := state.Operations[w.OperationID]
			incompatible := false
			if v, err := s.version(ctx, w, versionID); err == nil {
				if box, err := s.version(ctx, w, w.BoxVersionID); err == nil {
					incompatible = !sandboxEqual(v.Sandbox, box.Sandbox)
				}
			}
			if w.Status == WorkspaceBlocked || w.VersionUncertain || incompatible || op.Kind == OperationSync && op.VersionID == versionID && op.Status == OperationFailed {
				status = RolloutBlocked
			} else if status != RolloutBlocked {
				status = RolloutPending
			}
		}
	}
	return status
}
