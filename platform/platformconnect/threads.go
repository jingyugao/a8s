package platformconnect

import (
	"context"
	"errors"
	"time"

	"github.com/jingyugao/a8s/platform"
)

// DurableThreads is the read and submission interface for a pre-provisioned
// Workspace. QueryEventPage returns only public events and the identities and
// outcomes needed to project that page. Event IDs are ordered per Workspace.
type DurableThreads interface {
	Workspace(context.Context, platform.Key) (platform.Workspace, error)
	CreateSession(context.Context, platform.CreateSessionRequest) (platform.Session, error)
	SendMessage(context.Context, platform.SendMessageRequest) (platform.Run, error)
	GetRun(context.Context, platform.Key, string) (platform.Run, error)
	LookupRun(context.Context, platform.Key, string, string) (platform.Run, error)
	CancelRun(context.Context, platform.CancelRunRequest) (platform.Run, error)
	WorkspaceForSession(context.Context, platform.Scope, string) (platform.Key, error)
	WorkspaceForRun(context.Context, platform.Scope, string) (platform.Key, error)
	LoadThreadState(context.Context, platform.Key) (platform.WorkspaceState, error)
	QueryEventPage(context.Context, platform.EventQuery) ([]platform.Event, platform.WorkspaceState, error)
}

type ThreadOptions struct {
	Backend   DurableThreads
	Workspace platform.Key
	Authorize Authorizer
	// ActorID returns the identity set by trusted authentication middleware.
	// Empty means that the gateway authenticated access without an actor ID.
	ActorID           func(context.Context) string
	CursorKey         []byte
	CallTimeout       time.Duration
	EventPollInterval time.Duration
}

// NewThreads serves read-only Workspace discovery and Session and Run RPCs.
// The host starts workers and registers the Workspace and Box independently.
func NewThreads(o ThreadOptions) (*Handler, error) {
	if o.Backend == nil || o.Workspace.Validate() != nil {
		return nil, errors.New("durable Pi Connect requires a backend and a configured Workspace")
	}
	h, err := newHandler(Options{Authorize: o.Authorize, CursorKey: o.CursorKey, CallTimeout: o.CallTimeout, EventPollInterval: o.EventPollInterval})
	if err != nil {
		return nil, err
	}
	h.threads, h.workspace, h.actorID = o.Backend, o.Workspace, o.ActorID
	return h, nil
}

type harnessThreads struct {
	*platform.Service
	platform.Store
}

func (h harnessThreads) Workspace(ctx context.Context, key platform.Key) (platform.Workspace, error) {
	return h.GetWorkspace(ctx, key)
}

func (h harnessThreads) LoadThreadState(ctx context.Context, key platform.Key) (platform.WorkspaceState, error) {
	return h.LoadWorkspace(ctx, key)
}

func (h harnessThreads) QueryEventPage(ctx context.Context, q platform.EventQuery) ([]platform.Event, platform.WorkspaceState, error) {
	events, err := h.QueryEvents(ctx, q)
	if err != nil || len(events) == 0 {
		return events, platform.WorkspaceState{}, err
	}
	// The Store guarantees that events' referenced records cannot be removed
	// or rebound between these two legacy reads.
	st, err := h.LoadWorkspace(ctx, q.Workspace)
	return events, st, err
}
