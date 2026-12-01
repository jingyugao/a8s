// Package platformconnect serves the public Pi Platform API. Infrastructure,
// identity, and reconciliation remain under the host's control.
package platformconnect

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"time"
	"unicode/utf8"

	"connectrpc.com/connect"
	pb "github.com/jingyugao/a8s/api/gen/a8s/platform/v1"
	rpc "github.com/jingyugao/a8s/api/gen/a8s/platform/v1/platformv1connect"
	"github.com/jingyugao/a8s/platform"
)

// Authorization describes the public target, not a binding. A list or stream
// grant covers its entire target (e.g. the children of a Workspace); an empty
// ID on a Workspace list requests a scope-wide grant. The authorizer must
// authenticate the caller using trusted middleware context and/or headers.
// Any error denies access; only Unauthenticated is distinguished from denial.
type Authorization struct {
	Scope                       platform.Scope
	Procedure, ResourceKind, ID string
	Header                      http.Header
}

type Authorizer func(context.Context, Authorization) error

type PackageIdentity struct {
	Agent                                     platform.Key
	PackageRef, PackageDigest, ManifestDigest string
}

// PackageVerifier returns the parsed sandbox only after verifying both digests
// and the package contents, and making the immutable content available to the
// runtime. It must be safe to repeat and must not fetch unapproved references.
// No filesystem path, registry credential or sandbox declaration is accepted
// from the wire.
type PackageVerifier func(context.Context, PackageIdentity) (platform.SandboxSpec, error)

type ReservationRequest struct {
	Workspace, Agent platform.Key
	VersionPolicy    platform.VersionPolicy
	FixedVersionID   string
	RequestKey       string
	SelectedVersion  platform.AgentVersion
}

type Reservation struct{ Harness, Box platform.Binding }

// BindingReserver must atomically reserve a dedicated Harness and Box for
// the Workspace, even across concurrent requests. The same intent (including
// request key) gets the same reservation; conflicting intents must not allocate
// another pair. SelectedVersion is a provisioning hint, not a pin: the runtime
// resolver must check that the actual BoxVersionID can use the reserved Box,
// since followLatest can race a publication. Reservation is not writer release.
type BindingReserver func(context.Context, ReservationRequest) (Reservation, error)

type Options struct {
	Store       platform.Store
	Runtime     platform.RuntimeResolver
	CallTimeout time.Duration
	Authorize   Authorizer
	// CursorKey is a secret 32-byte signing key. Keep it with the store if
	// cursors must survive restarts; do not reuse it across unrelated stores.
	CursorKey []byte
	// Optional capabilities. Missing hooks fail closed when required.
	VerifyPackage   PackageVerifier
	ReserveBindings BindingReserver
	// AgentIDForName must return a stable ID for a name, including before
	// first publish. When nil, the adapter derives an ID from the exact name.
	// Supply this hook for stores with preexisting non-derived Agent IDs.
	AgentIDForName func(context.Context, platform.Scope, string) (string, error)
	// DefaultWorkspace returns an existing Workspace ID for this Agent, or
	// empty/ErrNotFound for none. It must not provision or wake anything.
	DefaultWorkspace func(context.Context, platform.Key) (string, error)
	// ListScopeWorkspaces supplies a read-only scope index for an unfiltered
	// ListWorkspaces. With an agent_id the core's Store index is sufficient.
	ListScopeWorkspaces func(context.Context, platform.Scope) ([]platform.Key, error)
	// EventPollInterval controls polling of committed events, not Harness IO.
	EventPollInterval time.Duration
}

type Handler struct {
	o         Options
	service   *platform.Service
	threads   DurableThreads
	workspace platform.Key
	actorID   func(context.Context) string
	cursors   cursorCodec
}

var (
	_ rpc.AgentServiceHandler     = (*Handler)(nil)
	_ rpc.WorkspaceServiceHandler = (*Handler)(nil)
	_ rpc.SessionServiceHandler   = (*Handler)(nil)
	_ rpc.RunServiceHandler       = (*Handler)(nil)
)

func New(o Options) (*Handler, error) {
	h, err := newHandler(o)
	if err != nil {
		return nil, err
	}
	h.service, err = platform.NewService(o.Store, o.Runtime, h.o.CallTimeout)
	if err != nil {
		return nil, err
	}
	h.threads = harnessThreads{h.service, o.Store}
	return h, nil
}

func newHandler(o Options) (*Handler, error) {
	if o.Authorize == nil || len(o.CursorKey) != 32 || o.EventPollInterval < 0 || o.CallTimeout < 0 {
		return nil, errors.New("platform Connect requires an authorizer, a 32-byte cursor key and nonnegative timeouts")
	}
	if o.EventPollInterval == 0 {
		o.EventPollInterval = 250 * time.Millisecond
	}
	if o.CallTimeout == 0 {
		o.CallTimeout = 10 * time.Second
	}
	var cursors cursorCodec
	copy(cursors[:], o.CursorKey)
	o.CursorKey = nil
	return &Handler{o: o, cursors: cursors}, nil
}

// Service is the fixed-binding domain instance, or nil for NewThreads. Hosts
// schedule reconciliation and workers independently of connected clients.
func (h *Handler) Service() *platform.Service { return h.service }

func (h *Handler) Register(mux *http.ServeMux) {
	deadline := connect.UnaryInterceptorFunc(func(next connect.UnaryFunc) connect.UnaryFunc {
		return func(ctx context.Context, req connect.AnyRequest) (connect.AnyResponse, error) {
			ctx, cancel := context.WithTimeout(ctx, h.o.CallTimeout)
			defer cancel()
			return next(ctx, req)
		}
	})
	opts := []connect.HandlerOption{connect.WithReadMaxBytes(1 << 20), connect.WithInterceptors(deadline)}
	if h.service != nil {
		mux.Handle(rpc.NewAgentServiceHandler(h, opts...))
		mux.Handle(rpc.NewWorkspaceServiceHandler(h, opts...))
	} else {
		_, discover := rpc.NewWorkspaceServiceHandler(h, opts...)
		mux.Handle(rpc.WorkspaceServiceGetWorkspaceProcedure, discover)
		mux.Handle(rpc.WorkspaceServiceListWorkspacesProcedure, discover)
	}
	mux.Handle(rpc.NewSessionServiceHandler(h, opts...))
	mux.Handle(rpc.NewRunServiceHandler(h, opts...))
}

type resource struct{ kind, id string }

func (h *Handler) authorize(ctx context.Context, req connect.AnyRequest, s *pb.Scope, target resource) (platform.Scope, error) {
	scope := platform.Scope{TenantID: s.GetTenantId(), ProjectID: s.GetProjectId()}
	if err := scope.Validate(); err != nil {
		return scope, rpcError(err)
	}
	return scope, h.check(ctx, req, scope, target)
}

func (h *Handler) check(ctx context.Context, req connect.AnyRequest, scope platform.Scope, target resource) error {
	err := h.o.Authorize(ctx, Authorization{scope, req.Spec().Procedure, target.kind, target.id, req.Header().Clone()})
	if err == nil {
		if h.workspace.ID != "" && (scope != h.workspace.Scope || target.kind == "workspace" && target.id != h.workspace.ID) {
			return failure(connect.CodePermissionDenied, "forbidden", "access denied")
		}
		return nil
	}
	if connect.CodeOf(err) == connect.CodeUnauthenticated {
		return failure(connect.CodeUnauthenticated, "unauthenticated", "caller authentication is required")
	}
	return failure(connect.CodePermissionDenied, "forbidden", "access denied")
}

func key(scope platform.Scope, id string) platform.Key { return platform.Key{Scope: scope, ID: id} }

// Resolve child IDs only after authorizing the public target in its scope.
func (h *Handler) childWorkspace(ctx context.Context, scope platform.Scope, target resource) (platform.Key, error) {
	if err := platform.ValidateID(target.id); err != nil {
		return platform.Key{}, err
	}
	var w platform.Key
	var err error
	if target.kind == "session" {
		w, err = h.threads.WorkspaceForSession(ctx, scope, target.id)
	} else {
		w, err = h.threads.WorkspaceForRun(ctx, scope, target.id)
	}
	if err == nil && (w.Scope != scope || w.Validate() != nil) {
		return platform.Key{}, platform.ErrUnavailable
	}
	if err == nil && h.workspace.ID != "" && w != h.workspace {
		return platform.Key{}, platform.ErrNotFound
	}
	return w, err
}

func validAgentName(name string) bool {
	return len(name) <= 128 && strings.TrimSpace(name) != "" && utf8.ValidString(name) && !strings.ContainsAny(name, "\x00\r\n")
}

func failure(code connect.Code, category, message string) *connect.Error {
	err := connect.NewError(code, errors.New(message))
	err.Meta().Set("a8s-error-code", category)
	if detail, detailErr := connect.NewErrorDetail(&pb.ErrorDetail{Code: category, Message: message}); detailErr == nil {
		err.AddDetail(detail)
	}
	return err
}

func notConfigured(message string) error {
	return failure(connect.CodeFailedPrecondition, "not_ready", message+" not configured")
}

func unsupported(reason string) error {
	return failure(connect.CodeUnimplemented, "unimplemented", reason)
}

func rpcError(err error) error      { return mapError(err, false) }
func mutationError(err error) error { return mapError(err, true) }

// Never forward a dependency's message, metadata or details. On an unexpected
// mutation failure a write may have committed, so don't claim definite failure.
func mapError(err error, mutation bool) error {
	switch {
	case err == nil:
		return nil
	case errors.Is(err, platform.ErrOutcomeUnknown):
		return failure(connect.CodeUnknown, "outcome_unknown", "request outcome unknown; inspect the original resource or request key")
	case errors.Is(err, platform.ErrInvalid):
		return failure(connect.CodeInvalidArgument, "invalid", "invalid platform request")
	case errors.Is(err, platform.ErrNotFound):
		return failure(connect.CodeNotFound, "not_found", "platform resource not found")
	case errors.Is(err, platform.ErrConflict):
		return failure(connect.CodeAborted, "conflict", "platform resource or request key conflict")
	case errors.Is(err, platform.ErrSandboxChanged):
		return failure(connect.CodeFailedPrecondition, "not_ready", "sandbox change requires controlled replacement")
	case errors.Is(err, platform.ErrRejected):
		return failure(connect.CodeFailedPrecondition, "not_ready", "runtime rejected the request")
	case errors.Is(err, platform.ErrNotReady):
		return failure(connect.CodeFailedPrecondition, "not_ready", "platform admission closed or dependency not ready")
	case errors.Is(err, platform.ErrUnavailable):
		return failure(connect.CodeUnavailable, "unavailable", "platform dependency unavailable")
	case errors.Is(err, context.Canceled):
		return failure(connect.CodeCanceled, "canceled", "request canceled")
	case errors.Is(err, context.DeadlineExceeded):
		return failure(connect.CodeDeadlineExceeded, "deadline_exceeded", "request deadline exceeded")
	case mutation:
		return failure(connect.CodeUnknown, "outcome_unknown", "request outcome unknown; inspect the original resource or request key")
	default:
		return failure(connect.CodeUnavailable, "unavailable", "platform dependency unavailable")
	}
}
