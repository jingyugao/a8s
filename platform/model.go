// Package platform implements the single-replica Pi control plane. Its Go types
// are internal domain records, not a public wire contract. The host authorizes
// the scope and supplies trusted bindings, credentials and materialized content.
package platform

import (
	"encoding/json"
	"errors"
	"fmt"
	"net/netip"
	"net/url"
	"regexp"
	"strconv"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"oras.land/oras-go/v2/registry"
)

var (
	ErrInvalid        = errors.New("invalid platform request")
	ErrNotFound       = errors.New("platform resource not found")
	ErrConflict       = errors.New("platform conflict")
	ErrNotReady       = errors.New("platform admission closed or dependency not ready")
	ErrOutcomeUnknown = errors.New("Harness outcome unknown; inspect the original resource")
	ErrRejected       = errors.New("Harness rejected the request")
	ErrUnavailable    = errors.New("Harness unavailable")
	ErrSandboxChanged = errors.New("sandbox change requires controlled replacement")
)

const ServiceKindPod = "pod"

type Scope struct{ TenantID, ProjectID string }
type Key struct {
	Scope Scope
	ID    string
}

func (s Scope) Validate() error { return checkIDs(s.TenantID, s.ProjectID) }
func (k Key) Validate() error   { return checkIDs(k.Scope.TenantID, k.Scope.ProjectID, k.ID) }

var idPattern = regexp.MustCompile(`^[a-zA-Z0-9](?:[a-zA-Z0-9._-]{0,126}[a-zA-Z0-9])?$`)
var digestPattern = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

func ValidateID(id string) error { return checkIDs(id) }

func checkIDs(ids ...string) error {
	for _, id := range ids {
		if !idPattern.MatchString(id) {
			return fmt.Errorf("%w: invalid resource ID", ErrInvalid)
		}
	}
	return nil
}

// ValidateRequestKey checks the syntax before a host performs external work.
func ValidateRequestKey(key string) error { return checkRequestKey(key) }

func checkRequestKey(key string) error {
	if strings.TrimSpace(key) == "" || len(key) > 256 || !utf8.ValidString(key) || strings.ContainsRune(key, 0) {
		return fmt.Errorf("%w: request key must contain 1..256 bytes of nonblank UTF-8", ErrInvalid)
	}
	return nil
}

type SandboxSpec struct {
	ServiceKind string
	Image       string
	Resources   map[string]string
}

func (s SandboxSpec) Validate() error {
	if s.ServiceKind != ServiceKindPod {
		return fmt.Errorf("%w: only pod sandbox is supported", ErrInvalid)
	}
	_, digest, pinned := strings.Cut(s.Image, "@")
	if !validRepository(strings.SplitN(s.Image, "@", 2)[0]) || pinned && !digestPattern.MatchString(digest) {
		return fmt.Errorf("%w: sandbox image must be an OCI image reference", ErrInvalid)
	}
	if len(s.Resources) > 32 {
		return fmt.Errorf("%w: too many sandbox resource declarations", ErrInvalid)
	}
	for k, v := range s.Resources {
		if checkIDs(k) != nil || strings.TrimSpace(v) == "" || len(v) > 128 || strings.ContainsAny(v, "\x00\r\n") || !utf8.ValidString(v) {
			return fmt.Errorf("%w: invalid sandbox resource declaration", ErrInvalid)
		}
	}
	return nil
}

// ValidatePackageIdentity checks reference and digest syntax, not package contents.
func ValidatePackageIdentity(ref, packageDigest, manifestDigest string) error {
	if !validReference(ref, packageDigest) || !digestPattern.MatchString(manifestDigest) {
		return fmt.Errorf("%w: version requires a package reference and canonical SHA-256 digests", ErrInvalid)
	}
	return nil
}

func validReference(ref, digest string) bool {
	repo, pinned, hasPin := strings.Cut(ref, "@")
	return digestPattern.MatchString(digest) && validRepository(repo) && (!hasPin || pinned == digest)
}

func validRepository(ref string) bool {
	if len(ref) == 0 || len(ref) > 1024 || strings.Contains(ref, "://") || strings.HasSuffix(ref, ":") || strings.HasSuffix(ref, "/") {
		return false
	}
	if strings.ContainsAny(ref, "?#%\\") || strings.ContainsFunc(ref, unicode.IsSpace) {
		return false
	}
	first, _, qualified := strings.Cut(ref, "/")
	if !qualified || (!strings.ContainsAny(first, ".:[") && first != "localhost") {
		ref = "docker.io/" + ref
	}
	_, err := registry.ParseReference(ref)
	return err == nil
}

type Agent struct {
	Key
	Name             string
	DesiredVersionID string
	Revision         uint64
}

type AgentVersion struct {
	ID                                        string
	Agent                                     Key
	PackageRef, PackageDigest, ManifestDigest string
	ModelPolicyRef                            string
	Sandbox                                   SandboxSpec
	CreatedAt                                 time.Time
}

func (v AgentVersion) Validate() error {
	if err := v.Agent.Validate(); err != nil {
		return err
	}
	if err := checkIDs(v.ID); err != nil {
		return err
	}
	if err := ValidatePackageIdentity(v.PackageRef, v.PackageDigest, v.ManifestDigest); err != nil {
		return err
	}
	if v.ModelPolicyRef != "" && checkIDs(v.ModelPolicyRef) != nil {
		return fmt.Errorf("%w: invalid model policy reference", ErrInvalid)
	}
	return v.Sandbox.Validate()
}

type VersionPolicy string

const (
	FollowLatest VersionPolicy = "followLatest"
	Fixed        VersionPolicy = "fixed"
)

type Binding struct {
	ID, Endpoint string
	Epoch        uint64
}

// CanonicalEndpoint accepts a dedicated HTTP origin, not an arbitrary URL or
// credential source. Infrastructure must not register DNS aliases of a writer.
func CanonicalEndpoint(raw string) (string, error) {
	u, err := url.Parse(raw)
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Hostname() == "" || u.User != nil || u.Opaque != "" || u.RawPath != "" || (u.Path != "" && u.Path != "/") || u.ForceQuery || strings.ContainsAny(raw, "?#") {
		return "", fmt.Errorf("%w: binding endpoint must be a dedicated HTTP origin", ErrInvalid)
	}
	host := strings.TrimSuffix(strings.ToLower(u.Hostname()), ".")
	if host == "" || strings.Contains(host, "%") {
		return "", fmt.Errorf("%w: invalid binding host", ErrInvalid)
	}
	if addr, err := netip.ParseAddr(host); err == nil {
		host = addr.String()
		if addr.Is6() {
			host = "[" + host + "]"
		}
	} else if strings.Contains(host, ":") {
		return "", fmt.Errorf("%w: invalid binding host", ErrInvalid)
	}
	if port := u.Port(); port != "" {
		n, err := strconv.ParseUint(port, 10, 16)
		if err != nil || n == 0 {
			return "", fmt.Errorf("%w: invalid binding port", ErrInvalid)
		}
		if !(n == 80 && u.Scheme == "http" || n == 443 && u.Scheme == "https") {
			host += ":" + strconv.FormatUint(n, 10)
		}
	}
	return u.Scheme + "://" + host, nil
}

func (b Binding) Validate() error {
	if err := checkIDs(b.ID); err != nil {
		return err
	}
	if b.Epoch == 0 {
		return fmt.Errorf("%w: binding epoch must be positive", ErrInvalid)
	}
	_, err := CanonicalEndpoint(b.Endpoint)
	return err
}

type DesiredState string

const (
	Online  DesiredState = "online"
	Offline DesiredState = "offline"
)

type WorkspaceStatus string

const (
	WorkspaceCreating WorkspaceStatus = "creating"
	WorkspaceReady    WorkspaceStatus = "ready"
	WorkspaceDraining WorkspaceStatus = "draining"
	WorkspaceDrained  WorkspaceStatus = "drained" // admission closed, not proof that either writer has stopped
	WorkspaceBlocked  WorkspaceStatus = "blocked"
)

// BoxPower is internal. An empty value means ready for normal Box traffic.
// Unknown requires explicit operator reconciliation; it never triggers replay.
type BoxPower string

const (
	BoxAwake     BoxPower = ""
	BoxSuspended BoxPower = "suspended"
	BoxUnknown   BoxPower = "unknown"
)

type Workspace struct {
	Key
	AgentID                              string
	ServiceKind                          string
	VersionPolicy                        VersionPolicy
	DesiredVersionID, AvailableVersionID string
	// BoxVersionID describes the sandbox backing the pinned Box binding. It
	// stays fixed even when the content versions change.
	BoxVersionID     string
	Harness, Box     Binding
	DesiredState     DesiredState
	Status           WorkspaceStatus
	VersionUncertain bool
	Revision         uint64
	OperationID      string
	BoxPower         BoxPower
}

func (w Workspace) Validate() error {
	if err := w.Key.Validate(); err != nil {
		return err
	}
	if err := checkIDs(w.AgentID, w.DesiredVersionID, w.BoxVersionID); err != nil {
		return err
	}
	if w.ServiceKind != ServiceKindPod || (w.VersionPolicy != FollowLatest && w.VersionPolicy != Fixed) {
		return fmt.Errorf("%w: workspace requires pod and followLatest or fixed policy", ErrInvalid)
	}
	if w.DesiredState != Online && w.DesiredState != Offline {
		return ErrInvalid
	}
	switch w.BoxPower {
	case BoxAwake, BoxSuspended, BoxUnknown:
	default:
		return ErrInvalid
	}
	switch w.Status {
	case WorkspaceCreating, WorkspaceDraining, WorkspaceDrained, WorkspaceBlocked:
	case WorkspaceReady:
		if w.DesiredState != Online || checkIDs(w.AvailableVersionID) != nil {
			return ErrInvalid
		}
	default:
		return ErrInvalid
	}
	if err := w.Harness.Validate(); err != nil {
		return err
	}
	if err := w.Box.Validate(); err != nil {
		return err
	}
	h, _ := CanonicalEndpoint(w.Harness.Endpoint)
	b, _ := CanonicalEndpoint(w.Box.Endpoint)
	if h == b {
		return fmt.Errorf("%w: Harness and Box must be distinct endpoints", ErrInvalid)
	}
	return nil
}

type SessionStatus string

const (
	SessionCreating SessionStatus = "creating"
	SessionReady    SessionStatus = "ready"
	SessionFailed   SessionStatus = "failed"
	SessionUnknown  SessionStatus = "outcome_unknown"
)

type Session struct {
	ID             string
	Workspace      Key
	AgentVersionID string
	Status         SessionStatus
	CreatedAt      time.Time
}

func (s Session) Validate() error {
	if err := s.Workspace.Validate(); err != nil {
		return err
	}
	if err := checkIDs(s.ID, s.AgentVersionID); err != nil {
		return err
	}
	switch s.Status {
	case SessionCreating, SessionReady, SessionFailed, SessionUnknown:
	default:
		return ErrInvalid
	}
	if s.CreatedAt.IsZero() {
		return ErrInvalid
	}
	return nil
}

type RunStatus string

const (
	RunAccepted       RunStatus = "accepted"
	RunRunning        RunStatus = "running"
	RunCompleted      RunStatus = "completed"
	RunFailed         RunStatus = "failed"
	RunCancelled      RunStatus = "cancelled"
	RunInterrupted    RunStatus = "interrupted"
	RunOutcomeUnknown RunStatus = "outcome_unknown"
)

func (s RunStatus) Valid() bool { return s == RunAccepted || s == RunRunning || s.Terminal() }
func (s RunStatus) Terminal() bool {
	switch s {
	case RunCompleted, RunFailed, RunCancelled, RunInterrupted, RunOutcomeUnknown:
		return true
	}
	return false
}

// Outcome stores a safe runtime classification rather than a native error body.
type Outcome struct {
	Code string `json:"code"`
}

type Run struct {
	ID                                    string
	Workspace                             Key
	SessionID, RequestKey, AgentVersionID string
	Harness, Box                          Binding
	Status                                RunStatus
	// Unresolved is a possible dispatch without an acceptance receipt. It
	// blocks further input in this Session even when the status is unknown.
	Unresolved    bool
	CancelPending bool
	// LocallyFinished means no new remote evidence may change the final status.
	LocallyFinished       bool
	CreatedAt, UpdatedAt  time.Time
	StartedAt, FinishedAt time.Time
	Outcome               Outcome
}

func (r Run) Active() bool { return r.Unresolved || !r.Status.Terminal() }

func (r Run) Validate() error {
	if err := r.Workspace.Validate(); err != nil {
		return err
	}
	if err := checkIDs(r.ID, r.SessionID, r.AgentVersionID); err != nil {
		return err
	}
	if err := checkRequestKey(r.RequestKey); err != nil {
		return err
	}
	if !r.Status.Valid() || r.CreatedAt.IsZero() || r.UpdatedAt.IsZero() || r.Unresolved && r.Status != RunAccepted && r.Status != RunOutcomeUnknown || r.LocallyFinished && r.Active() || r.CancelPending && !r.Active() {
		return ErrInvalid
	}
	if err := r.Harness.Validate(); err != nil {
		return err
	}
	return r.Box.Validate()
}

type Event struct {
	ID                               uint64 // store-assigned, monotonically increasing within Workspace
	Workspace                        Key
	SessionID, RunID, AgentVersionID string
	Type                             string
	Payload                          json.RawMessage
	CreatedAt                        time.Time
}

type OperationKind string

const (
	OperationPrepare OperationKind = "prepare"
	OperationSync    OperationKind = "sync"
	OperationDrain   OperationKind = "drain"
	OperationSuspend OperationKind = "suspend_box"
	OperationResume  OperationKind = "resume_box"
)

type OperationStatus string

const (
	OperationRunning   OperationStatus = "running"
	OperationSucceeded OperationStatus = "succeeded"
	OperationFailed    OperationStatus = "failed"
	OperationUnknown   OperationStatus = "outcome_unknown"
)

type Operation struct {
	ID                   string
	Kind                 OperationKind
	Status               OperationStatus
	VersionID            string
	StartedAt, UpdatedAt time.Time
}
