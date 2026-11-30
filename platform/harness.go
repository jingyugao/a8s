package platform

import (
	"context"
	"encoding/json"
	"time"
)

// Harness is the internal runtime port. Implementations do not retry POSTs.
// A definite rejection wraps ErrRejected; other mutation errors are treated as
// ambiguous unless the runtime returned a valid receipt.
type Harness interface {
	Prepare(context.Context, PrepareRequest) error
	SyncVersion(context.Context, string, HarnessVersion) error
	CreateSession(context.Context, string, string, HarnessVersion) error
	StartRun(context.Context, StartRunRequest) (RunReceipt, error)
	GetRun(context.Context, string) (RunReceipt, error)
	CancelRun(context.Context, string) (RunReceipt, error)
	Events(context.Context, string, uint64) ([]HarnessEvent, error)
	Drain(context.Context, string) (bool, error)
}

// ValidBearerToken matches the internal Harness token grammar. Do not print or
// persist a token, including in validation errors.
func ValidBearerToken(token string) bool {
	if len(token) == 0 || len(token) > 4096 {
		return false
	}
	for i := range len(token) {
		if token[i] < 0x21 || token[i] > 0x7e {
			return false
		}
	}
	return true
}

type BoxConnection struct {
	Endpoint    string `json:"endpoint"`
	Token       string `json:"token"`
	ID          string `json:"boxId,omitempty"`
	Epoch       uint64 `json:"epoch,omitempty"`
	ContentRoot string `json:"contentRoot,omitempty"` // optional alternate path to the same content in the Box
}

type PrepareRequest struct {
	WorkspaceID string        `json:"workspaceId"`
	Box         BoxConnection `json:"box"`
	ContentRoot string        `json:"contentRoot"`
	SessionRoot string        `json:"sessionRoot"`
}

type HarnessVersion struct {
	ID         string `json:"id"`
	Digest     string `json:"digest"`
	SourcePath string `json:"sourcePath"`
}

type StartRunRequest struct {
	WorkspaceID string `json:"workspaceId"`
	SessionID   string `json:"sessionId"`
	RunID       string `json:"runId"`
	RequestKey  string `json:"requestKey"`
	Text        string `json:"text"`
}

type RunReceipt struct {
	ID             string    `json:"runId"`
	WorkspaceID    string    `json:"workspaceId"`
	SessionID      string    `json:"sessionId"`
	AgentVersionID string    `json:"agentVersionId"`
	Status         RunStatus `json:"status"`
	StartTime      time.Time `json:"startedAt"`
	FinishTime     time.Time `json:"finishedAt"`
	Outcome        Outcome   `json:"outcome"`
}

type HarnessEvent struct {
	ID             uint64          `json:"id"`
	WorkspaceID    string          `json:"workspaceId"`
	SessionID      string          `json:"sessionId"`
	RunID          string          `json:"runId"`
	AgentVersionID string          `json:"agentVersionId"`
	Type           string          `json:"type"`
	Payload        json.RawMessage `json:"payload"`
	CreatedAt      time.Time       `json:"createdAt"`
}

// RuntimeResolver resolves the exact stored binding, never a replacement.
// The host owns credentials and the validated local materialization under
// ContentRoot/versions/<manifestDigest>; the Platform never opens that path.
// The resolver must be bounded by the supplied context and do no mutations.
type RuntimeResolver func(context.Context, Workspace) (Runtime, error)

// BoxLifecycle acts on the provisioned Box behind the fixed Workspace binding.
// A mutation whose result is unconfirmed must not return ErrRejected. Suspension
// returning ErrRejected must leave the Box verified running (or not have submitted
// a mutation). EnsureRunning must verify readiness at the stable Box endpoint.
type BoxLifecycle interface {
	Suspend(context.Context) error
	EnsureRunning(context.Context) error
}

type Runtime struct {
	Harness        Harness
	BoxLifecycle   BoxLifecycle
	BoxToken       string
	BoxContentRoot string // optional Box-side path to ContentRoot
	ContentRoot    string
	SessionRoot    string
}
