// Package thread runs queued Pi turns against a durable store.
package thread

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jingyugao/a8s/platform"
)

const MaxSnapshotBytes = 32 << 20

// Registration is an immutable pre-provisioned Workspace and AgentVersion.
// The host verifies the package and the exclusive Box before registration.
type Registration struct {
	Workspace platform.Workspace
	Version   platform.AgentVersion
}

type Snapshot struct {
	JSONL  []byte
	LeafID *string
}

type Claim struct {
	Run                                platform.Run
	WorkerID                           string
	Epoch, ContextGeneration           int64
	ContextRevision, ContextEntryCount int64
	Snapshot                           Snapshot
	Text, RecoveryNote                 string
	Version                            platform.AgentVersion
}

type Dispatch struct {
	ID             string `json:"id"`
	ToolCallID     string `json:"toolCallId"`
	Kind           string `json:"kind"`
	TimeoutSeconds int    `json:"timeoutSeconds"`
}

type Event struct {
	Kind    string
	Payload json.RawMessage
}

type Result struct {
	Status    platform.RunStatus
	Code      string
	Quiescent bool
	Snapshot  Snapshot
}

type Hooks struct {
	Event          func(kind string, payload json.RawMessage) error
	BeforeDispatch func(Dispatch) error
}

// Runner returns Quiescent only after it can no longer submit tools and any
// accepted mutations are known to have stopped. An error without that proof
// leaves the Workspace occupied.
type Runner interface {
	Execute(context.Context, Claim, Hooks) (Result, error)
}

type Store interface {
	Claim(context.Context, platform.Key, string, time.Duration, time.Duration) (Claim, error)
	Prepare(context.Context, Claim) (Claim, error)
	Renew(context.Context, Claim, time.Duration) (cancelRequested bool, err error)
	Append(context.Context, Claim, []Event) error
	BeforeDispatch(context.Context, Claim, Dispatch) error
	Finish(context.Context, Claim, Result) error
	Completed(context.Context, Claim, Result) (bool, error)
	Expire(context.Context, platform.Key) error
	PruneChunks(context.Context, platform.Key) error
}
