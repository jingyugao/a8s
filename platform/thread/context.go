package thread

import (
	"context"
	"encoding/json"
	"time"

	"github.com/jingyugao/a8s/platform"
)

// ContextEntry is one immutable structured message in a thread's context tree.
// EntryID and ParentID are the store's own stable identifiers (not Pi's); the
// adapter regenerates Pi-native entry ids on every build. Content is append-only.
type ContextEntry struct {
	EntryID   int64
	ParentID  *int64
	Role      string // system | user | assistant | tool
	EntryType string // message | model_change | thinking_level_change | usage | custom
	Content   json.RawMessage
}

// ClaimV3 is a leased turn plus the active context path (root -> leaf order).
// Surrogate keys are carried in memory so hot writes never re-resolve natural ids.
type ClaimV3 struct {
	Run          platform.Run
	WorkerID     string
	Epoch        int64
	WorkspaceKey int64
	ThreadKey    int64
	TurnKey      int64
	LeafID       *int64
	Context      []ContextEntry
	Text         string
	RecoveryNote string
	Version      platform.AgentVersion
}

// ResultV3 carries the entries a turn produced. They are committed to the
// context tree only when Status is completed; a failed turn leaves the tree
// unchanged, so the next build naturally excludes it (structured commit boundary).
type ResultV3 struct {
	Status     platform.RunStatus
	Code       string
	Quiescent  bool
	NewEntries []ContextEntry
}

// RunnerV3 runs one private Pi process per claimed turn, exchanging structured
// context entries instead of an opaque JSONL snapshot.
type RunnerV3 interface {
	Execute(context.Context, ClaimV3, Hooks) (ResultV3, error)
}

// StoreV3 is the durable structured-context store. It mirrors Store's lifecycle
// but deals in immutable structured entries instead of opaque JSONL snapshots.
type StoreV3 interface {
	Claim(context.Context, platform.Key, string, time.Duration, time.Duration) (ClaimV3, error)
	Prepare(context.Context, ClaimV3) (ClaimV3, error)
	Renew(context.Context, ClaimV3, time.Duration) (cancelRequested bool, err error)
	Append(context.Context, ClaimV3, []Event) error
	BeforeDispatch(context.Context, ClaimV3, Dispatch) error
	Finish(context.Context, ClaimV3, ResultV3) error
	Completed(context.Context, ClaimV3, ResultV3) (bool, error)
	Expire(context.Context, platform.Key) error
	PruneChunks(context.Context, platform.Key) error
}
