package storage

import (
	"context"
	"encoding/json"
	"strings"
	"testing"
	"time"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

func v3Setup(t *testing.T) (*PIThreadsV3, platform.Key, platform.Session) {
	t.Helper()
	pool := startEmbeddedPG(t)
	applyV3Schema(t, pool)
	store, err := NewPIThreadsV3(pool)
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()
	project := threadID("p-")
	key := platform.Key{Scope: platform.Scope{TenantID: "t", ProjectID: project}, ID: "workspace"}
	version := platform.AgentVersion{ID: "v1", Agent: platform.Key{Scope: key.Scope, ID: "agent"},
		PackageRef: "local/pi", PackageDigest: "sha256:" + strings.Repeat("a", 64), ManifestDigest: "sha256:" + strings.Repeat("b", 64),
		Sandbox: platform.SandboxSpec{ServiceKind: platform.ServiceKindPod, Image: "alpine:3"}}
	box := platform.Binding{ID: project, Endpoint: "http://" + project + ".invalid:8091", Epoch: 1}
	reg := thread.Registration{Workspace: platform.Workspace{Key: key, AgentID: version.Agent.ID, Box: box, AvailableVersionID: version.ID}, Version: version}
	if err := store.Register(ctx, reg); err != nil {
		t.Fatal(err)
	}
	sess, err := store.CreateSession(ctx, platform.CreateSessionRequest{Workspace: key, RequestKey: "create"})
	if err != nil {
		t.Fatal(err)
	}
	return store, key, sess
}

func v3Send(t *testing.T, s *PIThreadsV3, key platform.Key, sess platform.Session, requestKey, text string) platform.Run {
	t.Helper()
	run, err := s.SendMessage(context.Background(), platform.SendMessageRequest{
		Workspace: key, SessionID: sess.ID, RequestKey: requestKey, Text: text})
	if err != nil {
		t.Fatalf("send: %v", err)
	}
	return run
}

func v3Claim(t *testing.T, s *PIThreadsV3, key platform.Key, worker string) thread.ClaimV3 {
	t.Helper()
	claim, err := s.Claim(context.Background(), key, worker, 45*time.Second, 15*time.Minute)
	if err != nil {
		t.Fatalf("claim: %v", err)
	}
	prepared, err := s.Prepare(context.Background(), claim)
	if err != nil {
		t.Fatalf("prepare: %v", err)
	}
	return prepared
}

func entry(role, text string) thread.ContextEntry {
	return thread.ContextEntry{Role: role, EntryType: "message", Content: json.RawMessage(`{"text":` + quote(text) + `}`)}
}

func quote(s string) string {
	b, _ := json.Marshal(s)
	return string(b)
}

func TestV3LifecycleAndCommit(t *testing.T) {
	s, key, sess := v3Setup(t)
	ctx := context.Background()

	// Idempotent admission.
	r1 := v3Send(t, s, key, sess, "k1", "hello")
	r1b, err := s.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sess.ID, RequestKey: "k1", Text: "hello"})
	if err != nil || r1b.ID != r1.ID {
		t.Fatalf("idempotent retry: %v %s vs %s", err, r1b.ID, r1.ID)
	}
	if _, err := s.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sess.ID, RequestKey: "k1", Text: "different"}); err == nil {
		t.Fatal("expected conflict on changed input")
	}

	// Turn 1: empty context, commit user+assistant.
	c1 := v3Claim(t, s, key, "w1")
	if len(c1.Context) != 0 || c1.Text != "hello" {
		t.Fatalf("turn1 context=%d text=%q", len(c1.Context), c1.Text)
	}
	if err := s.Finish(ctx, c1, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "hello"), entry("assistant", "hi there")}}); err != nil {
		t.Fatalf("finish1: %v", err)
	}

	// Turn 2: context carries the two committed entries.
	v3Send(t, s, key, sess, "k2", "again")
	c2 := v3Claim(t, s, key, "w2")
	if len(c2.Context) != 2 || c2.Context[0].Role != "user" || c2.Context[1].Role != "assistant" {
		t.Fatalf("turn2 context=%d", len(c2.Context))
	}
	if err := s.Finish(ctx, c2, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "again"), entry("assistant", "ok")}}); err != nil {
		t.Fatalf("finish2: %v", err)
	}

	// Turn 3 sees four entries.
	v3Send(t, s, key, sess, "k3", "third")
	c3 := v3Claim(t, s, key, "w1")
	if len(c3.Context) != 4 {
		t.Fatalf("turn3 context=%d want 4", len(c3.Context))
	}
	// Parent chain is linear.
	for i := 1; i < len(c3.Context); i++ {
		if c3.Context[i].ParentID == nil || *c3.Context[i].ParentID != c3.Context[i-1].EntryID {
			t.Fatalf("broken parent chain at %d", i)
		}
	}
}

func TestV3FailedTurnExcluded(t *testing.T) {
	s, key, sess := v3Setup(t)
	ctx := context.Background()
	v3Send(t, s, key, sess, "k1", "hello")
	c1 := v3Claim(t, s, key, "w1")
	if err := s.Finish(ctx, c1, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "hello"), entry("assistant", "hi")}}); err != nil {
		t.Fatal(err)
	}

	// Turn 2 fails: its entries must NOT enter the tree.
	v3Send(t, s, key, sess, "k2", "doomed")
	c2 := v3Claim(t, s, key, "w1")
	if err := s.Finish(ctx, c2, thread.ResultV3{Status: platform.RunFailed, Code: "PI_RUN_FAILED", Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "doomed"), entry("assistant", "partial")}}); err != nil {
		t.Fatal(err)
	}

	// Turn 3 still sees only the two committed entries, plus a recovery note.
	v3Send(t, s, key, sess, "k3", "next")
	c3 := v3Claim(t, s, key, "w1")
	if len(c3.Context) != 2 {
		t.Fatalf("failed turn leaked into context: %d entries", len(c3.Context))
	}
	if !strings.Contains(c3.RecoveryNote, "doomed") {
		t.Fatalf("recovery note missing failed input: %q", c3.RecoveryNote)
	}
}

func TestV3BranchRewind(t *testing.T) {
	s, key, sess := v3Setup(t)
	ctx := context.Background()
	v3Send(t, s, key, sess, "k1", "hello")
	c1 := v3Claim(t, s, key, "w1")
	if err := s.Finish(ctx, c1, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "hello"), entry("assistant", "hi")}}); err != nil {
		t.Fatal(err)
	}
	// Commit a third entry, then rewind to the first entry and fork.
	v3Send(t, s, key, sess, "k2", "second")
	c2 := v3Claim(t, s, key, "w1")
	if err := s.Finish(ctx, c2, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "second"), entry("assistant", "reply")}}); err != nil {
		t.Fatal(err)
	}
	rootID := c2.Context[0].EntryID // first committed entry

	// Rewind the active leaf to rootID, then the next turn forks from it.
	if err := s.SetBranch(ctx, key, sess.ID, rootID); err != nil {
		t.Fatalf("setbranch: %v", err)
	}
	v3Send(t, s, key, sess, "k3", "branch")
	c3 := v3Claim(t, s, key, "w1")
	if c3.LeafID == nil || *c3.LeafID != rootID {
		t.Fatalf("rewind leaf not applied: %v", c3.LeafID)
	}
	if err := s.Finish(ctx, c3, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "branch"), entry("assistant", "alt")}}); err != nil {
		t.Fatal(err)
	}

	// Active path now follows the branch: root -> branch -> alt (3 entries), not the old reply.
	v3Send(t, s, key, sess, "k4", "after")
	c4 := v3Claim(t, s, key, "w1")
	if len(c4.Context) != 3 {
		t.Fatalf("branch path len=%d want 3", len(c4.Context))
	}
	var last string
	_ = json.Unmarshal(c4.Context[2].Content, &struct {
		Text *string `json:"text"`
	}{Text: &last})
	if last != "alt" {
		t.Fatalf("branch tip=%q want alt", last)
	}
}

func TestV3ExpireAndIsolation(t *testing.T) {
	s, key, sess := v3Setup(t)
	ctx := context.Background()
	v3Send(t, s, key, sess, "k1", "hello")
	c1 := v3Claim(t, s, key, "w1")
	// Force the lease and cleanup cutoff into the past.
	if _, err := s.pool.Exec(ctx, `UPDATE a8s_pi_turns SET lease_until=clock_timestamp()-interval '2 minutes',
		deadline_at=clock_timestamp()-interval '2 minutes', updated_at=clock_timestamp()-interval '2 minutes' WHERE turn_key=$1`, c1.TurnKey); err != nil {
		t.Fatal(err)
	}
	if err := s.Expire(ctx, key); err != nil {
		t.Fatal(err)
	}
	// Workspace blocked, next claim refused.
	if _, err := s.Claim(ctx, key, "w2", 45*time.Second, 15*time.Minute); err == nil {
		t.Fatal("expected claim refused while blocked")
	}
	// Time alone cannot release; operator isolation does.
	if err := s.ConfirmIsolation(ctx, key, c1.Run.ID, "old worker stopped, box writes fenced"); err != nil {
		t.Fatalf("isolation: %v", err)
	}
	v3Send(t, s, key, sess, "k2", "after")
	if _, err := s.Claim(ctx, key, "w2", 45*time.Second, 15*time.Minute); err != nil {
		t.Fatalf("claim after isolation: %v", err)
	}
}

func TestV3StepsAndChunks(t *testing.T) {
	s, key, sess := v3Setup(t)
	ctx := context.Background()
	v3Send(t, s, key, sess, "k1", "hello")
	c := v3Claim(t, s, key, "w1")

	// Tool dispatch pre-commit.
	if err := s.BeforeDispatch(ctx, c, thread.Dispatch{ID: "exec_1", ToolCallID: "call_1", Kind: "execute", TimeoutSeconds: 120}); err != nil {
		t.Fatalf("before dispatch: %v", err)
	}
	// SSE deltas create an llm step and chunks.
	delta := func(text string) thread.Event {
		return thread.Event{Kind: "message.delta", Payload: json.RawMessage(`{"messageId":"m1","text":` + quote(text) + `}`)}
	}
	if err := s.Append(ctx, c, []thread.Event{delta("hel")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, c, []thread.Event{delta("lo")}); err != nil {
		t.Fatal(err)
	}
	if err := s.Append(ctx, c, []thread.Event{
		{Kind: "message.completed", Payload: json.RawMessage(`{"id":"m1"}`)},
		{Kind: "tool.completed", Payload: json.RawMessage(`{"toolCallId":"call_1","isError":false}`)},
	}); err != nil {
		t.Fatal(err)
	}

	var toolStatus, llmStatus string
	var toolExec string
	if err := s.pool.QueryRow(ctx, `SELECT st.status, s.execution_id FROM a8s_pi_steps s JOIN a8s_pi_step_state st ON st.step_key=s.step_key
WHERE s.turn_key=$1 AND s.kind='tool'`, c.TurnKey).Scan(&toolStatus, &toolExec); err != nil {
		t.Fatal(err)
	}
	if toolStatus != "completed" || toolExec != "exec_1" {
		t.Fatalf("tool step: status=%s exec=%s", toolStatus, toolExec)
	}
	if err := s.pool.QueryRow(ctx, `SELECT st.status FROM a8s_pi_steps s JOIN a8s_pi_step_state st ON st.step_key=s.step_key
WHERE s.turn_key=$1 AND s.kind='llm'`, c.TurnKey).Scan(&llmStatus); err != nil {
		t.Fatal(err)
	}
	if llmStatus != "completed" {
		t.Fatalf("llm step status=%s", llmStatus)
	}
	var chunks int
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM a8s_pi_chunks c JOIN a8s_pi_steps s ON s.step_key=c.step_key WHERE s.turn_key=$1`, c.TurnKey).Scan(&chunks); err != nil {
		t.Fatal(err)
	}
	if chunks != 2 {
		t.Fatalf("chunks=%d want 2", chunks)
	}

	// Commit the turn, then prune its expired chunks.
	if err := s.Finish(ctx, c, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "hello"), entry("assistant", "hello")}}); err != nil {
		t.Fatal(err)
	}
	if _, err := s.pool.Exec(ctx, `UPDATE a8s_pi_turns SET finished_at=clock_timestamp()-interval '20 minutes' WHERE turn_key=$1`, c.TurnKey); err != nil {
		t.Fatal(err)
	}
	if err := s.PruneChunks(ctx, key); err != nil {
		t.Fatal(err)
	}
	if err := s.pool.QueryRow(ctx, `SELECT count(*) FROM a8s_pi_chunks c JOIN a8s_pi_steps s ON s.step_key=c.step_key WHERE s.turn_key=$1`, c.TurnKey).Scan(&chunks); err != nil {
		t.Fatal(err)
	}
	if chunks != 0 {
		t.Fatalf("chunks after prune=%d want 0", chunks)
	}
}

func TestV3WorkerContention(t *testing.T) {
	pool := startEmbeddedPG(t)
	applyV3Schema(t, pool)
	a, _ := NewPIThreadsV3(pool)
	b, _ := NewPIThreadsV3(pool)
	ctx := context.Background()
	project := threadID("p-")
	key := platform.Key{Scope: platform.Scope{TenantID: "t", ProjectID: project}, ID: "ws"}
	version := platform.AgentVersion{ID: "v1", Agent: platform.Key{Scope: key.Scope, ID: "agent"},
		PackageRef: "local/pi", PackageDigest: "sha256:" + strings.Repeat("a", 64), ManifestDigest: "sha256:" + strings.Repeat("b", 64),
		Sandbox: platform.SandboxSpec{ServiceKind: platform.ServiceKindPod, Image: "alpine:3"}}
	box := platform.Binding{ID: project, Endpoint: "http://" + project + ".invalid:8091", Epoch: 1}
	reg := thread.Registration{Workspace: platform.Workspace{Key: key, AgentID: version.Agent.ID, Box: box, AvailableVersionID: version.ID}, Version: version}
	if err := a.Register(ctx, reg); err != nil {
		t.Fatal(err)
	}
	sess, err := a.CreateSession(ctx, platform.CreateSessionRequest{Workspace: key, RequestKey: "c"})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := a.SendMessage(ctx, platform.SendMessageRequest{Workspace: key, SessionID: sess.ID, RequestKey: "k", Text: "hi"}); err != nil {
		t.Fatal(err)
	}
	ca, err := a.Claim(ctx, key, "wa", 45*time.Second, 15*time.Minute)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := b.Claim(ctx, key, "wb", 45*time.Second, 15*time.Minute); err == nil {
		t.Fatal("second worker must not claim the occupied workspace")
	}
	if err := a.Finish(ctx, ca, thread.ResultV3{Status: platform.RunCompleted, Quiescent: true,
		NewEntries: []thread.ContextEntry{entry("user", "hi"), entry("assistant", "yo")}}); err != nil {
		t.Fatal(err)
	}
}
