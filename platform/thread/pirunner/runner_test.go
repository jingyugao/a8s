package pirunner

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

const (
	fixtureToken    = "test-box-credential"
	fixtureSnapshot = "{\"type\":\"session\"}\n"
	fixtureNewEntry = "{\"type\":\"message\",\"id\":\"next\"}\n"
)

func newFixture(t *testing.T, mode string) (*Runner, thread.Claim) {
	t.Helper()
	tmp := t.TempDir()
	script := filepath.Join(tmp, "fixture")
	if err := os.WriteFile(script, []byte(mode), 0600); err != nil {
		t.Fatal(err)
	}
	executable, err := os.Executable()
	if err != nil {
		t.Fatal(err)
	}
	node := filepath.Join(tmp, "node")
	quotedExecutable := "'" + strings.ReplaceAll(executable, "'", "'\\''") + "'"
	sh := "#!/bin/sh\nexec " + quotedExecutable + " -test.run '^TestWorkerFixture$' -- \"$1\"\n"
	if err := os.WriteFile(node, []byte(sh), 0700); err != nil {
		t.Fatal(err)
	}
	r, err := New(Config{
		Node: node, Script: script, StateRoot: filepath.Join(tmp, "state"),
		Resolve: func(context.Context, thread.Claim) (Runtime, error) {
			return Runtime{ContentRoot: tmp, Box: platform.BoxConnection{
				Endpoint: "http://example.invalid", ID: "box", Epoch: 1, Token: fixtureToken,
			}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	claim := thread.Claim{
		Run: platform.Run{
			ID: "run", AgentVersionID: "version", SessionID: "session", RequestKey: "test request",
			Workspace: platform.Key{ID: "workspace", Scope: platform.Scope{TenantID: "t", ProjectID: "p"}},
		},
		Version: platform.AgentVersion{ID: "version", ManifestDigest: "sha256:" + strings.Repeat("a", 64)},
		Text:    "test input",
	}
	return r, claim
}

func TestExecuteRestoresSnapshotAndAcknowledgesDispatch(t *testing.T) {
	t.Setenv("A8S_MODEL_ID", "configured-model")
	t.Setenv("A8S_PI_DATABASE_URL", "environment-sentinel")
	t.Setenv("A8S_PLATFORM_TOKEN", "environment-sentinel")
	t.Setenv("A8S_HARNESS_TOKEN", "environment-sentinel")
	t.Setenv("A8S_BOX_TOKEN", "environment-sentinel")
	r, claim := newFixture(t, "success")
	claim.Snapshot = thread.Snapshot{JSONL: []byte(fixtureSnapshot)}
	claim.RecoveryNote = "previous tool outcome unknown"
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var sequence []string
	got, err := r.Execute(ctx, claim, thread.Hooks{
		Event: func(kind string, payload json.RawMessage) error {
			if string(payload) != `{"messageId":"msg","text":"example"}` {
				return errors.New("event payload mismatch")
			}
			sequence = append(sequence, kind)
			return nil
		},
		BeforeDispatch: func(d thread.Dispatch) error {
			if d != (thread.Dispatch{ID: "intent", ToolCallID: "tool", Kind: "bash", TimeoutSeconds: 5}) {
				return errors.New("dispatch mismatch")
			}
			sequence = append(sequence, d.ID)
			return nil
		},
	})
	if err != nil || got.Status != platform.RunCompleted || !got.Quiescent {
		t.Fatalf("execute returned %+v, %v", got, err)
	}
	if strings.Join(sequence, ",") != "message.completed,intent" {
		t.Fatalf("events and dispatches were out of order: %v", sequence)
	}
	if string(got.Snapshot.JSONL) != fixtureSnapshot+fixtureNewEntry || got.Snapshot.LeafID == nil || *got.Snapshot.LeafID != "next" {
		t.Fatalf("snapshot did not include the new entry and leaf: %+v", got.Snapshot)
	}
	assertClean(t, r)
}

func TestExecuteCancelWaitsForWorkerResult(t *testing.T) {
	r, claim := newFixture(t, "cancel")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := r.Execute(ctx, claim, thread.Hooks{
		Event: func(string, json.RawMessage) error {
			cancel()
			return nil
		},
	})
	if err != nil || got.Status != platform.RunCancelled || !got.Quiescent || len(got.Snapshot.JSONL) != 0 {
		t.Fatalf("execute returned %+v, %v", got, err)
	}
	assertClean(t, r)
}

func TestExecuteDeniesDispatchWhenPersistenceFails(t *testing.T) {
	r, claim := newFixture(t, "deny")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := r.Execute(ctx, claim, thread.Hooks{
		BeforeDispatch: func(thread.Dispatch) error { return errors.New("unavailable " + fixtureToken) },
	})
	if err == nil || strings.Contains(err.Error(), fixtureToken) || got.Status != platform.RunFailed ||
		got.Code != "PI_WORKER_PERSISTENCE" || !got.Quiescent {
		t.Fatalf("execute returned %+v, %v", got, err)
	}
	assertClean(t, r)
}

func TestExecuteKeepsAbnormalExitUnknown(t *testing.T) {
	r, claim := newFixture(t, "exit")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := r.Execute(ctx, claim, thread.Hooks{})
	if err == nil || strings.Contains(err.Error(), fixtureToken) || got.Status != platform.RunOutcomeUnknown || got.Quiescent {
		t.Fatalf("execute returned %+v, %v", got, err)
	}
	assertClean(t, r)
}

func TestExecuteRejectsMissingSnapshotAfterCleanExit(t *testing.T) {
	r, claim := newFixture(t, "missing-snapshot")
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	got, err := r.Execute(ctx, claim, thread.Hooks{})
	if err == nil || got.Status != platform.RunFailed || got.Code != "PI_SNAPSHOT_UNAVAILABLE" || !got.Quiescent {
		t.Fatalf("execute returned %+v, %v", got, err)
	}
	assertClean(t, r)
}

func assertClean(t *testing.T, r *Runner) {
	t.Helper()
	entries, err := os.ReadDir(r.stateRoot)
	if err != nil || len(entries) != 0 {
		t.Fatalf("worker state was not cleaned: %v, %v", entries, err)
	}
}

// TestWorkerFixture serves as the child process without a Node installation.
func TestWorkerFixture(t *testing.T) {
	if flag.NArg() != 1 {
		return
	}
	mode, err := os.ReadFile(flag.Arg(0))
	if err != nil {
		t.Fatal(err)
	}
	dec, enc := json.NewDecoder(os.Stdin), json.NewEncoder(os.Stdout)
	read := func() commandFrame {
		var f commandFrame
		if err := dec.Decode(&f); err != nil {
			t.Fatal(err)
		}
		return f
	}
	send := func(f workerFrame) {
		if err := enc.Encode(f); err != nil {
			t.Fatal(err)
		}
	}
	start := read()
	in := start.Input
	if start.Type != "run" || in == nil || in.Box.Token != fixtureToken || in.SessionID != "session" ||
		in.Version.SourcePath != filepath.Join(in.ContentRoot, "versions", in.Version.Digest) {
		t.Fatal("unexpected worker run frame")
	}
	session := filepath.Join(in.StateDir, "sessions", in.SessionID+".jsonl")
	quiet := true
	switch string(mode) {
	case "success":
		if os.Getenv("A8S_MODEL_ID") != "configured-model" || os.Getenv("HOME") != in.StateDir || os.Getenv("TMPDIR") != in.StateDir {
			t.Fatal("worker did not receive the expected runtime environment")
		}
		for _, key := range []string{"A8S_PI_DATABASE_URL", "A8S_PLATFORM_TOKEN", "A8S_HARNESS_TOKEN", "A8S_BOX_TOKEN"} {
			if _, present := os.LookupEnv(key); present {
				t.Fatal("worker received a host credential")
			}
		}
		if string(in.RestoreLeaf) != "null" || in.RecoveryNote != "previous tool outcome unknown" {
			t.Fatal("worker did not receive the committed empty leaf and recovery note")
		}
		data, err := os.ReadFile(session)
		if err != nil || string(data) != fixtureSnapshot {
			t.Fatal("worker did not receive the committed snapshot")
		}
		if err := os.WriteFile(session, append(data, fixtureNewEntry...), 0600); err != nil {
			t.Fatal(err)
		}
		send(workerFrame{Type: "event", Event: &runEvent{
			Type: "message.completed", Payload: json.RawMessage(`{"messageId":"msg","text":"example"}`),
		}})
		send(workerFrame{Type: "dispatch", Dispatch: &thread.Dispatch{
			ID: "intent", ToolCallID: "tool", Kind: "bash", TimeoutSeconds: 5,
		}})
		ack := read()
		if ack.Type != "dispatch_ack" || ack.ID != "intent" || ack.OK == nil || !*ack.OK {
			t.Fatal("worker did not receive dispatch authorization")
		}
		send(workerFrame{Type: "result", Status: platform.RunCompleted, Quiescent: &quiet, LeafID: json.RawMessage(`"next"`)})
	case "cancel":
		send(workerFrame{Type: "event", Event: &runEvent{Type: "run.running", Payload: json.RawMessage(`{}`)}})
		if f := read(); f.Type != "cancel" {
			t.Fatal("worker did not receive cancellation")
		}
		send(workerFrame{Type: "result", Status: platform.RunCancelled, Quiescent: &quiet, Code: "CANCEL_REQUESTED"})
	case "deny":
		send(workerFrame{Type: "dispatch", Dispatch: &thread.Dispatch{
			ID: "intent", ToolCallID: "tool", Kind: "bash", TimeoutSeconds: 5,
		}})
		ack := read()
		if ack.Type != "dispatch_ack" || ack.ID != "intent" || ack.OK == nil || *ack.OK {
			t.Fatal("worker dispatch was not denied")
		}
		if f := read(); f.Type != "cancel" {
			t.Fatal("worker did not receive cancellation after dispatch failure")
		}
		send(workerFrame{Type: "result", Status: platform.RunCancelled, Quiescent: &quiet})
	case "exit":
		send(workerFrame{Type: "result", Status: platform.RunCancelled, Quiescent: &quiet})
		_, _ = os.Stderr.WriteString(fixtureToken)
		os.Exit(7)
	case "missing-snapshot":
		if len(in.RestoreLeaf) != 0 {
			t.Fatal("fresh worker received a restore leaf")
		}
		send(workerFrame{Type: "result", Status: platform.RunCompleted, Quiescent: &quiet, LeafID: json.RawMessage("null")})
	default:
		t.Fatal("invalid worker fixture")
	}
	os.Exit(0)
}
