package pirunner

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

// stubScript reads the run frame and replies with an event plus a completed
// result carrying structured newEntries, exercising the v3 IPC framing without
// the full Pi runtime.
const stubScript = `
let line = '';
process.stdin.setEncoding('utf8');
process.stdin.on('data', (chunk) => {
  line += chunk;
  const idx = line.indexOf('\n');
  if (idx < 0) return;
  const frame = JSON.parse(line.slice(0, idx));
  if (frame.type !== 'run') return;
  if (!Array.isArray(frame.input.contextEntries)) { process.exit(2); }
  process.stdout.write(JSON.stringify({ type: 'event', event: { type: 'message.completed', payload: { id: 'm1' } } }) + '\n');
  process.stdout.write(JSON.stringify({
    type: 'result', status: 'completed', code: '', quiescent: true,
    newEntries: [
      { role: 'user', entryType: 'message', content: { role: 'user', content: 'hi' } },
      { role: 'assistant', entryType: 'message', content: { role: 'assistant', content: [{ type: 'text', text: 'yo' }] } },
    ],
  }) + '\n');
  process.exit(0);
});
`

func TestRunnerV3IPC(t *testing.T) {
	dir := t.TempDir()
	script := filepath.Join(dir, "stub.js")
	if err := os.WriteFile(script, []byte(stubScript), 0600); err != nil {
		t.Fatal(err)
	}
	contentRoot := filepath.Join(dir, "content")
	if err := os.Mkdir(contentRoot, 0700); err != nil {
		t.Fatal(err)
	}
	runner, err := NewV3(ConfigV3{
		Script: script, StateRoot: filepath.Join(dir, "state"),
		Resolve: func(context.Context, thread.ClaimV3) (Runtime, error) {
			return Runtime{ContentRoot: contentRoot, Box: platform.BoxConnection{Endpoint: "http://box.invalid", Token: "tok", ID: "b1", Epoch: 1}}, nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}
	key := platform.Key{Scope: platform.Scope{TenantID: "t", ProjectID: "p"}, ID: "ws"}
	claim := thread.ClaimV3{
		Run:     platform.Run{ID: "run-1", Workspace: key, SessionID: "sess-1", RequestKey: "k1", AgentVersionID: "v1"},
		Version: platform.AgentVersion{ID: "v1", ManifestDigest: "sha256:" + strings.Repeat("a", 64)},
		Text:    "hi",
		Context: []thread.ContextEntry{{Role: "user", EntryType: "message", Content: []byte(`{"role":"user","content":"prior"}`)}},
	}
	var events []string
	result, err := runner.Execute(context.Background(), claim, thread.Hooks{
		Event: func(kind string, _ json.RawMessage) error { events = append(events, kind); return nil },
	})
	if err != nil {
		t.Fatalf("execute: %v", err)
	}
	if result.Status != platform.RunCompleted || !result.Quiescent {
		t.Fatalf("result: %+v", result)
	}
	if len(result.NewEntries) != 2 || result.NewEntries[0].Role != "user" || result.NewEntries[1].Role != "assistant" {
		t.Fatalf("newEntries: %+v", result.NewEntries)
	}
	if len(events) != 1 || events[0] != "message.completed" {
		t.Fatalf("events: %v", events)
	}
}
