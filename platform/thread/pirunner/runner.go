// Package pirunner runs one private Pi process per claimed Run.
package pirunner

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

type Runtime struct {
	Box         platform.BoxConnection
	ContentRoot string
}

type Config struct {
	Node, Script, StateRoot string
	Resolve                 func(context.Context, thread.Claim) (Runtime, error)
}

type Runner struct {
	node, script, stateRoot string
	resolve                 func(context.Context, thread.Claim) (Runtime, error)
}

var _ thread.Runner = (*Runner)(nil)

func New(cfg Config) (*Runner, error) {
	if cfg.Resolve == nil || cfg.Script == "" || cfg.StateRoot == "" {
		return nil, errors.New("Pi script, state root and runtime resolver are required")
	}
	if cfg.Node == "" {
		cfg.Node = "node"
	}
	node, err := exec.LookPath(cfg.Node)
	if err != nil {
		return nil, errors.New("Pi Node executable is unavailable")
	}
	node, err = filepath.Abs(node)
	if err != nil {
		return nil, errors.New("invalid Pi Node executable path")
	}
	script, err := filepath.Abs(cfg.Script)
	if err != nil {
		return nil, errors.New("invalid Pi script path")
	}
	if info, err := os.Stat(script); err != nil || !info.Mode().IsRegular() {
		return nil, errors.New("Pi script is unavailable")
	}
	root, err := filepath.Abs(cfg.StateRoot)
	if err != nil || os.MkdirAll(root, 0700) != nil {
		return nil, errors.New("Pi state root is unavailable")
	}
	return &Runner{node: node, script: script, stateRoot: root, resolve: cfg.Resolve}, nil
}

var manifestDigest = regexp.MustCompile(`^sha256:[0-9a-f]{64}$`)

func (r *Runner) Execute(ctx context.Context, claim thread.Claim, hooks thread.Hooks) (thread.Result, error) {
	failed := thread.Result{Status: platform.RunFailed, Code: "PI_WORKER_SETUP", Quiescent: true}
	cancelled := thread.Result{Status: platform.RunCancelled, Code: "CANCEL_REQUESTED", Quiescent: true}
	unknown := thread.Result{Status: platform.RunOutcomeUnknown, Code: "PI_WORKER_IPC", Quiescent: false}
	if err := ctx.Err(); err != nil {
		return cancelled, err
	}
	run := claim.Run
	if run.Workspace.Validate() != nil || platform.ValidateID(run.SessionID) != nil ||
		platform.ValidateID(run.ID) != nil || platform.ValidateID(claim.Version.ID) != nil ||
		run.AgentVersionID != claim.Version.ID || platform.ValidateRequestKey(run.RequestKey) != nil ||
		!manifestDigest.MatchString(claim.Version.ManifestDigest) || len(claim.Snapshot.JSONL) > thread.MaxSnapshotBytes ||
		(claim.Snapshot.LeafID != nil && (len(claim.Snapshot.JSONL) == 0 || platform.ValidateID(*claim.Snapshot.LeafID) != nil)) {
		return failed, errors.New("invalid Pi worker claim")
	}
	rt, err := r.resolve(ctx, claim)
	if err != nil {
		// A resolver error may contain upstream configuration or credentials.
		return failed, errors.New("Pi worker runtime resolution failed")
	}
	if !filepath.IsAbs(rt.ContentRoot) || !platform.ValidBearerToken(rt.Box.Token) {
		return failed, errors.New("invalid Pi worker runtime")
	}
	dir, err := os.MkdirTemp(r.stateRoot, "run-")
	if err != nil {
		return failed, errors.New("Pi worker state directory is unavailable")
	}
	defer os.RemoveAll(dir)
	sessions := filepath.Join(dir, "sessions")
	if err := os.Mkdir(sessions, 0700); err != nil {
		return failed, errors.New("could not prepare Pi worker session directory")
	}
	session := filepath.Join(sessions, run.SessionID+".jsonl")
	input := &runInput{
		WorkspaceID: run.Workspace.ID, SessionID: run.SessionID, RunID: run.ID, RequestKey: run.RequestKey,
		Text: claim.Text, RecoveryNote: claim.RecoveryNote, Box: rt.Box, ContentRoot: rt.ContentRoot, StateDir: dir,
		Version: platform.HarnessVersion{
			ID: claim.Version.ID, Digest: claim.Version.ManifestDigest,
			SourcePath: filepath.Join(rt.ContentRoot, "versions", claim.Version.ManifestDigest),
		},
	}
	if len(claim.Snapshot.JSONL) != 0 {
		if err := os.WriteFile(session, claim.Snapshot.JSONL, 0600); err != nil {
			return failed, errors.New("could not stage the committed Pi session")
		}
		input.RestoreLeaf, _ = json.Marshal(claim.Snapshot.LeafID)
	}
	if err := ctx.Err(); err != nil {
		return cancelled, err
	}
	cmd := exec.Command(r.node, r.script)
	cmd.Dir = dir
	cmd.Env = childEnvironment(dir)
	process, err := startChild(cmd)
	if err != nil {
		return failed, err
	}
	defer process.closePipes()
	if err := process.send(commandFrame{Type: "run", Input: input}); err != nil {
		process.kill()
		return unknown, err
	}
	terminal, err := process.exchange(ctx, hooks)
	if err != nil {
		if terminal != nil && terminal.Quiescent {
			return thread.Result{Status: platform.RunFailed, Code: "PI_WORKER_PERSISTENCE", Quiescent: true}, err
		}
		return unknown, err
	}
	result := thread.Result{Status: terminal.Status, Code: terminal.Code, Quiescent: terminal.Quiescent}
	if terminal.Status != platform.RunCompleted {
		return result, nil
	}
	data, err := readSnapshot(session)
	if err != nil {
		return thread.Result{Status: platform.RunFailed, Code: "PI_SNAPSHOT_UNAVAILABLE", Quiescent: true}, err
	}
	result.Snapshot = thread.Snapshot{JSONL: data, LeafID: terminal.LeafID}
	return result, nil
}

func childEnvironment(stateDir string) []string {
	env := []string{"HOME=" + stateDir, "TMPDIR=" + stateDir}
	for _, key := range []string{
		"PATH", "SSL_CERT_FILE", "SSL_CERT_DIR", "NODE_EXTRA_CA_CERTS",
		"A8S_MODEL_PROVIDER", "A8S_MODEL_ID", "A8S_MODEL_API_KEY", "A8S_MODELS_PATH",
	} {
		if value, ok := os.LookupEnv(key); ok {
			env = append(env, key+"="+value)
		}
	}
	return env
}

func readSnapshot(path string) ([]byte, error) {
	fail := errors.New("could not read the completed Pi session")
	info, err := os.Lstat(path)
	if err != nil || !info.Mode().IsRegular() || info.Size() == 0 || info.Size() > thread.MaxSnapshotBytes {
		return nil, fail
	}
	file, err := os.Open(path)
	if err != nil {
		return nil, fail
	}
	defer file.Close()
	data, err := io.ReadAll(io.LimitReader(file, thread.MaxSnapshotBytes+1))
	if err != nil || len(data) == 0 || len(data) > thread.MaxSnapshotBytes || data[len(data)-1] != '\n' {
		return nil, fail
	}
	return data, nil
}
