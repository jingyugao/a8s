package pirunner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"time"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

// RunnerV3 exchanges structured context entries with the Pi process instead of
// staging an opaque JSONL session file. The Node side rebuilds Pi input via
// SessionManager.inMemory and returns newly appended entries on completion.
type RunnerV3 struct {
	node, script, stateRoot string
	resolve                 func(context.Context, thread.ClaimV3) (Runtime, error)
}

var _ thread.RunnerV3 = (*RunnerV3)(nil)

type ConfigV3 struct {
	Node, Script, StateRoot string
	Resolve                 func(context.Context, thread.ClaimV3) (Runtime, error)
}

func NewV3(cfg ConfigV3) (*RunnerV3, error) {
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
	return &RunnerV3{node: node, script: script, stateRoot: root, resolve: cfg.Resolve}, nil
}

type v3ContextEntry struct {
	Role      string          `json:"role"`
	EntryType string          `json:"entryType"`
	Content   json.RawMessage `json:"content"`
}

type v3RunInput struct {
	WorkspaceID    string                  `json:"workspaceId"`
	SessionID      string                  `json:"sessionId"`
	RunID          string                  `json:"runId"`
	RequestKey     string                  `json:"requestKey"`
	Text           string                  `json:"text"`
	Version        platform.HarnessVersion `json:"version"`
	Box            platform.BoxConnection  `json:"box"`
	ContentRoot    string                  `json:"contentRoot"`
	StateDir       string                  `json:"stateDir"`
	RecoveryNote   string                  `json:"recoveryNote,omitempty"`
	ContextEntries []v3ContextEntry        `json:"contextEntries"`
}

type v3CommandFrame struct {
	Type  string      `json:"type"`
	Input *v3RunInput `json:"input,omitempty"`
	ID    string      `json:"id,omitempty"`
	OK    *bool       `json:"ok,omitempty"`
}

type v3WorkerFrame struct {
	Type       string             `json:"type"`
	Event      *runEvent          `json:"event"`
	Dispatch   *thread.Dispatch   `json:"dispatch"`
	Status     platform.RunStatus `json:"status"`
	Code       string             `json:"code"`
	Quiescent  *bool              `json:"quiescent"`
	NewEntries []v3ContextEntry   `json:"newEntries"`
}

type v3ResultFrame struct {
	Status     platform.RunStatus
	Code       string
	Quiescent  bool
	NewEntries []thread.ContextEntry
}

func (f v3WorkerFrame) result() (*v3ResultFrame, error) {
	bad := errors.New("invalid Pi worker result frame")
	if !f.Status.Terminal() || f.Quiescent == nil || !outcomeCode.MatchString(f.Code) {
		return nil, bad
	}
	out := &v3ResultFrame{Status: f.Status, Code: f.Code, Quiescent: *f.Quiescent}
	if f.Status == platform.RunCompleted {
		if !out.Quiescent {
			return nil, bad
		}
		for _, e := range f.NewEntries {
			if e.Role == "" || e.EntryType == "" || len(e.Content) == 0 || !json.Valid(e.Content) {
				return nil, bad
			}
			out.NewEntries = append(out.NewEntries, thread.ContextEntry{Role: e.Role, EntryType: e.EntryType, Content: e.Content})
		}
	}
	return out, nil
}

func (p *child) sendFrame(frame any) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.stdin.SetWriteDeadline(time.Now().Add(pipeTimeout)) != nil || json.NewEncoder(p.stdin).Encode(frame) != nil {
		return errors.New("could not write Pi worker request")
	}
	return nil
}

func (r *RunnerV3) Execute(ctx context.Context, claim thread.ClaimV3, hooks thread.Hooks) (thread.ResultV3, error) {
	failed := thread.ResultV3{Status: platform.RunFailed, Code: "PI_WORKER_SETUP", Quiescent: true}
	cancelled := thread.ResultV3{Status: platform.RunCancelled, Code: "CANCEL_REQUESTED", Quiescent: true}
	unknown := thread.ResultV3{Status: platform.RunOutcomeUnknown, Code: "PI_WORKER_IPC", Quiescent: false}
	if err := ctx.Err(); err != nil {
		return cancelled, err
	}
	run := claim.Run
	if run.Workspace.Validate() != nil || platform.ValidateID(run.SessionID) != nil ||
		platform.ValidateID(run.ID) != nil || platform.ValidateID(claim.Version.ID) != nil ||
		run.AgentVersionID != claim.Version.ID || platform.ValidateRequestKey(run.RequestKey) != nil ||
		!manifestDigest.MatchString(claim.Version.ManifestDigest) {
		return failed, errors.New("invalid Pi worker claim")
	}
	rt, err := r.resolve(ctx, claim)
	if err != nil {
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
	entries := make([]v3ContextEntry, 0, len(claim.Context))
	for _, e := range claim.Context {
		entries = append(entries, v3ContextEntry{Role: e.Role, EntryType: e.EntryType, Content: e.Content})
	}
	input := &v3RunInput{
		WorkspaceID: run.Workspace.ID, SessionID: run.SessionID, RunID: run.ID, RequestKey: run.RequestKey,
		Text: claim.Text, RecoveryNote: claim.RecoveryNote, Box: rt.Box, ContentRoot: rt.ContentRoot, StateDir: dir,
		ContextEntries: entries,
		Version: platform.HarnessVersion{
			ID: claim.Version.ID, Digest: claim.Version.ManifestDigest,
			SourcePath: filepath.Join(rt.ContentRoot, "versions", claim.Version.ManifestDigest),
		},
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
	if err := process.sendFrame(v3CommandFrame{Type: "run", Input: input}); err != nil {
		process.kill()
		return unknown, err
	}
	terminal, err := process.exchangeV3(ctx, hooks)
	if err != nil {
		if terminal != nil && terminal.Quiescent {
			return thread.ResultV3{Status: platform.RunFailed, Code: "PI_WORKER_PERSISTENCE", Quiescent: true}, err
		}
		return unknown, err
	}
	return thread.ResultV3{Status: terminal.Status, Code: terminal.Code, Quiescent: terminal.Quiescent, NewEntries: terminal.NewEntries}, nil
}

func (p *child) exchangeV3(parent context.Context, hooks thread.Hooks) (*v3ResultFrame, error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	type outcome struct {
		result *v3ResultFrame
		err    error
	}
	report := make(chan outcome, 1)
	readerDone := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		result, err := p.readV3(ctx, cancel, hooks)
		report <- outcome{result, err}
	}()
	go func() {
		defer close(watchDone)
		p.watch(ctx, readerDone)
	}()
	var received outcome
	select {
	case received = <-report:
	case <-watchDone:
		select {
		case received = <-report:
		default:
			return nil, errors.New("Pi worker response pipe did not close cleanly")
		}
	}
	if received.result == nil {
		cancel()
		<-watchDone
		return nil, received.err
	}
	if !p.waitFor(pipeTimeout) {
		p.kill()
		return nil, errors.New("Pi worker did not exit after reporting its result")
	}
	if p.exitErr != nil {
		return nil, errors.New("Pi worker exited unsuccessfully")
	}
	return received.result, received.err
}

func (p *child) readV3(ctx context.Context, cancel context.CancelFunc, hooks thread.Hooks) (*v3ResultFrame, error) {
	scanner := bufio.NewScanner(p.stdout)
	scanner.Buffer(make([]byte, 4096), maxFrameBytes)
	var result *v3ResultFrame
	var hookErr error
	for scanner.Scan() {
		var frame v3WorkerFrame
		if result != nil || json.Unmarshal(scanner.Bytes(), &frame) != nil {
			return nil, errors.New("invalid Pi worker response frame")
		}
		switch frame.Type {
		case "event":
			if frame.Event == nil || frame.Event.Type == "" || len(frame.Event.Payload) > maxEventBytes {
				return nil, errors.New("invalid Pi worker event frame")
			}
			if hookErr == nil && (hooks.Event == nil || hooks.Event(frame.Event.Type, frame.Event.Payload) != nil) {
				hookErr = errors.New("could not persist Pi worker event")
				cancel()
			}
		case "dispatch":
			dispatch := frame.Dispatch
			if dispatch == nil || platform.ValidateID(dispatch.ID) != nil || dispatch.ToolCallID == "" ||
				dispatch.Kind == "" || dispatch.TimeoutSeconds <= 0 {
				return nil, errors.New("invalid Pi worker dispatch frame")
			}
			allowed := false
			if ctx.Err() == nil && hookErr == nil {
				if hooks.BeforeDispatch == nil || hooks.BeforeDispatch(*dispatch) != nil {
					hookErr = errors.New("could not persist Pi worker tool dispatch")
				} else {
					allowed = ctx.Err() == nil
				}
			}
			if err := p.sendFrame(v3CommandFrame{Type: "dispatch_ack", ID: dispatch.ID, OK: &allowed}); err != nil {
				return nil, err
			}
			if hookErr != nil {
				cancel()
			}
		case "result":
			var err error
			result, err = frame.result()
			if err != nil {
				return nil, err
			}
			if p.stdout.SetReadDeadline(time.Now().Add(pipeTimeout)) != nil {
				return nil, errors.New("could not await Pi worker response pipe closure")
			}
		default:
			return nil, errors.New("unknown Pi worker response frame type")
		}
	}
	if scanner.Err() != nil || result == nil {
		return nil, errors.New("Pi worker did not report a complete result")
	}
	return result, hookErr
}
