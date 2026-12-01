package pirunner

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"os"
	"os/exec"
	"regexp"
	"sync"
	"time"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

const (
	maxFrameBytes = 2 << 20
	maxEventBytes = 1 << 20
	pipeTimeout   = 3 * time.Second
	cancelGrace   = 25 * time.Second
)

type runInput struct {
	WorkspaceID  string                  `json:"workspaceId"`
	SessionID    string                  `json:"sessionId"`
	RunID        string                  `json:"runId"`
	RequestKey   string                  `json:"requestKey"`
	Text         string                  `json:"text"`
	Version      platform.HarnessVersion `json:"version"`
	Box          platform.BoxConnection  `json:"box"`
	ContentRoot  string                  `json:"contentRoot"`
	StateDir     string                  `json:"stateDir"`
	RestoreLeaf  json.RawMessage         `json:"restoreLeaf,omitempty"`
	RecoveryNote string                  `json:"recoveryNote,omitempty"`
}

type commandFrame struct {
	Type  string    `json:"type"`
	Input *runInput `json:"input,omitempty"`
	ID    string    `json:"id,omitempty"`
	OK    *bool     `json:"ok,omitempty"`
}

type runEvent struct {
	Type    string          `json:"type"`
	Payload json.RawMessage `json:"payload"`
}

type workerFrame struct {
	Type      string             `json:"type"`
	Event     *runEvent          `json:"event"`
	Dispatch  *thread.Dispatch   `json:"dispatch"`
	Status    platform.RunStatus `json:"status"`
	Code      string             `json:"code"`
	Quiescent *bool              `json:"quiescent"`
	LeafID    json.RawMessage    `json:"leafId"`
}

type resultFrame struct {
	Status    platform.RunStatus
	Code      string
	Quiescent bool
	LeafID    *string
}

var outcomeCode = regexp.MustCompile(`^[A-Z0-9_]{0,80}$`)

func (f workerFrame) result() (*resultFrame, error) {
	bad := errors.New("invalid Pi worker result frame")
	if !f.Status.Terminal() || f.Quiescent == nil || !outcomeCode.MatchString(f.Code) {
		return nil, bad
	}
	terminal := &resultFrame{Status: f.Status, Code: f.Code, Quiescent: *f.Quiescent}
	if f.Status == platform.RunCompleted {
		if !terminal.Quiescent || len(f.LeafID) == 0 || json.Unmarshal(f.LeafID, &terminal.LeafID) != nil ||
			(terminal.LeafID != nil && platform.ValidateID(*terminal.LeafID) != nil) {
			return nil, bad
		}
	}
	return terminal, nil
}

type child struct {
	cmd           *exec.Cmd
	stdin, stdout *os.File
	writeMu       sync.Mutex
	exited        chan struct{}
	exitErr       error // written before exited closes
}

func startChild(cmd *exec.Cmd) (*child, error) {
	requests, stdin, err := os.Pipe()
	if err != nil {
		return nil, errors.New("could not open Pi worker request pipe")
	}
	defer requests.Close()
	stdout, responses, err := os.Pipe()
	if err != nil {
		stdin.Close()
		return nil, errors.New("could not open Pi worker response pipe")
	}
	defer responses.Close()

	// Assign the descriptors directly so Wait can run while stdout is drained.
	// Stderr stays on the null device because provider errors may carry secrets.
	cmd.Stdin, cmd.Stdout = requests, responses
	process := &child{cmd: cmd, stdin: stdin, stdout: stdout, exited: make(chan struct{})}
	if err := cmd.Start(); err != nil {
		process.closePipes()
		return nil, errors.New("could not start Pi worker process")
	}
	go func() {
		process.exitErr = cmd.Wait()
		close(process.exited)
	}()
	return process, nil
}

func (p *child) closePipes() {
	p.stdin.Close()
	p.stdout.Close()
}

func (p *child) send(frame commandFrame) error {
	p.writeMu.Lock()
	defer p.writeMu.Unlock()
	if p.stdin.SetWriteDeadline(time.Now().Add(pipeTimeout)) != nil || json.NewEncoder(p.stdin).Encode(frame) != nil {
		return errors.New("could not write Pi worker request")
	}
	return nil
}

func (p *child) waitFor(duration time.Duration) bool {
	timer := time.NewTimer(duration)
	defer timer.Stop()
	select {
	case <-p.exited:
		return true
	case <-timer.C:
		return false
	}
}

func (p *child) kill() {
	_ = p.cmd.Process.Kill()
	// Bound the wait even when the kernel cannot reap the child promptly.
	p.waitFor(pipeTimeout)
}

// watch sends cooperative cancellation and gives Pi time to stop and look up
// Box work. Closing stdout after exit also bounds a leaked pipe descriptor.
func (p *child) watch(ctx context.Context, readerDone <-chan struct{}) {
	select {
	case <-ctx.Done():
		if p.send(commandFrame{Type: "cancel"}) != nil || !p.waitFor(cancelGrace) {
			p.kill()
		}
	case <-p.exited:
	}
	timer := time.NewTimer(pipeTimeout)
	defer timer.Stop()
	select {
	case <-readerDone:
	case <-timer.C:
		p.stdout.Close()
	}
}

func (p *child) exchange(parent context.Context, hooks thread.Hooks) (*resultFrame, error) {
	ctx, cancel := context.WithCancel(parent)
	defer cancel()
	type outcome struct {
		result *resultFrame
		err    error
	}
	report := make(chan outcome, 1)
	readerDone := make(chan struct{})
	watchDone := make(chan struct{})
	go func() {
		defer close(readerDone)
		result, err := p.read(ctx, cancel, hooks)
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

func (p *child) read(ctx context.Context, cancel context.CancelFunc, hooks thread.Hooks) (*resultFrame, error) {
	scanner := bufio.NewScanner(p.stdout)
	scanner.Buffer(make([]byte, 4096), maxFrameBytes)
	var result *resultFrame
	var hookErr error
	for scanner.Scan() {
		var frame workerFrame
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
			if err := p.send(commandFrame{Type: "dispatch_ack", ID: dispatch.ID, OK: &allowed}); err != nil {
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
