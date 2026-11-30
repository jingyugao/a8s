// Package cellboxlifecycle adapts same-node Cellbox checkpoint/restore to a
// pre-provisioned a8s Box. It never creates or replaces a binding.
package cellboxlifecycle

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"time"

	"github.com/jingyugao/a8s/platform"
	cellbox "github.com/jingyugao/cell-box/sdk/go"
)

type Lifecycle struct {
	client                                *cellbox.Client
	id, owner, workspace, endpoint, token string
	port                                  int
	http                                  *http.Client
}

var _ platform.BoxLifecycle = (*Lifecycle)(nil)

// New pins the operator-owned Box ID, owner key and stable, private Box API
// origin. The endpoint must route only to that Box, never to a replacement.
// Cellbox generation fences lifecycle commands, not a8s binding epochs.
func New(client *cellbox.Client, id, owner, workspace, endpoint, token string, port int) (*Lifecycle, error) {
	origin, err := platform.CanonicalEndpoint(endpoint)
	if err != nil || client == nil || platform.ValidateID(id) != nil || platform.ValidateID(workspace) != nil || owner == "" || len(owner) > 256 ||
		!platform.ValidBearerToken(token) || port < 1 || port > 65535 || port == 40000 {
		return nil, platform.ErrInvalid
	}
	return &Lifecycle{client: client, id: id, owner: owner, workspace: workspace, endpoint: origin, token: token, port: port,
		http: &http.Client{Timeout: 2 * time.Second, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}}, nil
}

func (l *Lifecycle) observed(ctx context.Context) (*cellbox.Sandbox, *cellbox.SandboxInfo, error) {
	handle, err := l.client.Connect(ctx, l.id)
	if err != nil {
		return nil, nil, platform.ErrUnavailable
	}
	info, err := handle.Info(ctx)
	if err != nil || info.ID != l.id || info.OwnerKey != l.owner || info.Generation == 0 || info.Generation != handle.Generation ||
		info.Capabilities.Suspend != "same-node-checkpoint" || info.HTTPService != nil {
		return nil, nil, platform.ErrNotReady
	}
	return handle, info, nil
}

// VerifyAwake is a read-only precondition for binding an existing Box.
func (l *Lifecycle) VerifyAwake(ctx context.Context) error {
	_, info, err := l.observed(ctx)
	if err != nil || info.Phase != "running" || info.OperationID != "" || !l.healthy(ctx) {
		return platform.ErrNotReady
	}
	return nil
}

func (l *Lifecycle) Suspend(ctx context.Context) error {
	handle, info, err := l.observed(ctx)
	if err != nil {
		// We could not verify the current runtime. Fail closed rather than
		// reopen admission against a potentially externally stopped Box.
		return err
	}
	if info.Phase != "running" || info.OperationID != "" || !l.healthy(ctx) {
		return platform.ErrNotReady
	}
	if err := handle.Suspend(ctx); err != nil {
		var op *cellbox.OperationError
		if errors.As(err, &op) && (op.Operation.Status == "failed" || op.Operation.Status == "cancelled") {
			_, current, probeErr := l.observed(ctx)
			if probeErr == nil && current.Phase == "running" && current.Generation == info.Generation && l.healthy(ctx) {
				return platform.ErrRejected
			}
		}
		return platform.ErrOutcomeUnknown
	}
	_, current, err := l.observed(ctx)
	if err != nil || current.Phase != "suspended" || current.OperationID != "" || current.Generation != info.Generation {
		return platform.ErrOutcomeUnknown
	}
	return nil
}

func (l *Lifecycle) EnsureRunning(ctx context.Context) error {
	handle, info, err := l.observed(ctx)
	if err != nil || info.Phase != "suspended" || info.OperationID != "" {
		return platform.ErrOutcomeUnknown
	}
	resumed, err := handle.Resume(ctx, cellbox.ResumeOptions{WaitPorts: []int{l.port}})
	if err != nil || resumed.Generation <= info.Generation {
		return platform.ErrOutcomeUnknown
	}
	current, err := resumed.Info(ctx)
	if err != nil || current.ID != l.id || current.OwnerKey != l.owner || current.Phase != "running" || current.Generation != resumed.Generation || current.OperationID != "" {
		return platform.ErrOutcomeUnknown
	}
	// Runtime readiness is not application readiness, and the stable Service
	// may lag Cellbox. Retry only the read-only health observation.
	timer := time.NewTicker(200 * time.Millisecond)
	defer timer.Stop()
	for {
		if l.healthy(ctx) {
			return nil
		}
		select {
		case <-ctx.Done():
			return platform.ErrOutcomeUnknown
		case <-timer.C:
		}
	}
}

func (l *Lifecycle) healthy(ctx context.Context) bool {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, l.endpoint+"/healthz", nil)
	if err != nil {
		return false
	}
	req.Header.Set("Authorization", "Bearer "+l.token)
	resp, err := l.http.Do(req)
	if err != nil {
		return false
	}
	defer resp.Body.Close()
	var status struct {
		Healthy     bool   `json:"healthy"`
		WorkspaceID string `json:"workspaceId"`
	}
	return resp.StatusCode == http.StatusOK && json.NewDecoder(io.LimitReader(resp.Body, 1024)).Decode(&status) == nil && status.Healthy && status.WorkspaceID == l.workspace
}
