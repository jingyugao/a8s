// Package harnesshttp implements the private Pi Harness HTTP protocol.
package harnesshttp

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"time"

	"github.com/jingyugao/a8s/platform"
)

const (
	defaultTimeout     = 10 * time.Second
	defaultMaxResponse = 4 << 20
	hardMaxResponse    = 32 << 20
)

type TokenSource func(context.Context) (string, error)

type Options struct {
	Token            TokenSource
	Transport        http.RoundTripper // optional trusted, non-replaying HTTP transport
	Timeout          time.Duration
	MaxResponseBytes int64
}

type Client struct {
	endpoint    string
	token       TokenSource
	http        *http.Client
	timeout     time.Duration
	maxResponse int64
}

var _ platform.Harness = (*Client)(nil)

func New(endpoint string, o Options) (*Client, error) {
	origin, err := platform.CanonicalEndpoint(endpoint)
	if err != nil {
		return nil, err
	}
	if o.Token == nil || o.Timeout < 0 || o.MaxResponseBytes < 0 || o.MaxResponseBytes > hardMaxResponse {
		return nil, platform.ErrInvalid
	}
	if o.Timeout == 0 {
		o.Timeout = defaultTimeout
	}
	if o.MaxResponseBytes == 0 {
		o.MaxResponseBytes = defaultMaxResponse
	}
	client := &http.Client{Transport: o.Transport, CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse }}
	return &Client{endpoint: origin, token: o.Token, http: client, timeout: o.Timeout, maxResponse: o.MaxResponseBytes}, nil
}

// HTTPError intentionally omits remote error messages, body, URL and token.
type HTTPError struct{ Status int }

func (e *HTTPError) Error() string { return fmt.Sprintf("Harness returned HTTP %d", e.Status) }

// These protocol errors are explicit pre-dispatch rejections. An unstructured
// 4xx from an intermediary is not evidence a mutation did not reach Harness.
func rejection(status int, body []byte) bool {
	var e struct {
		Error struct {
			Code string `json:"code"`
		} `json:"error"`
	}
	if json.Unmarshal(body, &e) != nil {
		return false
	}
	switch status {
	case 400:
		return e.Error.Code == "INVALID_ARGUMENT"
	case 401:
		return e.Error.Code == "UNAUTHENTICATED" || e.Error.Code == "UNAUTHORIZED"
	case 403:
		return e.Error.Code == "FORBIDDEN" || e.Error.Code == "PERMISSION_DENIED"
	case 404:
		return e.Error.Code == "NOT_FOUND"
	case 409:
		return e.Error.Code == "CONFLICT" || e.Error.Code == "ADMISSION_CLOSED"
	case 413:
		return e.Error.Code == "BODY_TOO_LARGE" || e.Error.Code == "PAYLOAD_TOO_LARGE" || e.Error.Code == "RESOURCE_EXHAUSTED"
	}
	return false
}

func (c *Client) call(ctx context.Context, method, path string, request, response any) error {
	ctx, cancel := context.WithTimeout(ctx, c.timeout)
	defer cancel()
	var body io.Reader
	if request != nil {
		raw, err := json.Marshal(request)
		if err != nil {
			return errors.Join(platform.ErrRejected, platform.ErrInvalid)
		}
		body = bytes.NewReader(raw)
	}
	token, err := c.token(ctx)
	if err != nil || !platform.ValidBearerToken(token) {
		return errors.Join(platform.ErrRejected, platform.ErrUnavailable)
	}
	req, err := http.NewRequestWithContext(ctx, method, c.endpoint+path, body)
	if err != nil {
		return errors.Join(platform.ErrRejected, platform.ErrInvalid)
	}
	if method == http.MethodPost {
		req.GetBody = nil // transport must not rebuild/replay a mutation body
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("Accept", "application/json")
	req.Header.Set("Authorization", "Bearer "+token)
	res, err := c.http.Do(req)
	outcome := platform.ErrUnavailable
	if method == http.MethodPost {
		outcome = platform.ErrOutcomeUnknown
	}
	if err != nil {
		if ctx.Err() != nil {
			return errors.Join(outcome, ctx.Err())
		}
		return outcome
	}
	defer res.Body.Close()
	b, err := io.ReadAll(io.LimitReader(res.Body, c.maxResponse+1))
	if err != nil || int64(len(b)) > c.maxResponse {
		if ctx.Err() != nil {
			return errors.Join(outcome, ctx.Err())
		}
		return fmt.Errorf("%w: unreadable or oversized Harness response", outcome)
	}
	if res.StatusCode < 200 || res.StatusCode >= 300 {
		if rejection(res.StatusCode, b) {
			outcome = platform.ErrRejected
			if method == http.MethodGet && res.StatusCode == 404 {
				outcome = platform.ErrNotFound
			}
		}
		return errors.Join(outcome, &HTTPError{Status: res.StatusCode})
	}
	if response != nil {
		if len(b) == 0 || bytes.Equal(bytes.TrimSpace(b), []byte("null")) || json.Unmarshal(b, response) != nil {
			return fmt.Errorf("%w: invalid Harness JSON receipt", outcome)
		}
	} else if len(b) != 0 && !json.Valid(b) {
		return fmt.Errorf("%w: invalid Harness JSON acknowledgement", outcome)
	}
	return nil
}

func (c *Client) BoxQuiescent(ctx context.Context, workspace string) (bool, error) {
	var out struct {
		WorkspaceID string `json:"workspaceId"`
		Quiescent   *bool  `json:"quiescent"`
	}
	q := url.Values{"workspaceId": {workspace}}
	if err := c.call(ctx, http.MethodGet, "/v1/workspaces/box-quiescence?"+q.Encode(), nil, &out); err != nil {
		return false, err
	}
	if out.WorkspaceID != workspace || out.Quiescent == nil {
		return false, platform.ErrUnavailable
	}
	return *out.Quiescent, nil
}

func (c *Client) Health(ctx context.Context) error {
	return c.call(ctx, http.MethodGet, "/healthz", nil, nil)
}

func (c *Client) Prepare(ctx context.Context, req platform.PrepareRequest) error {
	var out struct {
		WorkspaceID string `json:"workspaceId"`
		Status      string `json:"status"`
	}
	if err := c.call(ctx, http.MethodPost, "/v1/workspaces/prepare", req, &out); err != nil {
		return err
	}
	if out.WorkspaceID != req.WorkspaceID || out.Status != "ready" {
		return platform.ErrOutcomeUnknown
	}
	return nil
}

func (c *Client) SyncVersion(ctx context.Context, workspace string, version platform.HarnessVersion) error {
	in := struct {
		WorkspaceID string                  `json:"workspaceId"`
		Version     platform.HarnessVersion `json:"version"`
	}{workspace, version}
	var out struct {
		WorkspaceID    string `json:"workspaceId"`
		AgentVersionID string `json:"agentVersionId"`
		Status         string `json:"status"`
	}
	if err := c.call(ctx, http.MethodPost, "/v1/versions/sync", in, &out); err != nil {
		return err
	}
	if out.WorkspaceID != workspace || out.AgentVersionID != version.ID || out.Status != "available" {
		return platform.ErrOutcomeUnknown
	}
	return nil
}

func (c *Client) CreateSession(ctx context.Context, workspace, session string, version platform.HarnessVersion) error {
	in := struct {
		WorkspaceID string                  `json:"workspaceId"`
		SessionID   string                  `json:"sessionId"`
		Version     platform.HarnessVersion `json:"agentVersion"`
	}{workspace, session, version}
	var out struct {
		WorkspaceID    string `json:"workspaceId"`
		SessionID      string `json:"sessionId"`
		AgentVersionID string `json:"agentVersionId"`
	}
	if err := c.call(ctx, http.MethodPost, "/v1/sessions", in, &out); err != nil {
		return err
	}
	if out.WorkspaceID != workspace || out.SessionID != session || out.AgentVersionID != version.ID {
		return platform.ErrOutcomeUnknown
	}
	return nil
}

func (c *Client) StartRun(ctx context.Context, req platform.StartRunRequest) (platform.RunReceipt, error) {
	var out platform.RunReceipt
	err := c.call(ctx, http.MethodPost, "/v1/runs", req, &out)
	if err == nil && (out.ID != req.RunID || out.WorkspaceID != req.WorkspaceID || out.SessionID != req.SessionID || platform.ValidateID(out.AgentVersionID) != nil || !out.Status.Valid()) {
		err = platform.ErrOutcomeUnknown
	}
	return out, err
}

func runPath(id string) (string, error) {
	if err := platform.ValidateID(id); err != nil {
		return "", err
	}
	return "/v1/runs/" + url.PathEscape(id), nil
}

func (c *Client) GetRun(ctx context.Context, id string) (platform.RunReceipt, error) {
	var out platform.RunReceipt
	path, err := runPath(id)
	if err == nil {
		err = c.call(ctx, http.MethodGet, path, nil, &out)
	}
	if err == nil && (out.ID != id || !out.Status.Valid()) {
		err = platform.ErrUnavailable
	}
	return out, err
}

func (c *Client) CancelRun(ctx context.Context, id string) (platform.RunReceipt, error) {
	var out platform.RunReceipt
	path, err := runPath(id)
	if err == nil {
		err = c.call(ctx, http.MethodPost, path+"/cancel", struct{}{}, &out)
	}
	if err == nil && (out.ID != id || !out.Status.Valid()) {
		err = platform.ErrOutcomeUnknown
	}
	return out, err
}

func (c *Client) Events(ctx context.Context, workspace string, after uint64) ([]platform.HarnessEvent, error) {
	var out struct {
		Events []platform.HarnessEvent `json:"events"`
	}
	q := url.Values{"workspaceId": {workspace}, "after": {strconv.FormatUint(after, 10)}}
	err := c.call(ctx, http.MethodGet, "/v1/events?"+q.Encode(), nil, &out)
	if err == nil && out.Events == nil {
		err = fmt.Errorf("%w: Harness events response has no event array", platform.ErrUnavailable)
	}
	return out.Events, err
}

func (c *Client) Drain(ctx context.Context, workspace string) (bool, error) {
	in := struct {
		WorkspaceID string `json:"workspaceId"`
	}{workspace}
	var out struct {
		WorkspaceID string `json:"workspaceId"`
		Status      string `json:"status"`
	}
	if err := c.call(ctx, http.MethodPost, "/v1/workspaces/drain", in, &out); err != nil {
		return false, err
	}
	if out.WorkspaceID != workspace || out.Status != "drained" {
		return false, platform.ErrOutcomeUnknown
	}
	return true, nil
}
