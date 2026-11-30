package main

import (
	"encoding/hex"
	"errors"
	"fmt"
	"net"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/thread"
)

type config struct {
	role, listen, dsn                            string
	workspace                                    platform.Key
	version                                      platform.AgentVersion
	box                                          platform.BoxConnection
	gatewayToken                                 string
	cursorKey                                    []byte
	layout, contentRoot, stateRoot, node, script string
	runID, evidence                              string
	worker                                       thread.Config
}

func (c config) gateway() bool { return c.role == "gateway" || c.role == "both" }
func (c config) workers() bool { return c.role == "worker" || c.role == "both" }

func readConfig(role, listen string, env func(string) string) (config, error) {
	var c config
	switch role {
	case "both", "gateway", "worker", "register", "confirm-isolation":
	default:
		return c, errors.New("role must be both, gateway, worker, register or confirm-isolation")
	}
	c.role, c.listen, c.dsn = role, listen, env("A8S_PI_DATABASE_URL")
	if strings.TrimSpace(c.dsn) == "" {
		return c, errors.New("A8S_PI_DATABASE_URL is required")
	}
	c.workspace = platform.Key{
		Scope: platform.Scope{TenantID: env("A8S_TENANT"), ProjectID: env("A8S_PROJECT")},
		ID:    env("A8S_PI_WORKSPACE_ID"),
	}
	if c.workspace.Validate() != nil {
		return c, errors.New("A8S_TENANT, A8S_PROJECT and A8S_PI_WORKSPACE_ID must be valid IDs")
	}
	if role == "confirm-isolation" {
		c.runID = env("A8S_PI_RUN_ID")
		c.evidence = strings.TrimSpace(env("A8S_PI_ISOLATION_EVIDENCE"))
		if platform.ValidateID(c.runID) != nil || c.evidence == "" || len(c.evidence) > 4096 || !utf8.ValidString(c.evidence) || strings.ContainsRune(c.evidence, 0) {
			return c, errors.New("A8S_PI_RUN_ID and a short A8S_PI_ISOLATION_EVIDENCE are required")
		}
	}
	if c.gateway() {
		if _, _, err := net.SplitHostPort(c.listen); err != nil {
			return c, errors.New("listen address must include a port")
		}
		c.gatewayToken = env("A8S_PI_GATEWAY_TOKEN")
		if !platform.ValidBearerToken(c.gatewayToken) {
			return c, errors.New("A8S_PI_GATEWAY_TOKEN must be a valid bearer credential")
		}
		var err error
		c.cursorKey, err = hex.DecodeString(env("A8S_PI_CURSOR_KEY"))
		if err != nil || len(c.cursorKey) != 32 {
			return c, errors.New("A8S_PI_CURSOR_KEY must be a 32-byte hex-encoded signing key")
		}
	}
	if role == "register" || c.workers() {
		c.version = platform.AgentVersion{
			Agent: platform.Key{Scope: c.workspace.Scope, ID: env("A8S_PI_AGENT_ID")},
			ID:    env("A8S_PI_AGENT_VERSION_ID"), PackageRef: env("A8S_PI_PACKAGE_REF"),
			PackageDigest: env("A8S_PI_PACKAGE_DIGEST"), ManifestDigest: env("A8S_PI_MANIFEST_DIGEST"),
		}
		if c.version.Agent.Validate() != nil || platform.ValidateID(c.version.ID) != nil {
			return c, errors.New("A8S_PI_AGENT_ID and A8S_PI_AGENT_VERSION_ID must be valid IDs")
		}
		if platform.ValidatePackageIdentity(c.version.PackageRef, c.version.PackageDigest, c.version.ManifestDigest) != nil {
			return c, errors.New("A8S_PI_PACKAGE_REF and the pinned package and manifest digests are required")
		}
		c.layout = env("A8S_PI_PACKAGE_LAYOUT")
		if !absolutePath(c.layout) {
			return c, errors.New("A8S_PI_PACKAGE_LAYOUT must be an absolute local OCI layout path")
		}
		endpoint, err := platform.CanonicalEndpoint(env("A8S_BOX_URL"))
		c.box = platform.BoxConnection{Endpoint: endpoint, ID: env("A8S_BOX_ID"), Token: env("A8S_BOX_TOKEN"), Epoch: 1, ContentRoot: env("A8S_BOX_CONTENT_ROOT")}
		if err != nil || platform.ValidateID(c.box.ID) != nil || !platform.ValidBearerToken(c.box.Token) {
			return c, errors.New("A8S_BOX_URL, A8S_BOX_ID and A8S_BOX_TOKEN must identify an authenticated Box")
		}
		if c.box.ContentRoot != "" && !absolutePath(c.box.ContentRoot) {
			return c, errors.New("A8S_BOX_CONTENT_ROOT must be an absolute path")
		}
	}
	if c.workers() {
		c.worker.Workspace, c.worker.ID = c.workspace, env("A8S_PI_WORKER_ID")
		if platform.ValidateID(c.worker.ID) != nil {
			return c, errors.New("A8S_PI_WORKER_ID must be a valid worker ID")
		}
		for _, setting := range []struct {
			name string
			dest *time.Duration
		}{
			{"A8S_PI_HEARTBEAT", &c.worker.Heartbeat},
			{"A8S_PI_LEASE", &c.worker.Lease},
			{"A8S_PI_RUN_TIMEOUT", &c.worker.RunTimeout},
			{"A8S_PI_POLL_INTERVAL", &c.worker.PollInterval},
		} {
			if raw := env(setting.name); raw != "" {
				d, err := time.ParseDuration(raw)
				if err != nil || d < time.Millisecond {
					return c, fmt.Errorf("%s must be a duration of at least 1ms", setting.name)
				}
				*setting.dest = d
			}
		}
		c.contentRoot, c.stateRoot = env("A8S_PI_CONTENT_ROOT"), env("A8S_PI_STATE_ROOT")
		if !absolutePath(c.contentRoot) || !absolutePath(c.stateRoot) {
			return c, errors.New("A8S_PI_CONTENT_ROOT and A8S_PI_STATE_ROOT must be absolute paths")
		}
		c.node, c.script = env("A8S_PI_NODE"), env("A8S_PI_SCRIPT")
		if !absolutePath(c.script) {
			return c, errors.New("A8S_PI_SCRIPT must be the absolute path to the built Pi worker entry")
		}
		if env("A8S_MODEL_PROVIDER") == "" || env("A8S_MODEL_ID") == "" || !platform.ValidBearerToken(env("A8S_MODEL_API_KEY")) {
			return c, errors.New("A8S_MODEL_PROVIDER, A8S_MODEL_ID and A8S_MODEL_API_KEY are required for a worker")
		}
		if path := env("A8S_MODELS_PATH"); path != "" && !absolutePath(path) {
			return c, errors.New("A8S_MODELS_PATH must be an absolute path")
		}
	}
	return c, nil
}

func absolutePath(path string) bool {
	return filepath.IsAbs(path) && filepath.Clean(path) == path
}

func (c config) boxBinding() platform.Binding {
	return platform.Binding{ID: c.box.ID, Endpoint: c.box.Endpoint, Epoch: c.box.Epoch}
}
