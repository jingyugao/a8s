// Command a8s-platform-smoke serves one pre-provisioned Workspace for local
// cluster validation. It deliberately uses memory and fixed bindings; it is not
// a production provisioner or durable installation.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"path/filepath"
	"strconv"
	"syscall"
	"time"

	"github.com/jingyugao/a8s/agentpkg"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/cellboxlifecycle"
	"github.com/jingyugao/a8s/platform/harnesshttp"
	"github.com/jingyugao/a8s/platform/platformconnect"
	"github.com/jingyugao/a8s/storage"
	cellbox "github.com/jingyugao/cell-box/sdk/go"
)

type smokeConfig struct {
	listen, workspace, token                   string
	harnessURL, harnessToken, boxURL, boxToken string
	boxImage, contentRoot, sessionRoot         string
	packageRoot, packageRef, tenant, project   string
	boxIdleAfter                               time.Duration
	boxLifecycle                               *cellboxlifecycle.Lifecycle
	cellboxID, boxContentRoot                  string
}

func env(name, fallback string) string {
	if value := os.Getenv(name); value != "" {
		return value
	}
	return fallback
}

func configFromEnv(listen string) smokeConfig {
	return smokeConfig{
		listen: listen, workspace: env("A8S_SMOKE_WORKSPACE", "pi-smoke"), token: os.Getenv("A8S_TOKEN"),
		harnessURL: env("A8S_HARNESS_URL", "http://pi-smoke-harness:8080"), harnessToken: os.Getenv("A8S_HARNESS_TOKEN"),
		boxURL: env("A8S_BOX_URL", "http://pi-smoke-box:8091"), boxToken: os.Getenv("A8S_BOX_TOKEN"),
		boxImage: os.Getenv("A8S_SMOKE_BOX_IMAGE"), contentRoot: env("A8S_CONTENT_ROOT", "/content"),
		sessionRoot: env("A8S_SESSION_ROOT", "/state"), packageRoot: env("A8S_SMOKE_PACKAGES", "/opt/a8s/packages"),
		boxContentRoot: os.Getenv("A8S_BOX_CONTENT_ROOT"),
		packageRef:     env("A8S_SMOKE_PACKAGE_REF", "local/pi-smoke"), tenant: env("A8S_TENANT", "default"),
		project: env("A8S_PROJECT", "pi-smoke"),
	}
}

func (c smokeConfig) validate() error {
	if platform.ValidateID(c.workspace) != nil || !platform.ValidBearerToken(c.token) ||
		!platform.ValidBearerToken(c.harnessToken) || !platform.ValidBearerToken(c.boxToken) {
		return errors.New("valid workspace and bearer tokens are required")
	}
	if (platform.Scope{TenantID: c.tenant, ProjectID: c.project}).Validate() != nil || c.boxImage == "" {
		return errors.New("valid scope and smoke Box image are required")
	}
	if p := c.boxContentRoot; p != "" && (!filepath.IsAbs(p) || filepath.Clean(p) != p || p == "/") {
		return errors.New("A8S_BOX_CONTENT_ROOT must be a clean absolute path other than /")
	}
	for _, path := range []string{c.contentRoot, c.sessionRoot, c.packageRoot} {
		if !filepath.IsAbs(path) {
			return errors.New("smoke roots must be absolute")
		}
	}
	return nil
}

func (c smokeConfig) scope() platform.Scope {
	return platform.Scope{TenantID: c.tenant, ProjectID: c.project}
}

func (c smokeConfig) bindings() platformconnect.Reservation {
	return platformconnect.Reservation{
		Harness: platform.Binding{ID: "harness-" + c.workspace, Endpoint: c.harnessURL, Epoch: 1},
		Box:     platform.Binding{ID: c.boxID(), Endpoint: c.boxURL, Epoch: 1},
	}
}

func (c smokeConfig) boxID() string {
	if c.cellboxID != "" {
		return c.cellboxID
	}
	return "box-" + c.workspace
}

// Opt in only for a separately provisioned Cellbox, never the default smoke Pod.
func (c *smokeConfig) configureIdleBox() error {
	raw := os.Getenv("A8S_BOX_IDLE_AFTER")
	if raw == "" {
		raw = "0s"
	}
	delay, err := time.ParseDuration(raw)
	if err != nil || delay < 0 {
		return errors.New("A8S_BOX_IDLE_AFTER must be a nonnegative Go duration")
	}
	id := os.Getenv("A8S_CELLBOX_ID")
	if delay == 0 && id == "" {
		return nil
	}
	if os.Getenv("CELLBOX_API_URL") == "" || os.Getenv("CELLBOX_CLIENT_ID") == "" || os.Getenv("A8S_BOX_URL") == "" {
		return errors.New("idle suspension requires Cellbox API URL, client ID and an explicit private Box URL")
	}
	port, err := strconv.Atoi(env("A8S_CELLBOX_WAIT_PORT", "8091"))
	if err != nil {
		return errors.New("invalid Cellbox readiness port")
	}
	client, err := cellbox.NewClient(cellbox.Config{})
	if err != nil {
		return err
	}
	lifecycle, err := cellboxlifecycle.New(client, id, os.Getenv("A8S_CELLBOX_OWNER_KEY"), c.workspace, c.boxURL, c.boxToken, port)
	if err != nil {
		return err
	}
	c.boxIdleAfter, c.boxLifecycle, c.cellboxID = delay, lifecycle, id
	return nil
}

func (c smokeConfig) reserve(ctx context.Context, req platformconnect.ReservationRequest) (platformconnect.Reservation, error) {
	if req.Workspace != (platform.Key{Scope: c.scope(), ID: c.workspace}) || req.SelectedVersion.Sandbox.ServiceKind != platform.ServiceKindPod || req.SelectedVersion.Sandbox.Image != c.boxImage {
		return platformconnect.Reservation{}, platform.ErrNotReady
	}
	if c.boxLifecycle != nil {
		if err := c.boxLifecycle.VerifyAwake(ctx); err != nil {
			return platformconnect.Reservation{}, err
		}
	}
	return c.bindings(), nil
}

func normalizeMaterialized(root string) error {
	return filepath.WalkDir(root, func(path string, entry os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		info, err := entry.Info()
		if err != nil || info.Mode()&os.ModeSymlink != 0 {
			return errors.New("invalid materialized entry")
		}
		if info.IsDir() {
			return os.Chmod(path, 0555)
		}
		if !info.Mode().IsRegular() {
			return errors.New("invalid materialized file")
		}
		mode := os.FileMode(0444)
		if info.Mode().Perm()&0111 != 0 {
			mode = 0555
		}
		return os.Chmod(path, mode)
	})
}

type packageSet struct{ root, reference, contentRoot string }

func (p packageSet) verify(ctx context.Context, identity platformconnect.PackageIdentity) (platform.SandboxSpec, error) {
	if identity.PackageRef != p.reference {
		return platform.SandboxSpec{}, platform.ErrNotFound
	}
	if err := os.MkdirAll(filepath.Join(p.contentRoot, "versions"), 0755); err != nil {
		return platform.SandboxSpec{}, platform.ErrUnavailable
	}
	entries, err := os.ReadDir(p.root)
	if err != nil {
		return platform.SandboxSpec{}, platform.ErrUnavailable
	}
	for _, entry := range entries {
		if !entry.IsDir() {
			continue
		}
		layout := filepath.Join(p.root, entry.Name())
		pkg, err := agentpkg.InspectLayout(ctx, layout, identity.PackageDigest)
		if err != nil || pkg.Digest != identity.PackageDigest || pkg.ManifestDigest != identity.ManifestDigest {
			continue
		}
		destination := filepath.Join(p.contentRoot, "versions", pkg.ManifestDigest)
		if info, statErr := os.Lstat(destination); statErr == nil {
			if !info.IsDir() || info.Mode()&os.ModeSymlink != 0 {
				return platform.SandboxSpec{}, platform.ErrConflict
			}
		} else if errors.Is(statErr, os.ErrNotExist) {
			if _, err := agentpkg.MaterializeLayout(ctx, layout, pkg.Digest, destination); err != nil {
				return platform.SandboxSpec{}, platform.ErrUnavailable
			}
		} else {
			return platform.SandboxSpec{}, platform.ErrUnavailable
		}
		// Some test CSI/fsGroup combinations add group-write/setgid bits after
		// materialization. Normalize the trusted smoke content before Box checks it.
		if err := normalizeMaterialized(destination); err != nil {
			return platform.SandboxSpec{}, platform.ErrUnavailable
		}
		s := pkg.Manifest.SandboxSpec
		return platform.SandboxSpec{ServiceKind: s.ServiceKind, Image: s.Image, Resources: s.Resources}, nil
	}
	return platform.SandboxSpec{}, platform.ErrNotFound
}

func assembleSmoke(c smokeConfig) (http.Handler, *platform.Service, error) {
	if err := c.validate(); err != nil {
		return nil, nil, err
	}
	bindings := c.bindings()
	harness, err := harnesshttp.New(bindings.Harness.Endpoint, harnesshttp.Options{Token: func(context.Context) (string, error) {
		return c.harnessToken, nil
	}})
	if err != nil {
		return nil, nil, err
	}
	store := new(storage.PlatformMemory)
	workspaceKey := platform.Key{Scope: c.scope(), ID: c.workspace}
	packages := packageSet{root: c.packageRoot, reference: c.packageRef, contentRoot: c.contentRoot}
	cursorKey := sha256.Sum256([]byte("a8s-pi-smoke-cursor-v1\x00" + c.token))
	timeout := 20 * time.Second
	if c.boxLifecycle != nil {
		timeout = 90 * time.Second
	}
	handler, err := platformconnect.New(platformconnect.Options{
		Store: store, CursorKey: cursorKey[:], CallTimeout: timeout,
		Authorize: func(_ context.Context, auth platformconnect.Authorization) error {
			if auth.Scope != c.scope() {
				return errors.New("wrong smoke scope")
			}
			return nil
		},
		VerifyPackage: packages.verify, ReserveBindings: c.reserve,
		Runtime: func(_ context.Context, w platform.Workspace) (platform.Runtime, error) {
			if w.Key != workspaceKey || w.Harness != bindings.Harness || w.Box != bindings.Box {
				return platform.Runtime{}, platform.ErrUnavailable
			}
			agent, err := store.LoadAgent(context.Background(), platform.Key{Scope: w.Scope, ID: w.AgentID})
			if err != nil {
				return platform.Runtime{}, err
			}
			boxVersion, ok := agent.Versions[w.BoxVersionID]
			if !ok || boxVersion.Sandbox.Image != c.boxImage || boxVersion.Sandbox.ServiceKind != platform.ServiceKindPod {
				return platform.Runtime{}, platform.ErrNotReady
			}
			runtime := platform.Runtime{Harness: harness, BoxToken: c.boxToken, BoxContentRoot: c.boxContentRoot, ContentRoot: c.contentRoot, SessionRoot: c.sessionRoot}
			if c.boxLifecycle != nil {
				runtime.BoxLifecycle = c.boxLifecycle
			}
			return runtime, nil
		},
		DefaultWorkspace: func(ctx context.Context, agent platform.Key) (string, error) {
			state, err := store.LoadWorkspace(ctx, workspaceKey)
			if errors.Is(err, platform.ErrNotFound) {
				return "", nil
			}
			if err != nil || state.Workspace.AgentID != agent.ID {
				return "", err
			}
			return c.workspace, nil
		},
		ListScopeWorkspaces: func(ctx context.Context, scope platform.Scope) ([]platform.Key, error) {
			if scope != c.scope() {
				return nil, nil
			}
			if _, err := store.LoadWorkspace(ctx, workspaceKey); errors.Is(err, platform.ErrNotFound) {
				return nil, nil
			} else if err != nil {
				return nil, err
			}
			return []platform.Key{workspaceKey}, nil
		},
	})
	if err != nil {
		return nil, nil, err
	}
	mux := http.NewServeMux()
	handler.Register(mux)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"status":"ok"}`))
	})
	authenticated := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/healthz" {
			mux.ServeHTTP(w, r)
			return
		}
		expected := "Bearer " + c.token
		if subtle.ConstantTimeCompare([]byte(r.Header.Get("Authorization")), []byte(expected)) != 1 {
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		mux.ServeHTTP(w, r)
	})
	return authenticated, handler.Service(), nil
}

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	listen := flag.String("listen", "0.0.0.0:8092", "smoke API listen address")
	flag.Parse()
	config := configFromEnv(*listen)
	if err := config.configureIdleBox(); err != nil {
		slog.Error("invalid idle Box configuration", "error", err)
		os.Exit(1)
	}
	handler, service, err := assembleSmoke(config)
	if err != nil {
		slog.Error("invalid smoke configuration")
		os.Exit(1)
	}
	listener, err := net.Listen("tcp", config.listen)
	if err != nil {
		slog.Error("smoke listen failed")
		os.Exit(1)
	}
	go func() {
		ticker := time.NewTicker(250 * time.Millisecond)
		defer ticker.Stop()
		key := platform.Key{Scope: config.scope(), ID: config.workspace}
		for {
			select {
			case <-ctx.Done():
				return
			case <-ticker.C:
				if _, err := service.GetWorkspace(ctx, key); err == nil {
					_ = service.ReconcileExecution(ctx, key)
					_, _ = service.ReconcilePendingVersion(ctx, key)
				}
			}
		}
	}()
	if config.boxIdleAfter > 0 {
		go func() {
			ticker := time.NewTicker(min(config.boxIdleAfter, 5*time.Second))
			defer ticker.Stop()
			key := platform.Key{Scope: config.scope(), ID: config.workspace}
			for {
				select {
				case <-ctx.Done():
					return
				case <-ticker.C:
					if err := service.ReconcileIdleBox(ctx, key, config.boxIdleAfter); err != nil && !errors.Is(err, platform.ErrNotFound) && ctx.Err() == nil {
						slog.Warn("idle Box reconciliation did not complete", "workspace", key.ID, "error", err)
					}
				}
			}
		}()
	}
	server := &http.Server{Handler: handler, ReadHeaderTimeout: 5 * time.Second, IdleTimeout: time.Minute}
	go func() {
		<-ctx.Done()
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		_ = server.Shutdown(shutdown)
	}()
	slog.Info("a8s fixed-binding smoke API listening; memory only", "address", listener.Addr(), "workspace", config.workspace)
	if err := server.Serve(listener); err != nil && !errors.Is(err, http.ErrServerClosed) {
		slog.Error("smoke API stopped")
		os.Exit(1)
	}
}
