// Command a8s-pi-durable serves and executes Pi Threads for one provisioned Workspace.
package main

import (
	"context"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"flag"
	"io"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"connectrpc.com/connect"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/platformconnect"
	"github.com/jingyugao/a8s/platform/thread"
	"github.com/jingyugao/a8s/platform/thread/pirunner"
	"github.com/jingyugao/a8s/storage"
	"golang.org/x/sync/errgroup"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("a8s-pi-durable stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("a8s-pi-durable", flag.ContinueOnError)
	flags.SetOutput(io.Discard)
	role := flags.String("role", "both", "both, gateway, worker, register or confirm-isolation")
	listen := flags.String("listen", "127.0.0.1:8096", "gateway HTTP listen address")
	if err := flags.Parse(args); errors.Is(err, flag.ErrHelp) {
		flags.SetOutput(os.Stderr)
		flags.PrintDefaults()
		return nil
	} else if err != nil || flags.NArg() != 0 {
		return errors.New("invalid command arguments; use -help")
	}
	cfg, err := readConfig(*role, *listen, os.Getenv)
	if err != nil {
		return err
	}
	if cfg.role == "register" || cfg.workers() {
		preparation, cancel := context.WithTimeout(ctx, 45*time.Second)
		cfg.version, err = loadVersion(preparation, cfg)
		if err == nil {
			err = verifyBox(preparation, cfg)
		}
		cancel()
		if err != nil {
			return err
		}
	}

	poolCfg, err := pgxpool.ParseConfig(cfg.dsn)
	if err != nil {
		return errors.New("invalid A8S_PI_DATABASE_URL")
	}
	poolCfg.ConnConfig.ConnectTimeout = 5 * time.Second
	pool, err := pgxpool.NewWithConfig(ctx, poolCfg)
	if err != nil {
		return errors.New("cannot initialize PostgreSQL pool")
	}
	defer pool.Close()
	store, err := storage.NewPIThreads(pool)
	if err != nil {
		return err
	}
	startup, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()
	if err := store.CheckSchema(startup); err != nil {
		return errors.New("Pi Thread schema unavailable; apply the documented schema before startup")
	}
	switch cfg.role {
	case "register":
		if err := store.Register(startup, thread.Registration{
			Workspace: platform.Workspace{Key: cfg.workspace, AgentID: cfg.version.Agent.ID, AvailableVersionID: cfg.version.ID, Box: cfg.boxBinding()},
			Version:   cfg.version,
		}); err != nil {
			if errors.Is(err, platform.ErrConflict) {
				return errors.New("existing Pi Workspace registration conflicts with the configured version or Box")
			}
			return errors.New("could not register Pi Workspace")
		}
		slog.Info("Pi Workspace registered", "workspace_id", cfg.workspace.ID)
		return nil
	case "confirm-isolation":
		if err := store.ConfirmIsolation(startup, cfg.workspace, cfg.runID, cfg.evidence); err != nil {
			return errors.New("could not confirm isolation for the specified Pi Run")
		}
		slog.Info("Pi Workspace isolation confirmed", "workspace_id", cfg.workspace.ID, "run_id", cfg.runID)
		return nil
	}

	workspace, err := store.Workspace(startup, cfg.workspace)
	if err != nil {
		return errors.New("could not load the configured Pi Workspace registration")
	}
	var worker *thread.Worker
	if cfg.workers() {
		if workspace.AgentID != cfg.version.Agent.ID || workspace.AvailableVersionID != cfg.version.ID || workspace.Box != cfg.boxBinding() {
			return errors.New("worker version or Box does not match the registered Workspace")
		}
		runner, err := pirunner.New(pirunner.Config{
			Node: cfg.node, Script: cfg.script, StateRoot: cfg.stateRoot, Resolve: cfg.resolve,
		})
		if err != nil {
			return err
		}
		worker, err = thread.NewWorker(store, runner, cfg.worker)
		if err != nil {
			return errors.New("invalid Pi Worker timing configuration")
		}
	}
	group, active := errgroup.WithContext(ctx)
	if cfg.gateway() {
		handler, err := gateway(cfg, store)
		if err != nil {
			return err
		}
		listener, err := net.Listen("tcp", cfg.listen)
		if err != nil {
			return errors.New("cannot listen on the configured gateway address")
		}
		slog.Info("Pi gateway listening", "listen", listener.Addr(), "workspace_id", cfg.workspace.ID)
		group.Go(func() error { return serveGateway(active, listener, handler) })
	}
	if worker != nil {
		slog.Info("Pi Worker started", "worker_id", cfg.worker.ID, "workspace_id", cfg.workspace.ID)
		group.Go(func() error { return worker.Serve(active) })
	}
	if err := group.Wait(); !errors.Is(err, context.Canceled) {
		return err
	}
	return nil
}

func verifyBox(ctx context.Context, cfg config) error {
	unavailable := errors.New("Box did not confirm the configured Workspace identity")
	transport := http.DefaultTransport.(*http.Transport).Clone()
	transport.Proxy = nil
	defer transport.CloseIdleConnections()
	client := &http.Client{
		Transport: transport, Timeout: 5 * time.Second,
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, cfg.box.Endpoint+"/healthz", nil)
	if err != nil {
		return unavailable
	}
	req.Header.Set("Authorization", "Bearer "+cfg.box.Token)
	resp, err := client.Do(req)
	if err != nil {
		return unavailable
	}
	defer resp.Body.Close()
	var health struct {
		Healthy     bool   `json:"healthy"`
		WorkspaceID string `json:"workspaceId"`
	}
	body, err := io.ReadAll(io.LimitReader(resp.Body, 4097))
	if err != nil || len(body) > 4096 || resp.StatusCode != http.StatusOK || json.Unmarshal(body, &health) != nil ||
		!health.Healthy || health.WorkspaceID != cfg.workspace.ID {
		return unavailable
	}
	return nil
}

func (cfg config) resolve(_ context.Context, claim thread.Claim) (pirunner.Runtime, error) {
	v := claim.Version
	if claim.Run.Workspace != cfg.workspace || claim.Run.Box != cfg.boxBinding() ||
		v.ID != cfg.version.ID || v.Agent != cfg.version.Agent || v.PackageRef != cfg.version.PackageRef ||
		v.PackageDigest != cfg.version.PackageDigest || v.ManifestDigest != cfg.version.ManifestDigest {
		return pirunner.Runtime{}, platform.ErrNotReady
	}
	return pirunner.Runtime{Box: cfg.box, ContentRoot: cfg.contentRoot}, nil
}

func gateway(cfg config, backend platformconnect.DurableThreads) (http.Handler, error) {
	handler, err := platformconnect.NewThreads(platformconnect.ThreadOptions{
		Backend: backend, Workspace: cfg.workspace, CursorKey: cfg.cursorKey, Authorize: bearerAuthorizer(cfg.gatewayToken),
	})
	if err != nil {
		return nil, err
	}
	mux := http.NewServeMux()
	handler.Register(mux)
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Cache-Control", "no-store")
		w.WriteHeader(http.StatusNoContent)
	})
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 55*time.Second)
		defer cancel()
		mux.ServeHTTP(w, r.WithContext(ctx))
	}), nil
}

func bearerAuthorizer(token string) platformconnect.Authorizer {
	key := sha256.Sum256([]byte(token))
	return func(_ context.Context, auth platformconnect.Authorization) error {
		values := auth.Header.Values("Authorization")
		if len(values) == 1 {
			scheme, secret, present := strings.Cut(values[0], " ")
			got := sha256.Sum256([]byte(secret))
			if present && strings.EqualFold(scheme, "Bearer") && subtle.ConstantTimeCompare(key[:], got[:]) == 1 {
				return nil
			}
		}
		return connect.NewError(connect.CodeUnauthenticated, errors.New("bearer authentication required"))
	}
}

func serveGateway(ctx context.Context, listener net.Listener, handler http.Handler) error {
	srv := &http.Server{
		Handler: handler, ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 12 * time.Second,
		WriteTimeout: 65 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 32 << 10,
		BaseContext: func(net.Listener) context.Context { return ctx },
	}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		if err != nil && !errors.Is(err, http.ErrServerClosed) {
			return errors.New("Pi gateway stopped serving requests")
		}
		return nil
	case <-ctx.Done():
		stop, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(stop); err != nil {
			_ = srv.Close()
		}
		return nil
	}
}
