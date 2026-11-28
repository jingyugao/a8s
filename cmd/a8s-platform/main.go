// Command a8s-platform serves the Pi Platform Connect API and diagnostics for
// loopback development. It does not configure production infrastructure.
package main

import (
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"log/slog"
	"net"
	"net/http"
	"os"
	"os/signal"
	"syscall"
	"time"

	"github.com/jingyugao/a8s/platform"
	"github.com/jingyugao/a8s/platform/platformconnect"
	"github.com/jingyugao/a8s/storage"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, os.Args[1:]); err != nil {
		slog.Error("a8s-platform stopped", "error", err)
		os.Exit(1)
	}
}

func run(ctx context.Context, args []string) error {
	flags := flag.NewFlagSet("a8s-platform", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:8091", "loopback HTTP development address")
	if err := flags.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return nil
		}
		return err
	}
	host, _, err := net.SplitHostPort(*listen)
	if flags.NArg() != 0 || err != nil || !net.ParseIP(host).IsLoopback() {
		return errors.New("-listen must use a loopback IP address and port")
	}
	handler, err := developmentHandler(new(storage.PlatformMemory))
	if err != nil {
		return err
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	slog.Info("loopback development only: PostgreSQL, package verification and workspace provisioning not configured", "listen", listener.Addr())
	srv := &http.Server{Handler: developmentLease(handler), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 30 * time.Second, IdleTimeout: 30 * time.Second,
		BaseContext: func(net.Listener) context.Context { return ctx }}
	done := make(chan error, 1)
	go func() { done <- srv.Serve(listener) }()
	select {
	case err := <-done:
		if !errors.Is(err, http.ErrServerClosed) {
			return err
		}
		return nil
	case <-ctx.Done():
		shutdown, cancel := context.WithTimeout(context.Background(), 5*time.Second)
		defer cancel()
		if err := srv.Shutdown(shutdown); err != nil {
			_ = srv.Close()
			return err
		}
		return nil
	}
}

// assemble is shared by development and integration tests. The host uses the
// returned service to schedule reconciliation independently of subscriptions.
func assemble(options platformconnect.Options) (*http.ServeMux, *platform.Service, error) {
	h, err := platformconnect.New(options)
	if err != nil {
		return nil, nil, err
	}
	mux := http.NewServeMux()
	h.Register(mux)
	return mux, h.Service(), nil
}

func developmentHandler(store *storage.PlatformMemory) (http.Handler, error) {
	cursorKey := make([]byte, 32)
	if _, err := rand.Read(cursorKey); err != nil {
		return nil, err
	}
	mux, _, err := assemble(platformconnect.Options{
		Store: store, CursorKey: cursorKey,
		// The listener is loopback-only; local callers are implicitly trusted.
		Authorize: func(context.Context, platformconnect.Authorization) error { return nil },
		Runtime: func(context.Context, platform.Workspace) (platform.Runtime, error) {
			return platform.Runtime{}, platform.ErrUnavailable
		},
	})
	if err != nil {
		return nil, err
	}
	mux.Handle("/", debugHandler(store))
	return mux, nil
}

// Bound idle streams too; a transport write timeout alone cannot do so.
func developmentLease(next http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		ctx, cancel := context.WithTimeout(r.Context(), 25*time.Second)
		defer cancel()
		next.ServeHTTP(w, r.WithContext(ctx))
	})
}

func debugHandler(store *storage.PlatformMemory) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { jsonResponse(w, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /debug/status", func(w http.ResponseWriter, _ *http.Request) {
		counts := store.Counts()
		jsonResponse(w, struct {
			Mode         string `json:"mode"`
			Postgres     string `json:"postgres"`
			Provisioning string `json:"provisioning"`
			Packages     string `json:"package_verification"`
			Agents       int    `json:"agents"`
			Workspaces   int    `json:"workspaces"`
			Sessions     int    `json:"sessions"`
			Runs         int    `json:"runs"`
		}{"loopback-memory-development", "not configured", "not configured", "not configured", counts.Agents, counts.Workspaces, counts.Sessions, counts.Runs})
	})
	return mux
}

func jsonResponse(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(body)
}
