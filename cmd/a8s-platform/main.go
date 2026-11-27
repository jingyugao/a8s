// Command a8s-platform serves local diagnostics for the Pi Platform core.
// Public Connect handlers, runtime provisioning and a durable store are composed
// separately. Do not use this development process as a public API server.
package main

import (
	"context"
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
	listen := flags.String("listen", "127.0.0.1:8091", "loopback HTTP debug address")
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
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	srv := &http.Server{Handler: debugHandler(new(storage.PlatformMemory)), ReadHeaderTimeout: 5 * time.Second, ReadTimeout: 10 * time.Second, WriteTimeout: 10 * time.Second, IdleTimeout: 30 * time.Second}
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

func debugHandler(store *storage.PlatformMemory) http.Handler {
	mux := http.NewServeMux()
	mux.HandleFunc("GET /healthz", func(w http.ResponseWriter, _ *http.Request) { jsonResponse(w, map[string]string{"status": "ok"}) })
	mux.HandleFunc("GET /debug/status", func(w http.ResponseWriter, _ *http.Request) {
		counts := store.Counts()
		jsonResponse(w, struct {
			Mode       string `json:"mode"`
			Agents     int    `json:"agents"`
			Workspaces int    `json:"workspaces"`
			Sessions   int    `json:"sessions"`
			Runs       int    `json:"runs"`
		}{"memory-debug-only", counts.Agents, counts.Workspaces, counts.Sessions, counts.Runs})
	})
	return mux
}

func jsonResponse(w http.ResponseWriter, body any) {
	w.Header().Set("Content-Type", "application/json")
	w.Header().Set("Cache-Control", "no-store")
	_ = json.NewEncoder(w).Encode(body)
}
