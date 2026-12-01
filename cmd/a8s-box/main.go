//go:build linux

package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"net"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"syscall"
	"time"

	"github.com/jingyugao/a8s/box"
)

func main() {
	if err := run(os.Args[1:]); err != nil && !errors.Is(err, flag.ErrHelp) {
		fmt.Fprintln(os.Stderr, "a8s-box:", err)
		os.Exit(1)
	}
}

func run(args []string) error {
	cfg := box.DefaultConfig()
	flags := flag.NewFlagSet("a8s-box", flag.ContinueOnError)
	listen := flags.String("listen", "127.0.0.1:8091", "internal HTTP listen address")
	flags.StringVar(&cfg.WorkspaceID, "workspace-id", "", "bound Workspace ID (required)")
	flags.StringVar(&cfg.WorkRoot, "work-root", "", "existing writable Workspace directory (required)")
	flags.StringVar(&cfg.StateRoot, "state-root", "", "existing private execution state directory, mode 0700 (required)")
	flags.StringVar(&cfg.ContentRoot, "content-root", "", "optional directory containing immutable versions/<digest>")
	flags.Int64Var(&cfg.MaxRequestBytes, "max-request-bytes", cfg.MaxRequestBytes, "maximum JSON request body bytes")
	flags.Int64Var(&cfg.MaxFileBytes, "max-file-bytes", cfg.MaxFileBytes, "maximum bytes per file")
	flags.Int64Var(&cfg.MaxOutputBytes, "max-output-bytes", cfg.MaxOutputBytes, "maximum retained command output bytes per execution; also bounds grep text")
	flags.Int64Var(&cfg.MaxSearchBytes, "max-search-bytes", cfg.MaxSearchBytes, "maximum source bytes scanned by grep")
	flags.Int64Var(&cfg.MaxVersionBytes, "max-version-bytes", cfg.MaxVersionBytes, "maximum bytes of declared files in a local version")
	flags.IntVar(&cfg.MaxProcesses, "max-processes", cfg.MaxProcesses, "maximum concurrent managed process groups")
	flags.IntVar(&cfg.MaxRecords, "max-records", cfg.MaxRecords, "maximum retained execution receipts")
	flags.DurationVar(&cfg.ReceiptRetention, "receipt-retention", cfg.ReceiptRetention, "minimum age of a terminal time-scoped receipt before capacity reclamation; 0 retains indefinitely")
	flags.IntVar(&cfg.MaxEntries, "max-entries", cfg.MaxEntries, "maximum entries considered per directory listing, search or version")
	flags.IntVar(&cfg.MaxResults, "max-results", cfg.MaxResults, "maximum results per list/search")
	flags.DurationVar(&cfg.MaxTimeout, "max-timeout", cfg.MaxTimeout, "maximum and default command timeout")
	allow := flags.String("exec-env", strings.Join(cfg.ExecEnv, ","), "comma-separated allowlist of request-supplied shell environment keys")
	uid := flags.Uint64("child-uid", 0, "unprivileged shell/MCP UID (required if Box is root)")
	gid := flags.Uint64("child-gid", 0, "unprivileged shell/MCP GID (required if Box is root)")
	if err := flags.Parse(args); err != nil {
		return err
	}
	if flags.NArg() != 0 {
		return errors.New("unexpected positional argument")
	}
	cfg.ExecEnv = nil
	if *allow != "" {
		cfg.ExecEnv = strings.Split(*allow, ",")
	}
	if *uid != 0 || *gid != 0 {
		if *uid >= 1<<32-1 || *gid >= 1<<32-1 {
			return errors.New("child UID/GID out of range")
		}
		cfg.ChildIdentity = &box.ChildIdentity{UID: uint32(*uid), GID: uint32(*gid)}
	}
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()
	handler, err := box.New(cfg)
	if err != nil {
		return err
	}
	defer handler.Close()
	server := &http.Server{
		Addr: *listen, Handler: handler, ReadHeaderTimeout: 5 * time.Second,
		ReadTimeout: 30 * time.Second, IdleTimeout: time.Minute, MaxHeaderBytes: 16 << 10,
	}
	listener, err := net.Listen("tcp", *listen)
	if err != nil {
		return err
	}
	defer listener.Close()
	// Publish the actual address, including the kernel-selected port for :0.
	fmt.Fprintln(os.Stdout, "a8s-box listening on", listener.Addr())
	ended := make(chan error, 1)
	go func() { ended <- server.Serve(listener) }()
	select {
	case <-ctx.Done():
		// End HTTP admission and transport without making any command depend
		// on the client connection. Box.Close then kills and reaps children.
		return server.Close()
	case err := <-ended:
		if errors.Is(err, http.ErrServerClosed) {
			return nil
		}
		return err
	}
}
