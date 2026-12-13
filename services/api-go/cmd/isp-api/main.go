// Command isp-api is the platform's API (ADR 0002, ADR 0031): the only service the browser reaches, through nginx.
//
//	isp-api run --config /etc/isp-log-platform/platform.yaml
//	isp-api check-config --config /etc/isp-log-platform/platform.yaml
//	isp-api bootstrap-admin --config /etc/isp-log-platform/platform.yaml --username NAME [--recover]
//	isp-api version
//
// Exit codes: 0 done, 1 failed or refused, 2 bad usage, config or password file.
//
// From part 2.4a2b, isp-api logs in to the catalog's PostgreSQL as api.user, and /ready is 503 until it can use
// it (internal/catalog). check-config checks the config file only, not the password file.
//
// bootstrap-admin (part 2.4b2) makes the first platform_admin, and is refused while an active one exists; with
// --recover it gives an existing platform_admin who cannot log in a new one-time token. It is run as root, as the
// password file needs, and prints the token once (bootstrap.go, docs/runbooks/accounts.md).
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"log/slog"
	"os"
	"os/signal"
	"runtime"
	"runtime/debug"
	"syscall"

	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/server"
)

// Version is isp-api's release; packaging (part 2.10a) sets it with -ldflags "-X main.Version=...".
var Version = "0.1.0"

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if len(args) == 0 {
		usage(stderr)
		return 2
	}
	switch args[0] {
	case "version":
		b := build()
		fmt.Fprintf(stdout, "isp-api %s (%s, revision %s)\n", b.Version, b.Go, b.Revision)
		return 0
	case "bootstrap-admin":
		return bootstrapAdmin(args[1:], stdout, stderr)
	case "check-config", "run":
	default:
		usage(stderr)
		return 2
	}
	flags := flag.NewFlagSet(args[0], flag.ContinueOnError)
	flags.SetOutput(stderr)
	path := flags.String("config", "", "the platform config (platform.yaml)")
	if err := flags.Parse(args[1:]); err != nil || *path == "" || flags.NArg() != 0 {
		usage(stderr)
		return 2
	}
	settings, err := config.Load(*path)
	if err != nil {
		fmt.Fprintf(stderr, "isp-api: %v\n", err)
		return 2
	}
	if args[0] == "check-config" {
		fmt.Fprintln(stdout, "isp-api: the api section is valid")
		return 0
	}
	return serve(settings, stderr)
}

func serve(settings config.Settings, stderr io.Writer) int {
	var level slog.Level
	_ = level.UnmarshalText([]byte(settings.LogLevel)) // validated by config
	// JSON lines on stderr, which systemd sends to the journal.
	logger := slog.New(slog.NewJSONHandler(stderr, &slog.HandlerOptions{Level: level}))
	// The password file is part of the config: a missing or unsafe one stops the start before anything listens.
	cat, err := catalog.Open(settings.Catalog, logger)
	if err != nil {
		logger.Error("isp-api cannot start", "error", err.Error())
		return 2
	}
	defer cat.Close()
	srv, err := server.New(settings, logger, build(), server.APIRoutes())
	if err != nil {
		logger.Error("isp-api cannot start", "error", err.Error())
		return 1
	}
	srv.Require(cat)
	// Logins (part 2.4b3) hash through it; at most api.password_hashes_at_once at once, 64 MiB each.
	srv.Report(password.New(settings.PasswordHashesAtOnce))
	if err := srv.Start(); err != nil {
		logger.Error("isp-api cannot start", "error", err.Error())
		return 1
	}
	// The first check runs at once, then every 2 s; /ready is 503 until one finds the catalog usable.
	checks, stopChecks := context.WithCancel(context.Background())
	checking := make(chan struct{})
	go func() {
		defer close(checking)
		cat.Run(checks)
	}()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	err = srv.Serve(ctx)
	stopChecks()
	<-checking
	if err != nil {
		if !errors.Is(err, server.ErrShutdownForced) {
			logger.Error("isp-api failed", "error", err.Error())
		}
		return 1
	}
	return 0
}

// build names this binary: its version, Go release and source revision ("unknown" outside a git checkout).
func build() server.BuildInfo {
	b := server.BuildInfo{Version: Version, Go: runtime.Version(), Revision: "unknown"}
	info, ok := debug.ReadBuildInfo()
	if !ok {
		return b
	}
	modified := false
	for _, s := range info.Settings {
		switch s.Key {
		case "vcs.revision":
			if len(s.Value) >= 12 {
				b.Revision = s.Value[:12]
			}
		case "vcs.modified":
			modified = s.Value == "true"
		}
	}
	if modified && b.Revision != "unknown" {
		b.Revision += "-modified"
	}
	return b
}

func usage(w io.Writer) {
	fmt.Fprintln(w, `usage: isp-api run --config PATH
       isp-api check-config --config PATH
       isp-api bootstrap-admin --config PATH --username NAME [--recover]
       isp-api version`)
}
