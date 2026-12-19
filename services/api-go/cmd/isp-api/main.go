// Command isp-api is the platform's API (ADR 0002, ADR 0031): the only service the browser reaches, through nginx.
//
//	isp-api run --config /etc/isp-log-platform/platform.yaml
//	isp-api check-config --config /etc/isp-log-platform/platform.yaml
//	isp-api bootstrap-admin --config /etc/isp-log-platform/platform.yaml --username NAME [--recover]
//	isp-api audit verify --config /etc/isp-log-platform/platform.yaml [--heads FILE]
//	isp-api version
//
// Exit codes: 0 done, 1 failed or refused, 2 bad usage, config or password file, 3 (audit verify only) the audit
// chain is broken.
//
// From part 2.4a2b, isp-api logs in to the catalog's PostgreSQL as api.user, and /ready is 503 until it can use
// it (internal/catalog). check-config checks the config file only, not the password file; from part 2.5b5 also the
// monitor's email settings, which a recovery's alert email needs and run never reads.
//
// bootstrap-admin (part 2.4b2) makes the first platform_admin, and is refused while an active one exists; with
// --recover it gives an existing platform_admin who cannot log in a new one-time token, and from part 2.5b5 sends an
// alert email about it (recovery.go). It is run as root, as the password file needs, and prints the token once
// (bootstrap.go, docs/runbooks/accounts.md).
//
// From part 2.4b3b1, run serves the login, logout and session endpoints (internal/auth) with sessions in the
// catalog (internal/sessions), and removes old session rows every 10 minutes. From part 2.4c2 every route declares
// who may use it (internal/auth's Public, AnySession and Allow, with internal/roles), and the authorization matrix
// (matrix_test.go) checks every route against every kind of caller. From parts 2.5c1 and 2.5c2 an auditor reads the
// audit's rows there too, and has its chain checked (internal/auditlog).
//
// audit verify (part 2.5a2) checks the whole audit chain, records the check as an audit row and writes it with the
// chain's head to the system log; with --heads, the chain must also still hold every head kept elsewhere (part
// 2.5b4b; audit.go, docs/runbooks/audit.md).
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
	"time"

	"isp-log-platform/services/api-go/internal/auditlog"
	"isp-log-platform/services/api-go/internal/auth"
	"isp-log-platform/services/api-go/internal/catalog"
	"isp-log-platform/services/api-go/internal/config"
	"isp-log-platform/services/api-go/internal/password"
	"isp-log-platform/services/api-go/internal/server"
	"isp-log-platform/services/api-go/internal/sessions"
)

// Old session rows: every cleanupEvery, the rows that ended or expired more than cleanupKeep ago are removed. Logins
// and logouts are recorded by the audit (part 2.5), not by these rows; a session that expired without being ended
// gets its session_expired audit row as its row is removed (part 2.5b3).
const (
	cleanupEvery = 10 * time.Minute
	cleanupKeep  = 24 * time.Hour
)

// refusalsAtStop bounds the last write of the gathered refusals' audit rows (auth.RefusalsEvery), once the server
// takes no more requests.
const refusalsAtStop = 10 * time.Second

// apiRoutes is the production route table; openapi.yaml must describe exactly these (TestOpenAPIMatchesTheServer),
// and the authorization matrix must have a row for each (TestEveryEndpointHasAMatrixRow).
func apiRoutes(a *auth.Handler, l *auditlog.Handler) []server.Route {
	return append(auth.Routes(a), auditlog.Routes(a, l)...)
}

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
	case "audit":
		return auditCommand(args[1:], stdout, stderr)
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
		notice, err := config.LoadNotice(*path)
		if err != nil {
			fmt.Fprintf(stderr, "isp-api: %v\n", err)
			return 2
		}
		fmt.Fprintln(stdout, "isp-api: the api section is valid")
		fmt.Fprintf(stdout, "isp-api: the alert email of a recovered admin goes to %s\n", whom(notice))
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
	// Logins hash through it; at most api.password_hashes_at_once at once, 64 MiB each.
	hasher := password.New(settings.PasswordHashesAtOnce)
	store, err := sessions.New(cat.Pool(), sessions.Limits{Idle: settings.SessionIdle, Absolute: settings.SessionAbsolute,
		PerUser: settings.SessionsPerUser, Total: settings.SessionsMax})
	if err != nil {
		logger.Error("isp-api cannot start", "error", err.Error())
		return 2
	}
	handler, err := auth.New(context.Background(), cat.Pool(), store, hasher, logger)
	if err != nil {
		logger.Error("isp-api cannot start", "error", err.Error())
		return 1
	}
	chain := &heads{db: cat.Pool(), logger: logger}
	auditor := auditlog.New(cat.Pool(), logger, func() (auditlog.SystemLog, error) { return openJournal() }, chain.all)
	srv, err := server.New(settings, logger, build(), apiRoutes(handler, auditor))
	if err != nil {
		logger.Error("isp-api cannot start", "error", err.Error())
		return 1
	}
	srv.Require(cat)
	srv.Report(hasher)
	srv.Report(store)
	srv.Report(handler)
	srv.Report(chain)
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
	cleaning := make(chan struct{})
	go func() {
		defer close(cleaning)
		removeOldSessions(checks, handler, cleanupEvery, logger)
	}()
	recording := make(chan struct{})
	go func() {
		defer close(recording)
		handler.RecordRefusals(checks)
	}()
	heading := make(chan struct{})
	go func() {
		defer close(heading)
		chain.run(checks, headEvery, headRetry)
	}()
	ctx, stop := signal.NotifyContext(context.Background(), syscall.SIGTERM, syscall.SIGINT)
	defer stop()
	defer context.AfterFunc(ctx, auditor.Stop)()
	err = srv.Serve(ctx)
	stopChecks()
	<-checking
	<-cleaning
	<-recording
	<-heading
	// The server takes no more requests: the refusals gathered since the last minute's rows are written now.
	last, cancel := context.WithTimeout(context.Background(), refusalsAtStop)
	handler.StopRefusals(last)
	cancel()
	if err != nil {
		if !errors.Is(err, server.ErrShutdownForced) {
			logger.Error("isp-api failed", "error", err.Error())
		}
		return 1
	}
	return 0
}

// removeOldSessions removes old session rows, with the audit rows of those that expired, every round until ctx
// ends. A failure is logged by its class only, and the next round tries again.
func removeOldSessions(ctx context.Context, handler *auth.Handler, every time.Duration, logger *slog.Logger) {
	tick := time.NewTicker(every)
	defer tick.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-tick.C:
		}
		if _, err := handler.RemoveOldSessions(ctx, cleanupKeep); err != nil && ctx.Err() == nil {
			logger.Warn("old sessions could not be removed", "reason", catalog.Classify(err).Label())
		}
	}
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
       isp-api audit verify --config PATH [--heads FILE]
       isp-api version`)
}
