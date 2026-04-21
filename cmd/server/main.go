// cmd/server is a single-binary demo + thin production shell: HTTP + SSE
// + Worker + Janitor + embedded Review UI. The default mode ("demo") runs
// entirely in-process with fake executors and pipeline, so a teammate can
// `go run ./cmd/server` and experience the full flow without Claude Code,
// git, or glab installed.
//
// Two flags promote this binary to a real runtime:
//
//	-executor=cli   Use internal/executor.CLI{Plan,Apply}Executor, driving
//	                a real claude-code / cursor-agent CLI. Expects -cli-bin
//	                and friends.
//	-pipeline=git   Use internal/pipeline.GitPipeline: `go test ./...` then
//	                commit + push + `glab mr create`. Expects a git repo
//	                at -repo-dir and glab on PATH.
//
// Those two modes share a single internal/worktree.Manager so the CLI
// executor's mutations survive into the pipeline's test/MR phases.
package main

import (
	"context"
	"database/sql"
	"errors"
	"flag"
	"fmt"
	"log/slog"
	"net/http"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	_ "modernc.org/sqlite"

	"github.com/chowyu12/aicoder/internal/demoexec"
	"github.com/chowyu12/aicoder/internal/eventbus"
	"github.com/chowyu12/aicoder/internal/executor"
	"github.com/chowyu12/aicoder/internal/guard"
	"github.com/chowyu12/aicoder/internal/httpapi"
	"github.com/chowyu12/aicoder/internal/janitor"
	"github.com/chowyu12/aicoder/internal/pipeline"
	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/task"
	"github.com/chowyu12/aicoder/internal/worktree"
	ui "github.com/chowyu12/aicoder/web/ui"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintln(os.Stderr, "server exited with error:", err)
		os.Exit(1)
	}
}

type config struct {
	addr              string
	storeKind         string
	dsn               string
	workerID          string
	pollInterval      time.Duration
	heartbeatInterval time.Duration
	janitorInterval   time.Duration
	janitorTimeout    time.Duration
	logLevel          string
	disableUI         bool
	disableWorker     bool

	// executor mode
	executorKind string // "demo" | "cli"
	cliBin       string
	cliPlanArgs  string // comma-separated; split on "," yields argv
	cliApplyArgs string
	planDeadline time.Duration
	appDeadline  time.Duration
	failEveryN   int // demo only

	// pipeline mode
	pipelineKind string // "demo" | "git"
	repoDir      string
	worktreeRoot string
	testCmd      string
	targetBranch string
	remoteName   string
	actorName    string
	actorEmail   string
}

func parseFlags() config {
	c := config{}
	flag.StringVar(&c.addr, "addr", ":8080", "HTTP listen address")
	flag.StringVar(&c.storeKind, "store", "mem", "task store: mem | sqlite")
	flag.StringVar(&c.dsn, "dsn", "file:aicoder.db?cache=shared&_pragma=busy_timeout(5000)", "SQLite DSN (when -store=sqlite)")
	flag.StringVar(&c.workerID, "worker-id", "demo-1", "worker ID (must be unique per process)")
	flag.DurationVar(&c.pollInterval, "poll-interval", 500*time.Millisecond, "worker poll interval when idle")
	flag.DurationVar(&c.heartbeatInterval, "heartbeat-interval", 5*time.Second, "worker heartbeat interval")
	flag.DurationVar(&c.janitorInterval, "janitor-interval", 30*time.Second, "janitor sweep interval")
	flag.DurationVar(&c.janitorTimeout, "janitor-timeout", 2*time.Minute, "max heartbeat age before a task is considered stuck")
	flag.StringVar(&c.logLevel, "log-level", "info", "log level: debug | info | warn | error")
	flag.BoolVar(&c.disableUI, "no-ui", false, "don't serve the embedded Review UI")
	flag.BoolVar(&c.disableWorker, "no-worker", false, "run API-only, no in-process worker")

	flag.StringVar(&c.executorKind, "executor", "demo", "plan/apply executor: demo | cli")
	flag.StringVar(&c.cliBin, "cli-bin", "claude", "CLI binary (used when -executor=cli)")
	flag.StringVar(&c.cliPlanArgs, "cli-plan-args", "--print,--output-format=stream-json", "comma-separated argv passed to CLI in plan phase")
	flag.StringVar(&c.cliApplyArgs, "cli-apply-args", "--print,--output-format=stream-json", "comma-separated argv passed to CLI in apply phase")
	flag.DurationVar(&c.planDeadline, "plan-deadline", 5*time.Minute, "plan phase wall-clock cap")
	flag.DurationVar(&c.appDeadline, "apply-deadline", 10*time.Minute, "apply phase wall-clock cap")
	flag.IntVar(&c.failEveryN, "demo-fail-every", 0, "fail every Nth plan (demoexec); 0 = never")

	flag.StringVar(&c.pipelineKind, "pipeline", "demo", "post-apply pipeline: demo | git")
	flag.StringVar(&c.repoDir, "repo-dir", "", "source git repo root (required for -pipeline=git)")
	flag.StringVar(&c.worktreeRoot, "worktree-root", os.TempDir(), "parent directory for per-task worktrees")
	flag.StringVar(&c.testCmd, "test-cmd", "go test ./...", "self-test command run by GitPipeline (space-separated)")
	flag.StringVar(&c.targetBranch, "mr-target", "", "MR target branch (default: task.BaseRef)")
	flag.StringVar(&c.remoteName, "mr-remote", "origin", "git remote name to push to")
	flag.StringVar(&c.actorName, "mr-author", "aicoder", "commit author name")
	flag.StringVar(&c.actorEmail, "mr-email", "aicoder@example.com", "commit author email")

	flag.Parse()
	return c
}

func run() error {
	cfg := parseFlags()

	logger := newLogger(cfg.logLevel)
	slog.SetDefault(logger)

	rootCtx, stop := signal.NotifyContext(context.Background(), syscall.SIGINT, syscall.SIGTERM)
	defer stop()

	store, closeStore, err := openStore(rootCtx, cfg)
	if err != nil {
		return fmt.Errorf("open store: %w", err)
	}
	defer closeStore()

	bus := eventbus.New()
	defer bus.Close()

	svc := task.NewService(store,
		task.WithPublisher(eventbus.PublisherFunc(bus)),
	)

	// WorktreeManager is shared across the executor and the pipeline so
	// the apply mutations survive into test/MR. In demo mode we still
	// construct a FakeManager to exercise the same wiring (it's cheap).
	wtMgr, err := newWorktreeManager(cfg, logger)
	if err != nil {
		return fmt.Errorf("worktree manager: %w", err)
	}

	var wg sync.WaitGroup

	// --- Worker -------------------------------------------------------
	if !cfg.disableWorker {
		planExec, applyExec, err := buildExecutors(cfg, wtMgr, logger)
		if err != nil {
			return fmt.Errorf("build executors: %w", err)
		}
		w := task.NewWorker(cfg.workerID, svc, store, planExec, applyExec,
			task.WithPollInterval(cfg.pollInterval),
			task.WithHeartbeatInterval(cfg.heartbeatInterval),
			task.WithLogger(logger.With("component", "worker")),
		)
		wg.Go(func() {
			logger.Info("worker starting", "id", cfg.workerID, "executor", cfg.executorKind)
			if err := w.Run(rootCtx); err != nil && !errors.Is(err, context.Canceled) {
				logger.Error("worker exited", "err", err)
			}
			logger.Info("worker stopped")
		})
	}

	// --- Janitor ------------------------------------------------------
	sweeper := janitor.NewSweeper(svc, store,
		janitor.WithInterval(cfg.janitorInterval),
		janitor.WithTimeout(cfg.janitorTimeout),
		janitor.WithLogger(logger.With("component", "janitor")),
	)
	wg.Go(func() {
		logger.Info("janitor starting", "interval", cfg.janitorInterval, "timeout", cfg.janitorTimeout)
		if err := sweeper.Run(rootCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("janitor exited", "err", err)
		}
		logger.Info("janitor stopped")
	})

	// --- Pipeline (post-apply) ---------------------------------------
	// The Runner always starts: even in demo mode it drives self_testing
	// → mr_creating → done via DemoPipeline. In git mode it actually
	// runs tests and opens MRs.
	pipe, err := buildPipeline(cfg, wtMgr, logger)
	if err != nil {
		return fmt.Errorf("build pipeline: %w", err)
	}
	pipeRunner := pipeline.New(svc, bus, pipe,
		pipeline.WithLogger(logger.With("component", "pipeline", "kind", cfg.pipelineKind)),
		pipeline.WithActor("system:pipeline"),
	)
	wg.Go(func() {
		logger.Info("pipeline starting", "kind", cfg.pipelineKind)
		if err := pipeRunner.Run(rootCtx); err != nil && !errors.Is(err, context.Canceled) {
			logger.Error("pipeline exited", "err", err)
		}
		logger.Info("pipeline stopped")
	})

	// --- HTTP ---------------------------------------------------------
	var apiOpts []httpapi.Option
	apiOpts = append(apiOpts, httpapi.WithLogger(logger.With("component", "httpapi")))
	if !cfg.disableUI {
		apiOpts = append(apiOpts, httpapi.WithUI(ui.FS()))
	}
	apiServer := httpapi.New(svc, bus, apiOpts...)

	srv := &http.Server{
		Addr:              cfg.addr,
		Handler:           apiServer.Handler(),
		ReadHeaderTimeout: 10 * time.Second,
		IdleTimeout:       120 * time.Second,
	}

	httpErr := make(chan error, 1)
	go func() {
		logger.Info("http server starting",
			"addr", cfg.addr,
			"ui", !cfg.disableUI,
			"worker", !cfg.disableWorker,
			"store", cfg.storeKind,
			"executor", cfg.executorKind,
			"pipeline", cfg.pipelineKind,
		)
		if err := srv.ListenAndServe(); err != nil && !errors.Is(err, http.ErrServerClosed) {
			httpErr <- err
		}
		close(httpErr)
	}()

	select {
	case <-rootCtx.Done():
		logger.Info("shutdown signal received")
	case err := <-httpErr:
		if err != nil {
			stop()
			wg.Wait()
			return fmt.Errorf("http server: %w", err)
		}
	}

	shutdownCtx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	if err := srv.Shutdown(shutdownCtx); err != nil {
		logger.Error("http shutdown", "err", err)
	}
	wg.Wait()
	logger.Info("bye")
	return nil
}

// newLogger builds a stderr slog logger at the requested level.
func newLogger(level string) *slog.Logger {
	var l slog.Level
	switch strings.ToLower(level) {
	case "debug":
		l = slog.LevelDebug
	case "warn":
		l = slog.LevelWarn
	case "error":
		l = slog.LevelError
	default:
		l = slog.LevelInfo
	}
	return slog.New(slog.NewTextHandler(os.Stderr, &slog.HandlerOptions{Level: l}))
}

// openStore returns a task.Store for the requested backend and a close fn.
func openStore(ctx context.Context, cfg config) (task.Store, func(), error) {
	switch cfg.storeKind {
	case "mem":
		return task.NewMemStore(), func() {}, nil
	case "sqlite":
		db, err := sql.Open("sqlite", cfg.dsn)
		if err != nil {
			return nil, nil, fmt.Errorf("sql open: %w", err)
		}
		if err := db.PingContext(ctx); err != nil {
			_ = db.Close()
			return nil, nil, fmt.Errorf("sqlite ping: %w", err)
		}
		db.SetMaxOpenConns(1)
		if err := task.EnsureSchema(ctx, db, task.SchemaSQLite); err != nil {
			_ = db.Close()
			return nil, nil, fmt.Errorf("ensure schema: %w", err)
		}
		return task.NewSQLStore(db), func() { _ = db.Close() }, nil
	default:
		return nil, nil, fmt.Errorf("unknown store kind %q (use mem|sqlite)", cfg.storeKind)
	}
}

// newWorktreeManager returns a Manager appropriate for the pipeline kind.
// Demo mode uses FakeManager (cheap, no git); git mode uses GitManager
// and requires -repo-dir.
func newWorktreeManager(cfg config, log *slog.Logger) (worktree.Manager, error) {
	if cfg.pipelineKind == "git" {
		if cfg.repoDir == "" {
			return nil, errors.New("-repo-dir is required when -pipeline=git")
		}
		log.Info("worktree: using GitManager", "repo", cfg.repoDir, "root", cfg.worktreeRoot)
		return worktree.NewGitManager(worktree.GitConfig{
			Root:    cfg.worktreeRoot,
			RepoDir: cfg.repoDir,
			Remote:  cfg.remoteName,
		})
	}
	log.Info("worktree: using FakeManager", "root", cfg.worktreeRoot)
	return worktree.NewFakeManager(cfg.worktreeRoot)
}

// buildExecutors returns the plan/apply pair appropriate for cfg.executorKind.
func buildExecutors(cfg config, wtMgr worktree.Manager, log *slog.Logger) (task.PlanExecutor, task.ApplyExecutor, error) {
	switch cfg.executorKind {
	case "demo":
		return demoexec.NewPlanExecutor(demoexec.Config{FailEveryN: cfg.failEveryN}),
			demoexec.NewApplyExecutor(demoexec.Config{}), nil
	case "cli":
		if cfg.cliBin == "" {
			return nil, nil, errors.New("-cli-bin is required when -executor=cli")
		}
		schemas, err := plan.NewSchemaCompiler()
		if err != nil {
			return nil, nil, fmt.Errorf("plan schemas: %w", err)
		}
		planChain := guard.NewChain(
			guard.NamingGuard{},
			guard.DDLSafetyGuard{},
		)
		applyChain := guard.NewChain(
			guard.ChangedFilesGuard{},
			guard.NamingGuard{},
			guard.DDLSafetyGuard{},
		)
		shared := executor.Config{
			Bin:           cfg.cliBin,
			PlanArgs:      splitArgs(cfg.cliPlanArgs),
			ApplyArgs:     splitArgs(cfg.cliApplyArgs),
			PlanDeadline:  cfg.planDeadline,
			ApplyDeadline: cfg.appDeadline,
			Worktrees:     wtProviderAdapter{wtMgr},
			Prompts:       executor.DefaultPrompts{},
			Schemas:       schemas,
			PlanChain:     planChain,
			ApplyChain:    applyChain,
			ChangedFiles:  gitChangedFiles{},
			SessionGen:    func(id string) string { return id },
		}
		pe, err := executor.NewCLIPlanExecutor(shared)
		if err != nil {
			return nil, nil, fmt.Errorf("cli plan executor: %w", err)
		}
		ae, err := executor.NewCLIApplyExecutor(shared)
		if err != nil {
			return nil, nil, fmt.Errorf("cli apply executor: %w", err)
		}
		log.Info("executor: using CLI", "bin", cfg.cliBin)
		return pe, ae, nil
	default:
		return nil, nil, fmt.Errorf("unknown executor kind %q (use demo|cli)", cfg.executorKind)
	}
}

// buildPipeline wires the chosen pipeline to the shared worktree manager.
func buildPipeline(cfg config, wtMgr worktree.Manager, log *slog.Logger) (pipeline.Pipeline, error) {
	switch cfg.pipelineKind {
	case "demo":
		// Small non-zero delays so the UI has a moment to render each
		// intermediate state — purely cosmetic.
		return &pipeline.DemoPipeline{
			TestDelay: 800 * time.Millisecond,
			MRDelay:   500 * time.Millisecond,
		}, nil
	case "git":
		return &pipeline.GitPipeline{
			Worktrees:    wtMgr,
			TestCmd:      splitSpace(cfg.testCmd),
			TargetBranch: cfg.targetBranch,
			RemoteName:   cfg.remoteName,
			ActorEmail:   cfg.actorEmail,
			ActorName:    cfg.actorName,
		}, nil
	default:
		return nil, fmt.Errorf("unknown pipeline kind %q (use demo|git)", cfg.pipelineKind)
	}
}

// --- small adapters --------------------------------------------------------

// wtProviderAdapter makes a worktree.Manager satisfy executor.WorktreeProvider.
// We keep this as a tiny named type (vs an anonymous struct) so stack
// traces show which hook is involved.
type wtProviderAdapter struct {
	m worktree.Manager
}

func (a wtProviderAdapter) PathFor(ctx context.Context, t *task.Task) (string, error) {
	return a.m.PathFor(ctx, t)
}

// gitChangedFiles implements executor.ChangedFilesProvider using
// `git -C <cwd> diff --name-only HEAD` so the apply guard chain has
// ground truth regardless of what the CLI self-reports.
type gitChangedFiles struct{}

func (gitChangedFiles) ChangedFiles(ctx context.Context, cwd string) ([]string, error) {
	out, err := worktree.DefaultRunner(ctx, cwd, "git", "diff", "--name-only", "HEAD")
	if err != nil {
		// Fall back to the working-tree-against-index diff when there
		// is no HEAD yet (fresh repo edge case).
		out2, err2 := worktree.DefaultRunner(ctx, cwd, "git", "diff", "--name-only")
		if err2 != nil {
			return nil, err
		}
		out = out2
	}
	lines := strings.Split(strings.TrimSpace(string(out)), "\n")
	result := make([]string, 0, len(lines))
	for _, l := range lines {
		if l = strings.TrimSpace(l); l != "" {
			result = append(result, l)
		}
	}
	return result, nil
}

// splitArgs splits a comma-separated flag value into argv.
func splitArgs(s string) []string {
	if strings.TrimSpace(s) == "" {
		return nil
	}
	parts := strings.Split(s, ",")
	out := make([]string, 0, len(parts))
	for _, p := range parts {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

// splitSpace splits on whitespace, skipping empties.
func splitSpace(s string) []string {
	return strings.Fields(s)
}
