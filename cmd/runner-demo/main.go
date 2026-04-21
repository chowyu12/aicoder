// Command runner-demo drives the Runner against a real CLI binary and dumps
// the final assistant JSON through the plan parser. It is intentionally
// single-task, no-queue, no-DB — the minimum slice needed to validate that
// stream parsing, budgets, and cancellation all work end-to-end.
//
// Example:
//
//	# Plan phase via claude-code
//	runner-demo \
//	  -bin claude \
//	  -prompt-file prompts/plan.md \
//	  -cwd ./my-worktree \
//	  -args "--output-format,stream-json,--permission-mode,plan,-p,-" \
//	  -deadline 10m
//
//	# Demo mode against the bundled fake CLI (no external deps)
//	runner-demo -demo ok
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/chowyu12/aicoder/internal/plan"
	"github.com/chowyu12/aicoder/internal/runner"
)

func main() {
	if err := run(); err != nil {
		fmt.Fprintf(os.Stderr, "error: %v\n", err)
		os.Exit(1)
	}
}

func run() error {
	var (
		bin        = flag.String("bin", "", "absolute path or name of the CLI binary (e.g. claude, cursor-agent)")
		argsCSV    = flag.String("args", "", "comma-separated extra args passed to the CLI")
		promptFile = flag.String("prompt-file", "", "path to a file whose contents are piped to the CLI stdin")
		promptStr  = flag.String("prompt", "", "inline prompt (alternative to -prompt-file)")
		cwd        = flag.String("cwd", ".", "working directory for the CLI child process")
		deadline   = flag.Duration("deadline", 10*time.Minute, "wall-clock deadline")
		grace      = flag.Duration("grace", 5*time.Second, "grace period between SIGTERM and SIGKILL")
		maxInput   = flag.Int("max-input-tokens", 0, "abort if cumulative input tokens exceed this (0 = unlimited)")
		maxOutput  = flag.Int("max-output-tokens", 0, "abort if cumulative output tokens exceed this (0 = unlimited)")
		tryPlan    = flag.Bool("parse-plan", false, "run the plan parser on the final assistant message")
		demo       = flag.String("demo", "", "run against the bundled fake CLI instead (modes: ok, slow, child, hang)")
	)
	flag.Parse()

	cfg, err := buildConfig(*bin, *demo, *argsCSV, *promptFile, *promptStr, *cwd, *deadline, *grace)
	if err != nil {
		return err
	}

	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()

	sink := &runner.MemorySink{}
	budget := runner.NewBudget(runner.BudgetLimits{
		MaxInput:  *maxInput,
		MaxOutput: *maxOutput,
	})

	fmt.Fprintf(os.Stderr, "[runner-demo] starting %s %v (cwd=%s deadline=%s)\n",
		cfg.Bin, cfg.Args, cfg.Cwd, cfg.Deadline)

	start := time.Now()
	res, err := runner.Run(ctx, cfg, sinkTee{target: sink}, budget)
	elapsed := time.Since(start)

	fmt.Fprintf(os.Stderr, "\n[runner-demo] done in %s exit=%d usage=%+v\n",
		elapsed, res.ExitCode, res.Usage)
	if res.Stderr != "" {
		fmt.Fprintf(os.Stderr, "[runner-demo] stderr tail:\n%s\n", res.Stderr)
	}

	if err != nil {
		switch {
		case errors.Is(err, runner.ErrBudgetExceeded):
			fmt.Fprintln(os.Stderr, "[runner-demo] aborted: budget exceeded")
		case errors.Is(err, runner.ErrCancelled):
			fmt.Fprintln(os.Stderr, "[runner-demo] aborted: cancelled/deadline")
		case errors.Is(err, runner.ErrCLINonZero):
			fmt.Fprintln(os.Stderr, "[runner-demo] cli exited non-zero")
		}
		if !*tryPlan {
			return err
		}
	}

	if *tryPlan {
		return tryParsePlan(sink)
	}
	return nil
}

func buildConfig(bin, demo, argsCSV, promptFile, promptStr, cwd string, deadline, grace time.Duration) (runner.Config, error) {
	cfg := runner.Config{
		Cwd:         cwd,
		Deadline:    deadline,
		GracePeriod: grace,
		Env:         os.Environ(),
	}

	switch {
	case demo != "":
		abs, err := filepath.Abs(filepath.Join("internal", "runner", "testdata", "fake_cli.sh"))
		if err != nil {
			return cfg, fmt.Errorf("resolve fake cli: %w", err)
		}
		cfg.Bin = abs
		cfg.Args = strings.Fields(demo)
	case bin != "":
		cfg.Bin = bin
		if argsCSV != "" {
			cfg.Args = strings.Split(argsCSV, ",")
		}
	default:
		return cfg, errors.New("either -bin or -demo must be set")
	}

	switch {
	case promptFile != "":
		b, err := os.ReadFile(promptFile)
		if err != nil {
			return cfg, fmt.Errorf("read prompt file: %w", err)
		}
		cfg.Prompt = string(b)
	case promptStr != "":
		cfg.Prompt = promptStr
	}

	return cfg, nil
}

// sinkTee writes every event to stderr in a concise one-line summary, in
// addition to storing it in the wrapped sink. This is what makes the demo
// feel like a live progress bar.
type sinkTee struct {
	target *runner.MemorySink
}

func (s sinkTee) OnEvent(e runner.Event) {
	tag := string(e.Type)
	if e.Subtype != "" {
		tag += "/" + e.Subtype
	}
	if e.Type == runner.EventAssistant {
		fmt.Fprintf(os.Stderr, "  · %s\n", tag)
	} else {
		fmt.Fprintf(os.Stderr, "  · %s\n", tag)
	}
	s.target.OnEvent(e)
}

func (s sinkTee) OnRaw(line []byte) {
	fmt.Fprintf(os.Stderr, "  · raw: %s\n", line)
	s.target.OnRaw(line)
}

func tryParsePlan(sink *runner.MemorySink) error {
	final := sink.FinalAssistantText()
	if final == "" {
		return errors.New("no assistant text to parse")
	}
	c, err := plan.NewSchemaCompiler()
	if err != nil {
		return fmt.Errorf("compile schemas: %w", err)
	}
	p, err := c.ParsePlan(final)
	if err != nil {
		return fmt.Errorf("parse plan: %w", err)
	}
	out, _ := json.MarshalIndent(p, "", "  ")
	fmt.Println(string(out))
	return nil
}
