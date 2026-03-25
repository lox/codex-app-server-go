package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"log"
	"os"
	"path/filepath"
	"strings"
	"time"

	appserver "github.com/lox/codex-app-server-go"
)

const (
	exampleVersion               = "0.1.0"
	unsupportedServerRequestCode = -32601
)

type config struct {
	repo        string
	codexBinary string
	model       string
	timeout     time.Duration
	steps       stepList
}

type stepList []string

func (s *stepList) String() string {
	return strings.Join(*s, "\n")
}

func (s *stepList) Set(value string) error {
	trimmed := strings.TrimSpace(value)
	if trimmed == "" {
		return errors.New("step must not be empty")
	}
	*s = append(*s, trimmed)
	return nil
}

func main() {
	log.SetFlags(0)

	cfg := parseFlags()
	if err := run(cfg); err != nil {
		log.Fatal(err)
	}
}

func parseFlags() config {
	var cfg config

	flag.StringVar(&cfg.repo, "repo", ".", "repository to edit")
	flag.StringVar(&cfg.codexBinary, "codex-binary", "codex", "codex CLI binary to launch")
	flag.StringVar(&cfg.model, "model", "", "model override for thread/start")
	flag.DurationVar(&cfg.timeout, "timeout", 0, "overall timeout for the full multi-turn session; 0 disables the deadline")
	flag.Var(&cfg.steps, "step", "turn prompt to run; repeat -step for multiple turns")
	flag.Parse()

	return cfg
}

func run(cfg config) (err error) {
	if len(cfg.steps) < 2 {
		return errors.New("at least two -step flags are required")
	}

	repo, err := filepath.Abs(cfg.repo)
	if err != nil {
		return fmt.Errorf("resolve repo path: %w", err)
	}

	timeoutCtx := context.Background()
	stopTimeout := func() {}
	if cfg.timeout > 0 {
		timeoutCtx, stopTimeout = context.WithTimeout(timeoutCtx, cfg.timeout)
	}
	defer stopTimeout()

	ctx, cancel := context.WithCancelCause(timeoutCtx)
	defer cancel(nil)

	session, err := appserver.Start(ctx, appserver.SessionConfig{
		Command: appserver.DefaultCommand(cfg.codexBinary),
		Dir:     repo,
	})
	if err != nil {
		return fmt.Errorf("start codex app-server: %w", err)
	}
	defer func() {
		err = errors.Join(err, session.Close())
	}()

	client := session.Client()
	go rejectUnsupportedRequests(ctx, client, cancel)

	if _, err := client.Initialize(ctx, appserver.InitializeParams{
		ClientInfo: appserver.ClientInfo{
			Name:    "multi-turn-edit-example",
			Title:   appserver.Ptr("Multi-Turn Edit Example"),
			Version: exampleVersion,
		},
		Capabilities: &appserver.InitializeCapabilities{
			ExperimentalAPI: true,
		},
	}); err != nil {
		return wrapSessionError("initialize", session, resolveContextError(ctx, err))
	}
	if err := client.Initialized(); err != nil {
		return wrapSessionError("initialized", session, resolveContextError(ctx, err))
	}

	threadParams := appserver.ThreadStartParams{
		CWD:                    appserver.Ptr(repo),
		ApprovalPolicy:         appserver.Ptr(appserver.ApprovalNever),
		Sandbox:                appserver.Ptr(appserver.SandboxWorkspaceWrite),
		Personality:            appserver.Ptr(appserver.PersonalityPragmatic),
		ExperimentalRawEvents:  false,
		PersistExtendedHistory: false,
	}
	if model := strings.TrimSpace(cfg.model); model != "" {
		threadParams.Model = &model
	}

	thread, err := client.ThreadStart(ctx, threadParams)
	if err != nil {
		return wrapSessionError("thread/start", session, resolveContextError(ctx, err))
	}

	fmt.Fprintf(os.Stderr, "Thread %s started in %s\n", thread.Thread.ID, repo)

	for idx, step := range cfg.steps {
		fmt.Fprintf(os.Stderr, "Running step %d/%d\n", idx+1, len(cfg.steps))

		result, err := runStep(ctx, client, repo, thread.Thread.ID, step)
		if err != nil {
			return wrapSessionError(
				fmt.Sprintf("turn %d", idx+1),
				session,
				resolveContextError(ctx, err),
			)
		}

		fmt.Printf("== Turn %d ==\n", idx+1)
		fmt.Printf("Prompt: %s\n\n", step)
		fmt.Printf("%s\n\n", strings.TrimSpace(result.Output))
	}

	return nil
}

func runStep(ctx context.Context, client *appserver.Client, repo, threadID, prompt string) (appserver.TurnResult, error) {
	started, err := client.TurnStart(ctx, appserver.TurnStartParams{
		ThreadID: threadID,
		CWD:      appserver.Ptr(repo),
		Input:    []appserver.UserInput{appserver.TextInput(prompt)},
	})
	if err != nil {
		return appserver.TurnResult{}, err
	}

	return client.WaitForTurn(ctx, threadID, started.Turn.ID)
}

func wrapSessionError(stage string, session *appserver.Session, err error) error {
	if session == nil {
		return fmt.Errorf("%s: %w", stage, err)
	}

	stderr := strings.TrimSpace(session.Stderr())
	if stderr == "" {
		return fmt.Errorf("%s: %w", stage, err)
	}
	return fmt.Errorf("%s: %w\ncodex stderr:\n%s", stage, err, stderr)
}

func rejectUnsupportedRequests(ctx context.Context, client *appserver.Client, cancel context.CancelCauseFunc) {
	for {
		select {
		case <-ctx.Done():
			return
		case request, ok := <-client.Requests():
			if !ok {
				return
			}

			err := fmt.Errorf("received unsupported server request %q", request.Method)
			_ = client.RespondError(
				request.ID,
				unsupportedServerRequestCode,
				"interactive server requests are unsupported by examples/multi-turn-edit",
				map[string]any{"method": request.Method},
			)
			cancel(err)
			return
		}
	}
}

func resolveContextError(ctx context.Context, err error) error {
	if err == nil {
		return nil
	}
	if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
		if cause := context.Cause(ctx); cause != nil {
			return cause
		}
	}
	return err
}
