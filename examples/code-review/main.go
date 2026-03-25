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

const exampleVersion = "0.1.0"
const unsupportedServerRequestCode = -32601

type config struct {
	repo         string
	codexBinary  string
	model        string
	baseBranch   string
	commitSHA    string
	commitTitle  string
	instructions string
	detached     bool
	timeout      time.Duration
}

func main() {
	log.SetFlags(0)

	if err := run(parseFlags()); err != nil {
		log.Fatal(err)
	}
}

func parseFlags() config {
	var cfg config

	flag.StringVar(&cfg.repo, "repo", ".", "repository to review")
	flag.StringVar(&cfg.codexBinary, "codex-binary", "codex", "codex CLI binary to launch")
	flag.StringVar(&cfg.model, "model", "", "model override for thread/start")
	flag.StringVar(&cfg.baseBranch, "base", "", "review changes against the given base branch")
	flag.StringVar(&cfg.commitSHA, "commit", "", "review a specific commit SHA")
	flag.StringVar(&cfg.commitTitle, "commit-title", "", "optional human-readable title for -commit")
	flag.StringVar(&cfg.instructions, "instructions", "", "review using custom free-form instructions")
	flag.BoolVar(&cfg.detached, "detached", false, "run the review in a detached thread")
	flag.DurationVar(&cfg.timeout, "timeout", 0, "overall timeout for the review run; 0 disables the deadline")
	flag.Parse()

	return cfg
}

func run(cfg config) (err error) {
	repo, err := filepath.Abs(cfg.repo)
	if err != nil {
		return fmt.Errorf("resolve repo path: %w", err)
	}

	target, err := buildReviewTarget(cfg)
	if err != nil {
		return err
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
			Name:    "code-review-example",
			Title:   appserver.Ptr("Code Review Example"),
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
		Sandbox:                appserver.Ptr(appserver.SandboxReadOnly),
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

	delivery := appserver.ReviewDeliveryInline
	if cfg.detached {
		delivery = appserver.ReviewDeliveryDetached
	}

	review, err := client.ReviewStart(ctx, appserver.ReviewStartParams{
		ThreadID: thread.Thread.ID,
		Target:   target,
		Delivery: &delivery,
	})
	if err != nil {
		return wrapSessionError("review/start", session, resolveContextError(ctx, err))
	}

	fmt.Fprintf(os.Stderr, "Waiting for review output from turn %s\n", review.Turn.ID)

	result, err := client.WaitForReview(ctx, review.ReviewThreadID, review.Turn.ID)
	if err != nil {
		return wrapSessionError("wait for review", session, resolveContextError(ctx, err))
	}

	output := strings.TrimSpace(result.Output)
	if output == "" {
		return wrapSessionError("review result", session, errors.New("review completed without output"))
	}

	fmt.Println(output)
	return nil
}

func buildReviewTarget(cfg config) (appserver.ReviewTarget, error) {
	baseBranch := strings.TrimSpace(cfg.baseBranch)
	commitSHA := strings.TrimSpace(cfg.commitSHA)
	commitTitle := strings.TrimSpace(cfg.commitTitle)
	instructions := strings.TrimSpace(cfg.instructions)

	selected := 0
	if baseBranch != "" {
		selected++
	}
	if commitSHA != "" {
		selected++
	}
	if instructions != "" {
		selected++
	}
	if selected > 1 {
		return appserver.ReviewTarget{}, errors.New("choose only one of -base, -commit, or -instructions")
	}
	if commitTitle != "" && commitSHA == "" {
		return appserver.ReviewTarget{}, errors.New("-commit-title requires -commit")
	}

	switch {
	case commitSHA != "":
		var title *string
		if commitTitle != "" {
			title = appserver.Ptr(commitTitle)
		}
		return appserver.NewCommitReviewTarget(commitSHA, title), nil
	case baseBranch != "":
		return appserver.NewBaseBranchReviewTarget(baseBranch), nil
	case instructions != "":
		return appserver.NewCustomReviewTarget(instructions), nil
	default:
		return appserver.NewUncommittedChangesReviewTarget(), nil
	}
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
				"interactive server requests are unsupported by examples/code-review",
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
