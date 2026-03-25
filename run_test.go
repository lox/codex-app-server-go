package appserver

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"
)

func TestRunCollectsTurnOutput(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	client := NewClient(clientConn, nil)
	defer func() {
		reportCleanupError(t, "client.Close()", client.Close())
	}()

	serverDone := make(chan error, 1)
	go serveSuccessfulRun(serverConn, serverDone)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	result, err := client.Run(ctx, RunParams{
		Initialize: &InitializeParams{
			ClientInfo: ClientInfo{Name: "sdk-test", Version: "dev"},
		},
		Thread: ThreadStartParams{},
		Turn: TurnStartParams{
			Input: []UserInput{TextInput("Say hello")},
		},
	})
	if err != nil {
		t.Fatalf("Run() error = %v", err)
	}
	if result.Thread.Thread.ID != "thread_123" {
		t.Fatalf("thread id = %q", result.Thread.Thread.ID)
	}
	if result.TurnStart.Turn.ID != "turn_123" {
		t.Fatalf("turn id = %q", result.TurnStart.Turn.ID)
	}
	if result.Completion.Output != "Hello world" {
		t.Fatalf("output = %q", result.Completion.Output)
	}
	if result.Completion.Turn.Status != TurnStatusCompleted {
		t.Fatalf("turn status = %q", result.Completion.Turn.Status)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestRunReturnsTurnFailure(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	client := NewClient(clientConn, nil)
	defer func() {
		reportCleanupError(t, "client.Close()", client.Close())
	}()

	serverDone := make(chan error, 1)
	go serveFailedRun(serverConn, serverDone)

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	result, err := client.Run(ctx, RunParams{
		Initialize: &InitializeParams{
			ClientInfo: ClientInfo{Name: "sdk-test", Version: "dev"},
		},
		Thread: ThreadStartParams{},
		Turn: TurnStartParams{
			Input: []UserInput{TextInput("Break")},
		},
	})
	if err == nil {
		t.Fatal("Run() error = nil, want failure")
	}

	var failure *TurnFailureError
	if !errors.As(err, &failure) {
		t.Fatalf("Run() error = %T, want *TurnFailureError", err)
	}
	if failure.Turn.Status != TurnStatusFailed {
		t.Fatalf("failure status = %q", failure.Turn.Status)
	}
	if failure.Turn.Error == nil || failure.Turn.Error.Message != "boom" {
		t.Fatalf("failure message = %+v", failure.Turn.Error)
	}
	if result.Completion.Turn.Error == nil || result.Completion.Turn.Error.Message != "boom" {
		t.Fatalf("completion message = %+v", result.Completion.Turn.Error)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestWaitForTurnCollectsReviewOutput(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	client := NewClient(clientConn, nil)
	defer func() {
		reportCleanupError(t, "client.Close()", client.Close())
	}()

	serverDone := make(chan error, 1)
	go func() {
		defer close(serverDone)
		defer func() {
			reportCleanupError(t, "serverConn.Close()", serverConn.Close())
		}()

		encoder := json.NewEncoder(serverConn)
		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationItemCompleted,
			Params: ItemCompletedNotification{
				ThreadID: "thread_123",
				TurnID:   "turn_review_123",
				Item: ThreadItem{
					Type:   ItemTypeExitedReviewMode,
					ID:     "item_review_123",
					Review: "Looks solid overall.",
				},
			},
		}); err != nil {
			serverDone <- err
			return
		}

		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationTurnCompleted,
			Params: TurnCompletedNotification{
				ThreadID: "thread_123",
				Turn: Turn{
					ID:     "turn_review_123",
					Status: TurnStatusCompleted,
				},
			},
		}); err != nil {
			serverDone <- err
			return
		}

		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	result, err := client.WaitForTurn(ctx, "thread_123", "turn_review_123")
	if err != nil {
		t.Fatalf("WaitForTurn() error = %v", err)
	}
	if result.Output != "Looks solid overall." {
		t.Fatalf("WaitForTurn().Output = %q", result.Output)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestWaitForReviewReturnsExitedReviewModeEarly(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	client := NewClient(clientConn, nil)
	defer func() {
		reportCleanupError(t, "client.Close()", client.Close())
	}()

	serverDone := make(chan error, 1)
	go func() {
		defer close(serverDone)
		defer func() {
			reportCleanupError(t, "serverConn.Close()", serverConn.Close())
		}()

		encoder := json.NewEncoder(serverConn)
		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationItemCompleted,
			Params: ItemCompletedNotification{
				ThreadID: "thread_123",
				TurnID:   "turn_review_123",
				Item: ThreadItem{
					Type:   ItemTypeExitedReviewMode,
					ID:     "item_review_123",
					Review: "Review findings.",
				},
			},
		}); err != nil {
			serverDone <- err
			return
		}

		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	result, err := client.WaitForReview(ctx, "thread_123", "turn_review_123")
	if err != nil {
		t.Fatalf("WaitForReview() error = %v", err)
	}
	if result.Output != "Review findings." {
		t.Fatalf("WaitForReview().Output = %q", result.Output)
	}
	if result.Turn != nil {
		t.Fatalf("WaitForReview().Turn = %+v, want nil before turn completion", result.Turn)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestWaitForReviewFallsBackToTurnCompletion(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	client := NewClient(clientConn, nil)
	defer func() {
		reportCleanupError(t, "client.Close()", client.Close())
	}()

	serverDone := make(chan error, 1)
	go func() {
		defer close(serverDone)
		defer func() {
			reportCleanupError(t, "serverConn.Close()", serverConn.Close())
		}()

		encoder := json.NewEncoder(serverConn)
		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationAgentMessageDelta,
			Params: AgentMessageDeltaNotification{
				ThreadID: "thread_123",
				TurnID:   "turn_review_123",
				ItemID:   "item_123",
				Delta:    "No findings.",
			},
		}); err != nil {
			serverDone <- err
			return
		}

		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationTurnCompleted,
			Params: TurnCompletedNotification{
				ThreadID: "thread_123",
				Turn: Turn{
					ID:     "turn_review_123",
					Status: TurnStatusCompleted,
				},
			},
		}); err != nil {
			serverDone <- err
			return
		}

		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	result, err := client.WaitForReview(ctx, "thread_123", "turn_review_123")
	if err != nil {
		t.Fatalf("WaitForReview() error = %v", err)
	}
	if result.Output != "No findings." {
		t.Fatalf("WaitForReview().Output = %q", result.Output)
	}
	if result.Turn == nil || result.Turn.Status != TurnStatusCompleted {
		t.Fatalf("WaitForReview().Turn = %+v", result.Turn)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func serveSuccessfulRun(conn net.Conn, done chan<- error) {
	defer close(done)

	err := serveRun(conn, false)
	if closeErr := conn.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	done <- err
}

func serveFailedRun(conn net.Conn, done chan<- error) {
	defer close(done)

	err := serveRun(conn, true)
	if closeErr := conn.Close(); closeErr != nil && err == nil {
		err = closeErr
	}
	done <- err
}

func serveRun(conn net.Conn, fail bool) error {
	decoder := json.NewDecoder(conn)
	encoder := json.NewEncoder(conn)

	var initialize rpcEnvelope
	if err := decoder.Decode(&initialize); err != nil {
		return err
	}
	if initialize.Method != MethodInitialize {
		return errors.New("expected initialize")
	}
	if err := encoder.Encode(outboundResponse{
		JSONRPC: "2.0",
		ID:      initialize.ID,
		Result:  InitializeResponse{UserAgent: "codex-cli 0.104.0"},
	}); err != nil {
		return err
	}

	var initialized rpcEnvelope
	if err := decoder.Decode(&initialized); err != nil {
		return err
	}
	if initialized.Method != NotificationInitialized {
		return errors.New("expected initialized")
	}

	var threadStart rpcEnvelope
	if err := decoder.Decode(&threadStart); err != nil {
		return err
	}
	if threadStart.Method != MethodThreadStart {
		return errors.New("expected thread/start")
	}
	if err := encoder.Encode(outboundResponse{
		JSONRPC: "2.0",
		ID:      threadStart.ID,
		Result: ThreadStartResponse{
			Thread:         Thread{ID: "thread_123"},
			Model:          "gpt-5",
			ModelProvider:  "openai",
			CWD:            "/tmp/work",
			ApprovalPolicy: ApprovalNever,
			Sandbox:        SandboxPolicy{Type: "dangerFullAccess"},
		},
	}); err != nil {
		return err
	}

	var turnStart rpcEnvelope
	if err := decoder.Decode(&turnStart); err != nil {
		return err
	}
	if turnStart.Method != MethodTurnStart {
		return errors.New("expected turn/start")
	}

	var turnParams TurnStartParams
	if err := json.Unmarshal(turnStart.Params, &turnParams); err != nil {
		return err
	}
	if turnParams.ThreadID != "thread_123" {
		return errors.New("unexpected thread id on turn/start")
	}

	if err := encoder.Encode(outboundResponse{
		JSONRPC: "2.0",
		ID:      turnStart.ID,
		Result:  TurnStartResponse{Turn: Turn{ID: "turn_123", Status: TurnStatusInProgress}},
	}); err != nil {
		return err
	}

	if fail {
		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationError,
			Params: ErrorNotification{
				ThreadID: "thread_123",
				TurnID:   "turn_123",
				Error: TurnError{
					Message: "boom",
				},
			},
		}); err != nil {
			return err
		}
		return encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationTurnCompleted,
			Params: TurnCompletedNotification{
				ThreadID: "thread_123",
				Turn: Turn{
					ID:     "turn_123",
					Status: TurnStatusFailed,
					Error: &TurnError{
						Message: "boom",
					},
				},
			},
		})
	}

	if err := encoder.Encode(outboundNotification{
		JSONRPC: "2.0",
		Method:  NotificationAgentMessageDelta,
		Params: AgentMessageDeltaNotification{
			ThreadID: "thread_123",
			TurnID:   "turn_123",
			ItemID:   "item_123",
			Delta:    "Hello ",
		},
	}); err != nil {
		return err
	}
	if err := encoder.Encode(outboundNotification{
		JSONRPC: "2.0",
		Method:  NotificationAgentMessageDelta,
		Params: AgentMessageDeltaNotification{
			ThreadID: "thread_123",
			TurnID:   "turn_123",
			ItemID:   "item_123",
			Delta:    "world",
		},
	}); err != nil {
		return err
	}
	if err := encoder.Encode(outboundNotification{
		JSONRPC: "2.0",
		Method:  NotificationItemCompleted,
		Params: ItemCompletedNotification{
			ThreadID: "thread_123",
			TurnID:   "turn_123",
			Item: ThreadItem{
				Type: ItemTypeAgentMessage,
				ID:   "item_123",
				Text: "Hello world",
			},
		},
	}); err != nil {
		return err
	}
	return encoder.Encode(outboundNotification{
		JSONRPC: "2.0",
		Method:  NotificationTurnCompleted,
		Params: TurnCompletedNotification{
			ThreadID: "thread_123",
			Turn: Turn{
				ID:     "turn_123",
				Status: TurnStatusCompleted,
			},
		},
	})
}
