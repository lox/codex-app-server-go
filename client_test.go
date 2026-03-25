package appserver

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"
)

func TestClientInitializeAndNotifications(t *testing.T) {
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

		decoder := json.NewDecoder(serverConn)
		encoder := json.NewEncoder(serverConn)

		var request rpcEnvelope
		if err := decoder.Decode(&request); err != nil {
			serverDone <- err
			return
		}
		if request.Method != MethodInitialize {
			serverDone <- errors.New("unexpected method")
			return
		}

		if err := encoder.Encode(outboundResponse{
			JSONRPC: "2.0",
			ID:      request.ID,
			Result:  InitializeResponse{UserAgent: "codex-cli 0.104.0"},
		}); err != nil {
			serverDone <- err
			return
		}

		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationThreadStarted,
			Params: ThreadStartedNotification{
				Thread: Thread{ID: "thread_123"},
			},
		}); err != nil {
			serverDone <- err
			return
		}

		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	response, err := client.Initialize(ctx, InitializeParams{
		ClientInfo: ClientInfo{Name: "sdk-test", Version: "dev"},
	})
	if err != nil {
		t.Fatalf("Initialize() error = %v", err)
	}
	if response.UserAgent != "codex-cli 0.104.0" {
		t.Fatalf("Initialize().UserAgent = %q", response.UserAgent)
	}

	notification := <-client.Notifications()
	if notification.Method != NotificationThreadStarted {
		t.Fatalf("notification.Method = %q", notification.Method)
	}

	var started ThreadStartedNotification
	if err := notification.Decode(&started); err != nil {
		t.Fatalf("notification.Decode() error = %v", err)
	}
	if started.Thread.ID != "thread_123" {
		t.Fatalf("started.Thread.ID = %q", started.Thread.ID)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestClientServerRequestReply(t *testing.T) {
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
		decoder := json.NewDecoder(serverConn)

		if err := encoder.Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      7,
			"method":  "tool/requestUserInput",
			"params":  map[string]any{"question": "continue?"},
		}); err != nil {
			serverDone <- err
			return
		}

		var response rpcEnvelope
		if err := decoder.Decode(&response); err != nil {
			serverDone <- err
			return
		}
		if got := normalizeID(response.ID); got != "7" {
			serverDone <- errors.New("unexpected response id")
			return
		}

		var payload struct {
			Answer string `json:"answer"`
		}
		if err := json.Unmarshal(response.Result, &payload); err != nil {
			serverDone <- err
			return
		}
		if payload.Answer != "ok" {
			serverDone <- errors.New("unexpected response payload")
			return
		}

		serverDone <- nil
	}()

	request := <-client.Requests()
	if request.Method != "tool/requestUserInput" {
		t.Fatalf("request.Method = %q", request.Method)
	}

	if err := client.Respond(request.ID, map[string]string{"answer": "ok"}); err != nil {
		t.Fatalf("Respond() error = %v", err)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestClientReviewStart(t *testing.T) {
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

		decoder := json.NewDecoder(serverConn)
		encoder := json.NewEncoder(serverConn)

		var request rpcEnvelope
		if err := decoder.Decode(&request); err != nil {
			serverDone <- err
			return
		}
		if request.Method != MethodReviewStart {
			serverDone <- errors.New("unexpected method")
			return
		}

		var params ReviewStartParams
		if err := json.Unmarshal(request.Params, &params); err != nil {
			serverDone <- err
			return
		}
		if params.ThreadID != "thread_123" {
			serverDone <- errors.New("unexpected thread id")
			return
		}
		if params.Target.Type != ReviewTargetTypeBaseBranch || params.Target.Branch != "main" {
			serverDone <- errors.New("unexpected review target")
			return
		}
		if params.Delivery == nil || *params.Delivery != ReviewDeliveryDetached {
			serverDone <- errors.New("unexpected delivery")
			return
		}

		if err := encoder.Encode(outboundResponse{
			JSONRPC: "2.0",
			ID:      request.ID,
			Result: ReviewStartResponse{
				Turn:           Turn{ID: "turn_456", Status: TurnStatusInProgress},
				ReviewThreadID: "thread_review_456",
			},
		}); err != nil {
			serverDone <- err
			return
		}

		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	delivery := ReviewDeliveryDetached
	response, err := client.ReviewStart(ctx, ReviewStartParams{
		ThreadID: "thread_123",
		Target:   NewBaseBranchReviewTarget("main"),
		Delivery: &delivery,
	})
	if err != nil {
		t.Fatalf("ReviewStart() error = %v", err)
	}
	if response.Turn.ID != "turn_456" {
		t.Fatalf("ReviewStart().Turn.ID = %q", response.Turn.ID)
	}
	if response.ReviewThreadID != "thread_review_456" {
		t.Fatalf("ReviewStart().ReviewThreadID = %q", response.ReviewThreadID)
	}

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}
