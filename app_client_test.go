package appserver

import (
	"context"
	"encoding/json"
	"errors"
	"net"
	"testing"
	"time"
)

func TestAppServerClientLaggedBeforeMustDeliverEvent(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	rpc := NewClient(clientConn, nil)
	client, err := NewAppServerClient(rpc, &AppServerClientConfig{EventBuffer: 1})
	if err != nil {
		t.Fatalf("NewAppServerClient() error = %v", err)
	}
	defer func() {
		reportCleanupError(t, "client.Shutdown()", client.Shutdown())
	}()

	serverDone := make(chan error, 1)
	sent := make(chan struct{})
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
				TurnID:   "turn_123",
				Item: ThreadItem{
					Type: ItemTypeAgentMessage,
					ID:   "item_1",
					Text: "first",
				},
			},
		}); err != nil {
			serverDone <- err
			return
		}
		for _, id := range []string{"item_2", "item_3", "item_4", "item_5"} {
			if err := encoder.Encode(outboundNotification{
				JSONRPC: "2.0",
				Method:  NotificationItemCompleted,
				Params: ItemCompletedNotification{
					ThreadID: "thread_123",
					TurnID:   "turn_123",
					Item: ThreadItem{
						Type: ItemTypeAgentMessage,
						ID:   id,
						Text: id,
					},
				},
			}); err != nil {
				serverDone <- err
				return
			}
		}
		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationTurnCompleted,
			Params: TurnCompletedNotification{
				ThreadID: "thread_123",
				Turn: Turn{
					ID:     "turn_123",
					Status: TurnStatusCompleted,
				},
			},
		}); err != nil {
			serverDone <- err
			return
		}

		close(sent)

		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case <-sent:
	}

	first, err := client.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent(first) error = %v", err)
	}
	if first.Kind != EventServerNotification || first.Notification == nil || first.Notification.Method != NotificationItemCompleted {
		t.Fatalf("first event = %+v", first)
	}

	sawLagged := false
	for {
		event, err := client.NextEvent(ctx)
		if err != nil {
			t.Fatalf("NextEvent(loop) error = %v", err)
		}

		switch {
		case event.Kind == EventLagged && event.Skipped > 0:
			sawLagged = true
		case event.Kind == EventServerNotification && event.Notification != nil && event.Notification.Method == NotificationItemCompleted:
			// Ordinary notifications may still drain before the lag marker is emitted.
		case event.Kind == EventServerNotification && event.Notification != nil && event.Notification.Method == NotificationTurnCompleted:
			if !sawLagged {
				t.Fatalf("turn/completed arrived without prior lagged event")
			}
			goto done
		default:
			t.Fatalf("unexpected event = %+v", event)
		}
	}
done:

	if err := <-serverDone; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestAppServerClientRejectsDroppedServerRequest(t *testing.T) {
	t.Parallel()

	clientConn, serverConn := net.Pipe()
	rpc := NewClient(clientConn, nil)
	client, err := NewAppServerClient(rpc, &AppServerClientConfig{EventBuffer: 1})
	if err != nil {
		t.Fatalf("NewAppServerClient() error = %v", err)
	}
	defer func() {
		reportCleanupError(t, "client.Shutdown()", client.Shutdown())
	}()

	serverDone := make(chan error, 1)
	go func() {
		defer close(serverDone)
		defer func() {
			reportCleanupError(t, "serverConn.Close()", serverConn.Close())
		}()

		encoder := json.NewEncoder(serverConn)
		decoder := json.NewDecoder(serverConn)

		if err := encoder.Encode(outboundNotification{
			JSONRPC: "2.0",
			Method:  NotificationItemCompleted,
			Params: ItemCompletedNotification{
				ThreadID: "thread_123",
				TurnID:   "turn_123",
				Item:     ThreadItem{Type: ItemTypeAgentMessage, ID: "item_1", Text: "busy"},
			},
		}); err != nil {
			serverDone <- err
			return
		}

		if err := encoder.Encode(map[string]any{
			"jsonrpc": "2.0",
			"id":      "req_123",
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
		if got := normalizeID(response.ID); got != "req_123" {
			serverDone <- errors.New("unexpected rejected request id")
			return
		}
		if response.Error == nil || response.Error.Code != queueFullErrorCode {
			serverDone <- errors.New("expected queue full rejection")
			return
		}

		serverDone <- nil
	}()

	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()

	select {
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	case err := <-serverDone:
		if err != nil {
			t.Fatalf("server error = %v", err)
		}
	}

	event, err := client.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent() error = %v", err)
	}
	if event.Kind != EventServerNotification {
		t.Fatalf("event.Kind = %q, want server notification", event.Kind)
	}
}
