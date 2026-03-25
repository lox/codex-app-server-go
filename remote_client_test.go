package appserver

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/coder/websocket"
	"github.com/coder/websocket/wsjson"
)

func TestConnectRemoteAppServerPreservesEarlyNotifications(t *testing.T) {
	t.Parallel()

	server := startWebSocketServer(t, func(conn *websocket.Conn) {
		ctx := context.Background()

		var initialize map[string]any
		if err := wsjson.Read(ctx, conn, &initialize); err != nil {
			t.Errorf("read initialize: %v", err)
			return
		}
		if initialize["method"] != MethodInitialize {
			t.Errorf("initialize method = %v", initialize["method"])
			return
		}

		if err := wsjson.Write(ctx, conn, map[string]any{
			"id":     initialize["id"],
			"result": map[string]any{"userAgent": "codex-cli 0.104.0"},
		}); err != nil {
			t.Errorf("write initialize response: %v", err)
			return
		}
		if err := wsjson.Write(ctx, conn, map[string]any{
			"method": "account/updated",
			"params": map[string]any{"account": map[string]any{"type": "apiKey"}},
		}); err != nil {
			t.Errorf("write early notification: %v", err)
			return
		}

		var initialized map[string]any
		if err := wsjson.Read(ctx, conn, &initialized); err != nil {
			t.Errorf("read initialized: %v", err)
			return
		}
		if initialized["method"] != NotificationInitialized {
			t.Errorf("initialized method = %v", initialized["method"])
		}
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	client, err := ConnectRemoteAppServer(ctx, RemoteAppServerConnectArgs{
		WebSocketURL:  serverURLToWebSocket(server.URL),
		ClientName:    "go-test-client",
		ClientVersion: "0.1.0",
	})
	if err != nil {
		t.Fatalf("ConnectRemoteAppServer() error = %v", err)
	}
	defer func() {
		reportCleanupError(t, "client.Shutdown()", client.Shutdown())
	}()

	event, err := client.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent() error = %v", err)
	}
	if event.Kind != EventServerNotification || event.Notification == nil || event.Notification.Method != "account/updated" {
		t.Fatalf("event = %+v", event)
	}
}

func TestRemoteAppServerResolveServerRequest(t *testing.T) {
	t.Parallel()

	resolved := make(chan error, 1)
	server := startWebSocketServer(t, func(conn *websocket.Conn) {
		defer close(resolved)
		ctx := context.Background()

		var initialize map[string]any
		if err := wsjson.Read(ctx, conn, &initialize); err != nil {
			resolved <- err
			return
		}
		if err := wsjson.Write(ctx, conn, map[string]any{
			"id":     initialize["id"],
			"result": map[string]any{"userAgent": "codex-cli 0.104.0"},
		}); err != nil {
			resolved <- err
			return
		}

		var initialized map[string]any
		if err := wsjson.Read(ctx, conn, &initialized); err != nil {
			resolved <- err
			return
		}

		if err := wsjson.Write(ctx, conn, map[string]any{
			"id":     "req_123",
			"method": "tool/requestUserInput",
			"params": map[string]any{"question": "continue?"},
		}); err != nil {
			resolved <- err
			return
		}

		var response map[string]any
		if err := wsjson.Read(ctx, conn, &response); err != nil {
			resolved <- err
			return
		}
		if response["id"] != "req_123" {
			resolved <- errors.New("unexpected response id")
			return
		}

		result, _ := response["result"].(map[string]any)
		if result["answer"] != "ok" {
			resolved <- errors.New("unexpected response payload")
			return
		}

		resolved <- nil
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	client, err := ConnectRemoteAppServer(ctx, RemoteAppServerConnectArgs{
		WebSocketURL:  serverURLToWebSocket(server.URL),
		ClientName:    "go-test-client",
		ClientVersion: "0.1.0",
	})
	if err != nil {
		t.Fatalf("ConnectRemoteAppServer() error = %v", err)
	}
	defer func() {
		reportCleanupError(t, "client.Shutdown()", client.Shutdown())
	}()

	event, err := client.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent() error = %v", err)
	}
	if event.Kind != EventServerRequest || event.Request == nil {
		t.Fatalf("event = %+v", event)
	}

	if err := client.ResolveServerRequest(event.Request.ID, map[string]string{"answer": "ok"}); err != nil {
		t.Fatalf("ResolveServerRequest() error = %v", err)
	}

	if err := <-resolved; err != nil {
		t.Fatalf("server error = %v", err)
	}
}

func TestRemoteAppServerDisconnectedEvent(t *testing.T) {
	t.Parallel()

	server := startWebSocketServer(t, func(conn *websocket.Conn) {
		ctx := context.Background()

		var initialize map[string]any
		if err := wsjson.Read(ctx, conn, &initialize); err != nil {
			t.Errorf("read initialize: %v", err)
			return
		}
		if err := wsjson.Write(ctx, conn, map[string]any{
			"id":     initialize["id"],
			"result": map[string]any{"userAgent": "codex-cli 0.104.0"},
		}); err != nil {
			t.Errorf("write initialize response: %v", err)
			return
		}

		var initialized map[string]any
		if err := wsjson.Read(ctx, conn, &initialized); err != nil {
			t.Errorf("read initialized: %v", err)
			return
		}

		_ = conn.Close(websocket.StatusNormalClosure, "done")
	})
	defer server.Close()

	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
	defer cancel()

	client, err := ConnectRemoteAppServer(ctx, RemoteAppServerConnectArgs{
		WebSocketURL:  serverURLToWebSocket(server.URL),
		ClientName:    "go-test-client",
		ClientVersion: "0.1.0",
	})
	if err != nil {
		t.Fatalf("ConnectRemoteAppServer() error = %v", err)
	}
	defer func() {
		reportCleanupError(t, "client.Shutdown()", client.Shutdown())
	}()

	event, err := client.NextEvent(ctx)
	if err != nil {
		t.Fatalf("NextEvent() error = %v", err)
	}
	if event.Kind != EventDisconnected {
		t.Fatalf("event.Kind = %q, want disconnected", event.Kind)
	}
}

func startWebSocketServer(t *testing.T, handler func(conn *websocket.Conn)) *httptest.Server {
	t.Helper()

	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		conn, err := websocket.Accept(w, r, nil)
		if err != nil {
			t.Errorf("websocket.Accept() error = %v", err)
			return
		}
		handler(conn)
	}))
	return server
}

func serverURLToWebSocket(serverURL string) string {
	return "ws" + strings.TrimPrefix(serverURL, "http")
}
