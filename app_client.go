package appserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"sync"
)

const (
	defaultEventBufferSize = 128
	queueFullErrorCode     = -32001
)

// RequestResult is the raw JSON result body returned for a successful request.
type RequestResult = json.RawMessage

// RequestCaller can issue raw app-server requests.
type RequestCaller interface {
	Request(ctx context.Context, method string, params any) (RequestResult, error)
}

// AppServerEventKind identifies the type of a high-level app-server event.
type AppServerEventKind string

const (
	// EventLagged indicates one or more events were dropped because the
	// consumer fell behind on the bounded event queue.
	EventLagged AppServerEventKind = "lagged"
	// EventServerNotification is a modern typed app-server notification.
	EventServerNotification AppServerEventKind = "server_notification"
	// EventLegacyNotification is a notification outside the known app-server
	// notification set, such as older `codex/event/*` messages.
	EventLegacyNotification AppServerEventKind = "legacy_notification"
	// EventServerRequest is a server-initiated JSON-RPC request that the client
	// must resolve or reject.
	EventServerRequest AppServerEventKind = "server_request"
	// EventDisconnected indicates the underlying transport disconnected.
	EventDisconnected AppServerEventKind = "disconnected"
)

// AppServerEvent is the high-level event surface modeled on the Rust
// `app-server-client` crate.
type AppServerEvent struct {
	Kind         AppServerEventKind
	Skipped      int
	Request      *ServerRequest
	Notification *Notification
	Message      string
}

// AppServerClientConfig controls the bounded event queue for AppServerClient.
type AppServerClientConfig struct {
	EventBuffer int
}

// TypedRequestError distinguishes transport, server, and decode failures for a
// typed request.
type TypedRequestError struct {
	Method    string
	Transport error
	Server    *RPCError
	Decode    error
}

func (e *TypedRequestError) Error() string {
	if e == nil {
		return ""
	}
	switch {
	case e.Transport != nil:
		return fmt.Sprintf("%s transport error: %v", e.Method, e.Transport)
	case e.Server != nil:
		return fmt.Sprintf("%s failed: %s", e.Method, e.Server.Message)
	case e.Decode != nil:
		return fmt.Sprintf("%s response decode error: %v", e.Method, e.Decode)
	default:
		return fmt.Sprintf("%s request failed", e.Method)
	}
}

func (e *TypedRequestError) Unwrap() error {
	switch {
	case e == nil:
		return nil
	case e.Transport != nil:
		return e.Transport
	case e.Server != nil:
		return e.Server
	case e.Decode != nil:
		return e.Decode
	default:
		return nil
	}
}

// AppServerRequestHandle issues requests without owning the event stream.
type AppServerRequestHandle struct {
	rpc *Client
}

// Request sends a raw app-server request.
func (h AppServerRequestHandle) Request(ctx context.Context, method string, params any) (RequestResult, error) {
	return h.rpc.CallRaw(ctx, method, params)
}

// RequestInto sends a request and decodes the successful response into out.
func (h AppServerRequestHandle) RequestInto(ctx context.Context, method string, params any, out any) error {
	return requestInto(ctx, h.rpc, method, params, out)
}

// AppServerClient is a higher-level client facade modeled on the Rust
// `app-server-client` crate. It consumes the low-level Client's server request
// and notification streams and exposes a single bounded event queue.
//
// Do not consume Notifications or Requests directly from the underlying Client
// once this wrapper is created; doing so races the wrapper's event worker.
type AppServerClient struct {
	rpc *Client

	events chan AppServerEvent

	stopOnce sync.Once
	stopCh   chan struct{}
	doneCh   chan struct{}
}

// NewAppServerClient wraps a low-level Client with the higher-level event
// facade.
func NewAppServerClient(rpc *Client, cfg *AppServerClientConfig) (*AppServerClient, error) {
	if rpc == nil {
		return nil, errors.New("appserver: client is required")
	}

	eventBuffer := defaultEventBufferSize
	if cfg != nil && cfg.EventBuffer > 0 {
		eventBuffer = cfg.EventBuffer
	}

	client := &AppServerClient{
		rpc:    rpc,
		events: make(chan AppServerEvent, eventBuffer),
		stopCh: make(chan struct{}),
		doneCh: make(chan struct{}),
	}
	go client.run()
	return client, nil
}

// Request sends a raw app-server request.
func (c *AppServerClient) Request(ctx context.Context, method string, params any) (RequestResult, error) {
	return c.rpc.CallRaw(ctx, method, params)
}

// RequestInto sends a request and decodes the successful response into out.
func (c *AppServerClient) RequestInto(ctx context.Context, method string, params any, out any) error {
	return requestInto(ctx, c.rpc, method, params, out)
}

// Notify sends a client notification.
func (c *AppServerClient) Notify(method string, params any) error {
	return c.rpc.Notify(method, params)
}

// ResolveServerRequest sends a successful response for a pending server
// request.
func (c *AppServerClient) ResolveServerRequest(requestID json.RawMessage, result any) error {
	return c.rpc.Respond(requestID, result)
}

// RejectServerRequest rejects a pending server request with a JSON-RPC error.
func (c *AppServerClient) RejectServerRequest(requestID json.RawMessage, rpcErr RPCError) error {
	return c.rpc.RespondError(requestID, rpcErr.Code, rpcErr.Message, rawToAny(rpcErr.Data))
}

// Events returns the bounded event stream.
func (c *AppServerClient) Events() <-chan AppServerEvent {
	return c.events
}

// NextEvent waits for the next event until ctx is canceled or the client
// shuts down.
func (c *AppServerClient) NextEvent(ctx context.Context) (AppServerEvent, error) {
	select {
	case <-ctx.Done():
		return AppServerEvent{}, ctx.Err()
	case event, ok := <-c.events:
		if !ok {
			if err := c.rpc.Err(); err != nil {
				return AppServerEvent{}, err
			}
			return AppServerEvent{}, io.EOF
		}
		return event, nil
	}
}

// RequestHandle returns a lightweight request-only handle.
func (c *AppServerClient) RequestHandle() AppServerRequestHandle {
	return AppServerRequestHandle{rpc: c.rpc}
}

// Shutdown closes the wrapped connection and stops the event worker.
func (c *AppServerClient) Shutdown() error {
	c.stopOnce.Do(func() {
		close(c.stopCh)
	})
	err := c.rpc.Close()
	<-c.doneCh
	return err
}

func (c *AppServerClient) run() {
	defer close(c.doneCh)
	defer close(c.events)

	notifications := c.rpc.Notifications()
	requests := c.rpc.Requests()
	disconnected := c.rpc.Done()

	var (
		pendingDisconnect *AppServerEvent
		skippedEvents     int
	)

	for notifications != nil || requests != nil || disconnected != nil {
		select {
		case <-c.stopCh:
			return
		case notification, ok := <-notifications:
			if !ok {
				notifications = nil
				continue
			}
			if !c.deliverEvent(classifyNotification(notification), &skippedEvents) {
				return
			}
		case request, ok := <-requests:
			if !ok {
				requests = nil
				continue
			}
			event := AppServerEvent{
				Kind:    EventServerRequest,
				Request: cloneServerRequest(request),
			}
			if !c.deliverEvent(event, &skippedEvents) {
				return
			}
		case <-disconnected:
			pendingDisconnect = &AppServerEvent{
				Kind:    EventDisconnected,
				Message: disconnectMessage(c.rpc.Err()),
			}
			disconnected = nil
		}
	}

	if pendingDisconnect != nil {
		_ = c.deliverEvent(*pendingDisconnect, &skippedEvents)
	}
}

func (c *AppServerClient) deliverEvent(event AppServerEvent, skippedEvents *int) bool {
	if *skippedEvents > 0 {
		lagged := AppServerEvent{
			Kind:    EventLagged,
			Skipped: *skippedEvents,
		}

		if eventRequiresDelivery(event) {
			if !c.sendBlocking(lagged) {
				return false
			}
			*skippedEvents = 0
		} else if c.trySend(lagged) {
			*skippedEvents = 0
		} else {
			*skippedEvents = (*skippedEvents) + 1
			c.rejectDroppedRequest(event)
			return true
		}
	}

	if eventRequiresDelivery(event) {
		return c.sendBlocking(event)
	}

	if c.trySend(event) {
		return true
	}

	*skippedEvents = (*skippedEvents) + 1
	c.rejectDroppedRequest(event)
	return true
}

func (c *AppServerClient) trySend(event AppServerEvent) bool {
	select {
	case <-c.stopCh:
		return false
	case c.events <- event:
		return true
	default:
		return false
	}
}

func (c *AppServerClient) sendBlocking(event AppServerEvent) bool {
	select {
	case <-c.stopCh:
		return false
	case c.events <- event:
		return true
	}
}

func (c *AppServerClient) rejectDroppedRequest(event AppServerEvent) {
	if event.Kind != EventServerRequest || event.Request == nil {
		return
	}

	_ = c.rpc.RespondError(
		event.Request.ID,
		queueFullErrorCode,
		"app-server event queue is full",
		nil,
	)
}

// RequestTyped sends a request with any RequestCaller and decodes the
// successful response into T.
func RequestTyped[T any](ctx context.Context, caller RequestCaller, method string, params any) (T, error) {
	var zero T
	raw, err := caller.Request(ctx, method, params)
	if err != nil {
		var rpcErr *RPCError
		if errors.As(err, &rpcErr) {
			return zero, &TypedRequestError{
				Method: method,
				Server: rpcErr,
			}
		}
		return zero, &TypedRequestError{
			Method:    method,
			Transport: err,
		}
	}

	var result T
	if err := json.Unmarshal(raw, &result); err != nil {
		return zero, &TypedRequestError{
			Method: method,
			Decode: err,
		}
	}
	return result, nil
}

func requestInto(ctx context.Context, rpc *Client, method string, params any, out any) error {
	raw, err := rpc.CallRaw(ctx, method, params)
	if err != nil {
		var rpcErr *RPCError
		if errors.As(err, &rpcErr) {
			return &TypedRequestError{
				Method: method,
				Server: rpcErr,
			}
		}
		return &TypedRequestError{
			Method:    method,
			Transport: err,
		}
	}

	if err := json.Unmarshal(raw, out); err != nil {
		return &TypedRequestError{
			Method: method,
			Decode: err,
		}
	}
	return nil
}

func classifyNotification(notification Notification) AppServerEvent {
	kind := EventLegacyNotification
	if _, ok := knownServerNotificationMethods[notification.Method]; ok {
		kind = EventServerNotification
	}

	return AppServerEvent{
		Kind:         kind,
		Notification: cloneNotification(notification),
	}
}

func eventRequiresDelivery(event AppServerEvent) bool {
	switch event.Kind {
	case EventDisconnected:
		return true
	case EventServerNotification:
		return event.Notification != nil && event.Notification.Method == NotificationTurnCompleted
	case EventLegacyNotification:
		if event.Notification == nil {
			return false
		}
		method := event.Notification.Method
		switch stringsTrimLegacyPrefix(method) {
		case "task_complete", "turn_aborted", "shutdown_complete":
			return true
		default:
			return false
		}
	default:
		return false
	}
}

func stringsTrimLegacyPrefix(method string) string {
	if trimmed, ok := legacyNotificationPrefix(method); ok {
		return trimmed
	}
	return method
}

func legacyNotificationPrefix(method string) (string, bool) {
	const prefix = "codex/event/"
	if len(method) <= len(prefix) || method[:len(prefix)] != prefix {
		return "", false
	}
	return method[len(prefix):], true
}

func disconnectMessage(err error) string {
	switch {
	case err == nil:
		return "app-server disconnected"
	case errors.Is(err, io.EOF), errors.Is(err, ErrClosed):
		return "app-server connection closed"
	default:
		return err.Error()
	}
}

func rawToAny(raw json.RawMessage) any {
	if len(raw) == 0 {
		return nil
	}

	var decoded any
	if err := json.Unmarshal(raw, &decoded); err != nil {
		return string(raw)
	}
	return decoded
}

func cloneNotification(notification Notification) *Notification {
	return &Notification{
		Method: notification.Method,
		Params: cloneRaw(notification.Params),
	}
}

func cloneServerRequest(request ServerRequest) *ServerRequest {
	return &ServerRequest{
		ID:     cloneRaw(request.ID),
		Method: request.Method,
		Params: cloneRaw(request.Params),
	}
}

var knownServerNotificationMethods = map[string]struct{}{
	"error":                                     {},
	"thread/started":                            {},
	"thread/archived":                           {},
	"thread/unarchived":                         {},
	"thread/name/updated":                       {},
	"thread/tokenUsage/updated":                 {},
	"turn/started":                              {},
	"turn/completed":                            {},
	"turn/diff/updated":                         {},
	"turn/plan/updated":                         {},
	"item/started":                              {},
	"item/completed":                            {},
	"rawResponseItem/completed":                 {},
	"item/agentMessage/delta":                   {},
	"item/plan/delta":                           {},
	"item/commandExecution/outputDelta":         {},
	"item/commandExecution/terminalInteraction": {},
	"item/fileChange/outputDelta":               {},
	"item/mcpToolCall/progress":                 {},
	"mcpServer/oauthLogin/completed":            {},
	"account/updated":                           {},
	"account/rateLimits/updated":                {},
	"app/list/updated":                          {},
	"item/reasoning/summaryTextDelta":           {},
	"item/reasoning/summaryPartAdded":           {},
	"item/reasoning/textDelta":                  {},
	"thread/compacted":                          {},
	"model/rerouted":                            {},
	"deprecationNotice":                         {},
	"configWarning":                             {},
	"fuzzyFileSearch/sessionUpdated":            {},
	"fuzzyFileSearch/sessionCompleted":          {},
	"windows/worldWritableWarning":              {},
	"account/login/completed":                   {},
	"authStatusChange":                          {},
	"loginChatGptComplete":                      {},
	"sessionConfigured":                         {},
}
