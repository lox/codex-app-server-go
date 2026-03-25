package appserver

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	defaultNotificationBuffer = 256
	defaultRequestBuffer      = 16
)

// ErrClosed reports that the client connection is no longer available.
var ErrClosed = errors.New("appserver: client closed")

// ClientConfig controls channel sizing for a Client.
type ClientConfig struct {
	NotificationBuffer int
	RequestBuffer      int
}

// Notification is a server-sent JSON-RPC notification.
type Notification struct {
	Method string
	Params json.RawMessage
}

// Decode unmarshals the notification payload into v.
func (n Notification) Decode(v any) error {
	if len(n.Params) == 0 {
		return nil
	}
	return json.Unmarshal(n.Params, v)
}

// ServerRequest is a server-initiated JSON-RPC request.
type ServerRequest struct {
	ID     json.RawMessage
	Method string
	Params json.RawMessage
}

// Decode unmarshals the request payload into v.
func (r ServerRequest) Decode(v any) error {
	if len(r.Params) == 0 {
		return nil
	}
	return json.Unmarshal(r.Params, v)
}

// RPCError is returned when the server replies with a JSON-RPC error.
type RPCError struct {
	Code    int
	Message string
	Data    json.RawMessage
}

func (e *RPCError) Error() string {
	if e == nil {
		return ""
	}
	if strings.TrimSpace(e.Message) == "" {
		return fmt.Sprintf("rpc error %d", e.Code)
	}
	return fmt.Sprintf("rpc error %d: %s", e.Code, e.Message)
}

type rpcEnvelope struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`
	Error   *rpcError       `json:"error,omitempty"`
}

type rpcError struct {
	Code    int             `json:"code"`
	Message string          `json:"message"`
	Data    json.RawMessage `json:"data,omitempty"`
}

type outboundRequest struct {
	JSONRPC string `json:"jsonrpc,omitempty"`
	ID      int64  `json:"id"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type outboundNotification struct {
	JSONRPC string `json:"jsonrpc,omitempty"`
	Method  string `json:"method"`
	Params  any    `json:"params,omitempty"`
}

type outboundResponse struct {
	JSONRPC string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id"`
	Result  any             `json:"result,omitempty"`
	Error   any             `json:"error,omitempty"`
}

type pendingResponse chan rpcEnvelope

// Client is a low-level JSON-RPC client for codex app-server.
type Client struct {
	conn io.ReadWriteCloser
	enc  *json.Encoder

	writeMu sync.Mutex

	pendingMu sync.Mutex
	pending   map[string]pendingResponse

	notifications chan Notification
	requests      chan ServerRequest

	done      chan struct{}
	closeOnce sync.Once

	errMu       sync.RWMutex
	terminalErr error

	nextID atomic.Int64
}

// NewClient creates a Client and starts its read loop immediately.
func NewClient(conn io.ReadWriteCloser, cfg *ClientConfig) *Client {
	config := ClientConfig{
		NotificationBuffer: defaultNotificationBuffer,
		RequestBuffer:      defaultRequestBuffer,
	}
	if cfg != nil {
		if cfg.NotificationBuffer > 0 {
			config.NotificationBuffer = cfg.NotificationBuffer
		}
		if cfg.RequestBuffer > 0 {
			config.RequestBuffer = cfg.RequestBuffer
		}
	}

	client := &Client{
		conn:          conn,
		enc:           json.NewEncoder(conn),
		pending:       make(map[string]pendingResponse),
		notifications: make(chan Notification, config.NotificationBuffer),
		requests:      make(chan ServerRequest, config.RequestBuffer),
		done:          make(chan struct{}),
	}
	go client.readLoop()
	return client
}

// Notifications returns the stream of server notifications.
func (c *Client) Notifications() <-chan Notification {
	return c.notifications
}

// Requests returns the stream of server-initiated requests.
func (c *Client) Requests() <-chan ServerRequest {
	return c.requests
}

// Done is closed when the underlying connection stops.
func (c *Client) Done() <-chan struct{} {
	return c.done
}

// Err returns the terminal client error after Done is closed.
func (c *Client) Err() error {
	c.errMu.RLock()
	defer c.errMu.RUnlock()
	return c.terminalErr
}

// Close closes the underlying transport and waits for the read loop to stop.
func (c *Client) Close() error {
	_ = c.conn.Close()
	<-c.done
	return nil
}

// Call sends a request and unmarshals the response into result when result is non-nil.
func (c *Client) Call(ctx context.Context, method string, params any, result any) error {
	raw, err := c.CallRaw(ctx, method, params)
	if err != nil {
		return err
	}
	if result == nil || len(raw) == 0 {
		return nil
	}
	if err := json.Unmarshal(raw, result); err != nil {
		return fmt.Errorf("decode %s response: %w", method, err)
	}
	return nil
}

// CallRaw sends a request and returns the raw JSON response body.
func (c *Client) CallRaw(ctx context.Context, method string, params any) (json.RawMessage, error) {
	select {
	case <-c.done:
		return nil, c.errOrClosed()
	default:
	}

	id := c.nextID.Add(1)
	key := strconv.FormatInt(id, 10)
	respCh := make(pendingResponse, 1)

	c.pendingMu.Lock()
	c.pending[key] = respCh
	c.pendingMu.Unlock()

	defer func() {
		c.pendingMu.Lock()
		if current, ok := c.pending[key]; ok && current == respCh {
			delete(c.pending, key)
		}
		c.pendingMu.Unlock()
	}()

	if err := c.writeJSON(outboundRequest{
		JSONRPC: "2.0",
		ID:      id,
		Method:  method,
		Params:  params,
	}); err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case response, ok := <-respCh:
		if !ok {
			return nil, c.errOrClosed()
		}
		if response.Error != nil {
			return nil, &RPCError{
				Code:    response.Error.Code,
				Message: response.Error.Message,
				Data:    cloneRaw(response.Error.Data),
			}
		}
		return cloneRaw(response.Result), nil
	}
}

// Notify sends a JSON-RPC notification.
func (c *Client) Notify(method string, params any) error {
	return c.writeJSON(outboundNotification{
		JSONRPC: "2.0",
		Method:  method,
		Params:  params,
	})
}

// Respond replies to a server-initiated request.
func (c *Client) Respond(id json.RawMessage, result any) error {
	return c.writeJSON(outboundResponse{
		JSONRPC: "2.0",
		ID:      cloneRaw(id),
		Result:  result,
	})
}

// RespondError replies to a server-initiated request with an error.
func (c *Client) RespondError(id json.RawMessage, code int, message string, data any) error {
	return c.writeJSON(outboundResponse{
		JSONRPC: "2.0",
		ID:      cloneRaw(id),
		Error: map[string]any{
			"code":    code,
			"message": message,
			"data":    data,
		},
	})
}

// Initialize sends initialize.
func (c *Client) Initialize(ctx context.Context, params InitializeParams) (*InitializeResponse, error) {
	var response InitializeResponse
	if err := c.Call(ctx, MethodInitialize, params, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// Initialized sends the post-initialize notification.
func (c *Client) Initialized() error {
	return c.Notify(NotificationInitialized, nil)
}

// ThreadStart sends thread/start.
func (c *Client) ThreadStart(ctx context.Context, params ThreadStartParams) (*ThreadStartResponse, error) {
	var response ThreadStartResponse
	if err := c.Call(ctx, MethodThreadStart, params, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// ReviewStart sends review/start.
func (c *Client) ReviewStart(ctx context.Context, params ReviewStartParams) (*ReviewStartResponse, error) {
	var response ReviewStartResponse
	if err := c.Call(ctx, MethodReviewStart, params, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

// TurnStart sends turn/start.
func (c *Client) TurnStart(ctx context.Context, params TurnStartParams) (*TurnStartResponse, error) {
	var response TurnStartResponse
	if err := c.Call(ctx, MethodTurnStart, params, &response); err != nil {
		return nil, err
	}
	return &response, nil
}

func (c *Client) readLoop() {
	decoder := json.NewDecoder(c.conn)
	for {
		var message rpcEnvelope
		if err := decoder.Decode(&message); err != nil {
			c.shutdown(err)
			return
		}
		c.dispatch(message)
	}
}

func (c *Client) dispatch(message rpcEnvelope) {
	switch {
	case message.Method != "" && len(message.ID) > 0:
		request := ServerRequest{
			ID:     cloneRaw(message.ID),
			Method: message.Method,
			Params: cloneRaw(message.Params),
		}
		select {
		case c.requests <- request:
		case <-c.done:
		}
	case message.Method != "":
		notification := Notification{
			Method: message.Method,
			Params: cloneRaw(message.Params),
		}
		select {
		case c.notifications <- notification:
		case <-c.done:
		}
	case len(message.ID) > 0:
		key := normalizeID(message.ID)
		c.pendingMu.Lock()
		ch, ok := c.pending[key]
		if ok {
			delete(c.pending, key)
		}
		c.pendingMu.Unlock()
		if ok {
			ch <- message
			close(ch)
		}
	}
}

func (c *Client) writeJSON(message any) error {
	select {
	case <-c.done:
		return c.errOrClosed()
	default:
	}

	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if err := c.enc.Encode(message); err != nil {
		return err
	}
	return nil
}

func (c *Client) shutdown(err error) {
	c.closeOnce.Do(func() {
		if err == nil {
			err = ErrClosed
		}
		c.errMu.Lock()
		c.terminalErr = err
		c.errMu.Unlock()

		c.pendingMu.Lock()
		pending := c.pending
		c.pending = nil
		c.pendingMu.Unlock()

		for _, ch := range pending {
			close(ch)
		}

		close(c.done)
		close(c.notifications)
		close(c.requests)
	})
}

func (c *Client) errOrClosed() error {
	if err := c.Err(); err != nil {
		return err
	}
	return ErrClosed
}

func cloneRaw(raw json.RawMessage) json.RawMessage {
	if len(raw) == 0 {
		return nil
	}
	return append(json.RawMessage(nil), raw...)
}

func normalizeID(raw json.RawMessage) string {
	if len(raw) == 0 {
		return ""
	}

	var stringID string
	if err := json.Unmarshal(raw, &stringID); err == nil {
		return stringID
	}

	var intID int64
	if err := json.Unmarshal(raw, &intID); err == nil {
		return strconv.FormatInt(intID, 10)
	}

	return strings.TrimSpace(string(raw))
}
