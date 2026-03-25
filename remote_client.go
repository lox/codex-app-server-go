package appserver

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/coder/websocket"
)

const (
	defaultRemoteConnectTimeout    = 10 * time.Second
	defaultRemoteInitializeTimeout = 10 * time.Second
)

// RemoteAppServerConnectArgs controls how a websocket-backed client connects
// to a remote app-server instance.
type RemoteAppServerConnectArgs struct {
	WebSocketURL string

	ClientName    string
	ClientTitle   *string
	ClientVersion string

	ExperimentalAPI           bool
	OptOutNotificationMethods []string

	ConnectTimeout    time.Duration
	InitializeTimeout time.Duration
	EventBuffer       int
}

func (a RemoteAppServerConnectArgs) initializeParams() InitializeParams {
	params := InitializeParams{
		ClientInfo: ClientInfo{
			Name:    a.ClientName,
			Title:   a.ClientTitle,
			Version: a.ClientVersion,
		},
	}

	if a.ExperimentalAPI || len(a.OptOutNotificationMethods) > 0 {
		params.Capabilities = &InitializeCapabilities{
			ExperimentalAPI:           a.ExperimentalAPI,
			OptOutNotificationMethods: append([]string(nil), a.OptOutNotificationMethods...),
		}
	}

	return params
}

func (a RemoteAppServerConnectArgs) validate() error {
	switch {
	case a.WebSocketURL == "":
		return errors.New("appserver: websocket URL is required")
	case a.ClientName == "":
		return errors.New("appserver: client name is required")
	case a.ClientVersion == "":
		return errors.New("appserver: client version is required")
	default:
		return nil
	}
}

func (a RemoteAppServerConnectArgs) connectTimeout() time.Duration {
	if a.ConnectTimeout > 0 {
		return a.ConnectTimeout
	}
	return defaultRemoteConnectTimeout
}

func (a RemoteAppServerConnectArgs) initializeTimeout() time.Duration {
	if a.InitializeTimeout > 0 {
		return a.InitializeTimeout
	}
	return defaultRemoteInitializeTimeout
}

// RemoteAppServerClient is the websocket-backed client facade ported from the
// Rust `app-server-client` crate's remote transport.
type RemoteAppServerClient struct {
	*AppServerClient
	url string
}

// ConnectRemoteAppServer dials a websocket app-server endpoint, performs the
// initialize/initialized handshake, and returns a ready-to-use client.
func ConnectRemoteAppServer(ctx context.Context, args RemoteAppServerConnectArgs) (*RemoteAppServerClient, error) {
	if err := args.validate(); err != nil {
		return nil, err
	}

	connectCtx, cancel := context.WithTimeout(ctx, args.connectTimeout())
	defer cancel()

	conn, _, err := websocket.Dial(connectCtx, args.WebSocketURL, nil)
	if err != nil {
		return nil, fmt.Errorf("connect to remote app-server at %q: %w", args.WebSocketURL, err)
	}

	rpc := NewClient(newWebsocketConn(args.WebSocketURL, conn), nil)
	cleanup := func(closeErr error) (*RemoteAppServerClient, error) {
		_ = rpc.Close()
		return nil, closeErr
	}

	initializeCtx, initializeCancel := context.WithTimeout(ctx, args.initializeTimeout())
	defer initializeCancel()

	if _, err := rpc.Initialize(initializeCtx, args.initializeParams()); err != nil {
		return cleanup(fmt.Errorf("initialize remote app-server at %q: %w", args.WebSocketURL, err))
	}
	if err := rpc.Initialized(); err != nil {
		return cleanup(fmt.Errorf("send initialized notification to remote app-server at %q: %w", args.WebSocketURL, err))
	}

	client, err := NewAppServerClient(rpc, &AppServerClientConfig{
		EventBuffer: args.EventBuffer,
	})
	if err != nil {
		return cleanup(err)
	}

	return &RemoteAppServerClient{
		AppServerClient: client,
		url:             args.WebSocketURL,
	}, nil
}

// URL returns the websocket URL used for the remote connection.
func (c *RemoteAppServerClient) URL() string {
	if c == nil {
		return ""
	}
	return c.url
}
