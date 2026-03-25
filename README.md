# codex-app-server-go

Go client bindings for `codex app-server`.

This package now has two layers:

- a low-level JSON-RPC stream client for stdio/process transports
- a higher-level client facade modeled on the Rust `codex-rs/app-server-client` crate, including:
  - typed request decoding helpers
  - a single bounded event stream
  - lagged/disconnected event reporting
  - server-request resolve/reject helpers
  - a WebSocket-backed remote client

## Sources

- Official docs: [developers.openai.com/codex/app-server](https://developers.openai.com/codex/app-server/)
- Upstream app-server crate: [openai/codex/codex-rs/app-server](https://github.com/openai/codex/tree/main/codex-rs/app-server)
- Upstream client crate: [openai/codex/codex-rs/app-server-client](https://github.com/openai/codex/tree/main/codex-rs/app-server-client)

## What Is Ported

Ported:

- `initialize` / `initialized` handshake
- raw request/response transport over JSON-RPC
- typed `thread/start`, `turn/start`, and `review/start` requests
- stdio/process-backed client support
- WebSocket remote client support
- the Rust client's higher-level event facade shape
- typed request decode helpers and layered decode/server/transport errors
- bounded event queue behavior with lagged markers and auto-rejection of dropped server requests

Not ported:

- the Rust in-process embedder, which depends on linking the app-server runtime and other Codex internals into the same process

## Install

```bash
go get github.com/lox/codex-app-server-go
```

## Tooling

This repo uses `mise.toml` as the source of truth for Go and repo tooling.

```bash
mise install
mise run test
mise run vet
mise run race
mise run lint
```

## Code Review Example

Run Codex's reviewer against a local repository over the app-server protocol:

```bash
go run ./examples/code-review -repo .
```

The default target is the repo's uncommitted changes, including untracked files. The example waits for the review output item itself, and its default timeout is disabled so large diffs do not fail spuriously. You can switch to a base-branch, commit, or custom review target:

```bash
go run ./examples/code-review -repo . -base main
go run ./examples/code-review -repo . -commit 1234567deadbeef -commit-title "Polish tui colors"
go run ./examples/code-review -repo . -instructions "Focus on concurrency risks and missing tests."
```

## Multi-Turn Edit Example

Run multiple editing turns against the same thread so later prompts can build on earlier code changes:

```bash
go run ./examples/multi-turn-edit -repo . \
  -step "Add a package comment to doc.go." \
  -step "Run go test ./... and fix any failures." \
  -step "Summarize the edits you made."
```

The example starts one `workspace-write` thread, sends each `-step` as a new `turn/start` request on that thread, and prints each turn's final assistant message. Use it when you want an inspect -> edit -> verify workflow without creating a fresh thread for every step.

## Stdio Example

```go
package main

import (
	"context"
	"fmt"
	"log"

	appserver "github.com/lox/codex-app-server-go"
)

func main() {
	ctx := context.Background()

	session, err := appserver.Start(ctx, appserver.SessionConfig{
		Dir: "/path/to/workspace",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer session.Close()

	result, err := session.Client().Run(ctx, appserver.RunParams{
		Initialize: &appserver.InitializeParams{
			ClientInfo: appserver.ClientInfo{
				Name:    "example-client",
				Title:   appserver.Ptr("Example Client"),
				Version: "0.1.0",
			},
			Capabilities: &appserver.InitializeCapabilities{
				ExperimentalAPI: true,
			},
		},
		Thread: appserver.ThreadStartParams{
			CWD:                    appserver.Ptr("/path/to/workspace"),
			ApprovalPolicy:         appserver.Ptr(appserver.ApprovalNever),
			Sandbox:                appserver.Ptr(appserver.SandboxWorkspaceWrite),
			Personality:            appserver.Ptr(appserver.PersonalityPragmatic),
			ExperimentalRawEvents:  false,
			PersistExtendedHistory: false,
		},
		Turn: appserver.TurnStartParams{
			Input:  []appserver.UserInput{appserver.TextInput("Summarize this repo.")},
			Effort: appserver.Ptr(appserver.ReasoningMedium),
		},
	})
	if err != nil {
		log.Fatal(err)
	}

	fmt.Println(result.Completion.Output)
}
```

## Remote WebSocket Example

```go
package main

import (
	"context"
	"log"

	appserver "github.com/lox/codex-app-server-go"
)

func main() {
	ctx := context.Background()

	client, err := appserver.ConnectRemoteAppServer(ctx, appserver.RemoteAppServerConnectArgs{
		WebSocketURL: "ws://127.0.0.1:4500",
		ClientName:   "my_product",
		ClientTitle:  appserver.Ptr("My Product"),
		ClientVersion: "0.1.0",
	})
	if err != nil {
		log.Fatal(err)
	}
	defer client.Shutdown()

	raw, err := client.Request(ctx, appserver.MethodThreadStart, appserver.ThreadStartParams{
		Model:                  appserver.Ptr("gpt-5.4"),
		ExperimentalRawEvents:  false,
		PersistExtendedHistory: false,
	})
	if err != nil {
		log.Fatal(err)
	}

	_ = raw
}
```

## API Notes

- Use `Client` when you want direct JSON-RPC over an existing stream.
- Use `AppServerClient` when you want the Rust-style bounded event facade on top of a low-level `Client`.
- Use `ConnectRemoteAppServer` for the Rust-style remote WebSocket client flow.
- Use `RequestTyped[T](ctx, caller, method, params)` or `RequestInto(...)` when you want layered transport/server/decode errors instead of raw JSON.
