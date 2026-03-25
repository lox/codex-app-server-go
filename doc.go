// Package appserver provides Go client bindings for codex app-server.
//
// The package exposes:
//   - typed request and notification models for the current thread/turn/review flow
//   - a low-level JSON-RPC client over any io.ReadWriteCloser
//   - a subprocess-backed session helper for spawning `codex app-server`
//   - a higher-level client facade modeled on the Rust app-server-client crate
//   - a websocket-backed remote client
//   - a high-level helper for the common initialize -> thread/start ->
//     turn/start -> wait-for-completion flow
//
// The protocol surface in this package is intentionally focused on the current
// v2 thread, turn, and review lifecycle. For methods outside the typed wrappers, use the
// raw Call and Notify methods with the method constants defined in this package.
package appserver
