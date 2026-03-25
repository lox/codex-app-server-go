package appserver

import (
	"bytes"
	"context"
	"errors"
	"io"
	"os"
	"os/exec"
	"sync"
	"time"
)

const defaultShutdownTimeout = 2 * time.Second

// SessionConfig controls how a codex app-server subprocess is started.
type SessionConfig struct {
	Command []string
	Dir     string
	Env     []string
	Stderr  io.Writer
	Client  *ClientConfig
}

// Session owns a subprocess-backed Client.
type Session struct {
	client *Client
	cmd    *exec.Cmd

	stderr lockedBuffer

	waitDone chan struct{}
	waitErr  error
}

// DefaultCommand returns the default command used to launch codex app-server.
func DefaultCommand(binary string) []string {
	if binary == "" {
		binary = "codex"
	}
	return []string{binary, "app-server", "--listen", "stdio://"}
}

// Start launches a subprocess-backed app-server session.
func Start(ctx context.Context, cfg SessionConfig) (*Session, error) {
	command := cfg.Command
	if len(command) == 0 {
		command = DefaultCommand("")
	}

	cmd := exec.CommandContext(ctx, command[0], command[1:]...)
	cmd.Dir = cfg.Dir
	if len(cfg.Env) > 0 {
		cmd.Env = append(os.Environ(), cfg.Env...)
	}

	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, err
	}
	stderr, err := cmd.StderrPipe()
	if err != nil {
		return nil, err
	}

	if err := cmd.Start(); err != nil {
		return nil, err
	}

	session := &Session{
		cmd:      cmd,
		waitDone: make(chan struct{}),
	}

	conn := &stdioConn{stdin: stdin, stdout: stdout}
	session.client = NewClient(conn, cfg.Client)

	go func() {
		writer := io.Writer(&session.stderr)
		if cfg.Stderr != nil {
			writer = io.MultiWriter(writer, cfg.Stderr)
		}
		_, _ = io.Copy(writer, stderr)
	}()

	go func() {
		session.waitErr = cmd.Wait()
		close(session.waitDone)
	}()

	return session, nil
}

// Client returns the subprocess-backed JSON-RPC client.
func (s *Session) Client() *Client {
	return s.client
}

// Stderr returns the aggregated stderr captured from the subprocess.
func (s *Session) Stderr() string {
	return s.stderr.String()
}

// Wait waits for the subprocess to exit.
func (s *Session) Wait() error {
	<-s.waitDone
	return s.waitErr
}

// Shutdown closes the client transport and waits for the subprocess to exit.
func (s *Session) Shutdown(ctx context.Context) error {
	_ = s.client.Close()

	select {
	case <-s.waitDone:
		return s.waitErr
	case <-ctx.Done():
		if s.cmd.Process != nil {
			_ = s.cmd.Process.Kill()
		}
		<-s.waitDone
		if s.waitErr != nil {
			return errors.Join(ctx.Err(), s.waitErr)
		}
		return ctx.Err()
	}
}

// Close gracefully shuts down the subprocess with a short timeout.
func (s *Session) Close() error {
	ctx, cancel := context.WithTimeout(context.Background(), defaultShutdownTimeout)
	defer cancel()
	return s.Shutdown(ctx)
}

type stdioConn struct {
	stdin     io.WriteCloser
	stdout    io.ReadCloser
	closeOnce sync.Once
}

func (c *stdioConn) Read(p []byte) (int, error) {
	return c.stdout.Read(p)
}

func (c *stdioConn) Write(p []byte) (int, error) {
	return c.stdin.Write(p)
}

func (c *stdioConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		closeErr := c.stdin.Close()
		readErr := c.stdout.Close()
		err = errors.Join(closeErr, readErr)
	})
	return err
}

type lockedBuffer struct {
	mu  sync.Mutex
	buf bytes.Buffer
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.Write(p)
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()
	return b.buf.String()
}
