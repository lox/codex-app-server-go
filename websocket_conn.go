package appserver

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"sync"

	"github.com/coder/websocket"
)

type websocketConn struct {
	label string
	conn  *websocket.Conn

	ctx    context.Context
	cancel context.CancelFunc

	readBuf bytes.Buffer

	writeMu  sync.Mutex
	writeBuf bytes.Buffer

	closeOnce sync.Once
}

func newWebsocketConn(label string, conn *websocket.Conn) *websocketConn {
	ctx, cancel := context.WithCancel(context.Background())
	return &websocketConn{
		label:  label,
		conn:   conn,
		ctx:    ctx,
		cancel: cancel,
	}
}

func (c *websocketConn) Read(p []byte) (int, error) {
	for c.readBuf.Len() == 0 {
		messageType, payload, err := c.conn.Read(c.ctx)
		if err != nil {
			if websocket.CloseStatus(err) != -1 || errors.Is(err, context.Canceled) {
				return 0, io.EOF
			}
			return 0, fmt.Errorf("read websocket message from %q: %w", c.label, err)
		}
		if messageType != websocket.MessageText {
			continue
		}
		c.readBuf.Write(payload)
		c.readBuf.WriteByte('\n')
	}

	return c.readBuf.Read(p)
}

func (c *websocketConn) Write(p []byte) (int, error) {
	c.writeMu.Lock()
	defer c.writeMu.Unlock()

	if _, err := c.writeBuf.Write(p); err != nil {
		return 0, err
	}

	for {
		data := c.writeBuf.Bytes()
		index := bytes.IndexByte(data, '\n')
		if index < 0 {
			break
		}

		frame := append([]byte(nil), data[:index]...)
		c.writeBuf.Next(index + 1)

		if err := c.conn.Write(c.ctx, websocket.MessageText, frame); err != nil {
			return len(p), fmt.Errorf("write websocket message to %q: %w", c.label, err)
		}
	}

	return len(p), nil
}

func (c *websocketConn) Close() error {
	var err error
	c.closeOnce.Do(func() {
		c.cancel()
		err = c.conn.Close(websocket.StatusNormalClosure, "")
	})
	return err
}
