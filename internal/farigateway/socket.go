//go:build !google3

package farigateway

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"net"
	"os"
	"path/filepath"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
)

var (
	scanBufPool = sync.Pool{
		New: func() any {
			b := make([]byte, 4096)
			return &b
		},
	}
	eventBufPool = sync.Pool{
		New: func() any { return bytes.NewBuffer(make([]byte, 0, 512)) },
	}
)

type lineEncoder struct {
	conn net.Conn
}

func (w lineEncoder) Encode(ev event) error {
	buf := eventBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	enc := json.NewEncoder(buf)
	enc.SetEscapeHTML(false)
	err := enc.Encode(ev)
	if err == nil {
		_, err = w.conn.Write(buf.Bytes())
	}
	if buf.Cap() <= 64<<10 {
		buf.Reset()
		eventBufPool.Put(buf)
	}
	return err
}

// ServeAda accepts a private, one-request-per-connection NDJSON socket. The
// listener never removes a preexisting path or accepts a routing instruction.
func ServeAda(ctx context.Context, cfg Config, socket string) error {
	dir, err := os.Lstat(filepath.Dir(socket))
	if !filepath.IsAbs(socket) || err != nil || !dir.IsDir() || dir.Mode().Perm()&0077 != 0 {
		return errors.New("Ada socket requires an absolute path in a private directory")
	}
	run, stop := context.WithCancel(ctx)
	defer stop()
	s, err := connect(run, cfg, false, stop)
	if err != nil {
		return err
	}
	defer s.phone.Close()
	l, err := net.Listen("unix", socket)
	if err != nil {
		return err
	}
	defer l.Close()
	if err = os.Chmod(socket, 0600); err != nil {
		return err
	}
	closeListener := context.AfterFunc(run, func() { _ = l.Close() })
	defer closeListener()
	var wg sync.WaitGroup
	wg.Go(func() {
		for {
			select {
			case ev := <-s.rings:
				s.hangup(ev.Call, "reject")
			case <-run.Done():
				return
			}
		}
	})
	defer func() { stop(); wg.Wait() }()
	slot := make(chan struct{}, 1)
	for {
		conn, err := l.Accept()
		if err != nil {
			if ctx.Err() != nil {
				return ctx.Err()
			}
			if run.Err() != nil {
				return errUnavailable
			}
			return err
		}
		select {
		case slot <- struct{}{}:
			wg.Go(func() {
				defer conn.Close()
				defer func() { <-slot }()
				s.handle(run, conn)
			})
		default:
			_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
			_ = json.NewEncoder(conn).Encode(event{Type: "error", Code: "busy"})
			_ = conn.Close()
		}
	}
}

func (s *station) handle(parent context.Context, conn net.Conn) {
	ctx, cancel := context.WithTimeout(parent, callLifetime)
	defer cancel()
	// Stop a pending dial, send or reply wait as soon as Ada disconnects.
	in := make(chan message)
	interrupt := context.AfterFunc(ctx, func() { _ = conn.SetReadDeadline(time.Now()) })
	defer interrupt()
	_ = conn.SetDeadline(time.Now().Add(callLifetime))
	go func() {
		defer cancel()
		reader := bufio.NewScanner(conn)
		bp := scanBufPool.Get().(*[]byte)
		buf := *bp
		if cap(buf) < 4096 {
			buf = make([]byte, 4096)
		}
		reader.Buffer(buf[:4096], maxLine+1)
		defer func() {
			// Retain only normal-sized scan buffers so oversized calls do not pin 512 KiB.
			if cap(buf) <= 64<<10 {
				*bp = buf[:4096]
				scanBufPool.Put(bp)
			}
		}()
		for reader.Scan() {
			m, err := parseMessage(reader.Bytes())
			if err != nil {
				m = message{}
			}
			select {
			case in <- m:
			case <-ctx.Done():
				return
			}
		}
	}()
	out := lineEncoder{conn: conn}
	if err := s.exchange(ctx, in, out); err != nil {
		code := "unavailable"
		switch err {
		case errInvalid, errLimit, errTokens:
			code = err.Error()
		case context.Canceled:
			code = "canceled"
		}
		_ = conn.SetWriteDeadline(time.Now().Add(time.Second))
		_ = out.Encode(event{Type: "error", Code: code})
	}
}

func (s *station) exchange(ctx context.Context, in <-chan message, out lineEncoder) error {
	var open message
	select {
	case open = <-in:
		if !open.validOpen() {
			return errInvalid
		}
	case <-ctx.Done():
		return ctx.Err()
	case <-time.After(setupTimeout):
		return errInvalid
	}
	c, err := s.dial(ctx, open)
	if err != nil {
		return err
	}
	defer c.close()
	if err = out.Encode(event{Type: "ready", Call: c.id}); err != nil {
		return err
	}
	var tail string
	defer func() {
		if tail != "" {
			// A failed or disconnected provider never promotes the prefix
			// into an utterance. Hangup is the fallback if cancel cannot land.
			timeout, stop := context.WithTimeout(context.Background(), time.Second)
			defer stop()
			_, _ = c.send(timeout, "cancel", nil, tail)
		}
	}()
	p := tokenizer{numeric: open.Format == "tokens"}
	var frames int
	for {
		var m message
		select {
		case <-c.ctx.Done():
			return c.ctx.Err()
		case m = <-in:
		}
		if m.Model != "" || m.Format != "" || m.Protocol != "" || m.Reply != "" || (m.Type == "part") != (m.Text != "") {
			return errInvalid
		}
		switch m.Type {
		case "cancel":
			return context.Canceled
		case "part":
			tokens, err := p.feed(m.Text)
			if err != nil {
				return err
			}
			response := event{Type: "buffered", Call: c.id}
			if len(tokens) > 0 {
				frames += (len(tokens) + fari.MaxTokensV1 - 1) / fari.MaxTokensV1
				if frames > maxParts {
					return errLimit
				}
				f, err := c.parts(tokens, tail)
				if err != nil {
					return err
				}
				tail = f.ID
				response = receipt(c.id, f)
			}
			if err = out.Encode(response); err != nil {
				return err
			}
		case "end":
			if err := p.finish(); err != nil {
				return err
			}
			last, err := c.send(c.ctx, "end", nil, tail)
			tail = ""
			if err != nil {
				return err
			}
			if err = out.Encode(receipt(c.id, last)); err != nil {
				return err
			}
			var reply event
			if open.Reply != "" {
				reply, err = c.agentReply(open, last.ID, in, out)
			} else {
				reply, err = c.reply(last.ID)
			}
			if err != nil {
				return err
			}
			return out.Encode(reply)
		default:
			return errInvalid
		}
	}
}
