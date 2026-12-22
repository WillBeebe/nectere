package memread

import (
	"context"
	"io"
	"slices"
	"sync"

	"github.com/WillBeebe/nectere/v2/cogitamus/memread/link"
)

// Client pins one signed manifest to one Comlink call. The pipes supplied
// to Dial and Answer are only for setting up the local endpoints.
type Client struct {
	conn   *link.Conn
	router *Router
	mu     sync.Mutex
	ended  bool
}

// Dial connects to the trusted reader and requires its first signed message
// to describe exactly the scope authorized by the host.
func Dial(ctx context.Context, scope string, input io.Reader, output io.Writer) (*Client, error) {
	if !ValidScope(scope) {
		return nil, errGrant
	}
	conn, err := link.Dial(ctx, input, output)
	if err != nil {
		return nil, err
	}
	words, err := conn.Receive(ctx)
	if err != nil {
		conn.Close()
		return nil, err
	}
	g, err := decodeGrant(words)
	if err != nil {
		conn.Close()
		return nil, err
	}
	router, err := New(scope, g)
	if err != nil {
		conn.Close()
		return nil, err
	}
	return &Client{conn: conn, router: router}, nil
}

func (c *Client) Rooms() []string { return c.router.Rooms() }

// Recall asks one question and waits for the corresponding signed reply.
// Retire a failed call before trying another question.
func (c *Client) Recall(ctx context.Context, q Query) (Result, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return Result{}, io.ErrClosedPipe
	}
	result, err := c.router.Recall(q, func(req Request) ([]Hit, error) {
		if err := c.conn.Send(ctx, encodeRequest(req)); err != nil {
			return nil, err
		}
		words, err := c.conn.Receive(ctx)
		if err != nil {
			return nil, err
		}
		return decodeHits(words)
	})
	if err != nil {
		c.ended = true
	}
	return result, err
}

// Finish requires an explicit signed acknowledgement. A disconnected peer
// alone never indicates a successful session. Always defer Close as well.
func (c *Client) Finish(ctx context.Context) error {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.ended {
		return io.ErrClosedPipe
	}
	c.ended = true
	if err := c.conn.Send(ctx, tokens{finish}); err != nil {
		return err
	}
	words, err := c.conn.Receive(ctx)
	if err != nil {
		return err
	}
	if !slices.Equal(words, tokens{finished}) {
		return errMessage
	}
	return nil
}

func (c *Client) Close() error { return c.conn.Close() }

// Answer serves one trusted grant. The reader owns search and the note text.
// Only IDs in the grant may enter search or leave in an evidence reply.
func Answer(ctx context.Context, input io.Reader, output io.Writer, grant Grant, search func(Request) ([]Hit, error)) error {
	if _, err := New(grant.Scope, grant); err != nil || search == nil {
		return errGrant
	}
	known := map[string]bool{}
	for _, room := range grant.Rooms {
		for _, id := range room.IDs {
			known[id] = true
		}
	}
	conn, err := link.Answer(ctx, input, output)
	if err != nil {
		return err
	}
	defer conn.Close()
	if err := conn.Send(ctx, encodeGrant(grant)); err != nil {
		return err
	}
	for {
		words, err := conn.Receive(ctx)
		if err != nil {
			return err
		}
		if slices.Equal(words, tokens{finish}) {
			return conn.Send(ctx, tokens{finished})
		}
		req, err := decodeRequest(words)
		if err != nil {
			return err
		}
		allowed := map[string]bool{}
		for i, id := range req.IDs {
			if !known[id] || i > 0 && id <= req.IDs[i-1] {
				return errQuery
			}
			allowed[id] = true
		}
		hits, err := search(req)
		if err != nil {
			return err
		}
		if !validHits(hits, allowed, req.Limit) {
			return errReply
		}
		if err := conn.Send(ctx, encodeHits(hits)); err != nil {
			return err
		}
	}
}
