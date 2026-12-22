package link

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net"
	"os"
	"slices"
	"testing"
	"time"

	"github.com/WillBeebe/fari/wire/stream"
)

func connect(t *testing.T) (context.Context, *Conn, *Conn) {
	t.Helper()
	// The maximum multipart test exchanges 513 signed frames. Instrumented
	// builds can take longer than the separate 10-second call setup limit.
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	a, b := net.Pipe()
	defer a.Close()
	defer b.Close()
	type result struct {
		conn *Conn
		err  error
	}
	ready := make(chan result, 1)
	go func() {
		c, err := Answer(ctx, b, b)
		ready <- result{c, err}
		if err != nil {
			b.Close()
		}
	}()
	dial, err := Dial(ctx, a, a)
	if err != nil {
		t.Fatal("dial", err)
	}
	t.Cleanup(func() {
		if err := dial.Close(); err != nil {
			t.Error(err)
		}
		if _, err := os.Stat(dial.dir); !errors.Is(err, os.ErrNotExist) {
			t.Error("socket directory survived close")
		}
	})
	server := <-ready
	if server.err != nil {
		t.Fatal("answer", server.err)
	}
	t.Cleanup(func() {
		if err := server.conn.Close(); err != nil {
			t.Error(err)
		}
	})
	return ctx, dial, server.conn
}

func TestSignedCall(t *testing.T) {
	ctx, a, b := connect(t)
	// The bootstrap pipes have both closed before any user data.
	for i := range 9 {
		src, dst := b, a
		if i%2 != 0 {
			src, dst = a, b
		}
		words := []uint16{0, 1, uint16(i), 65535}
		if i == 2 {
			words = slices.Repeat([]uint16{65535}, payload)
		}
		if err := src.Send(ctx, words); err != nil {
			t.Fatal(i, err)
		}
		got, err := dst.Receive(ctx)
		if err != nil || !slices.Equal(got, words) || dst.last != src.last || dst.seq != i+1 {
			t.Fatal(i, len(got), err)
		}
	}
	if err := a.Close(); err != nil {
		t.Fatal(err)
	}
	if got, err := b.Receive(ctx); len(got) != 0 || !errors.Is(err, io.EOF) {
		t.Fatal(got, err)
	}
}

func TestOutOfTurn(t *testing.T) {
	ctx, a, _ := connect(t)
	if !errors.Is(a.Send(ctx, []uint16{1}), errOrder) {
		t.Fatal("client initiated")
	}
}

func TestSignedWrongKind(t *testing.T) {
	ctx, a, b := connect(t)
	// Fari accepts "teach" but this protocol starts with "say".
	if _, err := b.ep.Send(ctx, b.author, "teach", []uint16{1}, ""); err != nil {
		t.Fatal(err)
	}
	if words, err := a.Receive(ctx); words != nil || !errors.Is(err, errOrder) {
		t.Fatal(words, err)
	}
}

func TestFinalFrameSurvivesImmediateClose(t *testing.T) {
	ctx, a, b := connect(t)
	if err := b.Send(ctx, []uint16{7}); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if words, err := a.Receive(ctx); err != nil || !slices.Equal(words, []uint16{7}) {
		t.Fatal(words, err)
	}
}

func TestInterruptedBootstrap(t *testing.T) {
	r, w := io.Pipe()
	defer w.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 25*time.Millisecond)
	defer cancel()
	if c, err := Answer(ctx, r, io.Discard); c != nil || !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("unexpected result: connection=%t err=%v", c != nil, err)
	}
}

func TestMessageBounds(t *testing.T) {
	for _, size := range []int{0, MaxTokens + 1} {
		ctx, _, b := connect(t)
		if !errors.Is(b.Send(ctx, make([]uint16, size)), errOrder) {
			t.Fatal("accepted token count", size)
		}
	}
}

func TestMultipart(t *testing.T) {
	ctx, a, b := connect(t)
	sizes := []int{stream.MaxTokensV1, 3 * payload, 3*payload + 1}
	if !testing.Short() {
		sizes = append(sizes, MaxTokens)
	}
	for _, size := range sizes {
		words := make([]uint16, size)
		for i := range words {
			words[i] = uint16(i)
		}
		sent := make(chan error, 1)
		go func() { sent <- b.Send(ctx, words) }()
		got, err := a.Receive(ctx)
		if sendErr := <-sent; sendErr != nil || err != nil || !slices.Equal(words, got) || a.last != b.last {
			t.Fatalf("message size=%d received=%d send=%v receive=%v", size, len(got), sendErr, err)
		}
		a, b = b, a
	}
}

func TestIncompleteMultipart(t *testing.T) {
	ctx, a, b := connect(t)
	if err := b.send(ctx, append([]uint16{more}, make([]uint16, payload)...)); err != nil {
		t.Fatal(err)
	}
	if err := b.Close(); err != nil {
		t.Fatal(err)
	}
	if part, err := a.Receive(ctx); part != nil || err == nil || err == io.EOF {
		t.Fatalf("interrupted delivery yielded %d tokens with error %v", len(part), err)
	}
}

func TestInvalidFragment(t *testing.T) {
	for _, fragment := range [][]uint16{{more, 1}, {next}, {42, 0}, {final}} {
		ctx, a, b := connect(t)
		if err := b.send(ctx, fragment); err != nil {
			t.Fatal(err)
		}
		if part, err := a.Receive(ctx); part != nil || !errors.Is(err, errOrder) {
			t.Fatal(part, err)
		}
	}
}

func TestRejectWrongReference(t *testing.T) {
	ctx, a, b := connect(t)
	if err := b.Send(ctx, []uint16{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	first := a.last
	if err := a.Send(ctx, []uint16{2}); err != nil {
		t.Fatal(err)
	}
	if _, err := b.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	if err := b.Send(ctx, []uint16{3}); err != nil {
		t.Fatal(err)
	}
	if _, err := a.Receive(ctx); err != nil {
		t.Fatal(err)
	}
	// Fari permits "which" to refer to the first utterance. This protocol
	// requires it to reference the latest answer.
	if _, err := a.ep.Send(ctx, a.author, "which", []uint16{4}, first); err != nil {
		t.Fatal(err)
	}
	if got, err := b.Receive(ctx); got != nil || !errors.Is(err, errOrder) {
		t.Fatal(got, err)
	}
}

func TestBootstrapPins(t *testing.T) {
	c := &Conn{}
	key, o, err := c.identity(false)
	if err != nil {
		t.Fatal(err)
	}
	o.Dir = "/tmp/memread-531"
	var buf bytes.Buffer
	if err := writeOffer(&buf, o); err != nil {
		t.Fatal(err)
	}
	if bytes.Contains(buf.Bytes(), []byte("private")) || bytes.Contains(buf.Bytes(), key.Signing) {
		t.Fatal("sent private identity")
	}
	if _, err := readOffer(&buf, false); err != nil {
		t.Fatal(err)
	}
	o.Dir = "/tmp/memread-531/../incidental"
	if err := writeOffer(&buf, o); err != nil {
		t.Fatal(err)
	}
	if _, err := readOffer(&buf, false); err == nil {
		t.Fatal("untrusted path")
	}
	o.Dir = "/tmp/memread-531"
	o.Phone.Signature[0] ^= 1
	if err := writeOffer(&buf, o); err != nil {
		t.Fatal(err)
	}
	if _, err := readOffer(&buf, false); err == nil {
		t.Fatal("bad credential")
	}
}
