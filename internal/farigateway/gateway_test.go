//go:build !google3

package farigateway

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"io"
	"net"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/endpoint"
	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nexum/v3/circuit"
	"github.com/WillBeebe/nexum/v3/nex"
)

type testReceiver func(context.Context, Request) (string, error)

func (fn testReceiver) Ready(context.Context) error                            { return nil }
func (fn testReceiver) Deliver(ctx context.Context, r Request) (string, error) { return fn(ctx, r) }

func check(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

// Use two independent phones with real local-only Comlink admission,
// encryption, frame signatures and receiver credit flow.
func runPair(t *testing.T, receive Receiver, edit func(*Config, *Config)) string {
	t.Helper()
	root, err := os.MkdirTemp("/tmp", "fg-")
	check(t, err)
	t.Cleanup(func() { os.RemoveAll(root) })
	sock := filepath.Join(root, "ada.sock")
	mother, err := circuit.NewIdentity()
	check(t, err)
	var stations [2]Config
	var pubs [2]nex.Public
	for i, suffix := range []string{"a", "b"} {
		id, err := circuit.NewIdentity()
		check(t, err)
		pub, err := id.Public()
		check(t, err)
		cred, err := circuit.Mint(mother, "fari0000"+strings.Repeat(suffix, 120), pub)
		check(t, err)
		author, err := nex.NewIdentity()
		check(t, err)
		pubs[i], err = author.Public()
		check(t, err)
		stations[i] = Config{Phone: endpoint.Config{Identity: id, Credential: cred, Roots: map[string]string{"fari0000": base64.StdEncoding.EncodeToString(cred.Mother)}}, Author: author}
	}
	for i := range stations {
		other := stations[1-i].Phone.Credential
		stations[i].PeerNumber = other.Number
		stations[i].PeerPhone = other.Owner
		stations[i].PeerAuthor = pubs[1-i]
		stations[i].Local = &endpoint.LocalConfig{Dir: root, Only: true, Peers: []string{other.Number}}
	}
	if edit != nil {
		edit(&stations[0], &stations[1])
	}
	ctx, cancel := context.WithCancel(t.Context())
	done := make(chan error, 2)
	go func() { done <- ServeNectere(ctx, stations[1], receive) }()
	go func() { done <- ServeAda(ctx, stations[0], sock) }()
	t.Cleanup(func() {
		cancel()
		for range 2 {
			select {
			case err := <-done:
				if !errors.Is(err, context.Canceled) {
					t.Error(err)
				}
			case <-time.After(5 * time.Second):
				t.Error("gateway did not stop")
			}
		}
	})
	for start := time.Now(); ; time.Sleep(time.Millisecond) {
		sockets, _ := filepath.Glob(filepath.Join(root, "*.sock"))
		if len(sockets) == 3 {
			// Ada can accept a client before the other Comlink handset
			// is listening. Check both private listeners before the first
			// real call. These empty connections submit no requests.
			for _, path := range sockets {
				if path != sock {
					check(t, dialReady(t, path).Close())
				}
			}
			break
		}
		if time.Since(start) > 5*time.Second {
			t.Fatal("phones not ready")
		}
	}
	return sock
}

type client struct {
	net.Conn
	in  *json.Decoder
	out *json.Encoder
}

func dialReady(t *testing.T, socket string) net.Conn {
	t.Helper()
	// A Unix socket path appears at bind, before listen. Give the test
	// gateway the original dial budget to finish starting. Never retry a
	// request once the connection succeeds.
	dialer := net.Dialer{Deadline: time.Now().Add(time.Second)}
	conn, err := dialer.DialContext(t.Context(), "unix", socket)
	for (errors.Is(err, syscall.ECONNREFUSED) || errors.Is(err, os.ErrNotExist)) && time.Now().Before(dialer.Deadline) {
		time.Sleep(time.Millisecond)
		conn, err = dialer.DialContext(t.Context(), "unix", socket)
	}
	check(t, err)
	return conn
}

func clientAt(t *testing.T, socket string) *client {
	t.Helper()
	conn := dialReady(t, socket)
	t.Cleanup(func() { conn.Close() })
	check(t, conn.SetDeadline(time.Now().Add(15*time.Second)))
	return &client{conn, json.NewDecoder(conn), json.NewEncoder(conn)}
}

func (c *client) expect(t *testing.T, m message, want string) event {
	t.Helper()
	if m.Type != "" {
		check(t, c.out.Encode(m))
	}
	var e event
	check(t, c.in.Decode(&e))
	if e.Type != want {
		t.Fatalf("expected %s, got %+v", want, e)
	}
	return e
}

func openMsg(format string) message {
	return message{Type: "open", Protocol: fari.ProtocolV1, Model: "test-model", Format: format}
}
func part(text string) message { return message{Type: "part", Text: text} }

func TestStreamingRoundTrip(t *testing.T) {
	seen := make(chan Request, 2)
	reply := strings.Repeat("🎵", 1025)
	socket := runPair(t, testReceiver(func(ctx context.Context, r Request) (string, error) {
		seen <- r
		return reply, nil
	}), nil)
	var previous string
	for _, format := range []string{"text", "tokens"} {
		c := clientAt(t, socket)
		ready := c.expect(t, openMsg(format), "ready")
		if ready.Call == "" || ready.Call == previous {
			t.Fatal("each invocation requires a new circuit")
		}
		previous = ready.Call
		var want []uint16
		var p event
		if format == "tokens" {
			c.expect(t, part(" <65"), "buffered")
			p = c.expect(t, part("535><0> <00"), "part")
			want = []uint16{65535, 0, 42}
			next := c.expect(t, part("042>\n"), "part")
			if next.Seq != p.Seq+1 {
				t.Fatal(next)
			}
			p = next
		} else {
			data := strings.Repeat("a", 4095) + "🌈"
			p = c.expect(t, part(data), "part")
			want = encodeText(data)
		}
		if p.Seq != 4 || p.Call != ready.Call || len(p.ID) != 64 || len(p.Root) != 64 {
			t.Fatal(p)
		}
		select {
		case <-seen:
			t.Fatal("an incomplete message reached a worker")
		default:
		}
		end := c.expect(t, message{Type: "end"}, "end")
		got := c.expect(t, message{}, "reply")
		if got.Text != reply || got.ReplyTo != end.ID || got.Call != ready.Call || end.Seq != p.Seq+1 || got.Seq != end.Seq+4 || got.Root == end.Root {
			t.Fatal("reply did not commit to request")
		}
		if r := <-seen; r.Call != got.Call || r.Format != format || r.Model != "test-model" || !slices.Equal(r.Tokens, want) {
			t.Fatal("request did not round trip")
		}
		if err := c.in.Decode(new(event)); err != io.EOF {
			t.Fatal("missing EOF", err)
		}
	}
}

func TestAbortBeforeDelivery(t *testing.T) {
	for _, tt := range []struct {
		name string
		last message
		code string
	}{
		{"cancel", message{Type: "cancel"}, "canceled"},
		{"disconnect", message{}, ""},
		{"overflow", part("536>"), "invalid_tokens"},
		{"partial", message{Type: "end"}, "invalid_tokens"},
		{"routing override", message{Type: "part", Model: "different", Text: "1>"}, "invalid_request"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			socket := runPair(t, testReceiver(func(context.Context, Request) (string, error) {
				t.Error("delivered aborted request")
				return "", errInvalid
			}), nil)
			c := clientAt(t, socket)
			c.expect(t, openMsg("tokens"), "ready")
			c.expect(t, part("<123><65"), "part")
			if tt.code == "" {
				check(t, c.Close())
				return
			}
			if e := c.expect(t, tt.last, "error"); e.Code != tt.code {
				t.Fatal(e)
			}
		})
	}
}

func TestPinnedPeerRequiredBeforeReady(t *testing.T) {
	for _, pin := range []string{"handset", "author"} {
		t.Run(pin, func(t *testing.T) {
			socket := runPair(t, testReceiver(func(context.Context, Request) (string, error) { t.Error("unexpected request"); return "", errInvalid }), func(a, b *Config) {
				k, err := nex.NewIdentity()
				check(t, err)
				pub, err := k.Public()
				check(t, err)
				if pin == "handset" {
					a.PeerPhone = pub
				} else {
					b.PeerAuthor = pub
				}
			})
			c := clientAt(t, socket)
			c.expect(t, openMsg("text"), "error")
		})
	}
}

func TestClientDropDuringReply(t *testing.T) {
	started := make(chan struct{})
	stopped := make(chan struct{})
	socket := runPair(t, testReceiver(func(ctx context.Context, r Request) (string, error) {
		close(started)
		<-ctx.Done()
		close(stopped)
		return "", ctx.Err()
	}), nil)
	c := clientAt(t, socket)
	c.expect(t, openMsg("text"), "ready")
	other := clientAt(t, socket)
	if e := other.expect(t, message{}, "error"); e.Code != "busy" {
		t.Fatal(e)
	}
	c.expect(t, part("in progress"), "part")
	c.expect(t, message{Type: "end"}, "end")
	select {
	case <-started:
	case <-time.After(time.Second):
		t.Fatal("no delivery")
	}
	check(t, c.Close())
	select {
	case <-stopped:
	case <-time.After(3 * time.Second):
		t.Fatal("peer never observed disconnect")
	}
}

func TestTokenBounds(t *testing.T) {
	for _, s := range []string{"-1", "<>", "<1x>", "<100000>", "<65536>", "<001> stray", "< 0>", "1>", "<", "<123", " "} {
		p := tokenizer{numeric: true}
		if _, err := p.feed(s); err == nil && p.finish() == nil {
			t.Errorf("accepted %q", s)
		}
	}
	for _, numeric := range []bool{false, true} {
		p := tokenizer{numeric: numeric}
		one := "a"
		if numeric {
			one = "<0>"
		}
		_, err := p.feed(strings.Repeat(one, fari.MaxStreamTokensV1))
		check(t, err)
		check(t, p.finish())
		if _, err = p.feed(one); !errors.Is(err, errLimit) {
			t.Fatal("exceeded stream cap", err)
		}
	}
}
