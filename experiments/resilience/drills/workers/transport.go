package workers

import (
	"context"
	"crypto/rand"
	"crypto/subtle"
	"encoding/binary"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/fari/wire/stream"
	"github.com/WillBeebe/nectere/v2/cogitamus/memread"
	"github.com/WillBeebe/nectere/v2/experiments/resilience/fari"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// MaxWireFrameBytes bounds any single framed control or bootstrap packet.
	MaxWireFrameBytes = 2 << 20 // 2 MiB

	bootstrapProtocol = "nectere/resilience/drills/workers/v1"
)

// TransportMode selects the IPC transport between parent supervisor and ephemeral child.
type TransportMode string

const (
	// TransportStdio carries framed packets over private stdin/stdout pipes.
	TransportStdio TransportMode = "stdio"

	// TransportLoopback exchanges bootstrap metadata over stdin and carries
	// framed Fari envelopes over a mutually authenticated 127.0.0.1 loopback TCP socket.
	TransportLoopback TransportMode = "loopback"
)

// Validate checks that m is empty (defaults to stdio) or a supported transport mode.
func (m TransportMode) Validate() error {
	switch m {
	case "", TransportStdio, TransportLoopback:
		return nil
	default:
		return fmt.Errorf("%w: unsupported transport mode %q", ErrInvalidConfig, m)
	}
}

func (m TransportMode) normalized() TransportMode {
	if m == "" {
		return TransportStdio
	}
	return m
}

type bootstrapInit struct {
	Protocol      string              `json:"protocol"`
	CallID        string              `json:"call_id"`
	TransportMode TransportMode       `json:"transport_mode"`
	LoopbackAddr  string              `json:"loopback_addr,omitempty"`
	LoopbackToken string              `json:"loopback_token,omitempty"`
	InitPub       nex.Public          `json:"init_pub"`
	Binding       fari.ControlBinding `json:"binding"`
	Now           time.Time           `json:"now"`
	Scope         string              `json:"scope"`
	Grant         memread.Grant       `json:"grant"`
	ModelID       string              `json:"model_id"`
	CardDigest    string              `json:"card_digest"`
	Fault         WorkerFaultSpec     `json:"fault"`
}

type bootstrapReady struct {
	Protocol string     `json:"protocol"`
	RespPub  nex.Public `json:"resp_pub"`
	PID      int        `json:"pid"`
}

func writeFull(w io.Writer, data []byte) error {
	for len(data) > 0 {
		n, err := w.Write(data)
		if err != nil {
			return err
		}
		if n == 0 {
			return io.ErrShortWrite
		}
		data = data[n:]
	}
	return nil
}

func writeWireFrame(w io.Writer, payload []byte) (int, error) {
	if len(payload) == 0 || len(payload) > MaxWireFrameBytes {
		return 0, fmt.Errorf("%w: outbound wire frame size %d out of bounds", ErrWireProtocol, len(payload))
	}
	buf := make([]byte, 4+len(payload))
	binary.BigEndian.PutUint32(buf[:4], uint32(len(payload)))
	copy(buf[4:], payload)
	if err := writeFull(w, buf); err != nil {
		return 0, err
	}
	return len(buf), nil
}

func readWireFrame(r io.Reader) ([]byte, int, error) {
	var hdr [4]byte
	if _, err := io.ReadFull(r, hdr[:]); err != nil {
		if errors.Is(err, io.EOF) {
			return nil, 0, io.EOF
		}
		if errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, 0, fmt.Errorf("%w: truncated wire frame header: %w", ErrPartialReply, io.ErrUnexpectedEOF)
		}
		return nil, 0, err
	}
	n := binary.BigEndian.Uint32(hdr[:])
	if n == 0 || n > MaxWireFrameBytes {
		return nil, 0, fmt.Errorf("%w: invalid wire frame length %d", ErrWireProtocol, n)
	}
	buf := make([]byte, n)
	if _, err := io.ReadFull(r, buf); err != nil {
		if errors.Is(err, io.EOF) || errors.Is(err, io.ErrUnexpectedEOF) {
			return nil, 0, fmt.Errorf("%w: truncated wire frame payload (declared %d bytes): %w", ErrPartialReply, n, io.ErrUnexpectedEOF)
		}
		return nil, 0, err
	}
	return buf, 4 + int(n), nil
}

func writeJSONFrame(w io.Writer, v any) (int, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return 0, err
	}
	return writeWireFrame(w, raw)
}

func readJSONFrame(r io.Reader, dst any) (int, error) {
	raw, wb, err := readWireFrame(r)
	if err != nil {
		return wb, err
	}
	if err := json.Unmarshal(raw, dst); err != nil {
		return wb, fmt.Errorf("%w: decode json frame: %v", ErrWireProtocol, err)
	}
	return wb, nil
}

type sendRawHook func(frameSeq int, raw []byte, w io.Writer) (handled bool, err error)

// fariWireBridge adapts a duplex byte stream (stdio pipes or loopback TCP conn)
// into a signed fari.StreamEndpoint with truncation detection and safe shutdown.
type fariWireBridge struct {
	ep          *fari.StreamEndpoint
	rx          io.Reader
	tx          io.Writer
	closeTx     func() error
	closeStream func() error
	onSendRaw   sendRawHook

	txMu      sync.Mutex
	txClosed  bool
	sendCount int

	bytesSent atomic.Uint64
	bytesRecv atomic.Uint64

	pumpCtx   context.Context
	pumpStop  context.CancelFunc
	pumpDone  chan struct{}
	pumpErrMu sync.Mutex
	pumpErr   error

	closeOnce sync.Once
}

func newFariWireBridge(
	callID string,
	localKey nex.Identity,
	peerPub nex.Public,
	isInitiator bool,
	rx io.Reader,
	tx io.Writer,
	closeTx func() error,
	closeStream func() error,
	onSendRaw sendRawHook,
) (*fariWireBridge, error) {
	localPub, err := localKey.Public()
	if err != nil {
		return nil, err
	}
	aPub, bPub := localPub, peerPub
	if !isInitiator {
		aPub, bPub = peerPub, localPub
	}
	st, err := stream.NewV1(callID, fari.ProtocolDigest(), aPub, bPub)
	if err != nil {
		return nil, err
	}
	pumpCtx, pumpStop := context.WithCancel(context.Background())
	b := &fariWireBridge{
		rx:          rx,
		tx:          tx,
		closeTx:     closeTx,
		closeStream: closeStream,
		onSendRaw:   onSendRaw,
		pumpCtx:     pumpCtx,
		pumpStop:    pumpStop,
		pumpDone:    make(chan struct{}),
	}

	ep, err := fari.NewStreamEndpoint(st, localKey, peerPub, b.sendRaw)
	if err != nil {
		pumpStop()
		return nil, err
	}
	b.ep = ep
	go b.pumpInbound()
	return b, nil
}

func (b *fariWireBridge) Endpoint() *fari.StreamEndpoint { return b.ep }
func (b *fariWireBridge) BytesSent() uint64              { return b.bytesSent.Load() }
func (b *fariWireBridge) BytesRecv() uint64              { return b.bytesRecv.Load() }

func (b *fariWireBridge) PumpErr() error {
	b.pumpErrMu.Lock()
	defer b.pumpErrMu.Unlock()
	return b.pumpErr
}

func (b *fariWireBridge) sendRaw(_ context.Context, raw []byte) error {
	b.txMu.Lock()
	defer b.txMu.Unlock()
	if b.txClosed {
		return io.ErrClosedPipe
	}
	b.sendCount++
	if b.onSendRaw != nil {
		handled, err := b.onSendRaw(b.sendCount, raw, b.tx)
		if err != nil {
			return err
		}
		if handled {
			return nil
		}
	}
	wb, err := writeWireFrame(b.tx, raw)
	b.bytesSent.Add(uint64(wb))
	return err
}

func (b *fariWireBridge) pumpInbound() {
	defer close(b.pumpDone)
	for {
		raw, wb, err := readWireFrame(b.rx)
		if err != nil {
			b.pumpErrMu.Lock()
			b.pumpErr = err
			b.pumpErrMu.Unlock()
			cause := err
			if errors.Is(err, io.EOF) {
				cause = io.EOF
			}
			b.ep.SimulateDisconnect(cause)
			return
		}
		b.bytesRecv.Add(uint64(wb))
		if err := b.ep.InjectRaw(b.pumpCtx, raw); err != nil {
			b.pumpErrMu.Lock()
			if b.pumpErr == nil {
				b.pumpErr = err
			}
			b.pumpErrMu.Unlock()
			return
		}
	}
}

// CloseSend closes the outbound writer without touching the inbound pipe.
func (b *fariWireBridge) CloseSend() error {
	b.txMu.Lock()
	if b.txClosed {
		b.txMu.Unlock()
		return nil
	}
	b.txClosed = true
	b.txMu.Unlock()
	if b.closeTx != nil {
		return b.closeTx()
	}
	return nil
}

// Close terminates the endpoint, outbound writer, and optional underlying stream.
func (b *fariWireBridge) Close() error {
	var err error
	b.closeOnce.Do(func() {
		b.pumpStop()
		_ = b.CloseSend()
		if b.closeStream != nil {
			err = b.closeStream()
		}
		_ = b.ep.Close()
	})
	return err
}

// WaitReader waits for the inbound reader goroutine to drain/exit before cmd.Wait.
func (b *fariWireBridge) WaitReader(ctx context.Context) error {
	select {
	case <-b.pumpDone:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func newLoopbackToken() (string, error) {
	var buf [16]byte
	if _, err := rand.Read(buf[:]); err != nil {
		return "", err
	}
	return hex.EncodeToString(buf[:]), nil
}

func listenLoopback() (*net.TCPListener, string, string, error) {
	addr, err := net.ResolveTCPAddr("tcp", "127.0.0.1:0")
	if err != nil {
		return nil, "", "", err
	}
	ln, err := net.ListenTCP("tcp", addr)
	if err != nil {
		return nil, "", "", err
	}
	tok, err := newLoopbackToken()
	if err != nil {
		_ = ln.Close()
		return nil, "", "", err
	}
	return ln, ln.Addr().String(), tok, nil
}

func acceptLoopbackConn(ctx context.Context, ln *net.TCPListener, expectedToken string) (net.Conn, error) {
	type acceptRes struct {
		conn net.Conn
		err  error
	}
	ch := make(chan acceptRes, 1)
	go func() {
		c, err := ln.Accept()
		ch <- acceptRes{conn: c, err: err}
	}()

	var conn net.Conn
	select {
	case res := <-ch:
		if res.err != nil {
			return nil, res.err
		}
		conn = res.conn
	case <-ctx.Done():
		_ = ln.Close()
		res := <-ch
		if res.conn != nil {
			_ = res.conn.Close()
		}
		return nil, ctx.Err()
	}

	remoteTCP, ok := conn.RemoteAddr().(*net.TCPAddr)
	if !ok || !remoteTCP.IP.IsLoopback() {
		_ = conn.Close()
		return nil, fmt.Errorf("%w: rejected non-loopback peer %v", ErrWireProtocol, conn.RemoteAddr())
	}

	if dl, has := ctx.Deadline(); has {
		_ = conn.SetReadDeadline(dl)
	}
	tokBytes, _, err := readWireFrame(conn)
	_ = conn.SetReadDeadline(time.Time{})
	if err != nil {
		_ = conn.Close()
		return nil, err
	}
	if subtle.ConstantTimeCompare(tokBytes, []byte(expectedToken)) != 1 {
		_ = conn.Close()
		return nil, fmt.Errorf("%w: loopback auth token mismatch", ErrWireProtocol)
	}
	return conn, nil
}

func dialLoopbackConn(ctx context.Context, addr, token string) (net.Conn, error) {
	tcpAddr, err := net.ResolveTCPAddr("tcp", addr)
	if err != nil || !tcpAddr.IP.IsLoopback() {
		return nil, fmt.Errorf("%w: non-loopback dial target %q", ErrWireProtocol, addr)
	}
	var d net.Dialer
	conn, err := d.DialContext(ctx, "tcp", addr)
	if err != nil {
		return nil, err
	}
	if _, err := writeWireFrame(conn, []byte(token)); err != nil {
		_ = conn.Close()
		return nil, err
	}
	return conn, nil
}
