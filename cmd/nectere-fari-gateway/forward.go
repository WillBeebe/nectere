//go:build unix && !google3

package main

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"os"
	"regexp"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/agentlisten"
	"github.com/WillBeebe/nectere/v2/internal/farirecord"
	"github.com/WillBeebe/nectere/v2/internal/recordpolicy"
)

var (
	receiptDigest     = regexp.MustCompile(`^[0-9a-f]{64}$`)
	errForwardPolicy  = errors.New("forward requires the pinned private Ada recording policy")
	errForwardChannel = errors.New("private forwarding channel interrupted")
	errForwardLease   = errors.New("private forwarding lease expired")
)

const forwardLease = 12 * time.Second

// Do not send private frames to a terminal, regular file or logging device.
func channelFD(f *os.File) bool {
	info, err := f.Stat()
	return err == nil && info.Mode()&(os.ModeNamedPipe|os.ModeSocket) != 0
}

func pinnedAgentSocket(digest string) (string, error) {
	p, err := recordpolicy.Load(recordpolicy.AdaAgents)
	if err != nil || p.Digest() != digest || !p.Allows(true) {
		return "", errForwardPolicy
	}
	path, err := recordpolicy.AgentSocket(p)
	if err != nil {
		return "", errForwardPolicy
	}
	return path, nil
}

// The client sends a single LF every three seconds. SSH itself can take
// minutes to signal EOF after a network partition. Expire even if stdin and
// stdout both remain blocked, and never revive an already expired lease.
func watchForwardLease(ctx context.Context, cancel context.CancelCauseFunc, in io.Reader) {
	last := time.Now()
	timer := time.AfterFunc(forwardLease, func() { cancel(errForwardLease) })
	defer timer.Stop()
	var beat [1]byte
	for ctx.Err() == nil {
		_, err := io.ReadFull(in, beat[:])
		switch {
		case err == io.EOF:
			cancel(nil)
			return
		case err != nil || beat[0] != '\n':
			cancel(errForwardChannel)
			return
		case time.Since(last) >= forwardLease || !timer.Reset(forwardLease):
			cancel(errForwardLease)
			return
		}
		last = time.Now()
	}
}

// forward lives for one SSH channel. The caller owns both descriptors.
// Only lease heartbeats come from stdin. Closing it revokes capture.
func forward(parent context.Context, digest string, in io.Reader, out io.Writer) error {
	path, err := pinnedAgentSocket(digest)
	if err != nil {
		return err
	}
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)
	queue := make(chan farirecord.Frame, 64)
	listener, err := agentlisten.ListenChecked(path, func(f farirecord.Frame) bool {
		if f.Op != "ada_agent" || ctx.Err() != nil {
			return false
		}
		// Never wait on SSH in the receiver. On overflow stop this session
		// rather than splice two disjoint fragments of a call together.
		select {
		case queue <- f:
			return true
		default:
			cancel(errForwardChannel)
			return false
		}
	})
	if err != nil {
		return errors.New("could not open the private Ada recording socket")
	}
	defer listener.Close()
	go watchForwardLease(ctx, cancel, in)
	go func() {
		if _, err := io.WriteString(out, "nectere/ada-forward/v1\n"); err != nil {
			cancel(errForwardChannel)
			return
		}
		enc := json.NewEncoder(out)
		for {
			select {
			case <-ctx.Done():
				return
			case f := <-queue:
				if ctx.Err() != nil || enc.Encode(f) != nil {
					cancel(errForwardChannel)
					return
				}
			}
		}
	}()
	watch := time.NewTicker(500 * time.Millisecond)
	defer watch.Stop()
	for {
		select {
		case <-watch.C:
			if current, err := pinnedAgentSocket(digest); err != nil || current != path {
				cancel(errForwardPolicy)
			}
		case <-ctx.Done():
			if errors.Is(context.Cause(ctx), context.Canceled) {
				return nil
			}
			return context.Cause(ctx)
		}
	}
}
