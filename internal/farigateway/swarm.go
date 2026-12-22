package farigateway

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"net"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/fari"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
)

const (
	initialPushWaitSec = 3
	maxPushWaitSec     = 5
	minSpinBackoff     = 50 * time.Millisecond
	maxSpinBackoff     = 250 * time.Millisecond
	maxPooledSwarmBuf  = 256 << 10
)

var swarmBufPool = sync.Pool{
	New: func() any { return bytes.NewBuffer(make([]byte, 0, 4096)) },
}

func getSwarmBuf() *bytes.Buffer {
	buf := swarmBufPool.Get().(*bytes.Buffer)
	buf.Reset()
	return buf
}

func putSwarmBuf(buf *bytes.Buffer) {
	if buf != nil && buf.Cap() <= maxPooledSwarmBuf {
		buf.Reset()
		swarmBufPool.Put(buf)
	}
}

type fariCallEnvelope struct {
	Name      string       `json:"name"`
	Arguments fariCallArgs `json:"arguments"`
}

type fariCallArgs struct {
	SwarmID     string   `json:"swarm_id"`
	Peer        string   `json:"peer"`
	Action      string   `json:"action"`
	AfterSeq    *int     `json:"after_seq,omitempty"`
	Limit       int      `json:"limit,omitempty"`
	WaitSeconds int      `json:"wait_seconds,omitempty"`
	Kind        string   `json:"kind,omitempty"`
	Tokens      []uint16 `json:"tokens,omitempty"`
	ReplyTo     string   `json:"reply_to,omitempty"`
}

// SwarmConfig fixes the destination at the receiving handset. The credential
// is a dedicated enrolled sender's exec bearer, never part of the wire request.
type SwarmConfig struct {
	SidecarURL  string `json:"sidecar_url"`
	SwarmID     string `json:"swarm_id"`
	Peer        string `json:"peer"`
	WaitSeconds int    `json:"wait_seconds,omitempty"`
}

type swarmSidecar struct {
	SwarmConfig
	client *http.Client
	token  string
	lane   chan struct{}
}

// Receiver forwards one complete, verified utterance at a time. Each swarm
// pair has one pending multipart stream per sender, so a second caller must
// wait for the first conversation to finish or be cancelled.
func (c SwarmConfig) Receiver() (Receiver, error) {
	u, err := url.Parse(strings.TrimSuffix(c.SidecarURL, "/"))
	if err != nil || u.Scheme != "http" || !net.ParseIP(u.Hostname()).IsLoopback() ||
		u.User != nil || u.Path != "" || u.RawQuery != "" || u.ForceQuery || u.Fragment != "" {
		return nil, errors.New("swarm: sidecar_url must be an HTTP loopback IP and port")
	}
	port, err := strconv.ParseUint(u.Port(), 10, 16)
	if err != nil || port == 0 || strings.TrimSpace(c.SwarmID) == "" || strings.TrimSpace(c.Peer) == "" {
		return nil, errors.New("swarm: sidecar port, swarm_id and peer are required")
	}
	token := strings.TrimSpace(os.Getenv(execauth.EnvExecToken))
	if !execauth.IsExecToken(token) {
		return nil, errors.New("swarm: NECTERE_EXEC_TOKEN must contain a member-scoped exec token")
	}
	c.SidecarURL = u.String()
	s := swarmSidecar{c, &http.Client{
		Timeout: 15 * time.Second,
		Transport: &http.Transport{
			IdleConnTimeout:     30 * time.Second,
			MaxIdleConns:        8,
			MaxIdleConnsPerHost: 4,
			DisableCompression:  true,
		}, // No proxies.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, token, make(chan struct{}, 1)}
	return &s, nil
}

// Read beyond the last possible sequence. The daemon verifies both live
// enrollments and the exec bearer without returning old conversation data.
func (s *swarmSidecar) Ready(ctx context.Context) error {
	probe := math.MaxInt32
	_, err := s.call(ctx, fariCallArgs{Action: "read", AfterSeq: &probe, Limit: 1})
	return err
}

func (s *swarmSidecar) Deliver(ctx context.Context, req Request) (string, error) {
	if len(req.Tokens) == 0 || len(req.Tokens) > fari.MaxStreamTokensV1 {
		return "", errors.New("swarm: invalid utterance length")
	}
	select {
	case s.lane <- struct{}{}:
		defer func() { <-s.lane }()
	case <-ctx.Done():
		return "", ctx.Err()
	}
	sent, err := s.send(ctx, req.Tokens)
	if err != nil {
		return "", err
	}
	return s.wait(ctx, sent)
}

// Use the daemon's normal MCP authentication and nex_fari verification. Keep
// the local token in the HTTP header and never forward daemon diagnostics.
func (s *swarmSidecar) call(ctx context.Context, args fariCallArgs) ([]fari.Frame, error) {
	args.SwarmID, args.Peer = s.SwarmID, s.Peer
	reqBuf := getSwarmBuf()
	defer putSwarmBuf(reqBuf)
	enc := json.NewEncoder(reqBuf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(fariCallEnvelope{Name: "nex_fari", Arguments: args}); err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.SidecarURL+"/api/mcp/call", bytes.NewReader(reqBuf.Bytes()))
	if err != nil {
		return nil, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+s.token)
	resp, err := s.client.Do(req)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, errors.New("swarm: sidecar unreachable")
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return nil, fmt.Errorf("swarm: sidecar HTTP %d", resp.StatusCode)
	}
	var result struct {
		IsError bool `json:"isError"`
		Thread  struct {
			Peer   string       `json:"peer"`
			Count  int          `json:"count"`
			Frames []fari.Frame `json:"frames"`
		} `json:"structuredContent"`
	}
	const maxBody = 16 << 20 // Sidecar MCP response cap, including the text mirror.
	respBuf := getSwarmBuf()
	defer putSwarmBuf(respBuf)
	if _, err := respBuf.ReadFrom(io.LimitReader(resp.Body, maxBody+1)); err != nil {
		return nil, errors.New("swarm: invalid or rejected nex_fari call")
	}
	isProbe := args.AfterSeq != nil && *args.AfterSeq == math.MaxInt32
	if respBuf.Len() > maxBody || json.Unmarshal(respBuf.Bytes(), &result) != nil || result.IsError ||
		result.Thread.Peer != s.Peer || result.Thread.Count < 0 || (result.Thread.Count == 0 && !isProbe) {
		return nil, errors.New("swarm: invalid or rejected nex_fari call")
	}
	for _, f := range result.Thread.Frames {
		if f.Sender == "" || f.ID == "" || f.Root == "" || f.Seq < 1 || f.Seq > result.Thread.Count {
			return nil, errors.New("swarm: incomplete frame receipt")
		}
	}
	return result.Thread.Frames, nil
}

func (s *swarmSidecar) send(ctx context.Context, tokens []uint16) (fari.Frame, error) {
	var sent fari.Frame
	defer func() {
		if sent.Kind == "part" {
			cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), 2*time.Second)
			defer cancel()
			_, _ = s.call(cancelCtx, fariCallArgs{Action: "send", Kind: "cancel", ReplyTo: sent.ID})
		}
	}()
	for remaining := tokens; len(remaining) > 0; {
		n := min(len(remaining), fari.MaxTokensV1)
		kind, want := "say", remaining[:n]
		if n < len(remaining) {
			kind = "part"
		} else if sent.ID != "" {
			kind, want = "end", tokens // An end receipt contains the assembled utterance.
		}
		frames, err := s.call(ctx, fariCallArgs{
			Action: "send", Kind: kind, Tokens: remaining[:n], ReplyTo: sent.ID,
		})
		if err != nil {
			return fari.Frame{}, err
		}
		if len(frames) != 1 || frames[0].Kind != kind || frames[0].ReplyTo != sent.ID ||
			!slices.Equal(frames[0].Tokens, want) || (sent.ID != "" && frames[0].Sender != sent.Sender) {
			return fari.Frame{}, errors.New("swarm: mismatched send receipt")
		}
		sent = frames[0]
		remaining = remaining[n:]
	}
	return sent, nil
}

func (s *swarmSidecar) waitWindowSec(ctx context.Context, waitSec int) int {
	if maxSec := s.SwarmConfig.WaitSeconds; maxSec > 0 && waitSec > maxSec {
		waitSec = min(maxSec, 10)
	}
	if waitSec < 1 {
		waitSec = 1
	}
	if dl, ok := ctx.Deadline(); ok {
		rem := int(math.Ceil(time.Until(dl).Seconds()))
		if rem < 1 {
			rem = 1
		}
		if rem < waitSec {
			waitSec = rem
		}
	}
	return waitSec
}

func (s *swarmSidecar) wait(ctx context.Context, sent fari.Frame) (string, error) {
	after, tail := sent.Seq, ""
	waitSec := initialPushWaitSec
	spinBackoff := minSpinBackoff
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		reqWait := s.waitWindowSec(ctx, waitSec)
		started := time.Now()
		frames, err := s.call(ctx, fariCallArgs{Action: "read", AfterSeq: &after, Limit: 16, WaitSeconds: reqWait})
		if err != nil {
			return "", err
		}
		if len(frames) == 0 {
			// Escalate cleanly from 3s -> 5s so stalled HTTP holds never sit for 10s,
			// while guarding against CPU spin if a peer returns early without push-wait.
			if waitSec < maxPushWaitSec {
				waitSec = maxPushWaitSec
			}
			if time.Since(started) < time.Duration(reqWait)*time.Second/2 {
				t := time.NewTimer(spinBackoff)
				select {
				case <-ctx.Done():
					t.Stop()
					return "", ctx.Err()
				case <-t.C:
				}
				spinBackoff = min(spinBackoff*2, maxSpinBackoff)
			} else {
				spinBackoff = minSpinBackoff
			}
			continue
		}
		spinBackoff = minSpinBackoff
		waitSec = initialPushWaitSec
		for _, f := range frames {
			if f.Seq != after+1 {
				return "", errors.New("swarm: discontinuous thread")
			}
			after = f.Seq
			// The verified pair has only two possible authors. Ignore our
			// own speech and unrelated turns, even if they arrived later.
			if f.Sender == sent.Sender {
				continue
			}
			switch f.Kind {
			case "part":
				if f.ReplyTo == sent.ID || tail != "" && f.ReplyTo == tail {
					tail = f.ID
				}
				continue
			case "end", "cancel":
				if tail == "" || f.ReplyTo != tail {
					continue
				}
				if f.Kind == "cancel" {
					return "", errors.New("swarm: peer cancelled reply")
				}
			case "refer", "echo", "say":
				if f.ReplyTo != sent.ID {
					continue
				}
			default:
				continue
			}
			text, err := decodeText(f.Tokens)
			if err != nil || strings.TrimSpace(text) == "" {
				return "", errors.New("swarm: expected a nonempty text reply")
			}
			return text, nil
		}
	}
}
