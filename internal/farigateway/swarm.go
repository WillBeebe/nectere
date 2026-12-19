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
	"time"

	"github.com/WillBeebe/nectere/fari"
	"github.com/WillBeebe/nectere/internal/execauth"
)

// SwarmConfig fixes the destination at the receiving handset. The credential
// is a dedicated enrolled sender's exec bearer, never part of the wire request.
type SwarmConfig struct {
	SidecarURL string `json:"sidecar_url"`
	SwarmID    string `json:"swarm_id"`
	Peer       string `json:"peer"`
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
		Timeout:       25 * time.Second,
		Transport:     &http.Transport{IdleConnTimeout: 30 * time.Second}, // No proxies.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}, token, make(chan struct{}, 1)}
	return &s, nil
}

// Read beyond the last possible sequence. The daemon verifies both live
// enrollments and the exec bearer without returning old conversation data.
func (s *swarmSidecar) Ready(ctx context.Context) error {
	_, err := s.call(ctx, map[string]any{"action": "read", "after_seq": math.MaxInt32, "limit": 1})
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
func (s *swarmSidecar) call(ctx context.Context, args map[string]any) ([]fari.Frame, error) {
	args["swarm_id"], args["peer"] = s.SwarmID, s.Peer
	raw, err := json.Marshal(map[string]any{"name": "nex_fari", "arguments": args})
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, s.SidecarURL+"/api/mcp/call", bytes.NewReader(raw))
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
	data, err := io.ReadAll(io.LimitReader(resp.Body, maxBody+1))
	if err != nil || len(data) > maxBody || json.Unmarshal(data, &result) != nil || result.IsError ||
		result.Thread.Peer != s.Peer || result.Thread.Count < 0 || (result.Thread.Count == 0 && args["after_seq"] != math.MaxInt32) {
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
			_, _ = s.call(cancelCtx, map[string]any{"action": "send", "kind": "cancel", "reply_to": sent.ID})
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
		frames, err := s.call(ctx, map[string]any{
			"action": "send", "kind": kind, "tokens": remaining[:n], "reply_to": sent.ID,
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

func (s *swarmSidecar) wait(ctx context.Context, sent fari.Frame) (string, error) {
	after, tail := sent.Seq, ""
	for {
		if err := ctx.Err(); err != nil {
			return "", err
		}
		waitSec := 10
		if dl, ok := ctx.Deadline(); ok {
			rem := int(math.Ceil(time.Until(dl).Seconds()))
			if rem < 1 {
				rem = 1
			}
			if rem < waitSec {
				waitSec = rem
			}
		}
		frames, err := s.call(ctx, map[string]any{"action": "read", "after_seq": after, "limit": 16, "wait_seconds": waitSec})
		if err != nil {
			return "", err
		}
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
