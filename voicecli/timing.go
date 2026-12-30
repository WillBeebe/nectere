package voicecli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/voicegraph/timingapi"
)

// RunTimingFile runs one Fari 5 timing conversation from path (or from in when
// path is "-") and writes redacted JSON reply lines to out.
func RunTimingFile(ctx context.Context, hc *http.Client, baseURL, swarmID, token, task, path string, in io.Reader, out io.Writer) error {
	src := in
	if path != "-" {
		f, err := os.Open(path)
		if err != nil {
			return err
		}
		defer f.Close()
		src = f
	}
	if closer, ok := src.(io.Closer); ok {
		stop := context.AfterFunc(ctx, func() { _ = closer.Close() })
		defer stop()
	}
	return RunTiming(ctx, hc, baseURL, swarmID, token, task, src, out)
}

// RunTiming runs one Fari 5 timing conversation against
// {baseURL}/api/swarms/{swarmID}/voice-timing, refusing redirects so bearer
// tokens and media stay on the operator's chosen URL.
func RunTiming(ctx context.Context, hc *http.Client, baseURL, swarmID, token, task string, in io.Reader, out io.Writer) error {
	endpoint := strings.TrimRight(baseURL, "/") + "/api/swarms/" + url.PathEscape(swarmID) + "/voice-timing"
	return RunTimingEndpoint(ctx, hc, endpoint, token, task, in, out)
}

// RunTimingEndpoint runs one Fari 5 timing conversation against an explicit
// voice-timing endpoint URL, refusing HTTP redirects.
func RunTimingEndpoint(ctx context.Context, hc *http.Client, endpointURL, token, task string, in io.Reader, out io.Writer) error {
	if in == nil {
		in = strings.NewReader("")
	}
	if out == nil {
		out = io.Discard
	}
	// A redirected request could disclose media or submit a hold to a
	// different swarm. Keep all requests on the operator's chosen URL.
	c := timingClient{http: newHTTPClient(hc), path: endpointURL, token: token}
	return c.run(ctx, task, in, out)
}

type timingClient struct {
	http  *http.Client
	path  string
	token string
}

func (c timingClient) post(ctx context.Context, step timingapi.Step) (timingapi.Reply, error) {
	var reply timingapi.Reply
	data, err := json.Marshal(step)
	if err != nil {
		return reply, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.path, bytes.NewReader(data))
	if err != nil {
		return reply, err
	}
	req.Header.Set("Authorization", "Bearer "+c.token)
	req.Header.Set("Content-Type", "application/json")
	resp, err := c.http.Do(req)
	if err != nil {
		return reply, err
	}
	defer resp.Body.Close()
	if resp.StatusCode != http.StatusOK {
		return reply, fmt.Errorf("%s failed with HTTP %d", step.Kind, resp.StatusCode)
	}
	data, err = io.ReadAll(io.LimitReader(resp.Body, timingapi.MaxStepBytes+1))
	if err != nil || len(data) > timingapi.MaxStepBytes || json.Unmarshal(data, &reply) != nil || reply.Status == "" {
		return timingapi.Reply{}, errors.New("invalid timing response")
	}
	return reply, nil
}

func (c timingClient) run(ctx context.Context, task string, in io.Reader, out io.Writer) error {
	var next string
	defer func() {
		if next != "" {
			cancelCtx, cancel := context.WithTimeout(context.WithoutCancel(ctx), time.Second)
			defer cancel()
			_, _ = c.post(cancelCtx, timingapi.Step{Kind: "cancel", Continuation: next})
		}
	}()
	enc := json.NewEncoder(out)
	sc := bufio.NewScanner(in)
	sc.Buffer(nil, timingapi.MaxStepBytes+1)
	for sc.Scan() {
		step, err := timingapi.Parse(sc.Bytes(), true)
		if err != nil {
			return err
		}
		// Wait for actual input before starting the server's short clock.
		if next == "" {
			start, err := c.post(ctx, timingapi.Step{Kind: "open", HoldIfYes: task})
			if err != nil {
				return err
			}
			if start.Status != "open" || start.Continuation == "" {
				return errors.New("timing window unavailable")
			}
			next = start.Continuation
		}
		step.Continuation = next
		// A lost finish response does not establish whether a hold was
		// applied. Never retry a terminal request.
		terminal := step.Kind == "finish" || step.Kind == "cancel"
		if terminal {
			next = ""
		}
		reply, err := c.post(ctx, step)
		if err != nil {
			if step.Kind == "finish" {
				return fmt.Errorf("%w, check task state before opening another window", err)
			}
			return err
		}
		if terminal != (reply.Continuation == "") || !terminal && reply.Continuation == next {
			return errors.New("unexpected timing continuation")
		}
		next, reply.Continuation = reply.Continuation, ""
		if err := enc.Encode(reply); err != nil {
			return err
		}
		if reply.Applied && !reply.Checkpoint {
			return errors.New("hold committed, checkpoint failed")
		}
		if terminal {
			return nil
		}
	}
	if err := sc.Err(); err != nil {
		return err
	}
	return errors.New("timing input ended without finish or cancel")
}
