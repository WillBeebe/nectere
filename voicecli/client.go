package voicecli

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"net/url"
	"strings"
	"sync"
	"time"
)

// Draft holds the latest preview continuation for a single utterance.
// Clients must use only the last successful preview returned for their own
// stream, even when another client uses the same swarm.
type Draft struct {
	StreamGeneration string `json:"stream_generation,omitempty"`
	DraftID          string `json:"draft_id,omitempty"`
}

// FinalKind returns "say" when no preview draft is open, or "end" otherwise.
func (d Draft) FinalKind() string {
	if d.DraftID == "" {
		return "say"
	}
	return "end"
}

// VoiceResponse mirrors the JSON response returned by Nectere's /voice-frame
// and /voice-audio endpoints.
type VoiceResponse struct {
	SwarmID    string `json:"swarm_id"`
	Applied    bool   `json:"applied"`
	Action     string `json:"action"`
	Transcript string `json:"transcript"`
	Error      string `json:"error,omitempty"`
	Frame      struct {
		Draft
		Kind string `json:"kind"`
		Seq  int    `json:"seq"`
		Root string `json:"root"`
		Edit struct {
			Op   string `json:"op"`
			Task string `json:"task"`
		} `json:"edit"`
	} `json:"frame"`
	Timing struct {
		TranscribeMs  float64 `json:"transcribe_ms"`
		ParseMs       float64 `json:"parse_ms"`
		FariVerifyMs  float64 `json:"fari_verify_ms"`
		DagMutateMs   float64 `json:"dag_mutate_ms"`
		TotalServerMs float64 `json:"total_server_ms"`
	} `json:"timing"`
}

// RunStdin reads newline-delimited commands from in and submits them as
// /voice-frame requests, preserving latest per-utterance draft continuation.
func RunStdin(ctx context.Context, hc *http.Client, baseURL, swarmID, token, adaKey string, in io.Reader, out, errOut io.Writer) {
	if out == nil {
		out = io.Discard
	}
	if errOut == nil {
		errOut = io.Discard
	}
	if in == nil {
		return
	}
	fmt.Fprintln(out, "[nectere-voice] stdin mode — type a command (prefix 'part:' for ghost preview, 'cancel' to abort):")
	var current Draft
	sc := bufio.NewScanner(in)
	for sc.Scan() {
		line := strings.TrimSpace(sc.Text())
		if line == "" {
			continue
		}
		kind := current.FinalKind()
		if strings.HasPrefix(line, "part:") {
			kind = "part"
			line = strings.TrimSpace(strings.TrimPrefix(line, "part:"))
		} else if line == "cancel" {
			kind = "cancel"
		}
		if err := current.SendTextFrame(ctx, hc, baseURL, swarmID, token, adaKey, kind, line, out); err != nil {
			fmt.Fprintf(errOut, "error: %s\n", redactSecrets(err.Error(), token, adaKey))
		}
	}
}

// SendAudio uploads a WAV payload to /api/swarms/{id}/voice-audio and updates d
// with the server-returned continuation.
func (d *Draft) SendAudio(ctx context.Context, hc *http.Client, baseURL, swarmID, token, adaKey, model, kind string, wav []byte, out io.Writer) error {
	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", "utterance.wav")
	if err != nil {
		return err
	}
	if _, err := fw.Write(wav); err != nil {
		return err
	}
	_ = mw.WriteField("kind", kind)
	if d.DraftID != "" {
		_ = mw.WriteField("stream_generation", d.StreamGeneration)
		_ = mw.WriteField("draft_id", d.DraftID)
	}
	_ = mw.WriteField("source", "path_a_daemon")
	if model != "" {
		_ = mw.WriteField("model", model)
	}
	if err := mw.Close(); err != nil {
		return err
	}

	endpoint := fmt.Sprintf("%s/api/swarms/%s/voice-audio?use_ada_llm=1", strings.TrimRight(baseURL, "/"), url.PathEscape(swarmID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	return d.send(hc, req, token, adaKey, kind, out)
}

// SendTextFrame submits a text voice frame to /api/swarms/{id}/voice-frame and
// updates d with the server-returned continuation.
func (d *Draft) SendTextFrame(ctx context.Context, hc *http.Client, baseURL, swarmID, token, adaKey, kind, transcript string, out io.Writer) error {
	payload, _ := json.Marshal(struct {
		Draft
		Kind       string `json:"kind"`
		Transcript string `json:"transcript"`
		Source     string `json:"source"`
		UseAdaLLM  bool   `json:"use_ada_llm"`
	}{*d, kind, transcript, "path_a_daemon", true})
	endpoint := fmt.Sprintf("%s/api/swarms/%s/voice-frame", strings.TrimRight(baseURL, "/"), url.PathEscape(swarmID))
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, bytes.NewReader(payload))
	if err != nil {
		return err
	}
	req.Header.Set("Content-Type", "application/json")
	return d.send(hc, req, token, adaKey, kind, out)
}

func (d *Draft) send(hc *http.Client, req *http.Request, token, adaKey, kind string, out io.Writer) error {
	if hc == nil {
		hc = newHTTPClient(nil)
	}
	if out == nil {
		out = io.Discard
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	if adaKey != "" {
		req.Header.Set("X-Ada-Api-Key", adaKey)
	}

	t0 := time.Now()
	resp, err := hc.Do(req)
	roundTripMs := float64(time.Since(t0).Microseconds()) / 1000.0
	if err != nil {
		return err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var vr VoiceResponse
	if err := json.Unmarshal(raw, &vr); err != nil {
		return fmt.Errorf("decode voice response: %w", err)
	}
	if kind == "part" && (vr.Frame.Kind != "part" || vr.Frame.StreamGeneration == "" || vr.Frame.DraftID == "") {
		return fmt.Errorf("missing preview continuation")
	}
	*d = vr.Frame.Draft
	fmt.Fprintf(out, "[fari <%s> #%d] %q -> op=%s task=%s applied=%v | ada=%.1fms parse=%.2fms verify=%.2fms dag=%.2fms rtt=%.1fms\n",
		vr.Frame.Kind, vr.Frame.Seq, vr.Transcript, vr.Frame.Edit.Op, vr.Frame.Edit.Task, vr.Applied,
		vr.Timing.TranscribeMs, vr.Timing.ParseMs, vr.Timing.FariVerifyMs, vr.Timing.DagMutateMs, roundTripMs)
	if vr.Error != "" {
		fmt.Fprintf(out, "  note: %s\n", vr.Error)
	}
	return nil
}

func seedDemoSwarm(ctx context.Context, hc *http.Client, baseURL, token string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, baseURL+"/api/voice-demo/seed", nil)
	if err != nil {
		return "", err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Swarm struct {
			SwarmID string `json:"swarm_id"`
		} `json:"swarm"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || out.Swarm.SwarmID == "" {
		return "", fmt.Errorf("unexpected seed response: %s", string(raw))
	}
	return out.Swarm.SwarmID, nil
}

func pickFirstSwarm(ctx context.Context, hc *http.Client, baseURL, token string) (string, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, baseURL+"/api/voice-demo/config", nil)
	if err != nil {
		return "", err
	}
	if token != "" {
		req.Header.Set("Authorization", "Bearer "+token)
	}
	resp, err := hc.Do(req)
	if err != nil {
		return "", err
	}
	defer resp.Body.Close()
	raw, _ := io.ReadAll(io.LimitReader(resp.Body, 256<<10))
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return "", fmt.Errorf("HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}
	var out struct {
		Swarms []struct {
			SwarmID string `json:"swarm_id"`
		} `json:"swarms"`
	}
	if err := json.Unmarshal(raw, &out); err != nil || len(out.Swarms) == 0 {
		return "", fmt.Errorf("no active swarms found")
	}
	return out.Swarms[0].SwarmID, nil
}

type deliverySink struct {
	mu              sync.Mutex
	hc              *http.Client
	baseURL         string
	swarmID         string
	token           string
	adaKey          string
	audioModel      string
	out             io.Writer
	fallbackAllowed bool
	singleUtterance bool

	draft          Draft
	finalAmbiguous bool
	committed      bool
	canceled       bool
}

func newDeliverySink(hc *http.Client, baseURL, swarmID, token, adaKey, audioModel string, out io.Writer, fallbackAllowed, singleUtterance bool) *deliverySink {
	return &deliverySink{
		hc:              hc,
		baseURL:         baseURL,
		swarmID:         swarmID,
		token:           token,
		adaKey:          adaKey,
		audioModel:      audioModel,
		out:             out,
		fallbackAllowed: fallbackAllowed,
		singleUtterance: singleUtterance,
	}
}

func (s *deliverySink) callbacks() Callbacks {
	return Callbacks{
		Preview:     s.preview,
		Final:       s.final,
		Cancel:      s.cancel,
		FallbackWAV: s.fallbackWAV,
	}
}

func (s *deliverySink) preview(ctx context.Context, transcript string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.singleUtterance && s.committed {
		return ErrAlreadyCommitted
	}
	if s.finalAmbiguous {
		return ErrAmbiguousFinal
	}
	if s.singleUtterance && s.canceled {
		return ErrUtteranceCanceled
	}
	return s.draft.SendTextFrame(ctx, s.hc, s.baseURL, s.swarmID, s.token, s.adaKey, "part", transcript, s.out)
}

func (s *deliverySink) final(ctx context.Context, transcript string) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.singleUtterance && s.committed {
		return ErrAlreadyCommitted
	}
	if s.finalAmbiguous {
		return ErrAmbiguousFinal
	}
	if s.singleUtterance && s.canceled {
		return ErrUtteranceCanceled
	}
	if err := s.draft.SendTextFrame(ctx, s.hc, s.baseURL, s.swarmID, s.token, s.adaKey, s.draft.FinalKind(), transcript, s.out); err != nil {
		s.finalAmbiguous = true
		return err
	}
	s.draft = Draft{}
	if s.singleUtterance {
		s.committed = true
	}
	return nil
}

func (s *deliverySink) cancel(ctx context.Context) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.singleUtterance {
		// Cancellation is terminal for single-utterance (WAV) sinks, even
		// without an open draft or when the cancel request fails, so neither
		// Final nor FallbackWAV can execute after cancellation or a possible
		// commit (keep finalAmbiguous latched).
		s.canceled = true
	} else {
		s.finalAmbiguous = false
	}
	if s.draft.DraftID == "" {
		return nil
	}
	err := s.draft.SendTextFrame(ctx, s.hc, s.baseURL, s.swarmID, s.token, s.adaKey, "cancel", "", s.out)
	s.draft = Draft{}
	return err
}

func (s *deliverySink) fallbackWAV(ctx context.Context, wav []byte) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if !s.fallbackAllowed {
		return ErrFallbackNotPermitted
	}
	if s.singleUtterance && s.committed {
		return ErrAlreadyCommitted
	}
	if s.finalAmbiguous {
		return ErrFallbackNotPermitted
	}
	if s.singleUtterance && s.canceled {
		return ErrUtteranceCanceled
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := s.draft.SendAudio(ctx, s.hc, s.baseURL, s.swarmID, s.token, s.adaKey, s.audioModel, s.draft.FinalKind(), wav, s.out); err != nil {
		s.finalAmbiguous = true
		return err
	}
	s.draft = Draft{}
	if s.singleUtterance {
		s.committed = true
	}
	return nil
}
