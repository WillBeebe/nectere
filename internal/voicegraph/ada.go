package voicegraph

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"strings"
	"time"
)

const (
	// DefaultAdaBaseURL is the default OpenAI-compatible Ada API base URL.
	DefaultAdaBaseURL = "https://ada.containerlabs.io/v1"
	// DefaultAudioModel is the default speech-to-text model requested from Ada.
	DefaultAudioModel = "whisper-1"
	// DefaultChatModel is the optional fallback LLM model for complex spoken edits.
	DefaultChatModel = "gpt-4o-mini"

	maxAdaResponseBytes = 256 << 10
)

// AdaConfig configures the audio transcription and optional semantic-parse client
// backed by ada.containerlabs.io.
type AdaConfig struct {
	BaseURL    string
	APIKey     string
	AudioModel string
	ChatModel  string
	HTTPClient *http.Client
}

// AdaClient calls ada.containerlabs.io for low-latency audio transcription and
// optional fallback graph-edit parsing.
type AdaClient struct {
	baseURL    string
	apiKey     string
	audioModel string
	chatModel  string
	httpClient *http.Client
}

// NewAdaClient resolves configuration from overrides and environment variables
// (ADA_BASE_URL, ADA_API_KEY, ADA_AUDIO_MODEL, ADA_CHAT_MODEL).
func NewAdaClient(cfg AdaConfig) *AdaClient {
	baseURL := strings.TrimSpace(cfg.BaseURL)
	if baseURL == "" {
		baseURL = strings.TrimSpace(os.Getenv("ADA_BASE_URL"))
	}
	if baseURL == "" {
		baseURL = DefaultAdaBaseURL
	}
	baseURL = strings.TrimRight(baseURL, "/")
	if !strings.HasSuffix(baseURL, "/v1") {
		baseURL += "/v1"
	}

	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		apiKey = strings.TrimSpace(os.Getenv("ADA_API_KEY"))
	}

	audioModel := strings.TrimSpace(cfg.AudioModel)
	if audioModel == "" {
		audioModel = strings.TrimSpace(os.Getenv("ADA_AUDIO_MODEL"))
	}
	if audioModel == "" {
		audioModel = DefaultAudioModel
	}

	chatModel := strings.TrimSpace(cfg.ChatModel)
	if chatModel == "" {
		chatModel = strings.TrimSpace(os.Getenv("ADA_CHAT_MODEL"))
	}
	if chatModel == "" {
		chatModel = DefaultChatModel
	}

	hc := cfg.HTTPClient
	if hc == nil {
		hc = &http.Client{Timeout: 12 * time.Second}
	}

	return &AdaClient{
		baseURL:    baseURL,
		apiKey:     apiKey,
		audioModel: audioModel,
		chatModel:  chatModel,
		httpClient: hc,
	}
}

// BaseURL returns the normalized Ada API base URL.
func (c *AdaClient) BaseURL() string { return c.baseURL }

// AudioModel returns the configured Ada audio transcription model.
func (c *AdaClient) AudioModel() string { return c.audioModel }

// HasKey reports whether an Ada API key is configured.
func (c *AdaClient) HasKey() bool { return c.apiKey != "" }

// TranscribeResult captures the transcription text and measured latency.
type TranscribeResult struct {
	Text      string  `json:"text"`
	Model     string  `json:"model"`
	LatencyMs float64 `json:"latency_ms"`
}

// TranscribeAudio sends audio bytes (WAV, WebM, OGG, etc.) to
// POST {baseURL}/audio/transcriptions on ada.containerlabs.io.
func (c *AdaClient) TranscribeAudio(ctx context.Context, audio []byte, filename, modelOverride, prompt string) (TranscribeResult, error) {
	if len(audio) == 0 {
		return TranscribeResult{}, errors.New("empty audio payload")
	}
	model := strings.TrimSpace(modelOverride)
	if model == "" {
		model = c.audioModel
	}
	if strings.TrimSpace(filename) == "" {
		filename = "utterance.wav"
	}

	var body bytes.Buffer
	mw := multipart.NewWriter(&body)
	fw, err := mw.CreateFormFile("file", filename)
	if err != nil {
		return TranscribeResult{}, fmt.Errorf("create multipart file: %w", err)
	}
	if _, err := fw.Write(audio); err != nil {
		return TranscribeResult{}, fmt.Errorf("write audio bytes: %w", err)
	}
	if err := mw.WriteField("model", model); err != nil {
		return TranscribeResult{}, fmt.Errorf("write model field: %w", err)
	}
	if err := mw.WriteField("response_format", "json"); err != nil {
		return TranscribeResult{}, fmt.Errorf("write response_format field: %w", err)
	}
	if p := strings.TrimSpace(prompt); p != "" {
		_ = mw.WriteField("prompt", p)
	}
	if err := mw.Close(); err != nil {
		return TranscribeResult{}, fmt.Errorf("close multipart writer: %w", err)
	}

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/audio/transcriptions", &body)
	if err != nil {
		return TranscribeResult{}, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if c.apiKey != "" {
		req.Header.Set("Authorization", "Bearer "+c.apiKey)
	}

	start := time.Now()
	resp, err := c.httpClient.Do(req)
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, fmt.Errorf("ada transcription request failed: %w", err)
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAdaResponseBytes))
	if err != nil {
		return TranscribeResult{Model: model, LatencyMs: elapsed}, fmt.Errorf("read ada response: %w", err)
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		msg := strings.TrimSpace(string(raw))
		if len(msg) > 240 {
			msg = msg[:240]
		}
		return TranscribeResult{Model: model, LatencyMs: elapsed}, fmt.Errorf("ada transcription HTTP %d: %s", resp.StatusCode, msg)
	}

	var parsed struct {
		Text string `json:"text"`
	}
	if err := json.Unmarshal(raw, &parsed); err != nil {
		// Some OpenAI-compatible audio endpoints return plain text.
		text := strings.TrimSpace(string(raw))
		if text == "" {
			return TranscribeResult{Model: model, LatencyMs: elapsed}, fmt.Errorf("decode ada transcription response: %w", err)
		}
		return TranscribeResult{Text: text, Model: model, LatencyMs: elapsed}, nil
	}
	return TranscribeResult{
		Text:      strings.TrimSpace(parsed.Text),
		Model:     model,
		LatencyMs: elapsed,
	}, nil
}

// ParseGraphEditWithAda uses Ada's chat completions endpoint as a semantic
// fallback when a natural spoken edit doesn't match the sub-millisecond
// deterministic Fari voice grammar.
func (c *AdaClient) ParseGraphEditWithAda(ctx context.Context, transcript string, existingTasks []string) (GraphEdit, float64, error) {
	if c.apiKey == "" {
		return GraphEdit{}, 0, errors.New("ADA_API_KEY not configured for semantic fallback")
	}
	sysPrompt := `You are a Nectere DAG voice-edit compiler. Convert a spoken graph edit into ONE compact JSON object with fields:
{"op":"hold|resume|skip|cancel_task|add_task|link|split|cancel_draft|noop","task":"<name>","after":["<dep>"],"purpose":"<short>","subtasks":["<a>","<b>"],"reason":"<short>"}
Use exact task names from the provided task list when referring to existing tasks. Return JSON only.`

	userMsg := fmt.Sprintf("Existing tasks: %s\nSpoken edit: %s", strings.Join(existingTasks, ", "), transcript)
	payload := map[string]any{
		"model":       c.chatModel,
		"temperature": 0,
		"max_tokens":  160,
		"messages": []map[string]string{
			{"role": "system", "content": sysPrompt},
			{"role": "user", "content": userMsg},
		},
	}
	buf, err := json.Marshal(payload)
	if err != nil {
		return GraphEdit{}, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/chat/completions", bytes.NewReader(buf))
	if err != nil {
		return GraphEdit{}, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	start := time.Now()
	resp, err := c.httpClient.Do(req)
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		return GraphEdit{}, elapsed, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAdaResponseBytes))
	if err != nil {
		return GraphEdit{}, elapsed, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return GraphEdit{}, elapsed, fmt.Errorf("ada chat HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	var chatResp struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &chatResp); err != nil || len(chatResp.Choices) == 0 {
		return GraphEdit{}, elapsed, errors.New("empty ada chat completion")
	}

	content := strings.TrimSpace(chatResp.Choices[0].Message.Content)
	content = strings.TrimPrefix(content, "```json")
	content = strings.TrimPrefix(content, "```")
	content = strings.TrimSuffix(content, "```")
	content = strings.TrimSpace(content)

	var edit GraphEdit
	if err := json.Unmarshal([]byte(content), &edit); err != nil {
		return GraphEdit{}, elapsed, fmt.Errorf("decode ada graph edit JSON: %w", err)
	}
	edit.Transcript = transcript
	edit.Source = "ada_llm"
	return edit, elapsed, nil
}
