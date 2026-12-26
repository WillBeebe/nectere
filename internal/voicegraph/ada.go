package voicegraph

import (
	"bytes"
	"context"
	"encoding/binary"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"mime/multipart"
	"net/http"
	"os"
	"strings"
	"sync"
	"time"

	adaturn "github.com/WillBeebe/ada-conversation/turn"
)

const (
	// DefaultAdaBaseURL is the default OpenAI-compatible Ada API base URL.
	DefaultAdaBaseURL = "https://ada.containerlabs.io/v1"
	// DefaultAudioModel is the default speech-to-text model requested from Ada.
	DefaultAudioModel = "groq/whisper-large-v3-turbo"
	// DefaultChatModel is the optional fallback LLM model for complex spoken edits.
	DefaultChatModel = "gemini-3.5-flash-lite"

	maxAdaResponseBytes = 256 << 10
)

var sharedVoiceHTTPClient = &http.Client{
	Timeout: 12 * time.Second,
	Transport: &http.Transport{
		MaxIdleConns:        32,
		MaxIdleConnsPerHost: 16,
		IdleConnTimeout:     90 * time.Second,
		DisableCompression:  true,
	},
}

// AdaConfig configures the audio transcription and optional semantic-parse client
// backed by ada.containerlabs.io, a local STT server (e.g. whisper.cpp), or an
// opt-in reusable ada-conversation engine / checked loopback HTTP transport.
type AdaConfig struct {
	BaseURL      string
	AudioBaseURL string
	APIKey       string
	AudioModel   string
	ChatModel    string
	HTTPClient   *http.Client

	// AdapterMode selects "legacy" (default), "ada-conversation", or "auto".
	// Leaving AdapterMode empty keeps legacy behavior unless ConversationEngine
	// or ConversationURL is explicitly supplied.
	AdapterMode        string
	ConversationURL    string
	ConversationToken  string
	ConversationEngine *adaturn.Engine
	FallbackToLegacy   bool
}

// AdaClient calls ada.containerlabs.io (or a local whisper.cpp server when
// AudioBaseURL / NECTERE_VOICE_STT_URL is configured), or an opt-in reusable
// ada-conversation runtime for low-latency audio transcription and optional
// fallback graph-edit parsing.
type AdaClient struct {
	mu                 sync.RWMutex
	baseURL            string
	audioBaseURL       string
	apiKey             string
	audioModel         string
	chatModel          string
	httpClient         *http.Client
	adapterMode        string
	conversationURL    string
	conversationToken  string
	conversationEngine *adaturn.Engine
	fallbackToLegacy   bool
}

// NewAdaClient resolves configuration from overrides and environment variables
// (ADA_BASE_URL, NECTERE_VOICE_STT_URL, ADA_AUDIO_BASE_URL, ADA_API_KEY,
// ADA_AUDIO_MODEL, ADA_CHAT_MODEL).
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

	audioBaseURL := strings.TrimSpace(cfg.AudioBaseURL)
	if audioBaseURL == "" {
		audioBaseURL = strings.TrimSpace(os.Getenv("NECTERE_VOICE_STT_URL"))
	}
	if audioBaseURL == "" {
		audioBaseURL = strings.TrimSpace(os.Getenv("ADA_AUDIO_BASE_URL"))
	}
	audioBaseURL = strings.TrimRight(audioBaseURL, "/")

	apiKey := strings.TrimSpace(cfg.APIKey)
	if apiKey == "" {
		apiKey = strings.TrimSpace(os.Getenv("ADA_API_KEY"))
	}
	if apiKey == "" {
		apiKey = loadAdaKeyFromFile(os.Getenv("ADA_API_KEY_FILE"))
	}

	audioModel := strings.TrimSpace(cfg.AudioModel)
	if audioModel == "" {
		audioModel = strings.TrimSpace(os.Getenv("ADA_AUDIO_MODEL"))
	}
	if audioModel == "" {
		if isLocalEndpoint(audioBaseURL) {
			audioModel = "local/whisper-base.en"
		} else {
			audioModel = DefaultAudioModel
		}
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
		hc = sharedVoiceHTTPClient
	}

	convURL := strings.TrimRight(strings.TrimSpace(cfg.ConversationURL), "/")
	if convURL == "" {
		convURL = strings.TrimRight(strings.TrimSpace(os.Getenv("NECTERE_VOICE_CONVERSATION_URL")), "/")
	}
	convToken := strings.TrimSpace(cfg.ConversationToken)
	if convToken == "" {
		convToken = strings.TrimSpace(os.Getenv("NECTERE_VOICE_CONVERSATION_TOKEN"))
	}
	mode := normalizeAdapterMode(cfg.AdapterMode, convURL, cfg.ConversationEngine)

	return &AdaClient{
		baseURL:            baseURL,
		audioBaseURL:       audioBaseURL,
		apiKey:             apiKey,
		audioModel:         audioModel,
		chatModel:          chatModel,
		httpClient:         hc,
		adapterMode:        mode,
		conversationURL:    convURL,
		conversationToken:  convToken,
		conversationEngine: cfg.ConversationEngine,
		fallbackToLegacy:   cfg.FallbackToLegacy,
	}
}

// BaseURL returns the normalized Ada API base URL.
func (c *AdaClient) BaseURL() string { return c.baseURL }

// AudioBaseURL returns the configured STT endpoint URL (local override or Ada base URL).
func (c *AdaClient) AudioBaseURL() string {
	if c.audioBaseURL != "" {
		return c.audioBaseURL
	}
	return c.baseURL
}

// AudioBaseURLOverride returns only the explicit AudioBaseURL override, if set.
func (c *AdaClient) AudioBaseURLOverride() string { return c.audioBaseURL }

// IsLocalSTT reports whether audio transcription is routed to a local on-box STT server.
func (c *AdaClient) IsLocalSTT() bool { return isLocalEndpoint(c.audioBaseURL) }

// HTTPClient returns the underlying HTTP client so derived clients preserve keep-alive pools.
func (c *AdaClient) HTTPClient() *http.Client { return c.httpClient }

// WarmLocalSTT sends a short 300 ms silent 16 kHz WAV to a local STT server
// (e.g. whisper.cpp Metal server) so GPU shaders and KV buffers warm before
// the first live spoken utterance.
func (c *AdaClient) WarmLocalSTT(ctx context.Context) error {
	if !c.IsLocalSTT() {
		return nil
	}
	const samples = 16000 * 300 / 1000 // 300 ms
	const dataLen = uint32(samples * 2)
	wav := make([]byte, 44+dataLen)
	copy(wav[0:4], "RIFF")
	binary.LittleEndian.PutUint32(wav[4:8], 36+dataLen)
	copy(wav[8:16], "WAVEfmt ")
	binary.LittleEndian.PutUint32(wav[16:20], 16)
	binary.LittleEndian.PutUint16(wav[20:22], 1) // PCM
	binary.LittleEndian.PutUint16(wav[22:24], 1) // mono
	binary.LittleEndian.PutUint32(wav[24:28], 16000)
	binary.LittleEndian.PutUint32(wav[28:32], 32000)
	binary.LittleEndian.PutUint16(wav[32:34], 2)
	binary.LittleEndian.PutUint16(wav[34:36], 16)
	copy(wav[36:40], "data")
	binary.LittleEndian.PutUint32(wav[40:44], dataLen)
	wctx, cancel := context.WithTimeout(ctx, 8*time.Second)
	defer cancel()
	_, err := c.TranscribeAudio(wctx, wav, "warmup.wav", "", "")
	return err
}

func isLocalEndpoint(raw string) bool {
	u := strings.ToLower(strings.TrimSpace(raw))
	if u == "" {
		return false
	}
	return strings.Contains(u, "://127.0.0.1") ||
		strings.Contains(u, "://localhost") ||
		strings.Contains(u, "://[::1]")
}

// AudioModel returns the configured Ada audio transcription model.
func (c *AdaClient) AudioModel() string { return c.audioModel }

// HasKey reports whether an Ada API key is configured.
func (c *AdaClient) HasKey() bool { return c.apiKey != "" }

func loadAdaKeyFromFile(explicitPath string) string {
	var paths []string
	if p := strings.TrimSpace(explicitPath); p != "" {
		paths = append(paths, p)
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		paths = append(paths, home+"/.config/nectere/ada-key", home+"/.ada_api_key")
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		if k := strings.TrimSpace(string(raw)); k != "" {
			return k
		}
	}
	return ""
}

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
	if c.UsingAdaConversation() {
		res, fallback, err := c.transcribeViaAdaConversation(ctx, audio, modelOverride, prompt)
		if err == nil || !fallback {
			return res, err
		}
	}
	return c.transcribeLegacyAudio(ctx, audio, filename, modelOverride, prompt)
}

func (c *AdaClient) transcribeLegacyAudio(ctx context.Context, audio []byte, filename, modelOverride, prompt string) (TranscribeResult, error) {
	model := strings.TrimSpace(modelOverride)
	if model == "" {
		model = c.audioModel
	}
	if strings.TrimSpace(filename) == "" {
		filename = "utterance.wav"
	}

	endpoint := c.baseURL + "/audio/transcriptions"
	isWhisperInference := false
	if c.audioBaseURL != "" {
		switch {
		case strings.HasSuffix(c.audioBaseURL, "/inference"):
			endpoint = c.audioBaseURL
			isWhisperInference = true
		case strings.HasSuffix(c.audioBaseURL, "/audio/transcriptions"):
			endpoint = c.audioBaseURL
		case strings.HasSuffix(c.audioBaseURL, "/v1"):
			endpoint = c.audioBaseURL + "/audio/transcriptions"
		default:
			endpoint = c.audioBaseURL + "/v1/audio/transcriptions"
		}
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
	if !isWhisperInference {
		if err := mw.WriteField("model", model); err != nil {
			return TranscribeResult{}, fmt.Errorf("write model field: %w", err)
		}
	} else {
		_ = mw.WriteField("temperature", "0.0")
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

	req, err := http.NewRequestWithContext(ctx, http.MethodPost, endpoint, &body)
	if err != nil {
		return TranscribeResult{}, err
	}
	req.Header.Set("Content-Type", mw.FormDataContentType())
	if c.apiKey != "" && !c.IsLocalSTT() {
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

// ParseGraphEditWithAda returns the first op of ParseGraphEditsWithAda.
func (c *AdaClient) ParseGraphEditWithAda(ctx context.Context, transcript string, existingTasks []string) (GraphEdit, float64, error) {
	edits, ms, err := c.ParseGraphEditsWithAda(ctx, transcript, existingTasks)
	if err != nil || len(edits) == 0 {
		return GraphEdit{}, ms, err
	}
	return edits[0], ms, nil
}

// ParseGraphEditsWithAda uses Ada's fast chat completions endpoint as a semantic
// fallback when natural or compound spoken edits don't match the sub-millisecond
// deterministic Fari voice grammar. Supports multi-op batches ("ops": [...]).
func (c *AdaClient) ParseGraphEditsWithAda(ctx context.Context, transcript string, existingTasks []string) ([]GraphEdit, float64, error) {
	if c.apiKey == "" {
		return nil, 0, errors.New("ADA_API_KEY not configured for semantic fallback")
	}
	sysPrompt := `You are a Nectere DAG voice-edit compiler. Convert a spoken graph edit (single or multi-step) into ONE JSON object:
{"ops":[{"op":"hold|resume|skip|cancel_task|add_task|link|unlink|replace_deps|insert_between|split|replace|update|pause_swarm|resume_swarm|cancel_draft|noop","task":"<name>","after":["<dep>"],"before":["<downstream>"],"purpose":"<short>","subtasks":["<new>"],"cascade":false,"cost_tier":"trivial|standard|complex|critical","read_only":null,"witnesses":["<w>"],"reason":"<short>"}]}
Rules:
- Use exact task names from Existing tasks when referring to existing tasks (e.g. "auth test" -> "auth_tests").
- Emit multiple items in "ops" for compound sentences (in execution order).
- When the user asks to add N tasks (e.g. "add 10 tasks about birds"), emit N distinct add_task items in "ops" (up to 20), each with a unique snake_case name.
- For "replace X with Y": op="replace", task="<X>", subtasks=["<snake_case_Y>"]. If Y is vague like "something else", invent a concrete snake_case name (e.g. "security_review").
- For "insert X between A and B": op="insert_between", task="<snake_case_X>", after=["<A>"], before=["<B>"].
- For "unlink A from B": op="unlink", task="<B>", after=["<A>"].
- For "cancel X and everything downstream": op="cancel_task", task="<X>", cascade=true.
- Return JSON only, no markdown.`

	userMsg := fmt.Sprintf("Existing tasks: %s\nSpoken edit: %s", strings.Join(existingTasks, ", "), transcript)
	payload := map[string]any{
		"model":       c.chatModel,
		"temperature": 0,
		"max_tokens":  1600,
		"messages": []map[string]string{
			{"role": "system", "content": sysPrompt},
			{"role": "user", "content": userMsg},
		},
	}
	buf, err := json.Marshal(payload)
	if err != nil {
		return nil, 0, err
	}
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, c.baseURL+"/chat/completions", bytes.NewReader(buf))
	if err != nil {
		return nil, 0, err
	}
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Authorization", "Bearer "+c.apiKey)

	start := time.Now()
	resp, err := c.httpClient.Do(req)
	elapsed := float64(time.Since(start).Microseconds()) / 1000.0
	if err != nil {
		return nil, elapsed, err
	}
	defer resp.Body.Close()

	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxAdaResponseBytes))
	if err != nil {
		return nil, elapsed, err
	}
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return nil, elapsed, fmt.Errorf("ada chat HTTP %d: %s", resp.StatusCode, strings.TrimSpace(string(raw)))
	}

	var chatResp struct {
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	if err := json.Unmarshal(raw, &chatResp); err != nil || len(chatResp.Choices) == 0 {
		return nil, elapsed, errors.New("empty ada chat completion")
	}

	content := strings.TrimSpace(chatResp.Choices[0].Message.Content)
	content = strings.TrimPrefix(content, "```json")
	content = strings.TrimPrefix(content, "```")
	content = strings.TrimSuffix(content, "```")
	content = strings.TrimSpace(content)

	var batch struct {
		Ops []GraphEdit `json:"ops"`
	}
	if err := json.Unmarshal([]byte(content), &batch); err == nil && len(batch.Ops) > 0 {
		for i := range batch.Ops {
			if batch.Ops[i].Transcript == "" {
				batch.Ops[i].Transcript = transcript
			}
			batch.Ops[i].Source = "ada_llm"
		}
		return batch.Ops, elapsed, nil
	}
	var single GraphEdit
	if err := json.Unmarshal([]byte(content), &single); err != nil {
		return nil, elapsed, fmt.Errorf("decode ada graph edit JSON: %w", err)
	}
	single.Transcript = transcript
	single.Source = "ada_llm"
	return []GraphEdit{single}, elapsed, nil
}
