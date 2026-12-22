// Package policyopt runs an in-process, pure-Go policy aggregator and optimizer
// for both Fari 2 model tapers (internal/modeltaper) and model guides
// (internal/modelguide), paired with a pluggable LLM trigger (swarm agent wake,
// loopback-only HTTP LLM, or decisions.FallbackDecider). Validated updates are
// rendered back into canonical Fari 2 `.fari` files and auto-applied to the
// active runtime overlay with hash-chained rollback snapshots.
package policyopt

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/decisions"
	"github.com/WillBeebe/nectere/v2/internal/modeltaper/policy"
)

const (
	defaultLLMTimeout    = 30 * time.Second
	maxLLMResponseBytes  = 256 * 1024
	maxBriefFariBytes    = 8192
	maxSuggestionsPerRun = 16
)

// Brief is the strictly sanitized, PII-free summary passed to an LLMTrigger
// when actionable signals exceed MinLLMTriggerEvents.
type Brief struct {
	BanditHighlights  []string         `json:"bandit_highlights,omitempty"`
	FariCandidates    []string         `json:"fari_candidates,omitempty"`
	AppliedProfiles   []string         `json:"applied_profiles,omitempty"`
	SignalCounts      map[string]int64 `json:"signal_counts,omitempty"`
	Reason            string           `json:"reason"`
	EventsFariSHA256  string           `json:"events_fari_sha256,omitempty"`
	EventsFariExcerpt string           `json:"events_fari_excerpt,omitempty"`
	ActionableCount   int              `json:"actionable_count"`
	TaperSamples      int              `json:"taper_samples"`
	GuideSamples      int              `json:"guide_samples"`
	UnresolvedCount   int              `json:"unresolved_count"`
	GeneratedAtUnixMs int64            `json:"generated_at_unix_ms"`
}

// ParamPatch requests one bounded scalar, boolean, or enum adjustment on a taper profile.
type ParamPatch struct {
	Profile  string `json:"profile"`
	Key      string `json:"key"`
	Value    int    `json:"value"`
	RawValue string `json:"raw_value,omitempty"`
	Reason   string `json:"reason"`
}

// RulePatch requests one downward taper rule update.
type RulePatch struct {
	Profile string       `json:"profile"`
	State   policy.State `json:"state"`
	Action  string       `json:"action"`
	Reason  string       `json:"reason"`
}

// PairPatch requests one directional pair KV-cache survival entry.
type PairPatch struct {
	Profile string          `json:"profile"`
	Pair    string          `json:"pair"`
	Status  policy.KVStatus `json:"status"`
	Reason  string          `json:"reason"`
}

// Suggestion carries structured, strictly validated proposals returned by an
// LLMTrigger. Arbitrary executable `.fari` strings are never executed directly.
type Suggestion struct {
	Params  []ParamPatch `json:"params,omitempty"`
	Rules   []RulePatch  `json:"rules,omitempty"`
	Pairs   []PairPatch  `json:"pairs,omitempty"`
	Summary string       `json:"summary,omitempty"`
	Woke    bool         `json:"woke,omitempty"`
}

// Empty reports whether s contains no structured patches.
func (s Suggestion) Empty() bool {
	return len(s.Params) == 0 && len(s.Rules) == 0 && len(s.Pairs) == 0
}

// LLMTrigger is the pluggable backend invoked when evidence crosses the
// actionable threshold (keeping the daemon strictly pure-Go / CGO_ENABLED=0).
type LLMTrigger interface {
	Name() string
	Trigger(ctx context.Context, brief Brief) (Suggestion, error)
}

// NopTrigger disables LLM escalation while keeping pure-Go optimization active.
type NopTrigger struct{}

func (NopTrigger) Name() string                                       { return "nop" }
func (NopTrigger) Trigger(context.Context, Brief) (Suggestion, error) { return Suggestion{}, nil }

// WakeAgentFunc wakes a host-managed swarm member (e.g. "experimenter" or
// "coordinator") with a sanitized optimization prompt.
type WakeAgentFunc func(ctx context.Context, prompt string) error

// WakeAgentTrigger delegates synthesis to an enrolled swarm agent.
type WakeAgentTrigger struct {
	Label string
	Wake  WakeAgentFunc
}

func (t WakeAgentTrigger) Name() string {
	if s := strings.TrimSpace(t.Label); s != "" {
		return s
	}
	return "wake_agent"
}

func (t WakeAgentTrigger) Trigger(ctx context.Context, brief Brief) (Suggestion, error) {
	if t.Wake == nil {
		return Suggestion{}, nil
	}
	prompt := fmt.Sprintf(
		"Policy optimizer trigger (%s): actionable=%d unresolved=%d taper_samples=%d guide_samples=%d events_fari_sha256=%s. "+
			"Inspect GET /api/telemetry/events?format=fari and GET /api/telemetry/optimizer/status, then review staged candidates or refine Fari 2 model taper/guide profiles.",
		brief.Reason, brief.ActionableCount, brief.UnresolvedCount, brief.TaperSamples, brief.GuideSamples, brief.EventsFariSHA256,
	)
	if len(brief.FariCandidates) > 0 {
		prompt += " Top Fari candidates: " + strings.Join(brief.FariCandidates[:min(len(brief.FariCandidates), 5)], ", ") + "."
	}
	if err := t.Wake(ctx, prompt); err != nil {
		return Suggestion{}, err
	}
	return Suggestion{Summary: "woke agent", Woke: true}, nil
}

// LoopbackHTTPTrigger calls a strictly loopback-only local LLM endpoint (such
// as Ollama /api/chat or an OpenAI-compatible /v1/chat/completions endpoint).
// Non-loopback URLs and HTTP redirects are rejected.
type LoopbackHTTPTrigger struct {
	Client   *http.Client
	Endpoint string
	Model    string
	Timeout  time.Duration
}

// NewLoopbackHTTPTrigger validates that endpoint targets loopback only.
func NewLoopbackHTTPTrigger(endpoint, model string) (*LoopbackHTTPTrigger, error) {
	endpoint = strings.TrimSpace(endpoint)
	if !isLoopbackURL(endpoint) {
		return nil, fmt.Errorf("policyopt: LLM trigger URL %q must target localhost/loopback", endpoint)
	}
	model = strings.TrimSpace(model)
	if model == "" {
		return nil, errors.New("policyopt: LLM trigger model is required")
	}
	return &LoopbackHTTPTrigger{
		Endpoint: endpoint,
		Model:    model,
		Timeout:  defaultLLMTimeout,
		Client: &http.Client{
			Timeout: defaultLLMTimeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("policyopt: redirects disabled for loopback LLM trigger")
			},
		},
	}, nil
}

func (t *LoopbackHTTPTrigger) Name() string { return "loopback_http" }

func (t *LoopbackHTTPTrigger) Trigger(ctx context.Context, brief Brief) (Suggestion, error) {
	if t == nil || !isLoopbackURL(t.Endpoint) || strings.TrimSpace(t.Model) == "" {
		return Suggestion{}, errors.New("policyopt: invalid loopback HTTP trigger")
	}
	briefJSON, err := json.Marshal(brief)
	if err != nil {
		return Suggestion{}, err
	}
	sysPrompt := "You optimize Fari 2 model taper profiles. Reply with one compact JSON object matching " +
		`{"summary":"...","params":[{"profile":"","key":"min_conf_thinking|min_conf_model|min_conf_escalate|cache_margin_pct","value":75,"reason":""}],"rules":[],"pairs":[]}. ` +
		"Never deny direction=up, never modify default, and keep param deltas <= 5. Return {} if no change is warranted."
	body, err := json.Marshal(map[string]any{
		"model":  t.Model,
		"stream": false,
		"format": "json",
		"messages": []map[string]string{
			{"role": "system", "content": sysPrompt},
			{"role": "user", "content": string(briefJSON)},
		},
	})
	if err != nil {
		return Suggestion{}, err
	}
	timeout := t.Timeout
	if timeout <= 0 {
		timeout = defaultLLMTimeout
	}
	callCtx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()
	req, err := http.NewRequestWithContext(callCtx, http.MethodPost, t.Endpoint, bytes.NewReader(body))
	if err != nil {
		return Suggestion{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	client := t.Client
	if client == nil {
		client = &http.Client{
			Timeout: timeout,
			CheckRedirect: func(*http.Request, []*http.Request) error {
				return errors.New("policyopt: redirects disabled for loopback LLM trigger")
			},
		}
	}
	resp, err := client.Do(req)
	if err != nil {
		return Suggestion{}, err
	}
	defer resp.Body.Close()
	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		return Suggestion{}, fmt.Errorf("policyopt: loopback LLM returned HTTP %d", resp.StatusCode)
	}
	raw, err := io.ReadAll(io.LimitReader(resp.Body, maxLLMResponseBytes+1))
	if err != nil {
		return Suggestion{}, err
	}
	if len(raw) > maxLLMResponseBytes {
		return Suggestion{}, errors.New("policyopt: loopback LLM response too large")
	}
	return parseLoopbackSuggestion(raw)
}

func parseLoopbackSuggestion(raw []byte) (Suggestion, error) {
	// Support direct Suggestion JSON, Ollama {"message":{"content":"..."}}, or OpenAI {"choices":[{"message":{"content":"..."}}]}.
	var envelope struct {
		Message *struct {
			Content string `json:"content"`
		} `json:"message"`
		Choices []struct {
			Message struct {
				Content string `json:"content"`
			} `json:"message"`
		} `json:"choices"`
	}
	content := strings.TrimSpace(string(raw))
	if json.Unmarshal(raw, &envelope) == nil {
		if envelope.Message != nil && strings.TrimSpace(envelope.Message.Content) != "" {
			content = strings.TrimSpace(envelope.Message.Content)
		} else if len(envelope.Choices) > 0 && strings.TrimSpace(envelope.Choices[0].Message.Content) != "" {
			content = strings.TrimSpace(envelope.Choices[0].Message.Content)
		}
	}
	var sug Suggestion
	dec := json.NewDecoder(strings.NewReader(content))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&sug); err != nil {
		return Suggestion{}, fmt.Errorf("policyopt: decode LLM suggestion: %w", err)
	}
	if len(sug.Params) > maxSuggestionsPerRun {
		sug.Params = sug.Params[:maxSuggestionsPerRun]
	}
	if len(sug.Rules) > maxSuggestionsPerRun {
		sug.Rules = sug.Rules[:maxSuggestionsPerRun]
	}
	if len(sug.Pairs) > maxSuggestionsPerRun {
		sug.Pairs = sug.Pairs[:maxSuggestionsPerRun]
	}
	return sug, nil
}

func isLoopbackURL(raw string) bool {
	u, err := url.Parse(strings.TrimSpace(raw))
	if err != nil || (u.Scheme != "http" && u.Scheme != "https") || u.Host == "" {
		return false
	}
	host := strings.ToLower(u.Hostname())
	if host == "localhost" {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

// FallbackDeciderTrigger adapts decisions.FallbackDecider (or Jev classifier)
// into an advisory LLMTrigger that reports whether to tighten, keep, or wake.
type FallbackDeciderTrigger struct {
	Decider decisions.FallbackDecider
}

func (t FallbackDeciderTrigger) Name() string {
	if t.Decider != nil {
		return "decisions:" + t.Decider.Name()
	}
	return "decisions"
}

func (t FallbackDeciderTrigger) Trigger(ctx context.Context, brief Brief) (Suggestion, error) {
	if t.Decider == nil {
		return Suggestion{}, nil
	}
	raw, err := json.Marshal(brief)
	if err != nil {
		return Suggestion{}, err
	}
	spec := decisions.PromptSpec{
		Hook:              "policy_optimizer",
		PrimaryQuestionID: "action",
		Request: decisions.CreateDecisionRequest{
			Input: []decisions.Content{decisions.NewTextContent(string(raw))},
			Questions: map[string]decisions.Question{
				"action": {
					Choice: &decisions.ChoiceQuestion{
						Criteria: map[string]string{
							"hold":       "Evidence is consistent and no manual review is needed.",
							"wake_agent": "Unresolved anomalies or Fari candidates merit experimenter review.",
						},
						OrderedIDs: []string{"hold", "wake_agent"},
					},
				},
			},
		},
	}
	resp, err := t.Decider.DecideFallback(ctx, spec, errors.New("policy optimizer trigger"))
	if err != nil {
		return Suggestion{}, err
	}
	if ans, ok := resp.Answers["action"]; ok && ans.Choice != nil {
		return Suggestion{Summary: "decider:" + ans.Choice.Choice, Woke: ans.Choice.Choice == "wake_agent"}, nil
	}
	return Suggestion{Summary: "decider:empty"}, nil
}

// MultiTrigger invokes triggers sequentially until one returns a non-empty
// Suggestion or wakes an agent.
type MultiTrigger []LLMTrigger

func (m MultiTrigger) Name() string { return "multi" }

func (m MultiTrigger) Trigger(ctx context.Context, brief Brief) (Suggestion, error) {
	var errs []error
	for _, tr := range m {
		if tr == nil {
			continue
		}
		sug, err := tr.Trigger(ctx, brief)
		if err != nil {
			errs = append(errs, err)
			continue
		}
		if !sug.Empty() || sug.Woke {
			return sug, nil
		}
	}
	return Suggestion{}, errors.Join(errs...)
}
