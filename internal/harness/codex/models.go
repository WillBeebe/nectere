package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/lsclient"
)

const defaultModelsCacheTTL = 60 * time.Second

var validEfforts = map[string]string{
	"none":    "none",
	"minimal": "minimal",
	"low":     "low",
	"medium":  "medium",
	"med":     "medium",
	"high":    "high",
	"xhigh":   "xhigh",
}

// staticCodexCatalog returns the fallback OpenAI Codex model catalog used when
// `model/list` is unavailable or returns an empty catalog.
func staticCodexCatalog() []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{
			ModelEnum:  "gpt-5.3-codex",
			Label:      "GPT-5.3 Codex",
			IsDefault:  true,
			AliasHints: []string{"codex", "codex-default", "low", "medium", "high", "xhigh"},
		},
		{
			ModelEnum:  "gpt-5.4",
			Label:      "GPT-5.4",
			AliasHints: []string{"critical", "none", "minimal", "low", "medium", "high", "xhigh"},
		},
		{
			ModelEnum:  "gpt-5.2-codex",
			Label:      "GPT-5.2 Codex",
			AliasHints: []string{"low", "medium", "high", "xhigh"},
		},
		{
			ModelEnum:  "gpt-5.1-codex-mini",
			Label:      "GPT-5.1 Codex Mini",
			AliasHints: []string{"trivial", "codex-mini", "mini", "low", "medium", "high"},
		},
		{
			ModelEnum:  "o3",
			Label:      "o3",
			AliasHints: []string{"low", "medium", "high"},
		},
		{
			ModelEnum:  "o4-mini",
			Label:      "o4-mini",
			AliasHints: []string{"low", "medium", "high"},
		},
	}
}

// ParseModelAndEffort parses a model specification that may carry an explicit
// reasoning effort suffix (e.g. "gpt-5.3-codex:high", "GPT-5.3 Codex (xhigh)",
// or "gpt-5.3-codex@medium").
func ParseModelAndEffort(raw string) (model, effort string) {
	q := strings.TrimSpace(raw)
	if q == "" {
		return "", ""
	}
	if strings.HasPrefix(strings.ToLower(q), "auto:") {
		return q, ""
	}
	if idx := strings.LastIndex(q, ":"); idx > 0 {
		if eff, ok := normalizeEffort(q[idx+1:]); ok {
			return strings.TrimSpace(q[:idx]), eff
		}
	}
	if idx := strings.LastIndex(q, "@"); idx > 0 {
		if eff, ok := normalizeEffort(q[idx+1:]); ok {
			return strings.TrimSpace(q[:idx]), eff
		}
	}
	if open := strings.LastIndex(q, "("); open > 0 && strings.HasSuffix(q, ")") {
		inside := q[open+1 : len(q)-1]
		if eff, ok := normalizeEffort(inside); ok {
			return strings.TrimSpace(q[:open]), eff
		}
	}
	low := strings.ToLower(q)
	for suffix, eff := range validEfforts {
		dashSuffix := "-" + suffix
		if strings.HasSuffix(low, dashSuffix) && len(q) > len(dashSuffix) {
			return strings.TrimSpace(q[:len(q)-len(dashSuffix)]), eff
		}
	}
	return q, ""
}

func normalizeEffort(raw string) (string, bool) {
	eff, ok := validEfforts[strings.ToLower(strings.TrimSpace(raw))]
	return eff, ok
}

func formatModelWithEffort(modelID, effort string) string {
	if effort == "" {
		return modelID
	}
	return modelID + ":" + effort
}

// InvalidateModelsCache marks the cached Codex model list stale.
func (d *Driver) InvalidateModelsCache() {
	if d == nil {
		return
	}
	d.modelsMu.Lock()
	d.modelsStale = true
	d.modelsFetched = time.Time{}
	d.modelsEpoch++
	d.modelsMu.Unlock()
}

// CachedModelStatus reports the cached model count and whether the catalog is
// seeded while the driver is connected.
func (d *Driver) CachedModelStatus() (count int, connected bool) {
	if d == nil || d.closed.Load() || d.rpc == nil {
		return 0, false
	}
	d.modelsMu.Lock()
	defer d.modelsMu.Unlock()
	if !d.modelsSeeded && len(d.cachedModels) == 0 {
		return 0, false
	}
	return len(d.cachedModels), true
}

// GetModels queries `model/list` with a 60s TTL cache and singleflight deduplication,
// falling back to staticCodexCatalog if `model/list` is unimplemented or empty.
func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	rpc, err := d.liveRPC()
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	d.modelsMu.Lock()
	if d.modelsSeeded && !d.modelsStale && !d.modelsFetched.IsZero() && time.Since(d.modelsFetched) < d.modelsTTL {
		out := slices.Clone(d.cachedModels)
		d.modelsMu.Unlock()
		return out, nil
	}
	d.modelsMu.Unlock()

	res, err := d.modelsFlight.Do(ctx, "models", func(fctx context.Context) ([]lsclient.ModelInfo, error) {
		return d.fetchModels(fctx, rpc)
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(res), nil
}

func (d *Driver) fetchModels(ctx context.Context, rpc *rpcClient) ([]lsclient.ModelInfo, error) {
	d.modelsMu.Lock()
	startEpoch := d.modelsEpoch
	d.modelsMu.Unlock()

	var raw struct {
		Data   []json.RawMessage `json:"data"`
		Models []json.RawMessage `json:"models"`
	}
	err := rpc.Call(ctx, "model/list", map[string]any{"limit": 100}, &raw)
	if err != nil {
		if d.handleRPCError("model/list", err) {
			d.InvalidateModelsCache()
			return nil, err
		}
		if !isMethodNotFoundErr(err) {
			return nil, err
		}
		// Method not implemented: fall through to static catalog.
	}

	entries := raw.Data
	if len(entries) == 0 {
		entries = raw.Models
	}
	models := parseModelEntries(entries)
	if len(models) == 0 {
		models = staticCodexCatalog()
	}

	d.modelsMu.Lock()
	if d.modelsEpoch == startEpoch {
		d.cachedModels = slices.Clone(models)
		d.modelsFetched = time.Now()
		d.modelsSeeded = true
		d.modelsStale = false
	}
	d.modelsMu.Unlock()
	return models, nil
}

func parseModelEntries(raw []json.RawMessage) []lsclient.ModelInfo {
	if len(raw) == 0 {
		return nil
	}
	out := make([]lsclient.ModelInfo, 0, len(raw))
	for _, entry := range raw {
		var m struct {
			ID                        string   `json:"id"`
			Model                     string   `json:"model"`
			DisplayName               string   `json:"displayName"`
			DisplayNameSnake          string   `json:"display_name"`
			Name                      string   `json:"name"`
			Hidden                    bool     `json:"hidden"`
			Disabled                  bool     `json:"disabled"`
			IsDefault                 bool     `json:"isDefault"`
			IsDefaultSnake            bool     `json:"is_default"`
			DefaultReasoningEffort    string   `json:"defaultReasoningEffort"`
			DefaultReasoningSnake     string   `json:"default_reasoning_effort"`
			SupportedReasoningEfforts []any    `json:"supportedReasoningEfforts"`
			SupportedEffortsSnake     []any    `json:"supported_reasoning_efforts"`
			AliasHints                []string `json:"alias_hints"`
		}
		if json.Unmarshal(entry, &m) != nil {
			continue
		}
		id := firstNonEmpty(m.ID, m.Model, m.Name)
		if id == "" {
			continue
		}
		label := firstNonEmpty(m.DisplayName, m.DisplayNameSnake, m.Name, id)
		var hints []string
		hints = append(hints, m.AliasHints...)
		effortsRaw := m.SupportedReasoningEfforts
		if len(effortsRaw) == 0 {
			effortsRaw = m.SupportedEffortsSnake
		}
		for _, er := range effortsRaw {
			switch v := er.(type) {
			case string:
				if eff, ok := normalizeEffort(v); ok && !slices.Contains(hints, eff) {
					hints = append(hints, eff)
				}
			case map[string]any:
				cand := firstNonEmpty(strVal(v["reasoningEffort"]), strVal(v["reasoning_effort"]), strVal(v["effort"]))
				if eff, ok := normalizeEffort(cand); ok && !slices.Contains(hints, eff) {
					hints = append(hints, eff)
				}
			}
		}
		if defEff, ok := normalizeEffort(firstNonEmpty(m.DefaultReasoningEffort, m.DefaultReasoningSnake)); ok && !slices.Contains(hints, defEff) {
			hints = append(hints, defEff)
		}
		out = append(out, lsclient.ModelInfo{
			ModelEnum:  id,
			Label:      label,
			Disabled:   m.Hidden || m.Disabled,
			IsDefault:  m.IsDefault || m.IsDefaultSnake,
			AliasHints: hints,
		})
	}
	return out
}

// ResolveModel resolves a Codex model ID, label, alias, cost tier ("auto:standard"),
// or effort-suffixed specification ("gpt-5.3-codex:high", "GPT-5.3 Codex (xhigh)").
func (d *Driver) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	if d == nil {
		return lsclient.ResolvedModel{}, ErrOffline
	}
	if d.closed.Load() {
		return lsclient.ResolvedModel{}, ErrClosed
	}
	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ResolvedModel{}, nil
	}

	var models []lsclient.ModelInfo
	if d.rpc != nil {
		var err error
		models, err = d.GetModels(ctx)
		if err != nil && errors.Is(err, context.Canceled) {
			return lsclient.ResolvedModel{}, err
		}
	}
	if len(models) == 0 {
		models = staticCodexCatalog()
	}

	return resolveCodexModelFromCatalog(q, models)
}

func resolveCodexModelFromCatalog(query string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(query))
	if autoRes, ok := resolveCodexAutoTier(low, models); ok {
		return autoRes, nil
	}

	baseQuery, effort := ParseModelAndEffort(query)
	baseLow := strings.ToLower(strings.TrimSpace(baseQuery))

	pick := func(m lsclient.ModelInfo, warn string) lsclient.ResolvedModel {
		if m.Disabled {
			if warn == "" {
				warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
			} else {
				warn += fmt.Sprintf("; model %q is disabled", m.Label)
			}
		}
		enumOut := formatModelWithEffort(m.ModelEnum, effort)
		labelOut := m.Label
		if effort != "" {
			labelOut = fmt.Sprintf("%s (%s)", m.Label, effort)
		}
		return lsclient.ResolvedModel{Enum: enumOut, Label: labelOut, Warning: warn}
	}

	// 1. Exact ID or Label match (with or without parsed effort).
	for _, cand := range []string{query, baseQuery} {
		for _, m := range models {
			if strings.EqualFold(m.ModelEnum, cand) || strings.EqualFold(m.Label, cand) {
				if cand == query {
					effort = ""
				}
				return pick(m, ""), nil
			}
		}
	}

	// 2. Common alias shortcuts ("codex" -> default codex model, "codex-mini" -> mini).
	switch baseLow {
	case "codex", "default", "openai-codex":
		if m, ok := findCatalogModel(models, "gpt-5.3-codex", "codex"); ok {
			return pick(m, ""), nil
		}
	case "codex-mini", "mini":
		if m, ok := findCatalogModel(models, "gpt-5.1-codex-mini", "mini"); ok {
			return pick(m, ""), nil
		}
	}

	// 3. AliasHints or token substring match.
	tokens := strings.Fields(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ").Replace(baseLow))
	for _, m := range models {
		for _, hint := range m.AliasHints {
			if strings.EqualFold(hint, baseQuery) {
				return pick(m, ""), nil
			}
		}
		if !m.Disabled && len(tokens) > 0 {
			norm := strings.ToLower(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ").Replace(m.Label + " " + m.ModelEnum))
			if !slices.ContainsFunc(tokens, func(tok string) bool { return !strings.Contains(norm, tok) }) {
				return pick(m, ""), nil
			}
		}
	}

	// 4. Pass through well-formed OpenAI/Codex model prefixes.
	if strings.HasPrefix(baseLow, "gpt-") || strings.HasPrefix(baseLow, "o1") ||
		strings.HasPrefix(baseLow, "o3") || strings.HasPrefix(baseLow, "o4") ||
		strings.Contains(baseLow, "codex") {
		return lsclient.ResolvedModel{
			Enum:    formatModelWithEffort(baseQuery, effort),
			Label:   query,
			Warning: "model not present in live Codex model/list catalog",
		}, nil
	}

	return lsclient.ResolvedModel{}, fmt.Errorf("unknown Codex model %q", query)
}

func resolveCodexAutoTier(low string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, bool) {
	var targetID, effort string
	switch low {
	case "auto:critical":
		targetID, effort = "gpt-5.4", "xhigh"
	case "auto:complex":
		targetID, effort = "gpt-5.3-codex", "high"
	case "auto", "auto:standard":
		targetID, effort = "gpt-5.3-codex", "medium"
	case "auto:trivial":
		targetID, effort = "gpt-5.1-codex-mini", "low"
	default:
		return lsclient.ResolvedModel{}, false
	}
	if m, ok := findCatalogModel(models, targetID, ""); ok {
		return lsclient.ResolvedModel{
			Enum:  formatModelWithEffort(m.ModelEnum, effort),
			Label: fmt.Sprintf("%s (%s)", m.Label, effort),
		}, true
	}
	if len(models) > 0 {
		for _, m := range models {
			if m.IsDefault && !m.Disabled {
				return lsclient.ResolvedModel{
					Enum:  formatModelWithEffort(m.ModelEnum, effort),
					Label: fmt.Sprintf("%s (%s)", m.Label, effort),
				}, true
			}
		}
	}
	return lsclient.ResolvedModel{Enum: formatModelWithEffort(targetID, effort), Label: targetID}, true
}

func findCatalogModel(models []lsclient.ModelInfo, exactID, fallbackSubstr string) (lsclient.ModelInfo, bool) {
	for _, m := range models {
		if !m.Disabled && strings.EqualFold(m.ModelEnum, exactID) {
			return m, true
		}
	}
	if fallbackSubstr != "" {
		for _, m := range models {
			if !m.Disabled && strings.Contains(strings.ToLower(m.ModelEnum), fallbackSubstr) {
				return m, true
			}
		}
	}
	for _, m := range models {
		if !m.Disabled && m.IsDefault {
			return m, true
		}
	}
	for _, m := range models {
		if !m.Disabled {
			return m, true
		}
	}
	return lsclient.ModelInfo{}, false
}
