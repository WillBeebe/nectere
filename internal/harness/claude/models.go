package claude

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const defaultModelsCacheTTL = 60 * time.Second

var validEfforts = map[string]string{
	"low":    "low",
	"medium": "medium",
	"med":    "medium",
	"high":   "high",
	"xhigh":  "xhigh",
	"max":    "max",
}

func baseClaudeModelTemplates() map[string]lsclient.ModelInfo {
	return map[string]lsclient.ModelInfo{
		"haiku": {
			ModelEnum:  "haiku",
			Label:      "Claude Haiku",
			AliasHints: []string{"trivial", "fast", "flash-lite", "lite", "haiku", "claude-haiku"},
		},
		"sonnet": {
			ModelEnum:  "sonnet",
			Label:      "Claude Sonnet",
			AliasHints: []string{"standard", "complex", "flash", "flash-next", "sonnet", "claude-sonnet"},
		},
		"opus": {
			ModelEnum:  "opus",
			Label:      "Claude Opus",
			IsDefault:  true,
			AliasHints: []string{"critical", "default", "inherit", "opus", "pro-next", "pro-orchestrator", "claude-opus"},
		},
		"sonnet[1m]": {
			ModelEnum:  "sonnet[1m]",
			Label:      "Claude Sonnet (1M context)",
			AliasHints: []string{"sonnet-1m", "sonnet[1m]"},
		},
		"opus[1m]": {
			ModelEnum:  "opus[1m]",
			Label:      "Claude Opus (1M context)",
			AliasHints: []string{"opus-1m", "opus[1m]"},
		},
	}
}

func defaultCatalogOrder() []string {
	return []string{"haiku", "sonnet", "opus", "sonnet[1m]", "opus[1m]"}
}

func cloneModelInfo(m lsclient.ModelInfo) lsclient.ModelInfo {
	cp := m
	cp.AliasHints = slices.Clone(m.AliasHints)
	return cp
}

func staticClaudeCatalog(cfg harness.Config) []lsclient.ModelInfo {
	templates := baseClaudeModelTemplates()
	var models []lsclient.ModelInfo

	if rawList := envVal(cfg, "NECTERE_CLAUDE_MODELS"); rawList != "" {
		models = parseClaudeModelsEnv(rawList, templates)
	}
	if len(models) == 0 {
		for _, id := range defaultCatalogOrder() {
			models = append(models, cloneModelInfo(templates[id]))
		}
	}

	applyTierEnvOverride(&models, "haiku", envVal(cfg, "ANTHROPIC_DEFAULT_HAIKU_MODEL"), templates["haiku"])
	applyTierEnvOverride(&models, "sonnet", envVal(cfg, "ANTHROPIC_DEFAULT_SONNET_MODEL"), templates["sonnet"])
	applyTierEnvOverride(&models, "opus", envVal(cfg, "ANTHROPIC_DEFAULT_OPUS_MODEL"), templates["opus"])

	if defModel := envVal(cfg, "ANTHROPIC_MODEL"); defModel != "" {
		for i := range models {
			models[i].IsDefault = false
		}
		matched := false
		for i := range models {
			if strings.EqualFold(models[i].ModelEnum, defModel) || strings.EqualFold(models[i].Label, defModel) {
				models[i].IsDefault = true
				matched = true
				break
			}
		}
		if !matched {
			entry := buildCustomClaudeModelInfo(defModel, templates)
			entry.IsDefault = true
			models = append(models, entry)
		}
	} else {
		hasDefault := false
		for _, m := range models {
			if m.IsDefault && !m.Disabled {
				hasDefault = true
				break
			}
		}
		if !hasDefault {
			for i := range models {
				if !models[i].Disabled && strings.EqualFold(models[i].ModelEnum, "opus") {
					models[i].IsDefault = true
					hasDefault = true
					break
				}
			}
		}
		if !hasDefault {
			for i := range models {
				if !models[i].Disabled {
					models[i].IsDefault = true
					break
				}
			}
		}
	}

	return models
}

func applyTierEnvOverride(models *[]lsclient.ModelInfo, tierKey, override string, tmpl lsclient.ModelInfo) {
	ov := strings.TrimSpace(override)
	if ov == "" || models == nil {
		return
	}
	list := *models
	for i := range list {
		lowID := strings.ToLower(strings.TrimSpace(list[i].ModelEnum))
		if lowID == tierKey || (strings.Contains(lowID, tierKey) && !strings.Contains(lowID, "[1m]")) {
			list[i].ModelEnum = ov
			if list[i].Label == "" || strings.EqualFold(list[i].Label, tierKey) {
				list[i].Label = tmpl.Label
			}
			for _, h := range tmpl.AliasHints {
				if !slices.Contains(list[i].AliasHints, h) {
					list[i].AliasHints = append(list[i].AliasHints, h)
				}
			}
			*models = list
			return
		}
	}
	entry := cloneModelInfo(tmpl)
	entry.ModelEnum = ov
	entry.IsDefault = tierKey == "opus" && len(list) == 0
	*models = append(list, entry)
}

func buildCustomClaudeModelInfo(raw string, templates map[string]lsclient.ModelInfo) lsclient.ModelInfo {
	id := strings.TrimSpace(raw)
	low := strings.ToLower(id)
	if tmpl, ok := templates[low]; ok {
		cp := cloneModelInfo(tmpl)
		cp.IsDefault = low == "opus"
		return cp
	}
	var hints []string
	switch {
	case strings.Contains(low, "haiku"):
		hints = slices.Clone(templates["haiku"].AliasHints)
	case strings.Contains(low, "sonnet"):
		hints = slices.Clone(templates["sonnet"].AliasHints)
	case strings.Contains(low, "opus"):
		hints = slices.Clone(templates["opus"].AliasHints)
	}
	return lsclient.ModelInfo{
		ModelEnum:  id,
		Label:      id,
		AliasHints: hints,
	}
}

func parseClaudeModelsEnv(raw string, templates map[string]lsclient.ModelInfo) []lsclient.ModelInfo {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil
	}
	if strings.HasPrefix(trimmed, "[") || strings.HasPrefix(trimmed, "{") {
		if parsed := parseJSONClaudeModels(trimmed, templates); len(parsed) > 0 {
			return parsed
		}
	}
	parts := strings.FieldsFunc(trimmed, func(r rune) bool {
		return r == ',' || r == ';' || r == '\n'
	})
	out := make([]lsclient.ModelInfo, 0, len(parts))
	seen := make(map[string]bool, len(parts))
	for _, p := range parts {
		tok := strings.TrimSpace(p)
		if tok == "" {
			continue
		}
		key := strings.ToLower(tok)
		if seen[key] {
			continue
		}
		seen[key] = true
		info := buildCustomClaudeModelInfo(tok, templates)
		if key != "opus" {
			info.IsDefault = false
		}
		out = append(out, info)
	}
	return out
}

func parseJSONClaudeModels(raw string, templates map[string]lsclient.ModelInfo) []lsclient.ModelInfo {
	var arr []json.RawMessage
	if strings.HasPrefix(raw, "[") {
		if json.Unmarshal([]byte(raw), &arr) != nil {
			return nil
		}
	} else {
		var env struct {
			Models []json.RawMessage `json:"models"`
			Data   []json.RawMessage `json:"data"`
		}
		if json.Unmarshal([]byte(raw), &env) != nil {
			return nil
		}
		arr = env.Models
		if len(arr) == 0 {
			arr = env.Data
		}
	}
	out := make([]lsclient.ModelInfo, 0, len(arr))
	for _, item := range arr {
		var s string
		if json.Unmarshal(item, &s) == nil && strings.TrimSpace(s) != "" {
			info := buildCustomClaudeModelInfo(s, templates)
			if !strings.EqualFold(info.ModelEnum, "opus") {
				info.IsDefault = false
			}
			out = append(out, info)
			continue
		}
		var obj struct {
			ID          string   `json:"id"`
			Model       string   `json:"model"`
			ModelEnum   string   `json:"model_enum"`
			Name        string   `json:"name"`
			DisplayName string   `json:"displayName"`
			Label       string   `json:"label"`
			Disabled    bool     `json:"disabled"`
			IsDefault   bool     `json:"isDefault"`
			IsDefSnake  bool     `json:"is_default"`
			AliasHints  []string `json:"alias_hints"`
		}
		if json.Unmarshal(item, &obj) != nil {
			continue
		}
		id := firstNonEmpty(obj.ModelEnum, obj.ID, obj.Model, obj.Name)
		if id == "" {
			continue
		}
		base := buildCustomClaudeModelInfo(id, templates)
		base.Label = firstNonEmpty(obj.DisplayName, obj.Label, obj.Name, base.Label, id)
		base.Disabled = obj.Disabled
		base.IsDefault = obj.IsDefault || obj.IsDefSnake
		for _, h := range obj.AliasHints {
			if ht := strings.TrimSpace(h); ht != "" && !slices.Contains(base.AliasHints, ht) {
				base.AliasHints = append(base.AliasHints, ht)
			}
		}
		out = append(out, base)
	}
	return out
}

// ParseModelAndEffort splits an optional effort suffix from a Claude model spec
// (e.g. "sonnet:high", "opus@max", "Claude Opus (medium)", "sonnet[1m]:high",
// or "opus-high"). Returns the query unchanged for "auto:*" routing prefixes.
func ParseModelAndEffort(raw string) (model, effort string) {
	q := strings.TrimSpace(raw)
	if q == "" {
		return "", ""
	}
	if strings.HasPrefix(strings.ToLower(q), "auto:") || strings.EqualFold(q, "auto") {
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

// InvalidateModelsCache marks the cached Claude model list stale.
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
	if d == nil || d.closed.Load() || d.tr == nil {
		return 0, false
	}
	d.modelsMu.Lock()
	defer d.modelsMu.Unlock()
	if !d.modelsSeeded && len(d.cachedModels) == 0 {
		return 0, false
	}
	return len(d.cachedModels), true
}

// GetModels returns the Claude model catalog cached for 60s behind FlightGroup,
// honoring environment overrides and optional transport ModelLister.
func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	tr, err := d.liveTransport()
	if err != nil {
		return nil, err
	}
	ctx = normalizeCtx(ctx)

	d.modelsMu.Lock()
	if d.modelsSeeded && !d.modelsStale && !d.modelsFetched.IsZero() && time.Since(d.modelsFetched) < d.modelsTTL {
		out := cloneModelSlice(d.cachedModels)
		d.modelsMu.Unlock()
		return out, nil
	}
	d.modelsMu.Unlock()

	res, err := d.modelsFlight.Do(ctx, "models", func(fctx context.Context) ([]lsclient.ModelInfo, error) {
		d.modelsMu.Lock()
		if d.modelsSeeded && !d.modelsStale && !d.modelsFetched.IsZero() && time.Since(d.modelsFetched) < d.modelsTTL {
			out := cloneModelSlice(d.cachedModels)
			d.modelsMu.Unlock()
			return out, nil
		}
		d.modelsMu.Unlock()
		return d.fetchModels(fctx, tr)
	})
	if err != nil {
		return nil, err
	}
	return cloneModelSlice(res), nil
}

func cloneModelSlice(in []lsclient.ModelInfo) []lsclient.ModelInfo {
	if in == nil {
		return nil
	}
	out := make([]lsclient.ModelInfo, len(in))
	for i, m := range in {
		out[i] = cloneModelInfo(m)
	}
	return out
}

// claudeAliasDiscoverer is implemented by CLITransport. Aliases discovered
// from `claude --help` are merged into the catalog so a Comlink peer
// advertises the CLI's current latest-model alias.
type claudeAliasDiscoverer interface {
	ListModelAliases(ctx context.Context) ([]string, error)
}

func (d *Driver) fetchModels(ctx context.Context, tr Transport) ([]lsclient.ModelInfo, error) {
	d.modelsMu.Lock()
	startEpoch := d.modelsEpoch
	d.modelsMu.Unlock()

	var models []lsclient.ModelInfo
	if lister, ok := tr.(ModelLister); ok {
		listed, err := lister.ListModels(ctx)
		if err != nil {
			if d.handleRateLimit("list-models", err) {
				return nil, err
			}
			if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
				return nil, err
			}
		}
		models = listed
	}
	if len(models) == 0 {
		models = staticClaudeCatalog(d.cfg)
	}
	if discoverer, ok := tr.(claudeAliasDiscoverer); ok {
		if aliases, err := discoverer.ListModelAliases(ctx); err == nil && len(aliases) > 0 {
			models = mergeClaudeHelpAliases(models, aliases)
		}
	}

	d.modelsMu.Lock()
	if d.modelsEpoch == startEpoch {
		d.cachedModels = cloneModelSlice(models)
		d.modelsFetched = time.Now()
		d.modelsSeeded = true
		d.modelsStale = false
	}
	d.modelsMu.Unlock()
	return models, nil
}

// ResolveModel resolves a Claude model alias, slug, tier ("auto:trivial",
// "auto:standard", "auto:complex", "auto:critical"), or effort-suffixed spec
// ("sonnet:high", "opus@max", "sonnet[1m]:medium").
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
	if d.tr != nil {
		var err error
		models, err = d.GetModels(ctx)
		if err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || lsclient.IsRateLimitErr(err)) {
			return lsclient.ResolvedModel{}, err
		}
	}
	if len(models) == 0 {
		models = staticClaudeCatalog(d.cfg)
	}

	return resolveClaudeModelFromCatalog(q, models)
}

func resolveClaudeModelFromCatalog(query string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(query))
	if autoRes, ok := resolveClaudeAutoTier(low, models); ok {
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
		labelOut := firstNonEmpty(m.Label, m.ModelEnum)
		if effort != "" {
			labelOut = fmt.Sprintf("%s (%s)", labelOut, effort)
		}
		return lsclient.ResolvedModel{
			Enum:    enumOut,
			Label:   labelOut,
			Warning: warn,
		}
	}

	// 1. Exact ID or Label match.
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

	// 2. Common cross-host / role aliases.
	switch baseLow {
	case "trivial", "fast", "flash-lite", "lite", "haiku", "claude-haiku":
		if m, ok := findClaudeCatalogModel(models, "haiku", "haiku"); ok {
			return pick(m, ""), nil
		}
		return pick(lsclient.ModelInfo{ModelEnum: "haiku", Label: "Claude Haiku"}, ""), nil
	case "standard", "complex", "flash", "flash-next", "sonnet", "claude-sonnet":
		if m, ok := findClaudeCatalogModel(models, "sonnet", "sonnet"); ok {
			return pick(m, ""), nil
		}
		return pick(lsclient.ModelInfo{ModelEnum: "sonnet", Label: "Claude Sonnet"}, ""), nil
	case "sonnet-1m", "sonnet[1m]":
		if m, ok := findClaudeCatalogModel(models, "sonnet[1m]", "sonnet[1m]"); ok {
			return pick(m, ""), nil
		}
		return pick(lsclient.ModelInfo{ModelEnum: "sonnet[1m]", Label: "Claude Sonnet (1M context)"}, ""), nil
	case "opus-1m", "opus[1m]":
		if m, ok := findClaudeCatalogModel(models, "opus[1m]", "opus[1m]"); ok {
			return pick(m, ""), nil
		}
		return pick(lsclient.ModelInfo{ModelEnum: "opus[1m]", Label: "Claude Opus (1M context)"}, ""), nil
	case "critical", "opus", "opus-max", "pro-next", "pro-orchestrator", "pro-high", "claude-opus":
		if m, ok := findClaudeCatalogModel(models, "opus", "opus"); ok {
			return pick(m, ""), nil
		}
		return pick(lsclient.ModelInfo{ModelEnum: "opus", Label: "Claude Opus"}, ""), nil
	case "default", "inherit":
		for _, m := range models {
			if !m.Disabled && m.IsDefault {
				return pick(m, ""), nil
			}
		}
		if m, ok := findClaudeCatalogModel(models, "opus", "opus"); ok {
			return pick(m, ""), nil
		}
	}

	// 3. AliasHints or token substring match.
	tokens := strings.Fields(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ", ".", " ").Replace(baseLow))
	for _, m := range models {
		for _, hint := range m.AliasHints {
			if strings.EqualFold(hint, baseQuery) || strings.EqualFold(hint, query) {
				return pick(m, ""), nil
			}
		}
		if !m.Disabled && len(tokens) > 0 {
			norm := strings.ToLower(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ", ".", " ").Replace(m.Label + " " + m.ModelEnum))
			if !slices.ContainsFunc(tokens, func(tok string) bool { return !strings.Contains(norm, tok) }) {
				return pick(m, ""), nil
			}
		}
	}

	// 4. Well-formed claude-* / anthropic.* model IDs pass through cleanly.
	if strings.HasPrefix(baseLow, "claude-") || strings.HasPrefix(baseLow, "anthropic.") {
		return lsclient.ResolvedModel{
			Enum:    formatModelWithEffort(baseQuery, effort),
			Label:   firstNonEmpty(query, baseQuery),
			Warning: "model not present in Claude model catalog",
		}, nil
	}

	// 5. Single-token aliases the CLI documents (and rotates) that this
	// catalog has not enumerated yet. The CLI rejects an unknown name itself.
	if isPassThroughClaudeAlias(baseLow) {
		return lsclient.ResolvedModel{
			Enum:    formatModelWithEffort(baseQuery, effort),
			Label:   "Claude " + baseQuery,
			Warning: "model alias forwarded to Claude CLI",
		}, nil
	}

	return lsclient.ResolvedModel{}, fmt.Errorf("unknown Claude model %q", query)
}

// isPassThroughClaudeAlias reports a single-token alias that should be handed
// to `claude --model` even when the static catalog does not list it yet.
// Hyphenated ladder names and known cross-host aliases stay rejected.
func isPassThroughClaudeAlias(low string) bool {
	if len(low) < 3 || len(low) > 32 {
		return false
	}
	for i, r := range low {
		if i == 0 {
			if r < 'a' || r > 'z' {
				return false
			}
			continue
		}
		if (r < 'a' || r > 'z') && (r < '0' || r > '9') {
			return false
		}
	}
	switch low {
	case "pro", "flash", "composer", "codex", "gemini", "gpt", "auto", "default", "inherit", "fast", "lite", "mini", "grok", "openai", "google", "cursor", "opencode", "haiku", "sonnet", "opus":
		return false
	default:
		return true
	}
}

var claudeHelpAliasRe = regexp.MustCompile(`'([A-Za-z][A-Za-z0-9]*)'`)

// parseClaudeHelpModelAliases reads the quoted examples in the --model help
// block. The CLI publishes the current latest-model alias there.
func parseClaudeHelpModelAliases(help string) []string {
	low := strings.ToLower(help)
	idx := strings.Index(low, "--model")
	if idx < 0 {
		return nil
	}
	block := help[idx:]
	if i := strings.Index(block, "\n  -"); i > 0 {
		block = block[:i]
	}
	if eg := strings.Index(strings.ToLower(block), "e.g."); eg >= 0 {
		block = block[eg:]
		if end := strings.Index(block, ")"); end > 0 {
			block = block[:end]
		}
	}
	matches := claudeHelpAliasRe.FindAllStringSubmatch(block, -1)
	var out []string
	seen := make(map[string]bool, len(matches))
	for _, m := range matches {
		if len(m) < 2 {
			continue
		}
		alias := strings.ToLower(strings.TrimSpace(m[1]))
		if alias == "" || seen[alias] {
			continue
		}
		seen[alias] = true
		out = append(out, alias)
	}
	return out
}

// mergeClaudeHelpAliases appends CLI-documented aliases that the static
// catalog does not already contain.
func mergeClaudeHelpAliases(models []lsclient.ModelInfo, aliases []string) []lsclient.ModelInfo {
	if len(aliases) == 0 {
		return models
	}
	seen := make(map[string]bool, len(models))
	for _, m := range models {
		if id := strings.ToLower(strings.TrimSpace(m.ModelEnum)); id != "" {
			seen[id] = true
		}
	}
	out := models
	for _, alias := range aliases {
		low := strings.ToLower(strings.TrimSpace(alias))
		if low == "" || seen[low] || !isPassThroughClaudeAlias(low) {
			continue
		}
		seen[low] = true
		out = append(out, lsclient.ModelInfo{
			ModelEnum:  low,
			Label:      "Claude " + low,
			AliasHints: []string{low, "latest"},
		})
	}
	return out
}

// resolveClaudeAutoTier resolves "auto" and "auto:*" tiers from the catalog.
func resolveClaudeAutoTier(low string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, bool) {
	if low != "auto" && !strings.HasPrefix(low, "auto:") {
		return lsclient.ResolvedModel{}, false
	}
	var targetID, fallbackSub string
	switch low {
	case "auto:trivial":
		targetID, fallbackSub = "haiku", "haiku"
	case "auto", "auto:standard", "auto:complex":
		targetID, fallbackSub = "sonnet", "sonnet"
	case "auto:critical":
		targetID, fallbackSub = "opus", "opus"
	default:
		targetID, fallbackSub = "sonnet", "sonnet"
	}

	if m, ok := findClaudeCatalogModel(models, targetID, fallbackSub); ok {
		return lsclient.ResolvedModel{
			Enum:  m.ModelEnum,
			Label: firstNonEmpty(m.Label, m.ModelEnum),
		}, true
	}
	return lsclient.ResolvedModel{Enum: targetID, Label: targetID}, true
}

func findClaudeCatalogModel(models []lsclient.ModelInfo, exactID, fallbackSubstr string) (lsclient.ModelInfo, bool) {
	for _, m := range models {
		if !m.Disabled && strings.EqualFold(m.ModelEnum, exactID) {
			return m, true
		}
	}
	want1M := strings.Contains(strings.ToLower(fallbackSubstr), "[1m]") || strings.Contains(strings.ToLower(exactID), "[1m]")
	pickNewest := func(match func(lsclient.ModelInfo) bool) (lsclient.ModelInfo, bool) {
		var best lsclient.ModelInfo
		found := false
		for _, m := range models {
			if m.Disabled || !match(m) {
				continue
			}
			if !found || compareClaudeCatalogCand(m, best, want1M) > 0 {
				best, found = m, true
			}
		}
		return best, found
	}
	if m, ok := pickNewest(func(m lsclient.ModelInfo) bool {
		return slices.ContainsFunc(m.AliasHints, func(h string) bool {
			return strings.EqualFold(strings.TrimSpace(h), exactID)
		})
	}); ok {
		return m, true
	}
	if fallbackSubstr != "" {
		if !want1M {
			if m, ok := pickNewest(func(m lsclient.ModelInfo) bool {
				low := strings.ToLower(m.ModelEnum)
				return !strings.Contains(low, "[1m]") && strings.Contains(low, fallbackSubstr)
			}); ok {
				return m, true
			}
		}
		if m, ok := pickNewest(func(m lsclient.ModelInfo) bool {
			return strings.Contains(strings.ToLower(m.ModelEnum), fallbackSubstr)
		}); ok {
			return m, true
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

func compareClaudeCatalogCand(a, b lsclient.ModelInfo, want1M bool) int {
	if c := harness.CompareModelVersions(a.ModelEnum+" "+a.Label, b.ModelEnum+" "+b.Label); c != 0 {
		return c
	}
	a1M := strings.Contains(strings.ToLower(a.ModelEnum), "[1m]")
	b1M := strings.Contains(strings.ToLower(b.ModelEnum), "[1m]")
	if a1M != b1M {
		if a1M == want1M {
			return 1
		}
		return -1
	}
	if a.IsDefault != b.IsDefault {
		if a.IsDefault {
			return 1
		}
		return -1
	}
	return 0
}
