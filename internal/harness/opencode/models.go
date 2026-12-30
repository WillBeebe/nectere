package opencode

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

var ansiEscapeRE = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)

func stripANSI(s string) string {
	return ansiEscapeRE.ReplaceAllString(s, "")
}

// staticOpenCodeCatalog returns the fallback multi-provider OpenCode model
// catalog (`provider/model` slugs) used when `opencode models` and
// `NECTERE_OPENCODE_MODELS` are unavailable.
func staticOpenCodeCatalog() []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{
			ModelEnum:  "google/gemini-2.5-flash-lite",
			Label:      "Gemini 2.5 Flash Lite",
			AliasHints: []string{"trivial", "fast", "flash-lite", "lite"},
		},
		{
			ModelEnum:  "google/gemini-3-flash",
			Label:      "Gemini 3 Flash",
			IsDefault:  true,
			AliasHints: []string{"standard", "flash", "flash-next", "default"},
		},
		{
			ModelEnum:  "google/gemini-3-pro",
			Label:      "Gemini 3 Pro",
			AliasHints: []string{"gemini-pro"},
		},
		{
			ModelEnum:  "anthropic/claude-haiku-4-5",
			Label:      "Claude 4.5 Haiku",
			AliasHints: []string{"haiku"},
		},
		{
			ModelEnum:  "anthropic/claude-sonnet-4-6",
			Label:      "Claude 4.6 Sonnet",
			AliasHints: []string{"complex", "sonnet", "claude-4.6-sonnet"},
		},
		{
			ModelEnum:  "anthropic/claude-opus-4-6",
			Label:      "Claude 4.6 Opus",
			AliasHints: []string{"critical", "opus", "opus-max", "claude-4.6-opus-max"},
		},
		{
			ModelEnum:  "openai/gpt-5.3-codex",
			Label:      "GPT-5.3 Codex",
			AliasHints: []string{"codex"},
		},
		{
			ModelEnum:  "openai/gpt-5.4",
			Label:      "GPT-5.4",
			AliasHints: []string{"gpt-5.4"},
		},
	}
}

type modelsFetchResult struct {
	models     []lsclient.ModelInfo
	fromStatic bool
}

// InvalidateModelsCache marks the cached OpenCode model list stale.
func (d *Driver) InvalidateModelsCache() {
	if d == nil {
		return
	}
	d.modelsMu.Lock()
	d.modelsStale = true
	d.modelsFetched = time.Time{}
	d.modelsFromStatic = false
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

// GetModels queries `opencode models` (or ACP `model/list`) with a 60s TTL cache
// and FlightGroup singleflight deduplication, falling back to
// NECTERE_OPENCODE_MODELS and staticOpenCodeCatalog.
func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	res, err := d.getModelsWithSource(ctx)
	if err != nil {
		return nil, err
	}
	return res.models, nil
}

func (d *Driver) getModelsWithSource(ctx context.Context) (modelsFetchResult, error) {
	tr, err := d.liveTransport()
	if err != nil {
		return modelsFetchResult{}, err
	}
	ctx = normalizeCtx(ctx)

	d.modelsMu.Lock()
	if d.modelsSeeded && !d.modelsStale && !d.modelsFetched.IsZero() && time.Since(d.modelsFetched) < d.modelsTTL {
		out := modelsFetchResult{
			models:     slices.Clone(d.cachedModels),
			fromStatic: d.modelsFromStatic,
		}
		d.modelsMu.Unlock()
		return out, nil
	}
	d.modelsMu.Unlock()

	res, err := d.modelsFlight.Do(ctx, "models", func(fctx context.Context) (modelsFetchResult, error) {
		return d.fetchModels(fctx, tr)
	})
	if err != nil {
		return modelsFetchResult{}, err
	}
	return modelsFetchResult{
		models:     slices.Clone(res.models),
		fromStatic: res.fromStatic,
	}, nil
}

func (d *Driver) fetchModels(ctx context.Context, tr Transport) (modelsFetchResult, error) {
	d.modelsMu.Lock()
	startEpoch := d.modelsEpoch
	d.modelsMu.Unlock()

	models, listErr := tr.ListModels(ctx)
	if listErr != nil {
		if d.handleRateLimit("list-models", listErr) {
			return modelsFetchResult{}, listErr
		}
		if errors.Is(listErr, context.Canceled) || errors.Is(listErr, context.DeadlineExceeded) {
			return modelsFetchResult{}, listErr
		}
	}
	fromStatic := false
	if len(models) == 0 {
		models = parseEnvModels(envVal(d.cfg, "NECTERE_OPENCODE_MODELS"))
	}
	if len(models) == 0 {
		models = staticOpenCodeCatalog()
		fromStatic = true
	}

	if listErr == nil {
		d.modelsMu.Lock()
		if d.modelsEpoch == startEpoch {
			d.cachedModels = slices.Clone(models)
			d.modelsFetched = time.Now()
			d.modelsSeeded = true
			d.modelsStale = false
			d.modelsFromStatic = fromStatic
		}
		d.modelsMu.Unlock()
	}
	return modelsFetchResult{
		models:     slices.Clone(models),
		fromStatic: fromStatic,
	}, nil
}

// ResolveModel resolves an OpenCode `provider/model` slug, label, alias, or cost
// tier ("auto", "auto:trivial", "auto:standard", "auto:complex", "auto:critical").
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
	fromStatic := false
	if d.tr != nil {
		fetched, err := d.getModelsWithSource(ctx)
		if err != nil && (errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) || lsclient.IsRateLimitErr(err)) {
			return lsclient.ResolvedModel{}, err
		}
		if err == nil {
			models = fetched.models
			fromStatic = fetched.fromStatic
		}
	}
	if len(models) == 0 {
		models = parseEnvModels(envVal(d.cfg, "NECTERE_OPENCODE_MODELS"))
		fromStatic = false
	}
	if len(models) == 0 {
		models = staticOpenCodeCatalog()
		fromStatic = true
	}

	res, err := resolveOpenCodeModelFromCatalog(q, models)
	if err == nil && fromStatic {
		low := strings.ToLower(q)
		if (low == "auto:complex" || low == "auto:critical") && res.Warning == "" {
			res.Warning = "resolved from static fallback OpenCode model catalog (live model list unavailable)"
		}
	}
	return res, err
}

func resolveOpenCodeModelFromCatalog(query string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(query))
	if autoRes, ok := resolveOpenCodeAutoTier(low, models); ok {
		return autoRes, nil
	}

	baseQuery, effort := splitColonOrAtEffort(query)
	baseLow := strings.ToLower(strings.TrimSpace(baseQuery))

	pick := func(m lsclient.ModelInfo, warn string) lsclient.ResolvedModel {
		if m.Disabled {
			if warn == "" {
				warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
			} else {
				warn += fmt.Sprintf("; model %q is disabled", m.Label)
			}
		}
		return lsclient.ResolvedModel{
			Enum:    m.ModelEnum,
			Label:   firstNonEmpty(m.Label, m.ModelEnum),
			Warning: warn,
		}
	}

	// 1. Exact ID, Label, or short name after provider/ slash.
	candidates := []string{query}
	if effort != "" {
		candidates = append(candidates, baseQuery+"-"+effort, baseQuery)
	}
	for _, cand := range candidates {
		for _, m := range models {
			if strings.EqualFold(m.ModelEnum, cand) || strings.EqualFold(m.Label, cand) {
				return pick(m, ""), nil
			}
			if _, shortID, hasSlash := strings.Cut(m.ModelEnum, "/"); hasSlash && strings.EqualFold(shortID, cand) {
				return pick(m, ""), nil
			}
		}
	}

	// 2. Common cross-host / role aliases.
	switch baseLow {
	case "fast", "trivial", "flash-lite", "lite", "composer-fast":
		if m, ok := findOpenCodeCatalogModel(models, "google/gemini-2.5-flash-lite", "flash-lite", "haiku"); ok {
			return pick(m, ""), nil
		}
	case "standard", "flash-next", "flash", "inherit", "default":
		if m, ok := findOpenCodeCatalogModel(models, "google/gemini-3-flash", "flash", ""); ok {
			return pick(m, ""), nil
		}
	case "complex", "sonnet":
		if m, ok := findOpenCodeCatalogModel(models, "anthropic/claude-sonnet-4-6", "sonnet", ""); ok {
			return pick(m, ""), nil
		}
	case "critical", "opus", "opus-max", "pro-next", "pro-orchestrator", "pro-high":
		if m, ok := findOpenCodeCatalogModel(models, "anthropic/claude-opus-4-6", "opus", ""); ok {
			return pick(m, ""), nil
		}
	case "codex", "openai-codex":
		if m, ok := findOpenCodeCatalogModel(models, "openai/gpt-5.3-codex", "codex", ""); ok {
			return pick(m, ""), nil
		}
	}

	// 3. AliasHints or token substring match.
	tokens := strings.Fields(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ", ".", " ", "/", " ").Replace(baseLow))
	for _, m := range models {
		for _, hint := range m.AliasHints {
			if strings.EqualFold(hint, baseQuery) || strings.EqualFold(hint, query) {
				return pick(m, ""), nil
			}
		}
		if !m.Disabled && len(tokens) > 0 {
			norm := strings.ToLower(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ", ".", " ", "/", " ").Replace(m.Label + " " + m.ModelEnum))
			if !slices.ContainsFunc(tokens, func(tok string) bool { return !strings.Contains(norm, tok) }) {
				return pick(m, ""), nil
			}
		}
	}

	// 4. Pass through well-formed OpenCode `provider/model` slugs or vendor prefixes.
	if prov, modelPart, ok := strings.Cut(baseQuery, "/"); ok &&
		strings.TrimSpace(prov) != "" && strings.TrimSpace(modelPart) != "" &&
		!strings.ContainsAny(query, " \t\r\n") {
		return lsclient.ResolvedModel{
			Enum:    query,
			Label:   query,
			Warning: "model not present in live OpenCode model catalog",
		}, nil
	}
	for _, prefix := range []string{"claude-", "gemini-", "gpt-", "o1", "o3", "o4", "grok-", "deepseek-", "codex-"} {
		if strings.HasPrefix(baseLow, prefix) {
			return lsclient.ResolvedModel{
				Enum:    query,
				Label:   query,
				Warning: "model not present in live OpenCode model catalog",
			}, nil
		}
	}

	return lsclient.ResolvedModel{}, fmt.Errorf("unknown OpenCode model %q", query)
}

func resolveOpenCodeAutoTier(low string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, bool) {
	var targetID, sub1, sub2 string
	switch low {
	case "auto:trivial":
		targetID, sub1, sub2 = "google/gemini-2.5-flash-lite", "flash-lite", "haiku"
	case "auto:standard", "auto":
		targetID, sub1, sub2 = "google/gemini-3-flash", "flash", ""
	case "auto:complex":
		targetID, sub1, sub2 = "anthropic/claude-sonnet-4-6", "sonnet", ""
	case "auto:critical":
		targetID, sub1, sub2 = "anthropic/claude-opus-4-6", "opus", ""
	default:
		return lsclient.ResolvedModel{}, false
	}
	if m, ok := findOpenCodeCatalogModel(models, targetID, sub1, sub2); ok {
		return lsclient.ResolvedModel{
			Enum:  m.ModelEnum,
			Label: firstNonEmpty(m.Label, m.ModelEnum),
		}, true
	}
	return lsclient.ResolvedModel{Enum: targetID, Label: targetID}, true
}

func findOpenCodeCatalogModel(models []lsclient.ModelInfo, exactID, sub1, sub2 string) (lsclient.ModelInfo, bool) {
	wantProv, _, _ := strings.Cut(strings.ToLower(strings.TrimSpace(exactID)), "/")
	pickNewest := func(sub string) (lsclient.ModelInfo, bool) {
		if sub == "" {
			return lsclient.ModelInfo{}, false
		}
		var best lsclient.ModelInfo
		found := false
		for pass := 0; pass < 2; pass++ {
			for _, m := range models {
				if m.Disabled {
					continue
				}
				lowEnum := strings.ToLower(m.ModelEnum)
				if !strings.Contains(lowEnum, sub) {
					continue
				}
				if sub == "flash" && pass == 0 && (strings.Contains(lowEnum, "flash-lite") || strings.Contains(strings.ToLower(m.Label), "flash lite")) {
					continue
				}
				if !found || compareOpenCodeCatalogCand(m, best, exactID, wantProv) > 0 {
					best, found = m, true
				}
			}
			if found || sub != "flash" {
				break
			}
		}
		return best, found
	}
	for _, sub := range []string{sub1, sub2} {
		if m, ok := pickNewest(sub); ok {
			return m, true
		}
	}
	for _, m := range models {
		if !m.Disabled && strings.EqualFold(m.ModelEnum, exactID) {
			return m, true
		}
	}
	for _, m := range models {
		if !m.Disabled && m.IsDefault && !strings.EqualFold(m.ModelEnum, "auto") {
			return m, true
		}
	}
	for _, m := range models {
		if !m.Disabled && !strings.EqualFold(m.ModelEnum, "auto") {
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

func compareOpenCodeCatalogCand(a, b lsclient.ModelInfo, exactID, wantProv string) int {
	if c := harness.CompareModelVersions(a.ModelEnum+" "+a.Label, b.ModelEnum+" "+b.Label); c != 0 {
		return c
	}
	if wantProv != "" {
		aProv, _, _ := strings.Cut(strings.ToLower(a.ModelEnum), "/")
		bProv, _, _ := strings.Cut(strings.ToLower(b.ModelEnum), "/")
		if (aProv == wantProv) != (bProv == wantProv) {
			if aProv == wantProv {
				return 1
			}
			return -1
		}
	}
	if aExact, bExact := strings.EqualFold(a.ModelEnum, exactID), strings.EqualFold(b.ModelEnum, exactID); aExact != bExact {
		if aExact {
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

func splitColonOrAtEffort(raw string) (string, string) {
	q := strings.TrimSpace(raw)
	for _, sep := range []string{":", "@"} {
		if idx := strings.LastIndex(q, sep); idx > 0 {
			eff := strings.ToLower(strings.TrimSpace(q[idx+1:]))
			switch eff {
			case "none", "minimal", "low", "medium", "med", "high", "xhigh", "max", "thinking", "fast":
				if eff == "med" {
					eff = "medium"
				}
				return strings.TrimSpace(q[:idx]), eff
			}
		}
	}
	return q, ""
}

func parseEnvModels(raw string) []lsclient.ModelInfo {
	cleaned := strings.TrimSpace(raw)
	if cleaned == "" {
		return nil
	}
	if strings.HasPrefix(cleaned, "{") || strings.HasPrefix(cleaned, "[") {
		if parsed := parseJSONModels(cleaned); len(parsed) > 0 {
			return parsed
		}
	}
	normalized := strings.NewReplacer(",", "\n", ";", "\n").Replace(cleaned)
	return parseListModelsOutput([]byte(normalized))
}

func parseListModelsOutput(raw []byte) []lsclient.ModelInfo {
	cleaned := strings.TrimSpace(ansiEscapeRE.ReplaceAllString(string(raw), ""))
	if cleaned == "" {
		return nil
	}
	if strings.HasPrefix(cleaned, "{") || strings.HasPrefix(cleaned, "[") {
		if parsed := parseJSONModels(cleaned); len(parsed) > 0 {
			return parsed
		}
	}

	var out []lsclient.ModelInfo
	seen := make(map[string]bool)
	for _, line := range strings.Split(strings.ReplaceAll(cleaned, "\r\n", "\n"), "\n") {
		l := strings.TrimSpace(line)
		if l == "" {
			continue
		}
		low := strings.ToLower(l)
		if strings.HasPrefix(low, "available models") || strings.HasPrefix(low, "tip:") ||
			strings.HasPrefix(low, "use --model") || strings.HasPrefix(low, "---") || strings.HasPrefix(low, "===") {
			continue
		}
		l = strings.TrimLeft(l, "*•- ")
		l = strings.TrimSpace(l)
		if l == "" {
			continue
		}

		isDefault := false
		for _, tag := range []string{"(default)", "[default]", "(current)", "[current]"} {
			if idx := strings.Index(strings.ToLower(l), tag); idx >= 0 {
				isDefault = true
				l = strings.TrimSpace(l[:idx] + l[idx+len(tag):])
			}
		}

		var id, label string
		switch {
		case strings.Contains(l, " - "):
			id, label, _ = strings.Cut(l, " - ")
		case strings.Contains(l, "\t"):
			id, label, _ = strings.Cut(l, "\t")
		case strings.Contains(l, "  "):
			id, label, _ = strings.Cut(l, "  ")
		default:
			fields := strings.Fields(l)
			if len(fields) == 1 {
				id, label = fields[0], fields[0]
			} else if len(fields) >= 2 {
				id = fields[0]
				label = strings.TrimSpace(strings.Join(fields[1:], " "))
			}
		}
		id = strings.TrimSpace(id)
		label = strings.TrimSpace(label)
		if id == "" || strings.ContainsAny(id, " \t") || strings.HasSuffix(id, ":") {
			continue
		}
		if label == "" {
			label = id
		}
		key := strings.ToLower(id)
		if seen[key] {
			continue
		}
		seen[key] = true
		out = append(out, lsclient.ModelInfo{
			ModelEnum: id,
			Label:     label,
			IsDefault: isDefault,
		})
	}
	return out
}

func parseJSONModels(raw string) []lsclient.ModelInfo {
	if strings.HasPrefix(raw, "[") {
		var arr []json.RawMessage
		if json.Unmarshal([]byte(raw), &arr) == nil {
			return parseACPModels(arr)
		}
		return nil
	}
	var env struct {
		Models []json.RawMessage `json:"models"`
		Data   []json.RawMessage `json:"data"`
	}
	if json.Unmarshal([]byte(raw), &env) != nil {
		return nil
	}
	entries := env.Models
	if len(entries) == 0 {
		entries = env.Data
	}
	return parseACPModels(entries)
}
