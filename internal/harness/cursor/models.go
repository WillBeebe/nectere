package cursor

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const defaultModelsCacheTTL = 60 * time.Second

var ansiEscapeRE = regexp.MustCompile(`\x1b\[[0-9;]*[a-zA-Z]`)

func stripANSI(s string) string {
	return ansiEscapeRE.ReplaceAllString(s, "")
}

// staticCursorCatalog returns the fallback multi-vendor Cursor model catalog
// used when `agent --list-models` and `cli-config.json` are unavailable.
func staticCursorCatalog() []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{
			ModelEnum:  "composer-2-fast",
			Label:      "Composer 2 Fast",
			AliasHints: []string{"trivial", "fast", "composer-fast"},
		},
		{
			ModelEnum:  "composer-2",
			Label:      "Composer 2",
			AliasHints: []string{"composer"},
		},
		{
			ModelEnum:  "gemini-3-flash",
			Label:      "Gemini 3 Flash",
			AliasHints: []string{"standard", "flash", "flash-next"},
		},
		{
			ModelEnum:  "gemini-3-pro",
			Label:      "Gemini 3 Pro",
			AliasHints: []string{"gemini-pro"},
		},
		{
			ModelEnum:  "claude-4.6-sonnet",
			Label:      "Claude 4.6 Sonnet",
			AliasHints: []string{"complex", "sonnet"},
		},
		{
			ModelEnum:  "claude-4.6-opus-max",
			Label:      "Claude 4.6 Opus Max",
			AliasHints: []string{"critical", "opus", "opus-max"},
		},
		{
			ModelEnum:  "gpt-5.3-codex",
			Label:      "GPT-5.3 Codex",
			AliasHints: []string{"codex"},
		},
		{
			ModelEnum:  "gpt-5.4",
			Label:      "GPT-5.4",
			AliasHints: []string{"gpt-5.4"},
		},
		{
			ModelEnum:  "auto",
			Label:      "Auto",
			IsDefault:  true,
			AliasHints: []string{"default"},
		},
	}
}

// InvalidateModelsCache marks the cached Cursor model list stale.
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

// GetModels queries `agent --list-models` with a 60s TTL cache and singleflight
// deduplication, falling back to cli-config.json and staticCursorCatalog.
func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	tr, err := d.liveTransport()
	if err != nil {
		return nil, err
	}
	ctx = normalizeCtx(ctx)

	d.modelsMu.Lock()
	if d.modelsSeeded && !d.modelsStale && !d.modelsFetched.IsZero() && time.Since(d.modelsFetched) < d.modelsTTL {
		out := slices.Clone(d.cachedModels)
		d.modelsMu.Unlock()
		return out, nil
	}
	d.modelsMu.Unlock()

	res, err := d.modelsFlight.Do(ctx, "models", func(fctx context.Context) ([]lsclient.ModelInfo, error) {
		return d.fetchModels(fctx, tr)
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(res), nil
}

func (d *Driver) fetchModels(ctx context.Context, tr Transport) ([]lsclient.ModelInfo, error) {
	d.modelsMu.Lock()
	startEpoch := d.modelsEpoch
	d.modelsMu.Unlock()

	models, err := tr.ListModels(ctx)
	if err != nil {
		if d.handleRateLimit("list-models", err) {
			return nil, err
		}
		if errors.Is(err, context.Canceled) || errors.Is(err, context.DeadlineExceeded) {
			return nil, err
		}
	}
	if len(models) == 0 {
		models = readCLIConfigModels(d.cfg)
	}
	if len(models) == 0 {
		models = staticCursorCatalog()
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

// ResolveModel resolves a Cursor model ID, label, alias, or cost tier
// ("auto:trivial", "auto:standard", "auto:complex", "auto:critical", "fast", etc.).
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
		models = readCLIConfigModels(d.cfg)
	}
	if len(models) == 0 {
		models = staticCursorCatalog()
	}

	return resolveCursorModelFromCatalog(q, models)
}

func resolveCursorModelFromCatalog(query string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(query))
	if autoRes, ok := resolveCursorAutoTier(low, models); ok {
		return autoRes, nil
	}

	baseQuery, effort := splitColonOrAtEffort(query)
	baseLow := strings.ToLower(strings.TrimSpace(baseQuery))

	pick := func(m lsclient.ModelInfo, warn string, preserveEffort bool) lsclient.ResolvedModel {
		if m.Disabled {
			if warn == "" {
				warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
			} else {
				warn += fmt.Sprintf("; model %q is disabled", m.Label)
			}
		}
		enumOut := m.ModelEnum
		labelOut := firstNonEmpty(m.Label, m.ModelEnum)
		if preserveEffort && supportsCursorReasoningEffort(m.ModelEnum, effort) {
			enumOut = formatModelWithEffort(m.ModelEnum, effort)
			labelOut = fmt.Sprintf("%s (%s)", labelOut, effort)
		}
		return lsclient.ResolvedModel{
			Enum:    enumOut,
			Label:   labelOut,
			Warning: warn,
		}
	}

	// 1. Exact ID or Label match (including dashed effort variant like claude-4.6-sonnet-high).
	type matchCandidate struct {
		value          string
		preserveEffort bool
	}
	candidates := []matchCandidate{{value: query, preserveEffort: false}}
	if effort != "" {
		candidates = append(candidates,
			matchCandidate{value: baseQuery + "-" + effort, preserveEffort: false},
			matchCandidate{value: baseQuery, preserveEffort: true},
		)
	}
	for _, cand := range candidates {
		for _, m := range models {
			if strings.EqualFold(m.ModelEnum, cand.value) || strings.EqualFold(m.Label, cand.value) {
				return pick(m, "", cand.preserveEffort), nil
			}
		}
	}

	// 2. Common cross-host / role aliases.
	switch baseLow {
	case "fast", "trivial", "flash-lite", "lite", "composer-fast":
		if m, ok := findCatalogModel(models, "composer-2-fast", "fast"); ok {
			return pick(m, "", false), nil
		}
	case "standard", "flash-next", "flash", "inherit", "default":
		if m, ok := findCatalogModel(models, "gemini-3-flash", "flash"); ok {
			return pick(m, "", false), nil
		}
	case "complex", "sonnet", "pro", "pro-high":
		if m, ok := findCatalogModel(models, "claude-4.6-sonnet", "sonnet"); ok {
			return pick(m, "", false), nil
		}
	case "critical", "opus", "opus-max", "pro-next", "pro-max", "pro-orchestrator":
		if m, ok := findCatalogModel(models, "claude-4.6-opus-max", "opus"); ok {
			return pick(m, "", false), nil
		}
	case "codex", "openai-codex":
		if m, ok := findCatalogModel(models, "gpt-5.3-codex", "codex"); ok {
			return pick(m, "", false), nil
		}
	}

	// 3. AliasHints or token substring match.
	tokens := strings.Fields(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ", ".", " ").Replace(baseLow))
	for _, m := range models {
		for _, hint := range m.AliasHints {
			if strings.EqualFold(hint, query) {
				return pick(m, "", false), nil
			}
			if strings.EqualFold(hint, baseQuery) {
				return pick(m, "", true), nil
			}
		}
		if !m.Disabled && len(tokens) > 0 {
			norm := strings.ToLower(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ", ".", " ").Replace(m.Label + " " + m.ModelEnum))
			if !slices.ContainsFunc(tokens, func(tok string) bool { return !strings.Contains(norm, tok) }) {
				return pick(m, "", true), nil
			}
		}
	}

	// 4. Pass through well-formed Cursor multi-vendor model slugs.
	for _, prefix := range []string{"composer-", "claude-", "gemini-", "gpt-", "o1", "o3", "o4", "grok-", "deepseek-", "codex-"} {
		if strings.HasPrefix(baseLow, prefix) {
			enumOut := query
			if supportsCursorReasoningEffort(baseQuery, effort) {
				enumOut = formatModelWithEffort(baseLow, effort)
			}
			return lsclient.ResolvedModel{
				Enum:    enumOut,
				Label:   query,
				Warning: "model not present in live Cursor model catalog",
			}, nil
		}
	}

	return lsclient.ResolvedModel{}, fmt.Errorf("unknown Cursor model %q", query)
}

func resolveCursorAutoTier(low string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, bool) {
	var targetID, fallbackSub string
	switch low {
	case "auto:trivial":
		targetID, fallbackSub = "composer-2-fast", "fast"
	case "auto:standard":
		targetID, fallbackSub = "gemini-3-flash", "flash"
	case "auto:complex":
		targetID, fallbackSub = "claude-4.6-sonnet", "sonnet"
	case "auto:critical":
		targetID, fallbackSub = "claude-4.6-opus-max", "opus"
	case "auto":
		// When enterprise teams expose only "auto", preserve exact "auto" if it's the
		// sole/explicit default without concrete ladder rungs; otherwise route to standard.
		if len(models) == 1 && strings.EqualFold(models[0].ModelEnum, "auto") && !models[0].Disabled {
			return lsclient.ResolvedModel{Enum: models[0].ModelEnum, Label: firstNonEmpty(models[0].Label, "Auto")}, true
		}
		targetID, fallbackSub = "gemini-3-flash", "flash"
	default:
		return lsclient.ResolvedModel{}, false
	}
	if m, ok := findCatalogModel(models, targetID, fallbackSub); ok {
		return lsclient.ResolvedModel{
			Enum:  m.ModelEnum,
			Label: firstNonEmpty(m.Label, m.ModelEnum),
		}, true
	}
	return lsclient.ResolvedModel{Enum: targetID, Label: targetID}, true
}

func findCatalogModel(models []lsclient.ModelInfo, exactID, fallbackSubstr string) (lsclient.ModelInfo, bool) {
	wantMax := strings.Contains(strings.ToLower(exactID), "max")
	wantComposer := strings.Contains(strings.ToLower(exactID), "composer")
	if fallbackSubstr != "" {
		var best lsclient.ModelInfo
		found := false
		for pass := 0; pass < 2; pass++ {
			for _, m := range models {
				if m.Disabled || strings.EqualFold(m.ModelEnum, "auto") {
					continue
				}
				lowEnum := strings.ToLower(m.ModelEnum)
				if !strings.Contains(lowEnum, fallbackSubstr) {
					continue
				}
				if fallbackSubstr == "flash" && pass == 0 && (strings.Contains(lowEnum, "flash-lite") || strings.Contains(strings.ToLower(m.Label), "flash lite")) {
					continue
				}
				if !found || compareCursorCatalogCand(m, best, exactID, wantMax, wantComposer) > 0 {
					best, found = m, true
				}
			}
			if found || fallbackSubstr != "flash" {
				break
			}
		}
		if found {
			return best, true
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

func compareCursorCatalogCand(a, b lsclient.ModelInfo, exactID string, wantMax, wantComposer bool) int {
	if wantComposer {
		aComp := strings.Contains(strings.ToLower(a.ModelEnum), "composer")
		bComp := strings.Contains(strings.ToLower(b.ModelEnum), "composer")
		if aComp != bComp {
			if aComp {
				return 1
			}
			return -1
		}
	}
	if c := harness.CompareModelVersions(a.ModelEnum+" "+a.Label, b.ModelEnum+" "+b.Label); c != 0 {
		return c
	}
	if wantMax {
		aMax := strings.Contains(strings.ToLower(a.ModelEnum), "max")
		bMax := strings.Contains(strings.ToLower(b.ModelEnum), "max")
		if aMax != bMax {
			if aMax {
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

func supportsCursorReasoningEffort(modelID, effort string) bool {
	res, err := CursorReasoningEffort(CursorReasoningEffortInput{
		ModelId: faritext.Keyword(modelID),
		Effort:  faritext.Keyword(effort),
	})
	return err == nil && res.Supported
}

func formatModelWithEffort(modelID, effort string) string {
	if effort == "" {
		return modelID
	}
	return modelID + ":" + effort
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
			} else if len(fields) >= 2 && !strings.Contains(fields[0], " ") {
				id = fields[0]
				label = strings.TrimSpace(strings.Join(fields[1:], " "))
			}
		}
		id = strings.TrimSpace(id)
		label = strings.TrimSpace(label)
		if id == "" || strings.ContainsAny(id, " \t:") || strings.HasSuffix(id, ":") {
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

func readCLIConfigModels(cfg harness.Config) []lsclient.ModelInfo {
	var paths []string
	if cd := envVal(cfg, "CURSOR_CONFIG_DIR"); cd != "" {
		paths = append(paths, filepath.Join(filepath.Clean(cd), "cli-config.json"))
	}
	if home, err := os.UserHomeDir(); err == nil && home != "" {
		paths = append(paths, filepath.Join(filepath.Clean(home), ".cursor", "cli-config.json"))
	}
	for _, p := range paths {
		raw, err := os.ReadFile(p)
		if err != nil {
			continue
		}
		var doc struct {
			DefaultModel string `json:"defaultModel"`
			Model        struct {
				ModelID     string `json:"modelId"`
				DisplayName string `json:"displayName"`
			} `json:"model"`
			Models []json.RawMessage `json:"models"`
		}
		if json.Unmarshal(raw, &doc) != nil {
			continue
		}
		var out []lsclient.ModelInfo
		if len(doc.Models) > 0 {
			out = append(out, parseACPModels(doc.Models)...)
		}
		defID := firstNonEmpty(doc.Model.ModelID, doc.DefaultModel)
		if defID != "" {
			found := false
			for i := range out {
				if strings.EqualFold(out[i].ModelEnum, defID) {
					out[i].IsDefault = true
					found = true
				}
			}
			if !found {
				out = append(out, lsclient.ModelInfo{
					ModelEnum: defID,
					Label:     firstNonEmpty(doc.Model.DisplayName, defID),
					IsDefault: true,
				})
			}
		}
		if len(out) > 0 {
			return out
		}
	}
	return nil
}
