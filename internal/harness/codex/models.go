package codex

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/codexmodel"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const defaultModelsCacheTTL = 60 * time.Second

// ParseModelAndEffort also accepts legacy hyphenated aliases such as codex-low.
// Restrict that spelling to the original suffixes because '-' is part of model IDs.
func ParseModelAndEffort(raw string) (model, effort string) {
	model, effort = codexmodel.SplitEffort(raw)
	if effort != "" || strings.HasPrefix(strings.ToLower(model), "auto:") {
		return model, effort
	}
	if i := strings.LastIndexByte(model, '-'); i > 0 {
		switch suffix := strings.ToLower(model[i+1:]); suffix {
		case "none", "minimal", "low", "medium", "high", "xhigh":
			return model[:i], suffix
		case "med":
			return model[:i], "medium"
		}
	}
	return model, ""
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

// GetModels shares one catalog refresh across concurrent requests.
func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	rpc, err := d.liveRPC()
	if err != nil {
		return nil, err
	}
	if ctx == nil {
		ctx = context.Background()
	}

	d.modelsMu.Lock()
	epoch := d.modelsEpoch
	d.modelsMu.Unlock()
	res, err := d.modelsFlight.Do(ctx, fmt.Sprint(epoch), func(fctx context.Context) ([]lsclient.ModelInfo, error) {
		return d.fetchModels(fctx, rpc, epoch)
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(res), nil
}

func (d *Driver) fetchModels(ctx context.Context, rpc *rpcClient, epoch uint64) ([]lsclient.ModelInfo, error) {
	d.modelsMu.Lock()
	if d.modelsSeeded && !d.modelsStale && time.Since(d.modelsFetched) < d.modelsTTL {
		models := d.cachedModels
		d.modelsMu.Unlock()
		return models, nil
	}
	refresh := d.modelsSeeded && d.catalogProcess != nil
	d.modelsMu.Unlock()

	// A long-lived app-server can keep its original model list even after
	// Codex receives an updated catalog. Use a fresh session for discovery
	// only, keeping all thread and turn RPCs on the original connection.
	if refresh {
		var cancel context.CancelFunc
		ctx, cancel = context.WithTimeout(ctx, 10*time.Second)
		defer cancel()
		transport, err := StartSubprocessTransport(ctx, *d.catalogProcess)
		if err != nil {
			return nil, fmt.Errorf("start Codex catalog refresh: %w", err)
		}
		rpc = newRPCClient(transport, nil, nil, nil)
		defer rpc.Close()
		if err := rpc.Initialize(ctx); err != nil {
			return nil, err
		}
	}

	var models []lsclient.ModelInfo
	params := map[string]any{"limit": 100}
	seen := make(map[string]bool)
	for {
		var page struct {
			Data       []json.RawMessage `json:"data"`
			Models     []json.RawMessage `json:"models"`
			NextCursor string            `json:"nextCursor"`
		}
		if err := rpc.Call(ctx, "model/list", params, &page); err != nil {
			d.handleRPCError("model/list", err)
			return nil, fmt.Errorf("Codex model/list: %w", err)
		}
		entries := page.Data
		if entries == nil {
			entries = page.Models
		}
		models = append(models, parseModelEntries(entries)...)
		if page.NextCursor == "" {
			break
		}
		if seen[page.NextCursor] {
			return nil, errors.New("Codex model/list returned a repeated cursor")
		}
		seen[page.NextCursor] = true
		params["cursor"] = page.NextCursor
	}
	if len(models) == 0 {
		return nil, errors.New("Codex model/list returned no models")
	}

	d.modelsMu.Lock()
	if d.modelsEpoch == epoch && !d.closed.Load() {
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
		id := firstNonEmpty(m.Model, m.ID, m.Name)
		if id == "" {
			continue
		}
		label := firstNonEmpty(m.DisplayName, m.DisplayNameSnake, m.Name, id)
		var hints []string
		hints = append(hints, m.AliasHints...)
		if m.ID != "" && m.ID != id {
			hints = append(hints, m.ID)
		}
		var efforts []string
		effortsRaw := m.SupportedReasoningEfforts
		if len(effortsRaw) == 0 {
			effortsRaw = m.SupportedEffortsSnake
		}
		for _, er := range effortsRaw {
			var effort string
			switch v := er.(type) {
			case string:
				effort = strings.TrimSpace(v)
			case map[string]any:
				effort = firstNonEmpty(strVal(v["reasoningEffort"]), strVal(v["reasoning_effort"]), strVal(v["effort"]))
			}
			if effort != "" && !slices.Contains(efforts, effort) {
				efforts = append(efforts, effort)
			}
		}
		defaultEffort := firstNonEmpty(m.DefaultReasoningEffort, m.DefaultReasoningSnake)
		if defaultEffort != "" && !slices.Contains(efforts, defaultEffort) {
			efforts = append(efforts, defaultEffort)
		}
		out = append(out, lsclient.ModelInfo{
			ModelEnum:                 id,
			Label:                     label,
			Disabled:                  m.Hidden || m.Disabled,
			IsDefault:                 m.IsDefault || m.IsDefaultSnake,
			AliasHints:                hints,
			SupportedReasoningEfforts: efforts,
			DefaultReasoningEffort:    defaultEffort,
		})
	}
	return out
}

// ResolveModel resolves a Codex model ID, label, alias, cost tier ("auto:standard"),
// or effort-suffixed specification using the current catalog.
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

	if d.rpc == nil {
		// An explicit ID can still be formatted offline. Choosing a model for
		// an alias or tier requires a catalog from the current account.
		base, effort := ParseModelAndEffort(q)
		id := strings.ToLower(base)
		if strings.HasPrefix(id, "gpt-") || isOSeriesCodexID(id) {
			return lsclient.ResolvedModel{Enum: formatModelWithEffort(base, effort), Label: q, Warning: "Codex catalog offline"}, nil
		}
		return lsclient.ResolvedModel{}, ErrOffline
	}
	models, err := d.GetModels(ctx)
	if err != nil {
		return lsclient.ResolvedModel{}, err
	}

	return resolveCodexModelFromCatalog(q, models)
}

func resolveCodexModelFromCatalog(query string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	low := strings.ToLower(strings.TrimSpace(query))
	if low == "auto" || strings.HasPrefix(low, "auto:") {
		return resolveCodexAutoTier(low, models)
	}

	baseQuery, effort := ParseModelAndEffort(query)
	baseLow := strings.ToLower(strings.TrimSpace(baseQuery))

	pick := func(m lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
		if len(m.SupportedReasoningEfforts) > 0 && !codexmodel.SupportsEffort(m, effort) {
			return lsclient.ResolvedModel{}, fmt.Errorf("model %q does not support effort %q", m.ModelEnum, effort)
		}
		var warn string
		if m.Disabled {
			warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
		}
		enumOut := formatModelWithEffort(m.ModelEnum, effort)
		labelOut := m.Label
		if effort != "" {
			labelOut = fmt.Sprintf("%s (%s)", m.Label, effort)
		}
		return lsclient.ResolvedModel{Enum: enumOut, Label: labelOut, Warning: warn}, nil
	}

	// 1. Exact ID or Label match (with or without parsed effort).
	for _, cand := range []string{query, baseQuery} {
		for _, m := range models {
			if strings.EqualFold(m.ModelEnum, cand) || strings.EqualFold(m.Label, cand) {
				if cand == query {
					effort = ""
				}
				return pick(m)
			}
		}
	}

	// 2. Resolve generic aliases from the enabled catalog.
	switch baseLow {
	case "codex", "default", "openai-codex":
		for _, m := range models {
			if m.IsDefault && !m.Disabled {
				return pick(m)
			}
		}
		if m, ok := selectCodexModel("standard", models); ok {
			return pick(m)
		}
	case "codex-mini", "mini":
		if m, ok := selectCodexModel("trivial", models); ok {
			return pick(m)
		}
	}

	// 3. Resolve versionless family names independently of catalog order.
	if model, ok := codexmodel.LatestFamily(models, baseLow); ok {
		return pick(model)
	}

	// 4. AliasHints or token substring match.
	tokens := strings.Fields(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ").Replace(baseLow))
	for _, m := range models {
		for _, hint := range m.AliasHints {
			if strings.EqualFold(hint, baseQuery) {
				return pick(m)
			}
		}
		if !m.Disabled && len(tokens) > 0 {
			norm := strings.ToLower(strings.NewReplacer("(", " ", ")", " ", "-", " ", "_", " ").Replace(m.Label + " " + m.ModelEnum))
			if !slices.ContainsFunc(tokens, func(tok string) bool { return !strings.Contains(norm, tok) }) {
				return pick(m)
			}
		}
	}

	// 5. Pass through well-formed OpenAI/Codex model prefixes.
	if strings.HasPrefix(baseLow, "gpt-") || isOSeriesCodexID(baseLow) ||
		strings.Contains(baseLow, "codex") {
		return lsclient.ResolvedModel{
			Enum:    formatModelWithEffort(baseQuery, effort),
			Label:   query,
			Warning: "model not present in live Codex model/list catalog",
		}, nil
	}

	return lsclient.ResolvedModel{}, fmt.Errorf("unknown Codex model %q", query)
}

func resolveCodexAutoTier(query string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	tier := strings.TrimPrefix(query, "auto:")
	switch tier {
	case "auto":
		tier = "standard"
	case "trivial", "standard", "complex", "critical":
	default:
		return lsclient.ResolvedModel{}, fmt.Errorf("unknown Codex model tier %q", query)
	}
	best, ok := selectCodexModel(tier, models)
	if !ok {
		return lsclient.ResolvedModel{}, fmt.Errorf("no eligible Codex model for %s", query)
	}
	effort := codexmodel.TierEffort(tier, best)
	label := best.Label
	if effort != "" {
		label += " (" + effort + ")"
	}
	return lsclient.ResolvedModel{Enum: formatModelWithEffort(best.ModelEnum, effort), Label: label}, nil
}

func isOSeriesCodexID(low string) bool {
	if len(low) < 2 || low[0] != 'o' || low[1] < '1' || low[1] > '9' {
		return false
	}
	j := 2
	if j < len(low) && low[j] >= '0' && low[j] <= '9' {
		j++
	}
	return j == len(low) || low[j] == '-'
}

func selectCodexModel(tier string, models []lsclient.ModelInfo) (lsclient.ModelInfo, bool) {
	for _, rank := range codexmodel.RankOrder(tier) {
		var best lsclient.ModelInfo
		for _, m := range models {
			if m.Disabled || (m.QuotaKnown && m.QuotaPct <= 0) || codexmodel.Rank(m.ModelEnum, m.Label) != rank {
				continue
			}
			if best.ModelEnum == "" || codexmodel.Compare(m, best) > 0 {
				best = m
			}
		}
		if best.ModelEnum != "" {
			return best, true
		}
	}
	return lsclient.ModelInfo{}, false
}
