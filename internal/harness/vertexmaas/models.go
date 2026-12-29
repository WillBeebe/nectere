package vertexmaas

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// InvalidateModelsCache marks the cached Vertex MaaS model list stale.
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

// CachedModelStatus reports the cached model count and whether the driver is connected.
func (d *Driver) CachedModelStatus() (count int, connected bool) {
	if d == nil || d.closed.Load() || d.tokenSource == nil || d.endpoint == "" {
		return 0, false
	}
	d.modelsMu.Lock()
	defer d.modelsMu.Unlock()
	if !d.modelsSeeded && len(d.cachedModels) == 0 {
		return 0, false
	}
	return len(d.cachedModels), true
}

func defaultVertexMaaSCatalog(zdrAttested bool) []lsclient.ModelInfo {
	return []lsclient.ModelInfo{
		{
			ModelEnum:  "xai/grok-4",
			Label:      "Grok 4 (xAI Vertex MaaS)",
			AliasHints: []string{"grok-4", "grok", "standard", "complex"},
		},
		{
			ModelEnum:  "xai/grok-3-fast",
			Label:      "Grok 3 Fast (xAI Vertex MaaS)",
			AliasHints: []string{"grok-3-fast", "grok-fast", "trivial"},
		},
		{
			ModelEnum:  "openai/gpt-oss-120b-maas",
			Label:      "GPT-OSS 120B (Vertex MaaS)",
			AliasHints: []string{"gpt-oss-120b", "gpt-oss", "complex"},
		},
		{
			ModelEnum:  "openai/gpt-oss-20b-maas",
			Label:      "GPT-OSS 20B (Vertex MaaS)",
			AliasHints: []string{"gpt-oss-20b", "trivial"},
		},
		{
			ModelEnum:  "google/gemini-2.5-pro",
			Label:      "Gemini 2.5 Pro (Vertex AI)",
			AliasHints: []string{"gemini-pro", "pro"},
		},
		{
			ModelEnum:  "google/gemini-2.5-flash",
			Label:      "Gemini 2.5 Flash (Vertex AI)",
			IsDefault:  true,
			AliasHints: []string{"gemini-flash", "flash", "default"},
		},
		{
			ModelEnum:  "anthropic/claude-sonnet-4-6",
			Label:      "Claude Sonnet 4.6 (Vertex AI)",
			AliasHints: []string{"claude-sonnet", "sonnet"},
		},
		{
			ModelEnum:  "openai/gpt-6.3-astra",
			Label:      "GPT-6.3 Astra (OpenAI Vertex MaaS)",
			Disabled:   !zdrAttested,
			AliasHints: []string{"gpt-6.3-astra"},
		},
		{
			ModelEnum:  "openai/gpt-5.4",
			Label:      "GPT-5.4 (OpenAI Vertex MaaS)",
			Disabled:   !zdrAttested,
			AliasHints: []string{"gpt-5.4"},
		},
	}
}

// GetModels returns the Vertex MaaS model catalog, marking unattested
// commercial OpenAI entries Disabled=true fail-closed.
func (d *Driver) GetModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	if err := d.liveReady(); err != nil {
		return nil, err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	d.modelsMu.Lock()
	epoch := d.modelsEpoch
	if d.modelsSeeded && !d.modelsStale && !d.modelsFetched.IsZero() && time.Since(d.modelsFetched) < d.modelsTTL {
		out := slices.Clone(d.cachedModels)
		d.modelsMu.Unlock()
		return out, nil
	}
	d.modelsMu.Unlock()

	res, err := d.modelsFlight.Do(ctx, fmt.Sprint(epoch), func(fctx context.Context) ([]lsclient.ModelInfo, error) {
		return d.fetchModels(fctx, epoch)
	})
	if err != nil {
		return nil, err
	}
	return slices.Clone(res), nil
}

func (d *Driver) fetchModels(ctx context.Context, epoch uint64) ([]lsclient.ModelInfo, error) {
	zdrAttested := IsConfigZDRAttested(d.cfg)
	var models []lsclient.ModelInfo

	if d.cfg.Options != nil {
		if injected, ok := d.cfg.Options["models"].([]lsclient.ModelInfo); ok && len(injected) > 0 {
			models = slices.Clone(injected)
		}
	}

	if len(models) == 0 && (boolOption(d.cfg.Options, "fetch_models") || envVal(d.cfg, "NECTERE_VERTEX_MAAS_FETCH_MODELS") == "1") {
		fetched, err := d.queryRemoteModels(ctx)
		if err != nil {
			return nil, err
		}
		models = fetched
	}

	if len(models) == 0 {
		models = defaultVertexMaaSCatalog(zdrAttested)
	}

	if extra := firstNonEmpty(envVal(d.cfg, "NECTERE_VERTEX_MAAS_MODELS"), envVal(d.cfg, "VERTEX_MAAS_MODELS")); extra != "" {
		seen := make(map[string]bool, len(models))
		for _, m := range models {
			seen[strings.ToLower(strings.TrimSpace(m.ModelEnum))] = true
		}
		for _, raw := range strings.Split(extra, ",") {
			id := strings.TrimSpace(raw)
			if id == "" || seen[strings.ToLower(id)] {
				continue
			}
			seen[strings.ToLower(id)] = true
			models = append(models, lsclient.ModelInfo{
				ModelEnum: id,
				Label:     id,
			})
		}
	}

	for i := range models {
		if ValidateModelForConfig(models[i].ModelEnum, d.cfg) != nil {
			models[i].Disabled = true
		}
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

func (d *Driver) queryRemoteModels(ctx context.Context) ([]lsclient.ModelInfo, error) {
	u := modelsEndpointURL(d.endpoint)
	body, status, err := d.doVertexGET(ctx, u)
	if err != nil {
		return nil, err
	}
	if status == http.StatusTooManyRequests {
		d.notifyRateLimit("models")
		return nil, fmt.Errorf("vertexmaas: models HTTP 429: %s", strings.TrimSpace(string(body)))
	}
	if status < 200 || status >= 300 {
		return nil, fmt.Errorf("vertexmaas: models HTTP %d: %s", status, strings.TrimSpace(string(body)))
	}
	var resp struct {
		Data []struct {
			ID          string `json:"id"`
			DisplayName string `json:"display_name"`
			Name        string `json:"name"`
		} `json:"data"`
	}
	if err := json.Unmarshal(body, &resp); err != nil {
		return nil, fmt.Errorf("vertexmaas: decode models response: %w", err)
	}
	out := make([]lsclient.ModelInfo, 0, len(resp.Data))
	for _, entry := range resp.Data {
		id := firstNonEmpty(entry.ID, entry.Name)
		if id == "" {
			continue
		}
		out = append(out, lsclient.ModelInfo{
			ModelEnum: id,
			Label:     firstNonEmpty(entry.DisplayName, entry.Name, id),
		})
	}
	return out, nil
}

// ResolveModel resolves query against the Vertex MaaS catalog while enforcing
// fail-closed ZDR validation on both catalog matches and pass-through slugs.
func (d *Driver) ResolveModel(ctx context.Context, query string) (lsclient.ResolvedModel, error) {
	if err := d.liveReady(); err != nil {
		return lsclient.ResolvedModel{}, err
	}
	ctx = normalizeCtx(ctx)
	if err := ctx.Err(); err != nil {
		return lsclient.ResolvedModel{}, err
	}

	q := strings.TrimSpace(query)
	if q == "" {
		return lsclient.ResolvedModel{}, nil
	}

	models, err := d.GetModels(ctx)
	if err != nil {
		return lsclient.ResolvedModel{}, err
	}

	low := strings.ToLower(q)
	if low == "auto" || strings.HasPrefix(low, "auto:") {
		return d.resolveAutoModel(low, models)
	}

	// Exact ID or Label match first (still enforcing ZDR fail-closed).
	for _, m := range models {
		if strings.EqualFold(m.ModelEnum, q) || strings.EqualFold(m.Label, q) {
			if err := ValidateModelForConfig(m.ModelEnum, d.cfg); err != nil {
				return lsclient.ResolvedModel{}, err
			}
			return lsclient.ResolvedModel{
				Enum:  m.ModelEnum,
				Label: firstNonEmpty(m.Label, m.ModelEnum),
			}, nil
		}
	}

	// Version-aware alias resolution for well-known model lines.
	if m, ok := d.findNewestVertexAlias(low, models); ok {
		return lsclient.ResolvedModel{
			Enum:  m.ModelEnum,
			Label: firstNonEmpty(m.Label, m.ModelEnum),
		}, nil
	}

	// Well-known static alias fallbacks.
	aliasMap := map[string][]string{
		"grok":         {"xai/grok-4", "xai/grok-3-fast"},
		"grok-fast":    {"xai/grok-3-fast"},
		"gpt-oss":      {"openai/gpt-oss-120b-maas", "openai/gpt-oss-20b-maas"},
		"gpt-oss-120b": {"openai/gpt-oss-120b-maas"},
		"gpt-oss-20b":  {"openai/gpt-oss-20b-maas"},
		"flash":        {"google/gemini-2.5-flash"},
		"pro":          {"google/gemini-2.5-pro"},
		"sonnet":       {"anthropic/claude-sonnet-4-6"},
		"default":      {"google/gemini-2.5-flash", "xai/grok-4"},
	}
	if cands, ok := aliasMap[low]; ok {
		for _, cand := range cands {
			for _, m := range models {
				if !m.Disabled && strings.EqualFold(m.ModelEnum, cand) && ValidateModelForConfig(m.ModelEnum, d.cfg) == nil {
					return lsclient.ResolvedModel{
						Enum:  m.ModelEnum,
						Label: firstNonEmpty(m.Label, m.ModelEnum),
					}, nil
				}
			}
		}
	}

	for _, m := range models {
		for _, hint := range m.AliasHints {
			if strings.EqualFold(hint, q) {
				if err := ValidateModelForConfig(m.ModelEnum, d.cfg); err != nil {
					return lsclient.ResolvedModel{}, err
				}
				return lsclient.ResolvedModel{
					Enum:  m.ModelEnum,
					Label: firstNonEmpty(m.Label, m.ModelEnum),
				}, nil
			}
		}
	}

	// Pass-through: must pass fail-closed ZDR policy validation!
	if err := ValidateModelForConfig(q, d.cfg); err != nil {
		return lsclient.ResolvedModel{}, err
	}
	return lsclient.ResolvedModel{
		Enum:    q,
		Label:   q,
		Warning: "model not in static Vertex MaaS catalog; passed ZDR policy",
	}, nil
}

func (d *Driver) resolveAutoModel(low string, models []lsclient.ModelInfo) (lsclient.ResolvedModel, error) {
	var prefs []string
	switch low {
	case "auto:trivial":
		prefs = []string{"xai/grok-3-fast", "openai/gpt-oss-20b-maas", "google/gemini-2.5-flash"}
	case "auto", "auto:standard":
		prefs = []string{"google/gemini-2.5-flash", "xai/grok-4", "openai/gpt-oss-20b-maas"}
	case "auto:complex":
		prefs = []string{"xai/grok-4", "openai/gpt-oss-120b-maas", "google/gemini-2.5-pro", "anthropic/claude-sonnet-4-6"}
	case "auto:critical":
		if IsConfigZDRAttested(d.cfg) {
			prefs = []string{"openai/gpt-6.3-astra", "google/gemini-2.5-pro", "xai/grok-4"}
		} else {
			prefs = []string{"google/gemini-2.5-pro", "xai/grok-4", "openai/gpt-oss-120b-maas"}
		}
	default:
		return lsclient.ResolvedModel{}, fmt.Errorf("vertexmaas: unknown auto tier %q", low)
	}
	for _, p := range prefs {
		for _, m := range models {
			if !m.Disabled && strings.EqualFold(m.ModelEnum, p) && ValidateModelForConfig(m.ModelEnum, d.cfg) == nil {
				return lsclient.ResolvedModel{
					Enum:  m.ModelEnum,
					Label: firstNonEmpty(m.Label, m.ModelEnum),
				}, nil
			}
		}
	}
	for _, m := range models {
		if !m.Disabled && ValidateModelForConfig(m.ModelEnum, d.cfg) == nil {
			return lsclient.ResolvedModel{
				Enum:  m.ModelEnum,
				Label: firstNonEmpty(m.Label, m.ModelEnum),
			}, nil
		}
	}
	return lsclient.ResolvedModel{}, fmt.Errorf("%w: no ZDR-compliant enabled model for %q", ErrZDRPolicyDenied, low)
}

func (d *Driver) findNewestVertexAlias(alias string, models []lsclient.ModelInfo) (lsclient.ModelInfo, bool) {
	var match func(low string) bool
	switch alias {
	case "sonnet":
		match = func(low string) bool { return strings.Contains(low, "sonnet") }
	case "opus":
		match = func(low string) bool { return strings.Contains(low, "opus") }
	case "haiku":
		match = func(low string) bool { return strings.Contains(low, "haiku") }
	case "flash":
		match = func(low string) bool {
			return strings.Contains(low, "gemini") && strings.Contains(low, "flash") && !strings.Contains(low, "flash-lite")
		}
	case "pro":
		match = func(low string) bool { return strings.Contains(low, "gemini") && strings.Contains(low, "pro") }
	case "grok":
		match = func(low string) bool { return strings.Contains(low, "grok") && !strings.Contains(low, "fast") }
	case "grok-fast":
		match = func(low string) bool { return strings.Contains(low, "grok") && strings.Contains(low, "fast") }
	default:
		return lsclient.ModelInfo{}, false
	}
	var best lsclient.ModelInfo
	found := false
	for _, m := range models {
		if m.Disabled || ValidateModelForConfig(m.ModelEnum, d.cfg) != nil {
			continue
		}
		if !match(strings.ToLower(m.ModelEnum)) {
			continue
		}
		if !found || harness.CompareModelVersions(m.ModelEnum+" "+m.Label, best.ModelEnum+" "+best.Label) > 0 {
			best, found = m, true
		}
	}
	return best, found
}

func (d *Driver) effectiveDefaultModel() string {
	return firstNonEmpty(
		optionStr(d.cfg.Options, "default_model"),
		envVal(d.cfg, EnvVertexMaaSModel),
		"xai/grok-4",
	)
}
