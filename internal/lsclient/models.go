package lsclient

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

// publicLabelAliases maps friendly public short names and slugs to canonical
// public display labels resolved dynamically against the live Antigravity catalog.
var publicLabelAliases = map[string]string{
	"pro-max":              "Gemini Pro Max",
	"gemini-pro-max":       "Gemini Pro Max",
	"pro-next":             "Gemini Pro Max",
	"gemini-pro-next":      "Gemini Pro Max",
	"pro":                  "Gemini Pro",
	"gemini-pro":           "Gemini Pro",
	"pro-high":             "Gemini Pro",
	"gemini-pro-high":      "Gemini Pro",
	"flash-next":           "Gemini Flash",
	"gemini-flash-next":    "Gemini Flash",
	"flash":                "Gemini Flash",
	"gemini-flash":         "Gemini Flash",
	"flash-lite":           "Gemini Flash Lite",
	"gemini-flash-lite":    "Gemini Flash Lite",
	"lite":                 "Gemini Flash Lite",
	"opus-max":             "Claude Opus (Max)",
	"claude-opus-max":      "Claude Opus (Max)",
	"opus-high":            "Claude Opus (High)",
	"claude-opus-high":     "Claude Opus (High)",
	"opus-medium":          "Claude Opus (Medium)",
	"claude-opus-medium":   "Claude Opus (Medium)",
	"opus-low":             "Claude Opus (Low)",
	"claude-opus-low":      "Claude Opus (Low)",
	"sonnet-max":           "Claude Sonnet (Max)",
	"claude-sonnet-max":    "Claude Sonnet (Max)",
	"sonnet-high":          "Claude Sonnet (High)",
	"claude-sonnet-high":   "Claude Sonnet (High)",
	"sonnet-medium":        "Claude Sonnet (Medium)",
	"claude-sonnet-medium": "Claude Sonnet (Medium)",
	"sonnet-low":           "Claude Sonnet (Low)",
	"claude-sonnet-low":    "Claude Sonnet (Low)",
	"sonnet":               "Claude Sonnet",
	"claude-sonnet":        "Claude Sonnet",
}

// variantQualifierTokens distinguish sibling model tiers so a base alias
// (e.g., "flash" -> "Gemini Flash" or "pro" -> "Gemini Pro") does not
// falsely token-match a distinct tier variant (e.g., "Gemini Flash Lite" or
// "Gemini Pro Max").
var variantQualifierTokens = []string{"lite", "next", "max", "orchestrator"}

func aliasTargetMatchesLabel(label, targetLabel string) bool {
	if strings.EqualFold(label, targetLabel) {
		return true
	}
	if !allTokensMatch(label, targetLabel) {
		return false
	}
	lTokens := normalizeModelTokens(label)
	tTokens := normalizeModelTokens(targetLabel)
	for _, q := range variantQualifierTokens {
		if slices.Contains(lTokens, q) && !slices.Contains(tTokens, q) {
			return false
		}
	}
	return true
}

var modelTokenReplacer = strings.NewReplacer(
	"(", " ",
	")", " ",
	"-", " ",
	"_", " ",
	"/", " ",
)

func normalizeModelTokens(s string) []string {
	return strings.Fields(modelTokenReplacer.Replace(strings.ToLower(s)))
}

// allTokensMatch reports whether every normalized token in query appears as a
// whole normalized token in label.
func allTokensMatch(label, query string) bool {
	qTokens := normalizeModelTokens(query)
	if len(qTokens) == 0 {
		return false
	}
	lTokens := normalizeModelTokens(label)
	for _, qt := range qTokens {
		if !slices.Contains(lTokens, qt) {
			return false
		}
	}
	return true
}

// allTokensPrefixMatch reports whether every normalized token in query is a
// prefix of at least one normalized token in label.
func allTokensPrefixMatch(label, query string) bool {
	qTokens := normalizeModelTokens(query)
	if len(qTokens) == 0 {
		return false
	}
	lTokens := normalizeModelTokens(label)
	for _, qt := range qTokens {
		matched := false
		for _, lt := range lTokens {
			if strings.HasPrefix(lt, qt) {
				matched = true
				break
			}
		}
		if !matched {
			return false
		}
	}
	return true
}

// allTokensSubstringMatch reports whether every normalized token in query
// occurs as a substring of the normalized label.
func allTokensSubstringMatch(label, query string) bool {
	qTokens := normalizeModelTokens(query)
	if len(qTokens) == 0 {
		return false
	}
	normLabel := modelTokenReplacer.Replace(strings.ToLower(label))
	for _, qt := range qTokens {
		if !strings.Contains(normLabel, qt) {
			return false
		}
	}
	return true
}

// GetModels queries GetCascadeModelConfigData with a 60s TTL cache and singleflight deduplication.
func (c *Client) GetModels(ctx context.Context) ([]ModelInfo, error) {
	c.mu.Lock()
	if len(c.cachedModels) > 0 && time.Since(c.modelsFetched) < 60*time.Second {
		out := append([]ModelInfo(nil), c.cachedModels...)
		c.mu.Unlock()
		return out, nil
	}
	c.mu.Unlock()

	res, err := c.modelsFlight.Do(ctx, "models", func(fctx context.Context) ([]ModelInfo, error) {
		c.mu.Lock()
		if len(c.cachedModels) > 0 && time.Since(c.modelsFetched) < 60*time.Second {
			out := append([]ModelInfo(nil), c.cachedModels...)
			c.mu.Unlock()
			return out, nil
		}
		c.mu.Unlock()

		var resp struct {
			ClientModelConfigs []struct {
				Label        string `json:"label"`
				Disabled     bool   `json:"disabled"`
				ModelOrAlias struct {
					Model string `json:"model"`
				} `json:"modelOrAlias"`
				QuotaInfo *struct {
					RemainingFraction *float64 `json:"remainingFraction"`
					ResetTime         string   `json:"resetTime"`
				} `json:"quotaInfo"`
			} `json:"clientModelConfigs"`
			DefaultOverrideModelConfig struct {
				ModelOrAlias struct {
					Model string `json:"model"`
				} `json:"modelOrAlias"`
			} `json:"defaultOverrideModelConfig"`
		}
		if err := c.postJSONRetry(fctx, c.httpClient, lsServicePrefix+"GetCascadeModelConfigData", map[string]any{}, &resp); err != nil {
			return nil, err
		}
		defaultEnum := resp.DefaultOverrideModelConfig.ModelOrAlias.Model
		out := make([]ModelInfo, 0, len(resp.ClientModelConfigs))
		rawFracs := make([]*float64, 0, len(resp.ClientModelConfigs))
		for _, m := range resp.ClientModelConfigs {
			enumName := m.ModelOrAlias.Model
			if enumName == "" {
				continue
			}
			var hints []string
			for alias, targetLabel := range publicLabelAliases {
				if strings.EqualFold(m.Label, targetLabel) || (!m.Disabled && aliasTargetMatchesLabel(m.Label, targetLabel)) {
					hints = append(hints, alias)
				}
			}
			slices.Sort(hints)
			var quotaPct float64
			var quotaKnown bool
			var resetTime string
			var rawFrac *float64
			if m.QuotaInfo != nil {
				resetTime = m.QuotaInfo.ResetTime
				if m.QuotaInfo.RemainingFraction != nil {
					frac := *m.QuotaInfo.RemainingFraction
					rawFrac = &frac
					quotaKnown = true
					quotaPct = frac * 100
					if quotaPct < 0 {
						quotaPct = 0
					} else if quotaPct > 100 {
						quotaPct = 100
					}
				} else if _, hasReset := parseRFC3339Time(resetTime); hasReset {
					// Proto3 JSON omits remainingFraction when its scalar value is 0.0
					// (exhausted) while retaining resetTime for the active quota window.
					zero := 0.0
					rawFrac = &zero
					quotaKnown = true
					quotaPct = 0
				}
			}
			out = append(out, ModelInfo{
				Label:      m.Label,
				ModelEnum:  enumName,
				Disabled:   m.Disabled,
				QuotaPct:   quotaPct,
				QuotaKnown: quotaKnown,
				ResetTime:  resetTime,
				IsDefault:  enumName == defaultEnum,
				AliasHints: hints,
			})
			rawFracs = append(rawFracs, rawFrac)
		}

		c.enrichModelsQuotaMetadata(fctx, out, rawFracs)

		c.mu.Lock()
		c.cachedModels = append([]ModelInfo(nil), out...)
		c.modelsFetched = time.Now()
		c.mu.Unlock()
		return out, nil
	})
	if err != nil {
		return nil, err
	}
	return append([]ModelInfo(nil), res...), nil
}

const (
	enrichmentTimeout     = 2 * time.Second
	enrichmentNegCacheTTL = 10 * time.Minute
)

type quotaBucketInfo struct {
	bucketID          string
	window            string
	groupDesc         string
	capacity          int64
	remainingFraction *float64
	resetTS           time.Time
	hasResetTS        bool
	groupLabels       []string
	groupUniqueBucket bool
}

func (c *Client) isNegCached(endpoint string) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.negCache == nil {
		return false
	}
	until, ok := c.negCache[endpoint]
	if !ok {
		return false
	}
	if time.Now().After(until) {
		delete(c.negCache, endpoint)
		return false
	}
	return true
}

func (c *Client) setNegCached(endpoint string, ttl time.Duration) {
	c.mu.Lock()
	if c.negCache == nil {
		c.negCache = make(map[string]time.Time)
	}
	c.negCache[endpoint] = time.Now().Add(ttl)
	c.mu.Unlock()
}

func isUnsupportedEndpointErr(err error) bool {
	var se *rpcStatusError
	if !errors.As(err, &se) {
		return false
	}
	if se.status == http.StatusNotFound || se.status == http.StatusNotImplemented {
		return true
	}
	low := strings.ToLower(se.body)
	return strings.Contains(low, `"unimplemented"`) || strings.Contains(low, `"not_found"`)
}

func (c *Client) enrichModelsQuotaMetadata(ctx context.Context, models []ModelInfo, rawFracs []*float64) {
	if len(models) == 0 {
		return
	}
	timeout := c.enrichmentTimeout
	if timeout <= 0 {
		timeout = enrichmentTimeout
	}
	ectx, cancel := context.WithTimeout(ctx, timeout)
	defer cancel()

	summaryPath := lsServicePrefix + "RetrieveUserQuotaSummary"
	availPath := lsServicePrefix + "GetAvailableModels"

	var (
		wg           sync.WaitGroup
		buckets      []quotaBucketInfo
		enumToBucket map[string]string
	)

	if !c.isNegCached(summaryPath) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			b, err := c.fetchQuotaSummary(ectx, summaryPath)
			if err != nil {
				if isUnsupportedEndpointErr(err) {
					c.setNegCached(summaryPath, enrichmentNegCacheTTL)
				}
				return
			}
			buckets = b
		}()
	}

	if !c.isNegCached(availPath) {
		wg.Add(1)
		go func() {
			defer wg.Done()
			m, err := c.fetchAvailableModelBuckets(ectx, availPath)
			if err != nil {
				if isUnsupportedEndpointErr(err) {
					c.setNegCached(availPath, enrichmentNegCacheTTL)
				}
				return
			}
			enumToBucket = m
		}()
	}

	wg.Wait()
	if len(buckets) == 0 && len(enumToBucket) == 0 {
		return
	}

	byBucketID := make(map[string]quotaBucketInfo, len(buckets))
	for _, b := range buckets {
		if _, exists := byBucketID[b.bucketID]; !exists {
			byBucketID[b.bucketID] = b
		}
	}

	for i := range models {
		if bid := enumToBucket[models[i].ModelEnum]; bid != "" {
			models[i].BucketID = bid
			if b, ok := byBucketID[bid]; ok {
				applyBucketMetadata(&models[i], b)
			}
		} else if len(buckets) > 0 {
			matched := matchBucketByResetAndFrac(models[i].ResetTime, rawFracs[i], buckets)
			if matched == nil && models[i].Label != "" {
				matched = matchBucketByGroupLabel(models[i].Label, buckets)
			}
			if matched != nil {
				applyBucketMetadata(&models[i], *matched)
			}
		}

		if models[i].BucketID != "" {
			if strings.Contains(strings.ToLower(models[i].BucketID), "wtu") {
				models[i].QuotaUnit = "WTU"
			} else {
				models[i].QuotaUnit = "calls"
			}
		}
	}
}

func applyBucketMetadata(m *ModelInfo, b quotaBucketInfo) {
	m.BucketID = b.bucketID
	if b.window != "" {
		m.QuotaWindow = b.window
	}
	if b.capacity > 0 {
		m.QuotaCapacity = b.capacity
	}
	if b.groupDesc != "" {
		m.QuotaGroupDesc = b.groupDesc
	}
}

func matchBucketByResetAndFrac(resetTime string, frac *float64, buckets []quotaBucketInfo) *quotaBucketInfo {
	if frac == nil || *frac >= 1.0 {
		return nil
	}
	mReset, ok := parseRFC3339Time(resetTime)
	if !ok {
		return nil
	}
	var picked *quotaBucketInfo
	for idx := range buckets {
		b := &buckets[idx]
		if !b.hasResetTS || b.remainingFraction == nil || *b.remainingFraction >= 1.0 {
			continue
		}
		diff := b.resetTS.Sub(mReset)
		if diff < 0 {
			diff = -diff
		}
		if diff > time.Second {
			continue
		}
		if math.Abs(*b.remainingFraction-*frac) > 1e-4 {
			continue
		}
		if picked == nil {
			picked = b
		} else if picked.bucketID != b.bucketID {
			return nil
		}
	}
	return picked
}

func matchBucketByGroupLabel(label string, buckets []quotaBucketInfo) *quotaBucketInfo {
	var picked *quotaBucketInfo
	for idx := range buckets {
		b := &buckets[idx]
		if !b.groupUniqueBucket || !containsFold(b.groupLabels, label) {
			continue
		}
		if picked == nil {
			picked = b
		} else if picked.bucketID != b.bucketID {
			return nil
		}
	}
	return picked
}

func containsFold(items []string, target string) bool {
	for _, it := range items {
		if strings.EqualFold(it, target) {
			return true
		}
	}
	return false
}

type quotaSummaryGroup struct {
	DisplayName string `json:"displayName"`
	Description string `json:"description"`
	Buckets     []struct {
		BucketID          string          `json:"bucketId"`
		DisplayName       string          `json:"displayName"`
		Description       string          `json:"description"`
		Disabled          bool            `json:"disabled"`
		RemainingFraction *float64        `json:"remainingFraction"`
		ResetTime         string          `json:"resetTime"`
		Window            string          `json:"window"`
		Capacity          json.RawMessage `json:"capacity"`
		QuotaCapacity     json.RawMessage `json:"quotaCapacity"`
		TotalAmount       json.RawMessage `json:"totalAmount"`
	} `json:"buckets"`
}

type quotaSummaryPayload struct {
	Groups []quotaSummaryGroup `json:"groups"`
}

func (c *Client) fetchQuotaSummary(ctx context.Context, path string) ([]quotaBucketInfo, error) {
	var raw struct {
		Groups       json.RawMessage      `json:"groups"`
		Response     *quotaSummaryPayload `json:"response"`
		QuotaSummary *quotaSummaryPayload `json:"quotaSummary"`
	}
	if err := c.postJSON(ctx, c.httpClient, path, map[string]any{}, &raw); err != nil {
		return nil, err
	}
	var groups []quotaSummaryGroup
	if len(bytes.TrimSpace(raw.Groups)) > 0 {
		_ = json.Unmarshal(raw.Groups, &groups)
	} else if raw.Response != nil && len(raw.Response.Groups) > 0 {
		groups = raw.Response.Groups
	} else if raw.QuotaSummary != nil && len(raw.QuotaSummary.Groups) > 0 {
		groups = raw.QuotaSummary.Groups
	}
	if len(groups) == 0 {
		return nil, nil
	}

	var out []quotaBucketInfo
	for _, g := range groups {
		groupDesc := strings.TrimSpace(g.Description)
		labels := parseQuotaGroupLabels(groupDesc)
		uniqueIDs := make(map[string]struct{}, len(g.Buckets))
		for _, b := range g.Buckets {
			if b.Disabled {
				continue
			}
			bid := strings.TrimSpace(b.BucketID)
			if bid != "" {
				uniqueIDs[bid] = struct{}{}
			}
		}
		groupUnique := len(uniqueIDs) == 1
		for _, b := range g.Buckets {
			if b.Disabled {
				continue
			}
			bid := strings.TrimSpace(b.BucketID)
			if bid == "" {
				continue
			}
			resetTS, hasReset := parseRFC3339Time(b.ResetTime)
			var frac *float64
			if b.RemainingFraction != nil {
				v := *b.RemainingFraction
				frac = &v
			} else if hasReset {
				zero := 0.0
				frac = &zero
			}
			desc := groupDesc
			if desc == "" {
				desc = strings.TrimSpace(b.Description)
			}
			out = append(out, quotaBucketInfo{
				bucketID:          bid,
				window:            strings.TrimSpace(b.Window),
				groupDesc:         desc,
				capacity:          parseOptionalInt64(b.Capacity, b.QuotaCapacity, b.TotalAmount),
				remainingFraction: frac,
				resetTS:           resetTS,
				hasResetTS:        hasReset,
				groupLabels:       labels,
				groupUniqueBucket: groupUnique,
			})
		}
	}
	return out, nil
}

type availModelEntry struct {
	Model              string `json:"model"`
	ModelEnum          string `json:"modelEnum"`
	QuotaBucketName    string `json:"quotaBucketName"`
	QuotaBucketNameAlt string `json:"quota_bucket_name"`
	ModelOrAlias       struct {
		Model string `json:"model"`
	} `json:"modelOrAlias"`
	ModelOrAliasAlt struct {
		Model string `json:"model"`
	} `json:"model_or_alias"`
	BeyondModelInfo struct {
		QuotaBucketName string `json:"quotaBucketName"`
		QuotaBucket     string `json:"quotaBucket"`
		Model           string `json:"model"`
	} `json:"beyondModelInfo"`
	BeyondModelInfoAlt struct {
		QuotaBucketName string `json:"quota_bucket_name"`
		QuotaBucket     string `json:"quota_bucket"`
		Model           string `json:"model"`
	} `json:"beyond_model_info"`
	QuotaInfo struct {
		QuotaBucketName string `json:"quotaBucketName"`
	} `json:"quotaInfo"`
}

func (e availModelEntry) bucketName() string {
	for _, s := range []string{
		e.BeyondModelInfo.QuotaBucketName,
		e.BeyondModelInfoAlt.QuotaBucketName,
		e.BeyondModelInfo.QuotaBucket,
		e.BeyondModelInfoAlt.QuotaBucket,
		e.QuotaBucketName,
		e.QuotaBucketNameAlt,
		e.QuotaInfo.QuotaBucketName,
	} {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func (e availModelEntry) modelID() string {
	for _, s := range []string{
		e.ModelOrAlias.Model,
		e.ModelOrAliasAlt.Model,
		e.ModelEnum,
		e.Model,
		e.BeyondModelInfo.Model,
		e.BeyondModelInfoAlt.Model,
	} {
		if trimmed := strings.TrimSpace(s); trimmed != "" {
			return trimmed
		}
	}
	return ""
}

func (c *Client) fetchAvailableModelBuckets(ctx context.Context, path string) (map[string]string, error) {
	var raw struct {
		Models   json.RawMessage `json:"models"`
		Response *struct {
			Models json.RawMessage `json:"models"`
		} `json:"response"`
	}
	if err := c.postJSON(ctx, c.httpClient, path, map[string]any{}, &raw); err != nil {
		return nil, err
	}
	modelsRaw := bytes.TrimSpace(raw.Models)
	if len(modelsRaw) == 0 && raw.Response != nil {
		modelsRaw = bytes.TrimSpace(raw.Response.Models)
	}
	if len(modelsRaw) == 0 || bytes.Equal(modelsRaw, []byte("null")) {
		return nil, nil
	}

	out := make(map[string]string)
	switch modelsRaw[0] {
	case '{':
		var entries map[string]availModelEntry
		if err := json.Unmarshal(modelsRaw, &entries); err != nil {
			return nil, nil
		}
		for key, entry := range entries {
			bucket := entry.bucketName()
			if bucket == "" {
				continue
			}
			if id := entry.modelID(); id != "" {
				out[id] = bucket
			}
			if k := strings.TrimSpace(key); k != "" {
				if _, exists := out[k]; !exists {
					out[k] = bucket
				}
			}
		}
	case '[':
		var entries []availModelEntry
		if err := json.Unmarshal(modelsRaw, &entries); err != nil {
			return nil, nil
		}
		for _, entry := range entries {
			bucket := entry.bucketName()
			if bucket == "" {
				continue
			}
			if id := entry.modelID(); id != "" {
				out[id] = bucket
			}
		}
	}
	return out, nil
}

func parseQuotaGroupLabels(desc string) []string {
	s := strings.TrimSpace(desc)
	if s == "" {
		return nil
	}
	const marker = "models within this group:"
	if idx := strings.Index(strings.ToLower(s), marker); idx >= 0 {
		s = s[idx+len(marker):]
	}
	var labels []string
	depth := 0
	start := 0
	flush := func(end int) {
		item := strings.TrimSpace(s[start:end])
		item = strings.TrimSpace(strings.TrimRight(item, "."))
		if item != "" {
			labels = append(labels, item)
		}
	}
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '(':
			depth++
		case ')':
			if depth > 0 {
				depth--
			}
		case ',', ';', '\n':
			if depth == 0 {
				flush(i)
				start = i + 1
			}
		}
	}
	flush(len(s))
	return labels
}

func parseRFC3339Time(raw string) (time.Time, bool) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return time.Time{}, false
	}
	t, err := time.Parse(time.RFC3339Nano, s)
	if err != nil {
		return time.Time{}, false
	}
	return t, true
}

func parseOptionalInt64(raws ...json.RawMessage) int64 {
	for _, r := range raws {
		b := bytes.TrimSpace(r)
		if len(b) == 0 || bytes.Equal(b, []byte("null")) {
			continue
		}
		var i int64
		if err := json.Unmarshal(b, &i); err == nil && i > 0 {
			return i
		}
		var s string
		if err := json.Unmarshal(b, &s); err == nil {
			if parsed, err := strconv.ParseInt(strings.TrimSpace(s), 10, 64); err == nil && parsed > 0 {
				return parsed
			}
		}
		var f float64
		if err := json.Unmarshal(b, &f); err == nil && !math.IsNaN(f) && !math.IsInf(f, 0) && f > 0 {
			return int64(f)
		}
	}
	return 0
}

// ResolveModel resolves a display label, slug, short alias, or enum name
// against the live Antigravity Language Server model catalog.
func (c *Client) ResolveModel(ctx context.Context, query string) (ResolvedModel, error) {
	q := strings.TrimSpace(query)
	if q == "" {
		return ResolvedModel{}, nil
	}
	models, err := c.GetModels(ctx)
	if err != nil {
		// When the Language Server is unreachable, allow explicit MODEL_* passthrough only.
		if strings.HasPrefix(q, "MODEL_") {
			return ResolvedModel{Enum: q, Label: q}, nil
		}
		return ResolvedModel{}, fmt.Errorf("resolve model %q via live Antigravity model catalog (start Antigravity or pass an explicit MODEL_* enum): %w", q, err)
	}

	low := strings.ToLower(q)
	// 1. Exact enum or exact label match in live catalog.
	for _, m := range models {
		if m.ModelEnum == q || strings.EqualFold(m.Label, q) {
			var warn string
			if m.Disabled {
				warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
			}
			return ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warn}, nil
		}
	}
	// 2. Public alias lookup resolved strictly against the live catalog.
	if targetLabel, ok := publicLabelAliases[low]; ok {
		for _, m := range models {
			if strings.EqualFold(m.Label, targetLabel) {
				var warn string
				if m.Disabled {
					warn = fmt.Sprintf("model %q (%s) is currently disabled in catalog", m.Label, m.ModelEnum)
				}
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label, Warning: warn}, nil
			}
		}
		for _, m := range models {
			if m.Disabled {
				continue
			}
			if aliasTargetMatchesLabel(m.Label, targetLabel) {
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label}, nil
			}
		}
		for _, m := range models {
			if m.Disabled {
				continue
			}
			if aliasTargetMatchesLabel(m.Label, low) {
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label}, nil
			}
		}
		return ResolvedModel{}, fmt.Errorf("model %q (%s) not found in live Antigravity model catalog", query, targetLabel)
	}
	// 3. Normalized fuzzy token match across enabled catalog entries.
	for _, matchFn := range []func(label, query string) bool{
		allTokensMatch,
		allTokensPrefixMatch,
		allTokensSubstringMatch,
	} {
		for _, m := range models {
			if m.Disabled {
				continue
			}
			if matchFn(m.Label, low) {
				return ResolvedModel{Enum: m.ModelEnum, Label: m.Label}, nil
			}
		}
	}
	// 4. Explicit MODEL_* enum passthrough with warning when absent from dropdown catalog.
	if strings.HasPrefix(q, "MODEL_") {
		return ResolvedModel{Enum: q, Label: q, Warning: "model enum not present in live dropdown catalog"}, nil
	}
	return ResolvedModel{}, fmt.Errorf("unknown model %q (not found in live Antigravity model catalog)", query)
}
