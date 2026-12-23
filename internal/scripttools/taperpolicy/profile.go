package taperpolicy

import (
	"encoding/json"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strings"
)

var (
	modelTierGroupExact = map[string]struct{}{
		"next": {},
		"lite": {},
	}
	modelTierGroupSubstrings = []string{
		"next-tier", "next_tier", "next tier",
		"pro-next", "pro next",
		"flash-next", "flash next",
		"flash-lite", "flash lite",
	}
	nextTierTokens = []string{
		"next", "pro-next", "pro_next", "flash-next", "flash_next", "flash-lite", "flash_lite",
		"gemini-3", "gemini 3", "4.0-flash", "4-flash",
	}
	thinkingSuffixRe = regexp.MustCompile(`(?i)[-_](low|medium|high|minimal|none|thinking)$`)
)

// BucketInfo captures resolved bucket metadata from a model profile JSON.
type BucketInfo struct {
	ID           string   `json:"id"`
	Tier         string   `json:"tier,omitempty"`
	Unit         string   `json:"unit,omitempty"`
	Roles        []string `json:"roles,omitempty"`
	PricingRank  int      `json:"pricing_rank,omitempty"`
	Checkpoint   string   `json:"checkpoint,omitempty"`
	Family       string   `json:"family,omitempty"`
	ThinkingOnly bool     `json:"thinking_only,omitempty"`
}

// ModelRankInfo captures resolved model pricing rank and bucket attributes.
type ModelRankInfo struct {
	Model        string   `json:"model"`
	Normalized   string   `json:"normalized"`
	Checkpoint   string   `json:"checkpoint"`
	Rank         int      `json:"rank"`
	Unit         string   `json:"unit,omitempty"`
	Family       string   `json:"family,omitempty"`
	Roles        []string `json:"roles,omitempty"`
	ThinkingOnly bool     `json:"thinking_only,omitempty"`
	Source       string   `json:"source"`
}

// ProfileModelIndex resolves opaque model IDs, aliases, and buckets from a ModelProfile JSON.
type ProfileModelIndex struct {
	Path               string                `json:"path,omitempty"`
	Source             string                `json:"source"`
	LiteMatchers       []string              `json:"lite_matchers,omitempty"`
	NextGenLite        []string              `json:"next_gen_lite_matchers,omitempty"`
	ByToken            map[string]BucketInfo `json:"-"`
	Aliases            map[string]string     `json:"-"`
	RoleTagsByModel    map[string][]string   `json:"-"`
}

// LoadProfileIndex loads model/bucket metadata from profilePath, NECTERE_MODEL_PROFILE_FILE,
// or internal/swarm/modelprofile/profiles/public_default.json if discoverable.
func LoadProfileIndex(profilePath string) *ProfileModelIndex {
	idx := &ProfileModelIndex{
		Source:          "builtin_defaults",
		ByToken:         make(map[string]BucketInfo),
		Aliases:         make(map[string]string),
		RoleTagsByModel: make(map[string][]string),
	}
	resolved := strings.TrimSpace(profilePath)
	if resolved == "" {
		resolved = strings.TrimSpace(os.Getenv("NECTERE_MODEL_PROFILE_FILE"))
	}
	if resolved == "" {
		resolved = findDefaultProfileFile()
	}
	if resolved == "" {
		return idx
	}
	raw, err := os.ReadFile(resolved)
	if err != nil {
		return idx
	}
	var doc map[string]any
	if err := json.Unmarshal(raw, &doc); err != nil {
		return idx
	}
	idx.Path = resolved
	idx.Source = "profile_json"

	idx.LiteMatchers = extractStringSlice(doc["lite_matchers"])
	idx.NextGenLite = extractStringSlice(doc["next_gen_lite_matchers"])

	if aliasMap, ok := doc["aliases"].(map[string]any); ok {
		for k, v := range aliasMap {
			nk := NormalizeToken(k)
			nv := NormalizeToken(asString(v))
			if nk != "" && nv != "" {
				idx.Aliases[nk] = nv
			}
		}
	}

	for _, sliceKey := range []string{"buckets", "models"} {
		if arr, ok := doc[sliceKey].([]any); ok {
			for _, item := range arr {
				if m, ok := item.(map[string]any); ok {
					registerPrimaryBucketTokens(idx, parseBucketMap(m), m)
				}
			}
		}
	}
	for _, sliceKey := range []string{"buckets", "models"} {
		if arr, ok := doc[sliceKey].([]any); ok {
			for _, item := range arr {
				if m, ok := item.(map[string]any); ok {
					registerSecondaryBucketTokens(idx, parseBucketMap(m), m)
				}
			}
		}
	}
	return idx
}

func findDefaultProfileFile() string {
	wd, err := os.Getwd()
	if err != nil {
		return ""
	}
	cur := wd
	for i := 0; i < 8; i++ {
		cand := filepath.Join(cur, "internal", "swarm", "modelprofile", "profiles", "public_default.json")
		if _, err := os.Stat(cand); err == nil {
			return cand
		}
		cand2 := filepath.Join(cur, "profiles", "public_default.json")
		if _, err := os.Stat(cand2); err == nil {
			return cand2
		}
		parent := filepath.Dir(cur)
		if parent == cur {
			break
		}
		cur = parent
	}
	return ""
}

func parseBucketMap(m map[string]any) BucketInfo {
	rank := asInt(m["pricing_rank"])
	if rank == 0 {
		rank = asInt(m["rank"])
	}
	roles := parseRoleStrings(m["roles"], asString(m["role"]))
	id := NormalizeToken(asString(m["id"]))
	if id == "" {
		id = NormalizeToken(asString(m["code"]))
	}
	if id == "" {
		id = NormalizeToken(asString(m["bucket_id"]))
	}
	cp := NormalizeToken(asString(m["checkpoint"]))
	if cp == "" {
		cp = NormalizeToken(asString(m["alias"]))
	}
	if cp == "" {
		cp = id
	}
	return BucketInfo{
		ID:           id,
		Tier:         NormalizeToken(asString(m["tier"])),
		Unit:         NormalizeToken(asString(m["unit"])),
		Roles:        roles,
		PricingRank:  rank,
		Checkpoint:   cp,
		Family:       NormalizeToken(asString(m["family"])),
		ThinkingOnly: asBool(m["thinking_only"]),
	}
}

func registerPrimaryBucketTokens(idx *ProfileModelIndex, info BucketInfo, m map[string]any) {
	tokens := []string{
		asString(m["code"]),
		asString(m["id"]),
		asString(m["alias"]),
		asString(m["name"]),
	}
	tokens = append(tokens, extractStringSlice(m["aliases"])...)
	for _, rawTok := range tokens {
		norm := NormalizeToken(rawTok)
		if norm == "" {
			continue
		}
		if existing, exists := idx.ByToken[norm]; !exists || existing.PricingRank == 0 {
			idx.ByToken[norm] = info
		}
	}
}

func registerSecondaryBucketTokens(idx *ProfileModelIndex, info BucketInfo, m map[string]any) {
	secondary := []string{
		asString(m["label"]),
		asString(m["checkpoint"]),
		asString(m["bucket_id"]),
		asString(m["upstream_model"]),
	}
	for _, field := range []string{"models", "checkpoints"} {
		secondary = append(secondary, extractStringSlice(m[field])...)
	}
	for _, rawTok := range secondary {
		norm := NormalizeToken(rawTok)
		if norm == "" {
			continue
		}
		if _, exists := idx.ByToken[norm]; !exists {
			idx.ByToken[norm] = info
		}
	}
}

// NormalizeToken lowercases and trims model/group identifiers.
func NormalizeToken(raw string) string {
	return strings.ToLower(strings.TrimSpace(raw))
}

// IsModelTierGroup mirrors internal/decisions/model_tier_group.fari classification.
func IsModelTierGroup(normGroup string) bool {
	g := NormalizeToken(normGroup)
	if _, ok := modelTierGroupExact[g]; ok {
		return true
	}
	for _, sub := range modelTierGroupSubstrings {
		if strings.Contains(g, sub) {
			return true
		}
	}
	return false
}

// IsNextTierModelToken returns true for next-generation/tier model names.
func IsNextTierModelToken(raw string, idx *ProfileModelIndex) bool {
	norm := NormalizeToken(raw)
	if norm == "" {
		return false
	}
	for _, tok := range nextTierTokens {
		if strings.Contains(norm, tok) {
			return true
		}
	}
	if idx != nil {
		for _, tok := range idx.NextGenLite {
			if strings.Contains(norm, NormalizeToken(tok)) {
				return true
			}
		}
	}
	return false
}

// DetectThinkingCheckpoint splits a model token into (baseCheckpoint, thinkingSuffix)
// if a thinking suffix is present.
func DetectThinkingCheckpoint(model string) (base string, thinkingLevel string, hasThinking bool) {
	norm := NormalizeToken(model)
	m := thinkingSuffixRe.FindStringSubmatchIndex(norm)
	if m == nil {
		return norm, "", false
	}
	return norm[:m[0]], norm[m[2]:m[3]], true
}

// ClassifyModelRank resolves model rank (1..4, 0=unknown) using ProfileModelIndex
// plus the Fari ModelRankClass decision policy.
func ClassifyModelRank(model string, idx *ProfileModelIndex) ModelRankInfo {
	norm := NormalizeToken(model)
	out := ModelRankInfo{
		Model:      model,
		Normalized: norm,
		Checkpoint: norm,
		Source:     "fari_heuristic",
	}
	if norm == "" {
		return out
	}

	var explicitRank int
	var unit, family string
	var roles []string
	var thinkingOnly bool

	if idx != nil {
		resolved := norm
		if aliased, ok := idx.Aliases[resolved]; ok {
			resolved = aliased
		}
		if info, ok := idx.ByToken[resolved]; ok {
			if info.Checkpoint != "" {
				out.Checkpoint = info.Checkpoint
			}
			explicitRank = info.PricingRank
			unit = info.Unit
			family = info.Family
			roles = append(roles, info.Roles...)
			thinkingOnly = info.ThinkingOnly
			out.Source = idx.Source
		}
		if extraRoles, ok := idx.RoleTagsByModel[resolved]; ok {
			roles = append(roles, extraRoles...)
		}
	}

	// Infer explicit rank from role tags if not set on the bucket directly.
	if explicitRank == 0 {
		for _, r := range roles {
			switch NormalizeToken(r) {
			case "opus", "critical":
				explicitRank = 4
			case "sonnet", "pro", "complex", "pro-max":
				if explicitRank < 3 {
					explicitRank = 3
				}
			case "haiku", "flash", "standard", "flash_trust":
				if explicitRank < 2 {
					explicitRank = 2
				}
			case "lite", "trivial", "flash-lite":
				if explicitRank == 0 {
					explicitRank = 1
				}
			}
		}
	}
	if explicitRank == 0 && idx != nil {
		for _, lm := range idx.LiteMatchers {
			if strings.Contains(norm, NormalizeToken(lm)) {
				explicitRank = 1
				break
			}
		}
	}
	if explicitRank == 0 && strings.Contains(norm, "flash_trust") {
		explicitRank = 2
	}
	if explicitRank == 0 && strings.Contains(norm, "opus") {
		explicitRank = 4
	}
	if explicitRank == 0 && strings.Contains(norm, "wtu") && explicitRank == 0 && unit == "wtu" {
		if strings.Contains(norm, "pro") || strings.Contains(norm, "sonnet") {
			explicitRank = 3
		}
	}

	desc := sanitizeASCII(strings.TrimSpace(norm + " " + out.Checkpoint + " " + strings.Join(roles, " ")))
	fariRes, err := ModelRankClass(ModelRankClassInput{
		ExplicitRank: uint64(maxZero(explicitRank)),
		Descriptor:   desc,
	})
	rank := explicitRank
	if err == nil {
		switch fariRes.Value {
		case "rank_4":
			rank = 4
		case "rank_3":
			rank = 3
		case "rank_2":
			rank = 2
		case "rank_1":
			rank = 1
		}
	}
	if rank == 0 {
		switch {
		case strings.Contains(norm, "pro-max") || strings.Contains(norm, "pro_max") || norm == "pro":
			rank = 3
		case norm == "flash" || strings.Contains(norm, "gemini-flash"):
			rank = 2
		}
	}
	out.Rank = rank
	out.Unit = unit
	out.Family = family
	out.Roles = uniqueSorted(roles)
	out.ThinkingOnly = thinkingOnly
	return out
}

func parseRoleStrings(raw any, single string) []string {
	var out []string
	out = append(out, extractStringSlice(raw)...)
	if single != "" {
		for _, p := range strings.FieldsFunc(single, func(r rune) bool { return r == ',' || r == ' ' || r == '|' }) {
			if s := NormalizeToken(p); s != "" {
				out = append(out, s)
			}
		}
	}
	return uniqueSorted(out)
}

func extractStringSlice(v any) []string {
	arr, ok := v.([]any)
	if !ok {
		return nil
	}
	var out []string
	for _, item := range arr {
		if s := asString(item); s != "" {
			out = append(out, s)
		}
	}
	return out
}

func uniqueSorted(in []string) []string {
	if len(in) == 0 {
		return nil
	}
	seen := make(map[string]struct{}, len(in))
	out := make([]string, 0, len(in))
	for _, s := range in {
		n := NormalizeToken(s)
		if n == "" {
			continue
		}
		if _, ok := seen[n]; ok {
			continue
		}
		seen[n] = struct{}{}
		out = append(out, n)
	}
	sort.Strings(out)
	return out
}

func asString(v any) string {
	s, _ := v.(string)
	return strings.TrimSpace(s)
}

func asInt(v any) int {
	switch t := v.(type) {
	case float64:
		return int(t)
	case int:
		return t
	case int64:
		return int(t)
	default:
		return 0
	}
}

func asBool(v any) bool {
	b, _ := v.(bool)
	return b
}

func maxZero(n int) int {
	if n < 0 {
		return 0
	}
	return n
}

func sanitizeASCII(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	for i := 0; i < len(s); i++ {
		if s[i] >= 32 && s[i] <= 126 {
			b.WriteByte(s[i])
		} else {
			b.WriteByte(' ')
		}
	}
	return b.String()
}
