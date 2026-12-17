package comlinkbridge

import (
	"context"
	"net/url"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/lsclient"
	"github.com/WillBeebe/nectere/internal/schema"
	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
)

func hasModelEnumMarker(s string) bool {
	up := strings.ToUpper(strings.TrimSpace(s))
	found := false
	fariVisitASCIIChunks(up, 16, func(chunk string) bool {
		res, err := DecideInboundRunnerModel(DecideInboundRunnerModelInput{
			Mode: "marker",
			Text: chunk,
		})
		if err == nil && res.HasMarker == "yes" {
			found = true
			return true
		}
		return false
	})
	return found
}

func isComposerHostModelID(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	res, err := DecideInboundRunnerModel(DecideInboundRunnerModelInput{
		Mode: "composer",
		Text: fariPrefixASCII(low, 16),
	})
	return err == nil && res.IsComposer == "yes"
}

func hasNonCodexInboundMarker(s string) bool {
	low := strings.ToLower(strings.TrimSpace(s))
	if low == "" {
		return false
	}
	for _, tok := range []string{
		"gemini", "claude", "opus", "sonnet", "haiku",
		"flash-lite", "flash lite", "flash-next", "flash next", "flash",
		"pro-next", "pro next", "pro-max", "pro max", "pro-high", "pro high",
		"pro-orchestrator", "pro orchestrator",
	} {
		if strings.Contains(low, tok) {
			return true
		}
	}
	return low == "pro"
}

func isClaudeInboundModelID(s string) bool {
	base := strings.TrimSpace(s)
	if idx := strings.IndexAny(base, ":@["); idx >= 0 {
		base = strings.TrimSpace(base[:idx])
	}
	return swarm.IsClaudeModelID(base)
}

func receivingHostKind(ls lsclient.API, models []lsclient.ModelInfo) string {
	modelIDs := make([]string, 0, len(models))
	hasModelEnum := false
	for _, m := range models {
		id := strings.TrimSpace(m.ModelEnum)
		if id == "" {
			continue
		}
		if hasModelEnumMarker(id) {
			hasModelEnum = true
		}
		modelIDs = append(modelIDs, id)
	}
	if kinds := localHostKinds(ls, modelIDs); len(kinds) > 0 {
		if hk := swarm.NormalizeHostKind(kinds[0]); hk != "" {
			return hk
		}
	}
	if hasModelEnum {
		return harness.HostAntigravity
	}
	return ""
}

func catalogContainsModel(models []lsclient.ModelInfo, query string) bool {
	q := strings.TrimSpace(query)
	if q == "" {
		return false
	}
	for _, m := range models {
		if strings.EqualFold(strings.TrimSpace(m.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(m.Label), q) {
			return true
		}
	}
	return false
}

func catalogContainsEnabledEnum(models []lsclient.ModelInfo, enum string) bool {
	for _, m := range models {
		if !m.Disabled && strings.EqualFold(strings.TrimSpace(m.ModelEnum), enum) {
			return true
		}
	}
	return false
}

func catalogLabelForEnum(models []lsclient.ModelInfo, enum string) string {
	for _, m := range models {
		if strings.EqualFold(strings.TrimSpace(m.ModelEnum), enum) {
			return strings.TrimSpace(m.Label)
		}
	}
	return ""
}

func isModelCandidateCompatibleWithHost(hostKind, cand string, models []lsclient.ModelInfo) bool {
	trimmed := strings.TrimSpace(cand)
	if trimmed == "" {
		return false
	}
	low := strings.ToLower(trimmed)
	isEnum := hasModelEnumMarker(trimmed)
	if hostKind != "" && hostKind != harness.HostAntigravity && isEnum {
		return false
	}
	switch hostKind {
	case harness.HostAntigravity:
		return !swarm.IsCodexModelID(trimmed) && !swarm.IsOpenCodeModelID(trimmed) && !isComposerHostModelID(trimmed)
	case harness.HostCodex:
		if swarm.IsOpenCodeModelID(trimmed) || isComposerHostModelID(trimmed) {
			return false
		}
		if catalogContainsModel(models, trimmed) {
			return true
		}
		if hasNonCodexInboundMarker(trimmed) {
			return false
		}
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(trimmed); ok && swarm.NormalizeProviderFamily(fam) != "openai" {
			return false
		}
		switch low {
		case "codex", "codex-default", "codex-mini", "mini", "openai-codex", "default":
			return true
		}
		return swarm.IsCodexModelID(trimmed)
	case harness.HostCursor:
		return !swarm.IsOpenCodeModelID(trimmed)
	case harness.HostClaude:
		if swarm.IsOpenCodeModelID(trimmed) || isComposerHostModelID(trimmed) || swarm.IsCodexModelID(trimmed) {
			return false
		}
		if catalogContainsModel(models, trimmed) || swarm.IsClaudeHostNativeModel(trimmed) {
			return true
		}
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(trimmed); ok && swarm.NormalizeProviderFamily(fam) != "anthropic" {
			return false
		}
		return isClaudeInboundModelID(trimmed)
	case harness.HostOpenCode:
		return !isComposerHostModelID(trimmed)
	default:
		return true
	}
}

func isResolvedModelCompatibleWithHost(hostKind string, res lsclient.ResolvedModel, models []lsclient.ModelInfo) bool {
	enum := strings.TrimSpace(res.Enum)
	label := strings.TrimSpace(res.Label)
	if enum == "" && label == "" {
		return false
	}
	if enum != "" {
		lowEnum := strings.ToLower(enum)
		if strings.HasPrefix(lowEnum, "auto:") {
			return false
		}
		if lowEnum == "auto" {
			return hostKind == harness.HostCursor || catalogContainsEnabledEnum(models, "auto")
		}
		if !isModelCandidateCompatibleWithHost(hostKind, enum, models) {
			return false
		}
	}
	return true
}

func pickDefaultEnabledModel(models []lsclient.ModelInfo, hostKind string) (lsclient.ResolvedModel, bool) {
	var firstEnabled lsclient.ResolvedModel
	for _, m := range models {
		enum := strings.TrimSpace(m.ModelEnum)
		if m.Disabled || enum == "" {
			continue
		}
		cand := lsclient.ResolvedModel{Enum: enum, Label: strings.TrimSpace(m.Label)}
		if !isResolvedModelCompatibleWithHost(hostKind, cand, models) {
			continue
		}
		if m.IsDefault {
			return cand, true
		}
		if firstEnabled.Enum == "" {
			firstEnabled = cand
		}
	}
	return firstEnabled, firstEnabled.Enum != ""
}

// resolveInboundModel resolves the inbound model against the receiving host's
// compatibility rules and live catalog in order:
// compatible explicit candidates (ModelRequested -> ModelEnum -> ModelLabel) ->
// receiving host auto:<cost_tier> -> auto -> enabled IsDefault -> first enabled model.
// Hardcoded "pro"/"flash" fallbacks run only on Antigravity when the live catalog is empty.
func resolveInboundModel(ctx context.Context, ls lsclient.API, op remoteOpMessage, isVerifier bool) lsclient.ResolvedModel {
	if isNilLS(ls) {
		return lsclient.ResolvedModel{}
	}
	models, _ := ls.GetModels(ctx)
	hostKind := receivingHostKind(ls, models)

	tried := make(map[string]struct{}, 5)
	tryResolve := func(raw string) (lsclient.ResolvedModel, bool) {
		q := strings.TrimSpace(raw)
		if q == "" {
			return lsclient.ResolvedModel{}, false
		}
		key := strings.ToLower(q)
		if _, seen := tried[key]; seen {
			return lsclient.ResolvedModel{}, false
		}
		tried[key] = struct{}{}
		res, err := ls.ResolveModel(ctx, q)
		if err != nil {
			return lsclient.ResolvedModel{}, false
		}
		res.Enum = strings.TrimSpace(res.Enum)
		res.Label = strings.TrimSpace(res.Label)
		if !isResolvedModelCompatibleWithHost(hostKind, res, models) {
			return lsclient.ResolvedModel{}, false
		}
		if res.Enum != "" && res.Label == "" {
			res.Label = catalogLabelForEnum(models, res.Enum)
		}
		return res, true
	}

	var requestedAutoTier string
	for _, raw := range []string{op.ModelRequested, op.ModelEnum, op.ModelLabel} {
		cand := strings.TrimSpace(raw)
		if cand == "" {
			continue
		}
		low := strings.ToLower(cand)
		if tier, ok := strings.CutPrefix(low, "auto:"); ok {
			if norm := swarm.NormalizeCostTier(tier); norm != "" && requestedAutoTier == "" {
				requestedAutoTier = norm
			}
			continue
		}
		if low == "auto" {
			continue
		}
		if !isModelCandidateCompatibleWithHost(hostKind, cand, models) {
			continue
		}
		if res, ok := tryResolve(cand); ok {
			return res
		}
	}

	costTier := requestedAutoTier
	if costTier == "" {
		costTier = swarm.NormalizeCostTier(op.CostTier)
	}
	if costTier != "" {
		if res, ok := tryResolve("auto:" + costTier); ok {
			return res
		}
	}
	if res, ok := tryResolve("auto"); ok {
		return res
	}
	if def, ok := pickDefaultEnabledModel(models, hostKind); ok {
		return def
	}

	// Offline Antigravity compatibility only (never pass hardcoded pro/flash or MODEL_* off Antigravity).
	if hostKind == harness.HostAntigravity && len(models) == 0 {
		for _, raw := range []string{op.ModelRequested, op.ModelEnum, op.ModelLabel} {
			cand := strings.TrimSpace(raw)
			if cand == "" || !isModelCandidateCompatibleWithHost(hostKind, cand, nil) {
				continue
			}
			if cEnum, cLabel, _, _, ok := swarm.CanonicalModelSpec(cand); ok {
				return lsclient.ResolvedModel{Enum: cEnum, Label: cLabel}
			}
		}
		defaultAlias := "pro"
		if isVerifier {
			defaultAlias = "flash"
		}
		if res, ok := tryResolve(defaultAlias); ok {
			return res
		}
	}
	return lsclient.ResolvedModel{}
}

func inferInboundProviderFamily(label, enum, requested string) string {
	for _, cand := range []string{enum, label, requested} {
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(cand); ok && fam != "" {
			return fam
		}
	}
	joined := strings.ToLower(strings.TrimSpace(label + " " + enum + " " + requested))
	if joined == "" {
		return ""
	}
	switch {
	case strings.Contains(joined, "claude") ||
		strings.Contains(joined, "opus") ||
		strings.Contains(joined, "sonnet") ||
		strings.Contains(joined, "haiku"):
		return "anthropic"
	case strings.Contains(joined, "gemini") ||
		strings.Contains(joined, "flash") ||
		strings.Contains(joined, "pro-max") ||
		strings.Contains(joined, "pro max") ||
		strings.Contains(joined, "pro-high") ||
		strings.Contains(joined, "pro high") ||
		strings.Contains(joined, "pro-next") ||
		strings.Contains(joined, "pro next") ||
		strings.Contains(joined, "pro-orchestrator") ||
		slices.Contains(strings.Fields(joined), "pro"):
		return "google"
	case swarm.IsCodexModelID(enum) ||
		swarm.IsCodexModelID(label) ||
		strings.Contains(joined, "openai") ||
		strings.Contains(joined, "gpt") ||
		strings.Contains(joined, "o1-") ||
		strings.Contains(joined, "o3-") ||
		strings.Contains(joined, "o4-") ||
		strings.Contains(joined, "codex"):
		return "openai"
	case isComposerHostModelID(enum) || isComposerHostModelID(label) || strings.Contains(joined, "composer"):
		return "composer"
	default:
		if prov, _, ok := strings.Cut(strings.TrimSpace(enum), "/"); ok && strings.TrimSpace(prov) != "" && !hasModelEnumMarker(enum) {
			if norm := swarm.NormalizeProviderFamily(prov); norm != "" {
				return norm
			}
		}
		return "other"
	}
}

// buildInboundAttestation stamps ExecutionAttestation strictly from the resolved
// local model, ignoring op's requested/foreign model fields and cost tier so
// cross-host fallback never fabricates a provider family, model ID, or tier.
func buildInboundAttestation(_ remoteOpMessage, resolved lsclient.ResolvedModel) *nex.ExecutionAttestation {
	resEnum := strings.TrimSpace(resolved.Enum)
	resLabel := strings.TrimSpace(resolved.Label)
	if resEnum == "" && resLabel == "" {
		return nil
	}
	modelID := nonEmptyString(resEnum, resLabel)
	family := inferInboundProviderFamily(resLabel, resEnum, "")
	costTier := swarm.CostTierFromRank(swarm.InferModelCostRank(resLabel, resEnum, ""))
	return &nex.ExecutionAttestation{
		ProviderFamily: truncateRunes(strings.TrimSpace(family), 64),
		ModelID:        truncateRunes(strings.TrimSpace(modelID), 128),
		CostTier:       truncateRunes(strings.TrimSpace(costTier), 32),
	}
}

func fariBoolUint64(b bool) uint64 {
	if b {
		return 1
	}
	return 0
}

func fariDecodePermissionPolicy(label string) string {
	switch label {
	case "bounded_research":
		return schema.PermissionPolicyBoundedResearch
	case "yolo":
		return schema.PermissionPolicyYOLO
	default:
		return schema.PermissionPolicyStrict
	}
}

func permissionPolicyRank(policy string, defaultIfEmpty int) int {
	res, err := DecideInboundRunnerModel(DecideInboundRunnerModelInput{
		Mode:   "rank",
		Policy: fariExactASCII(strings.ToLower(strings.TrimSpace(policy))),
	})
	if err != nil {
		return 0
	}
	switch res.Rank {
	case "default":
		return defaultIfEmpty
	case "1":
		return 1
	case "2":
		return 2
	default:
		return 0
	}
}

func permissionPolicyFromRank(rank int) string {
	if rank < 0 {
		rank = 0
	}
	res, err := DecideInboundRunnerModel(DecideInboundRunnerModelInput{
		Mode: "from_rank",
		Rank: uint64(rank),
	})
	if err != nil {
		return schema.PermissionPolicyStrict
	}
	return fariDecodePermissionPolicy(res.Policy)
}

// clampInboundPermissionPolicy clamps requested against hostPolicy fail-closed:
// strict (0) < bounded_research (1) < yolo (2).
// Unset hostPolicy defaults to bounded_research (blocking destructive shell patterns
// unless the host explicitly opts into NECTERE_COMLINK_INBOUND_POLICY=yolo).
// readOnly tasks and verifiers ALWAYS clamp <= bounded_research.
func clampInboundPermissionPolicy(requested, hostPolicy string, readOnly, isVerifier bool) string {
	res, err := DecideInboundRunnerModel(DecideInboundRunnerModelInput{
		Mode:       "clamp",
		Requested:  fariExactASCII(strings.ToLower(strings.TrimSpace(requested))),
		HostPolicy: fariExactASCII(strings.ToLower(strings.TrimSpace(hostPolicy))),
		ReadOnly:   fariBoolUint64(readOnly),
		IsVerifier: fariBoolUint64(isVerifier),
	})
	if err != nil {
		return schema.PermissionPolicyStrict
	}
	return fariDecodePermissionPolicy(res.Policy)
}

func workspaceURIToLocalPath(raw string) string {
	s := strings.TrimSpace(raw)
	if s == "" {
		return ""
	}
	if strings.HasPrefix(strings.ToLower(s), "file://") {
		if u, err := url.Parse(s); err == nil && u.Path != "" {
			return u.Path
		}
		return strings.TrimPrefix(s, "file://")
	}
	return s
}

func filterLocalWorkspaceURIs(uris []string, fallbackDir string) []string {
	var out []string
	seen := make(map[string]struct{})
	for _, raw := range uris {
		raw = strings.TrimSpace(raw)
		if raw == "" {
			continue
		}
		localPath := workspaceURIToLocalPath(raw)
		if localPath == "" {
			continue
		}
		if _, err := os.Stat(localPath); err != nil {
			continue
		}
		clean := filepath.Clean(localPath)
		if _, dup := seen[clean]; dup {
			continue
		}
		seen[clean] = struct{}{}
		out = append(out, raw)
	}
	if len(out) > 0 {
		return out
	}
	fb := strings.TrimSpace(fallbackDir)
	if fb != "" {
		localPath := workspaceURIToLocalPath(fb)
		if localPath != "" {
			if _, err := os.Stat(localPath); err == nil {
				if strings.HasPrefix(strings.ToLower(fb), "file://") {
					return []string{fb}
				}
				if abs, aErr := filepath.Abs(localPath); aErr == nil {
					return []string{"file://" + filepath.Clean(abs)}
				}
				return []string{"file://" + filepath.Clean(localPath)}
			}
		}
	}
	return nil
}

func hasNonZeroTokenUsage(u *lsclient.TokenUsage) bool {
	return u != nil && (u.InputTokens > 0 || u.OutputTokens > 0 || u.CacheReadTokens > 0 || u.CacheWriteTokens > 0 || u.ThinkingTokens > 0 || u.ModelCalls > 0)
}

func collectCascadeTokenUsageDetail(ctx context.Context, ls lsclient.API, cascadeID string) *lsclient.TokenUsage {
	if isNilLS(ls) || strings.TrimSpace(cascadeID) == "" {
		return nil
	}
	prov, ok := ls.(lsclient.TokenUsageProvider)
	if !ok {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	uCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()
	u, err := prov.GetCascadeTokenUsage(uCtx, cascadeID)
	if err != nil || !hasNonZeroTokenUsage(u) {
		return nil
	}
	return cloneTokenUsage(u)
}

func collectCascadeTokenUsage(ctx context.Context, ls lsclient.API, cascadeID string) map[string]uint64 {
	return tokenUsageDetailToMap(collectCascadeTokenUsageDetail(ctx, ls, cascadeID))
}
