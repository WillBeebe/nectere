package engine

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/lsclient"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

func (m *Manager) cascadeControllers() (*swarm.BucketQuotaController, swarm.CongestionSnapshot) {
	m.mu.Lock()
	sm := m.swarms
	if sm == nil {
		if m.fallbackBucketCtrl == nil {
			m.fallbackBucketCtrl = swarm.NewBucketQuotaController(64)
		}
		if m.fallbackCongestion == nil {
			m.fallbackCongestion = swarm.DefaultCongestionLoader()
		}
		bc := m.fallbackBucketCtrl
		cl := m.fallbackCongestion
		m.mu.Unlock()
		return bc, cl.Snapshot()
	}
	m.mu.Unlock()

	bc := sm.BucketController()
	if bc == nil {
		m.mu.Lock()
		if m.fallbackBucketCtrl == nil {
			m.fallbackBucketCtrl = swarm.NewBucketQuotaController(64)
		}
		bc = m.fallbackBucketCtrl
		m.mu.Unlock()
	}
	return bc, sm.CongestionSnapshot()
}

func (m *Manager) recordRateLimitErr(err error, enum, label string) {
	if m == nil || err == nil || !lsclient.IsRateLimitErr(err) {
		return
	}
	bc, _ := m.cascadeControllers()
	if bc == nil {
		return
	}
	if bid := bc.BucketForModel(enum, label); bid != "" {
		bc.RecordBucket429(bid)
	}
}

func roleForNode(n schema.NodeSpec) string {
	return roleForNodeWithRegistry(n, nil)
}

func (m *Manager) agentRegistry() *swarm.AgentRegistry {
	if m == nil {
		return nil
	}
	m.mu.Lock()
	sm := m.swarms
	m.mu.Unlock()
	if sm == nil {
		return nil
	}
	return sm.AgentRegistry()
}

func (m *Manager) roleForNode(n schema.NodeSpec) string {
	return roleForNodeWithRegistry(n, m.agentRegistry())
}

func (m *Manager) quotaClassForNode(n schema.NodeSpec) string {
	if reg := m.agentRegistry(); reg != nil && strings.TrimSpace(n.Agent) != "" {
		if qc, ok := reg.ResolveQuotaClass(n.Agent); ok {
			return qc
		}
	}
	return ""
}

func roleForNodeWithRegistry(n schema.NodeSpec, reg *swarm.AgentRegistry) string {
	if reg != nil && strings.TrimSpace(n.Agent) != "" {
		if role, ok := reg.ResolveRole(n.Agent); ok && role != "" {
			return role
		}
	}
	return swarm.InferDefaultRoleForAgent(n.Agent, nil)
}

func isFlashTrustModelQuery(requested string, models []lsclient.ModelInfo, bc *swarm.BucketQuotaController) bool {
	q := strings.TrimSpace(requested)
	if q == "" {
		return false
	}
	isFlashBucket := func(bid string) bool {
		b := strings.TrimSpace(bid)
		return strings.EqualFold(b, swarm.BucketGeminiFlash) ||
			strings.EqualFold(b, swarm.BucketGeminiFlashNext) ||
			strings.EqualFold(b, "google-flash")
	}
	var buckets map[string]swarm.BucketMeta
	ensureBuckets := func() map[string]swarm.BucketMeta {
		if buckets == nil {
			buckets = swarm.ResolveVirtualBuckets(models)
		}
		return buckets
	}
	if enum, label, _, _, ok := swarm.CanonicalModelSpec(q); ok {
		switch strings.ToUpper(enum) {
		case "MODEL_GEMINI_FLASH", "MODEL_GEMINI_FLASH_NEXT":
			return true
		}
		if bc != nil && isFlashBucket(bc.BucketForModel(enum, label)) {
			return true
		}
		if meta, ok := ensureBuckets()[strings.TrimSpace(enum)]; ok && isFlashBucket(meta.BucketID) {
			return true
		}
	}
	checkModel := func(mdl lsclient.ModelInfo) bool {
		if isFlashBucket(mdl.BucketID) {
			return true
		}
		if meta, ok := ensureBuckets()[strings.TrimSpace(mdl.ModelEnum)]; ok && isFlashBucket(meta.BucketID) {
			return true
		}
		if bc != nil && isFlashBucket(bc.BucketForModel(mdl.ModelEnum, mdl.Label)) {
			return true
		}
		return false
	}
	for _, mdl := range models {
		if strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(mdl.Label), q) {
			return checkModel(mdl)
		}
	}
	qLow := strings.ToLower(q)
	for _, mdl := range models {
		for _, h := range mdl.AliasHints {
			if strings.EqualFold(strings.TrimSpace(h), qLow) {
				return checkModel(mdl)
			}
		}
	}
	if bc != nil && isFlashBucket(bc.BucketForModel(q, q)) {
		return true
	}
	return false
}

func isAnthropicModelQuery(requested string, models []lsclient.ModelInfo) bool {
	q := strings.TrimSpace(requested)
	if q == "" {
		return false
	}
	if _, _, fam, _, ok := swarm.CanonicalModelSpec(q); ok {
		return swarm.Is3PQuotaFamily(fam)
	}
	var buckets map[string]swarm.BucketMeta
	ensureBuckets := func() map[string]swarm.BucketMeta {
		if buckets == nil {
			buckets = swarm.ResolveVirtualBuckets(models)
		}
		return buckets
	}
	checkModel := func(mdl lsclient.ModelInfo) bool {
		if meta, ok := ensureBuckets()[strings.TrimSpace(mdl.ModelEnum)]; ok && meta.Has3PFamily() {
			return true
		}
		if _, _, fam, _, ok := swarm.CanonicalModelSpec(mdl.ModelEnum); ok && swarm.Is3PQuotaFamily(fam) {
			return true
		}
		cp := strings.ToLower(swarm.InferModelCheckpoint(mdl.Label, mdl.ModelEnum, q))
		return strings.Contains(cp, "opus") ||
			strings.Contains(cp, "sonnet") ||
			strings.Contains(cp, "claude") ||
			strings.Contains(cp, "haiku") ||
			strings.Contains(cp, "astra") ||
			strings.Contains(cp, "sol")
	}
	for _, mdl := range models {
		if strings.EqualFold(strings.TrimSpace(mdl.ModelEnum), q) || strings.EqualFold(strings.TrimSpace(mdl.Label), q) {
			return checkModel(mdl)
		}
	}
	qLow := strings.ToLower(q)
	for _, mdl := range models {
		for _, h := range mdl.AliasHints {
			if strings.EqualFold(strings.TrimSpace(h), qLow) {
				return checkModel(mdl)
			}
		}
	}
	for _, mdl := range models {
		if strings.Contains(strings.ToLower(mdl.Label), qLow) {
			return checkModel(mdl)
		}
	}
	if swarm.Is3PQuotaFamily(qLow) {
		return true
	}
	cp := strings.ToLower(swarm.InferModelCheckpoint("", "", q))
	if strings.Contains(cp, "opus") || strings.Contains(cp, "sonnet") || strings.Contains(cp, "claude") || strings.Contains(cp, "haiku") ||
		strings.Contains(cp, "astra") || strings.Contains(cp, "sol") {
		return true
	}
	return strings.Contains(qLow, "claude") ||
		strings.Contains(qLow, "opus") ||
		strings.Contains(qLow, "sonnet") ||
		strings.Contains(qLow, "haiku") ||
		strings.Contains(qLow, "astra") ||
		strings.Contains(qLow, "6.2-sol") ||
		strings.Contains(qLow, "sol-")
}

func joinModelNotes(a, b string) string {
	a = strings.TrimSpace(a)
	b = strings.TrimSpace(b)
	switch {
	case a == "":
		return b
	case b == "":
		return a
	case strings.Contains(a, b):
		return a
	default:
		return a + "; " + b
	}
}

func (m *Manager) resolveModelWithCascade(ctx context.Context, requested, role string, attempt int, prevEnum, prevLabel string) (lsclient.ResolvedModel, string, error) {
	return m.resolveModelWithCascadeQuota(ctx, requested, role, "", attempt, prevEnum, prevLabel)
}

func (m *Manager) resolveModelWithCascadeQuota(ctx context.Context, requested, role, quotaClass string, attempt int, prevEnum, prevLabel string) (lsclient.ResolvedModel, string, error) {
	if m == nil || m.ls == nil {
		return lsclient.ResolvedModel{}, "", fmt.Errorf("language server client unavailable")
	}

	reqTrim := strings.TrimSpace(requested)
	lowReq := strings.ToLower(reqTrim)
	explicitStrict := false
	if strings.HasPrefix(lowReq, "strict:") {
		explicitStrict = true
		reqTrim = strings.TrimSpace(reqTrim[len("strict:"):])
		lowReq = strings.ToLower(reqTrim)
	} else if strings.HasPrefix(lowReq, "pin:") {
		explicitStrict = true
		reqTrim = strings.TrimSpace(reqTrim[len("pin:"):])
		lowReq = strings.ToLower(reqTrim)
	}
	isAuto := lowReq == "auto" || strings.HasPrefix(lowReq, "auto:") || reqTrim == ""
	costTier := ""
	effectiveReq := reqTrim
	if strings.HasPrefix(lowReq, "auto:") {
		tierSpec := strings.TrimSpace(lowReq[len("auto:"):])
		costTier = swarm.NormalizeCostTier(tierSpec)
		if mapped := swarm.ModelForCostTier(costTier); mapped != "" {
			effectiveReq = mapped
		} else {
			effectiveReq = "auto"
		}
	} else if lowReq == "auto" || reqTrim == "" {
		effectiveReq = "auto"
	}

	offlineFallbackQuery := func() string {
		if !isAuto {
			return reqTrim
		}
		if costTier != "" {
			if mapped := swarm.ModelForCostTier(costTier); mapped != "" {
				return mapped
			}
		}
		if swarm.UsesVerifierReserve(quotaClass, role) {
			return "opus-high"
		}
		return "flash"
	}

	bc, cong := m.cascadeControllers()
	models, err := m.ls.GetModels(ctx)
	if err != nil || len(models) == 0 {
		res, rErr := m.ls.ResolveModel(ctx, offlineFallbackQuery())
		return res, "", rErr
	}
	if bc != nil {
		bc.UpdateFromModels(models)
	}

	if attempt > 0 && strings.TrimSpace(prevEnum) != "" {
		alias, nextEnum, nextLabel, _, rungNote, fb3P, ok := swarm.SelectNextVerticalRung(swarm.VerticalEscalationRequest{
			CurrentEnum:      prevEnum,
			CurrentLabel:     prevLabel,
			CurrentRequested: effectiveReq,
			Role:             role,
			QuotaClass:       quotaClass,
			Models:           models,
			Buckets:          bc,
			Congestion:       cong,
		})
		if ok && strings.TrimSpace(nextEnum) != "" {
			note := strings.TrimSpace(rungNote)
			if note == "" {
				if fb3P {
					note = fmt.Sprintf("3P exhausted during retry escalation -> %s (%s)", nextLabel, alias)
				} else {
					note = fmt.Sprintf("retry attempt %d vertical escalation -> %s (%s)", attempt+1, nextLabel, alias)
				}
			}
			return lsclient.ResolvedModel{Enum: nextEnum, Label: nextLabel}, note, nil
		}
	}

	is3P := isAnthropicModelQuery(effectiveReq, models)
	isFlashTrust := !explicitStrict && isFlashTrustModelQuery(effectiveReq, models, bc)
	allowSpillover := isAuto || (!explicitStrict && swarm.IsLiteCascadeQuery(reqTrim)) || isFlashTrust || (is3P && bc != nil && bc.Is3PExhausted())
	passIsAuto := strings.EqualFold(effectiveReq, "auto")

	dec, cErr := swarm.ResolveModelWithCascadeFromModels(models, swarm.CascadeRequest{
		Requested:      effectiveReq,
		Role:           role,
		QuotaClass:     quotaClass,
		CostTier:       costTier,
		AllowSpillover: allowSpillover,
		IsAuto:         passIsAuto,
		StrictPin:      explicitStrict,
		Buckets:        bc,
		Congestion:     cong,
	})
	if cErr != nil {
		if errors.Is(cErr, swarm.ErrStrictCrossFamilyExhausted) {
			return lsclient.ResolvedModel{}, "", cErr
		}
		res, rErr := m.ls.ResolveModel(ctx, offlineFallbackQuery())
		return res, "", rErr
	}

	note := strings.TrimSpace(dec.Note)
	if note == "" && dec.Cascaded {
		note = fmt.Sprintf("cascaded %s -> %s (%s)", nonEmpty(reqTrim, effectiveReq), dec.Resolved.Label, dec.Alias)
	}
	return dec.Resolved, note, nil
}
