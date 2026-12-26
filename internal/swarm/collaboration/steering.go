package collaboration

import (
	"crypto/sha256"
	"encoding/binary"
	"errors"
	"fmt"
	"hash"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	maxCachedSteerSwarms = 512
	nexSteerBatchCap     = 4096
)

type SteeringFacts struct {
	SwarmID              string
	Height, Epoch        uint64
	Directives           []PersistedSteerDirective
	Authorities          []nex.SteerAuthority
	AuthorityFingerprint [32]byte
}
type cachedSteerStack struct {
	effHash, rendered string
	layers            []ComposedSteerLayer
	telemetry         *SteerTelemetry
	warnings          []string
}

type cachedSteerEpoch struct {
	swarmID, l0Hash                           string
	epoch, maxExpiredHeight, nextExpiryHeight uint64
	dirsFingerprint, authFingerprint          [32]byte
	verified                                  []nex.SteerDirective
	verifyDropped                             []SteerShadowedDirective
	expiredCount                              int
	contentByKey                              map[string]string
	memberStacks                              map[string]cachedSteerStack
}

func (ce *cachedSteerEpoch) matches(swarmID string, epoch uint64, l0Hash string, dirsFP, authFP [32]byte, h uint64) bool {
	return ce != nil && ce.swarmID == swarmID && ce.epoch == epoch && ce.l0Hash == l0Hash &&
		ce.dirsFingerprint == dirsFP && ce.authFingerprint == authFP &&
		(ce.maxExpiredHeight == 0 || h > ce.maxExpiredHeight) && (ce.nextExpiryHeight == 0 || h <= ce.nextExpiryHeight)
}

type SteeringComposer struct {
	mu      sync.Mutex
	bySwarm map[string]*cachedSteerEpoch
}

func NewSteeringComposer() *SteeringComposer {
	return &SteeringComposer{bySwarm: make(map[string]*cachedSteerEpoch)}
}

type sha256FieldWriter struct {
	h   hash.Hash
	buf [8]byte
}

func (w *sha256FieldWriter) u64(v uint64) {
	binary.LittleEndian.PutUint64(w.buf[:], v)
	w.h.Write(w.buf[:])
}
func (w *sha256FieldWriter) bytes(b []byte) { w.u64(uint64(len(b))); w.h.Write(b) }
func (w *sha256FieldWriter) str(s string)   { w.u64(uint64(len(s))); w.h.Write([]byte(s)) }

func fingerprintSteerDirectives(dirs []PersistedSteerDirective, currentHeight uint64) (fp [32]byte, maxExpired, nextExpiry uint64) {
	if len(dirs) == 0 {
		return fp, 0, 0
	}
	w := &sha256FieldWriter{h: sha256.New()}
	w.u64(uint64(len(dirs)))
	for _, entry := range dirs {
		d := entry.Signed.Directive
		if exp := d.ExpiresHeight; exp > 0 {
			if exp < currentHeight {
				maxExpired = max(maxExpired, exp)
			} else if nextExpiry == 0 || exp < nextExpiry {
				nextExpiry = exp
			}
		}
		for _, s := range []string{d.DirectiveID, string(d.Op), d.PayloadSHA256, d.Reason, d.RatificationProtocolID, d.Issuer, entry.Content} {
			w.str(s)
		}
		for _, v := range []uint64{d.Epoch, uint64(d.Layer), uint64(d.Selector.MinFailStreak), uint64(d.Priority), uint64(d.TTLTurns), d.ExpiresHeight} {
			w.u64(v)
		}
		for _, xs := range [][]string{d.Selector.Roles, d.Selector.MicroRoles, d.Selector.Subsystems, d.Selector.ModelFamilies, d.Selector.Tags, d.Selector.AgentIDs} {
			w.u64(uint64(len(xs)))
			for _, s := range xs {
				w.str(s)
			}
		}
		w.u64(uint64(len(d.Selector.Shards)))
		for _, sh := range d.Selector.Shards {
			w.u64(uint64(sh))
		}
		w.bytes(entry.Signed.Signature)
	}
	copy(fp[:], w.h.Sum(nil))
	return fp, maxExpired, nextExpiry
}

func cloneSteerTelemetry(t *SteerTelemetry) *SteerTelemetry {
	if t == nil {
		return nil
	}
	cp := *t
	cp.LayerStats = slices.Clone(t.LayerStats)
	cp.ShadowedDirectives = slices.Clone(t.ShadowedDirectives)
	return &cp
}

func FormatSteerTelemetryWarning(sw SteerShadowedDirective) string {
	targetDesc := fmt.Sprintf("directive %q (L%d op=%s pri=%d)", sw.DirectiveID, sw.Layer, sw.Op, sw.Priority)
	byDesc := ""
	if sw.ShadowedByDirectiveID != "" {
		byDesc = fmt.Sprintf(" by %q (op=%s pri=%d)", sw.ShadowedByDirectiveID, sw.ShadowedByOp, sw.ShadowedByPriority)
	}
	remedy := ""
	switch {
	case sw.Reason == "shadowed_by_replace" || sw.ShadowedByDirectiveID != "":
		remedy = fmt.Sprintf("; multiple op=%q directives on the same layer shadow all but one - use op=%q or distinct layers",
			nex.SteerReplace, nex.SteerAppend)
	case sw.Reason == "invalid_signature":
		remedy = "; directive signature or issuer authority verification failed"
	case sw.Reason == "non_coordinator_protected_layer":
		remedy = "; non-coordinator issuers cannot steer protected layers 1..2"
	}
	if sw.HighPriority {
		return fmt.Sprintf("HIGH-PRIORITY STEERING DROPPED (pri=%d): %s was %s%s%s",
			sw.Priority, targetDesc, sw.Reason, byDesc, remedy)
	}
	return fmt.Sprintf("STEERING DIRECTIVE DROPPED: %s was %s%s%s", targetDesc, sw.Reason, byDesc, remedy)
}

func analyzeSteeringComposition(
	totalPersisted int,
	verified []nex.SteerDirective,
	verifyDropped []SteerShadowedDirective,
	expiredCount int,
	rawLayers []nex.ContextLayer,
	layerBytes [6]int,
	layerMaxPri [6]int,
	rendered string,
	profile nex.AgentProfile,
) (*SteerTelemetry, []string) {
	revokedEpoch := make(map[string]uint64)
	latestByID := make(map[string]nex.SteerDirective)
	for _, d := range verified {
		if d.Op == nex.SteerRevoke {
			if prev, ok := revokedEpoch[d.DirectiveID]; !ok || d.Epoch > prev {
				revokedEpoch[d.DirectiveID] = d.Epoch
			}
			continue
		}
		if cur, ok := latestByID[d.DirectiveID]; !ok || d.Epoch >= cur.Epoch {
			latestByID[d.DirectiveID] = d
		}
	}

	activeList := make([]nex.SteerDirective, 0, len(latestByID))
	matchedActive := make([]nex.SteerDirective, 0, len(latestByID))
	activeByID := make(map[string]nex.SteerDirective, len(latestByID))
	for id, d := range latestByID {
		if re, revoked := revokedEpoch[id]; revoked && d.Epoch <= re {
			continue
		}
		activeList = append(activeList, d)
		activeByID[id] = d
		if d.Selector.Matches(profile) {
			matchedActive = append(matchedActive, d)
		}
	}

	composedIDs := make(map[string]bool, len(rawLayers))
	composedCountByLayer := make(map[int]int, 5)
	replaceWinnerByLayer := make(map[int]nex.SteerDirective, 5)
	for _, cl := range rawLayers {
		composedIDs[cl.DirectiveID] = true
		composedCountByLayer[cl.Layer]++
		if d, ok := activeByID[cl.DirectiveID]; ok && d.Op == nex.SteerReplace {
			if _, exists := replaceWinnerByLayer[cl.Layer]; !exists {
				replaceWinnerByLayer[cl.Layer] = d
			}
		}
	}

	slices.SortFunc(matchedActive, func(a, b nex.SteerDirective) int {
		if a.Layer != b.Layer {
			if a.Layer < b.Layer {
				return -1
			}
			return 1
		}
		if a.Priority != b.Priority {
			if a.Priority > b.Priority {
				return -1
			}
			return 1
		}
		return strings.Compare(a.DirectiveID, b.DirectiveID)
	})

	shadowed := make([]SteerShadowedDirective, 0, len(verifyDropped))
	shadowedCountByLayer := make(map[int]int, 5)
	for _, vd := range verifyDropped {
		shadowed = append(shadowed, vd)
		if vd.Layer >= 1 && vd.Layer <= 5 {
			shadowedCountByLayer[vd.Layer]++
		}
	}
	for _, d := range matchedActive {
		if composedIDs[d.DirectiveID] {
			continue
		}
		sw := SteerShadowedDirective{
			DirectiveID:  d.DirectiveID,
			Layer:        d.Layer,
			Op:           d.Op,
			Priority:     d.Priority,
			HighPriority: d.Priority >= 100,
			Reason:       "evicted_by_composer",
		}
		if win, ok := replaceWinnerByLayer[d.Layer]; ok && win.DirectiveID != d.DirectiveID {
			sw.Reason = "shadowed_by_replace"
			sw.ShadowedByDirectiveID = win.DirectiveID
			sw.ShadowedByPriority = win.Priority
			sw.ShadowedByOp = win.Op
		}
		shadowed = append(shadowed, sw)
		shadowedCountByLayer[d.Layer]++
	}

	highPriShadowed := 0
	warnings := make([]string, 0, len(shadowed)+2)
	for _, sw := range shadowed {
		if sw.HighPriority {
			highPriShadowed++
		}
		warnings = append(warnings, FormatSteerTelemetryWarning(sw))
	}

	layerStats := make([]SteerLayerBudgetStats, 0, 5)
	for layer := 1; layer <= 5; layer++ {
		cCount := composedCountByLayer[layer]
		sCount := shadowedCountByLayer[layer]
		if cCount == 0 && sCount == 0 {
			continue
		}
		layerStats = append(layerStats, SteerLayerBudgetStats{
			Layer:          layer,
			DirectiveCount: cCount,
			ShadowedCount:  sCount,
			Bytes:          layerBytes[layer],
			MaxPriority:    layerMaxPri[layer],
		})
	}

	renderedBytes := len(rendered)
	overBudget := renderedBytes > DefaultSteeringSoftBudgetBytes
	if overBudget {
		warnings = append(warnings, fmt.Sprintf("STEERING BUDGET WARNING: composed context rendered %d bytes (soft_byte_budget=%d bytes across %d layer(s)); directives kept verbatim",
			renderedBytes, DefaultSteeringSoftBudgetBytes, len(layerStats)))
	}

	tel := &SteerTelemetry{
		TotalPersistedDirectives: totalPersisted,
		ActiveDirectives:         len(activeList),
		MatchedDirectives:        len(matchedActive),
		ComposedDirectives:       len(rawLayers),
		ShadowedCount:            len(shadowed),
		HighPriorityShadowed:     highPriShadowed,
		ExpiredDirectives:        expiredCount,
		RenderedBytes:            renderedBytes,
		SoftByteBudget:           DefaultSteeringSoftBudgetBytes,
		OverByteBudget:           overBudget,
		BatchInputCap:            nexSteerBatchCap,
		LayerStats:               layerStats,
		ShadowedDirectives:       shadowed,
	}
	return tel, warnings
}

func (c *SteeringComposer) Compose(facts SteeringFacts, l0Text, l0Hash string, profile nex.AgentProfile) (effHash string, layers []ComposedSteerLayer, rendered string) {
	rep := c.ComposeReport(facts, l0Text, l0Hash, profile)
	return rep.EffHash, rep.Layers, rep.Rendered
}

func (c *SteeringComposer) ComposeReport(facts SteeringFacts, l0Text, l0Hash string, profile nex.AgentProfile) SteeringComposeReport {
	if facts.SwarmID == "" {
		return SteeringComposeReport{}
	}
	curH, epoch := facts.Height, facts.Epoch
	dirsFP, maxExpH, nextExpH := fingerprintSteerDirectives(facts.Directives, curH)
	authFP := facts.AuthorityFingerprint
	profKey := strings.Join(append([]string{
		profile.AgentID, profile.Role, profile.MicroRole, profile.Subsystem, profile.ModelFamily,
		fmt.Sprintf("%d", profile.Shard), fmt.Sprintf("%d", profile.FailStreak),
	}, profile.Tags...), "\x00")

	var verified []nex.SteerDirective
	var verifyDropped []SteerShadowedDirective
	var expiredCount int
	var contentByKey map[string]string
	var haveVerified bool
	c.mu.Lock()
	if ce := c.bySwarm[facts.SwarmID]; ce.matches(facts.SwarmID, epoch, l0Hash, dirsFP, authFP, curH) {
		if stack, ok := ce.memberStacks[profKey]; ok {
			c.mu.Unlock()
			return SteeringComposeReport{
				EffHash:   stack.effHash,
				Layers:    slices.Clone(stack.layers),
				Rendered:  stack.rendered,
				Telemetry: cloneSteerTelemetry(stack.telemetry),
				Warnings:  slices.Clone(stack.warnings),
			}
		}
		verified, verifyDropped, expiredCount, contentByKey, haveVerified = ce.verified, ce.verifyDropped, ce.expiredCount, ce.contentByKey, true
	}
	c.mu.Unlock()

	if !haveVerified {
		verified = make([]nex.SteerDirective, 0, len(facts.Directives))
		contentByKey = make(map[string]string, len(facts.Directives))
		VerifySteerDirectives(facts.Directives, facts.Authorities, curH, func(entry PersistedSteerDirective, err error) {
			if err != nil {
				d := entry.Signed.Directive
				if errors.Is(err, nex.ErrSteerExpired) {
					expiredCount++
					return
				}
				if d.Op != nex.SteerRevoke {
					verifyDropped = append(verifyDropped, SteerShadowedDirective{
						DirectiveID:  d.DirectiveID,
						Layer:        d.Layer,
						Op:           d.Op,
						Priority:     d.Priority,
						HighPriority: d.Priority >= 100,
						Reason:       "invalid_signature",
					})
				}
				return
			}
			// Verified cache entries must own the selector slices: a caller may
			// reuse its facts after Compose returns without changing cached policy.
			d := model.ClonePersistedSteerDirectives([]PersistedSteerDirective{entry})[0].Signed.Directive
			verified = append(verified, d)
			if d.Op != nex.SteerRevoke {
				contentByKey[d.DirectiveID+"|"+d.PayloadSHA256] = entry.Content
			}
		})
	}

	rawLayers, effHash := nex.ComposeContextStack(l0Hash, verified, profile)
	out := make([]ComposedSteerLayer, 0, len(rawLayers))
	var b strings.Builder
	if len(rawLayers) > 0 {
		fmt.Fprintf(&b, "[Nectere Steering Context L0=%.12s eff=%.12s]\n", l0Hash, effHash)
	}
	var layerBytes [6]int
	var layerMaxPri [6]int
	for _, cl := range rawLayers {
		content := contentByKey[cl.DirectiveID+"|"+cl.PayloadSHA256]
		out = append(out, ComposedSteerLayer{Layer: cl.Layer, DirectiveID: cl.DirectiveID, PayloadSHA256: cl.PayloadSHA256, Priority: cl.Priority, Content: content})
		line := fmt.Sprintf("- [L%d pri=%d id=%s] %s\n", cl.Layer, cl.Priority, cl.DirectiveID, content)
		b.WriteString(line)
		if cl.Layer >= 1 && cl.Layer <= 5 {
			layerBytes[cl.Layer] += len(line)
			if cl.Priority > layerMaxPri[cl.Layer] {
				layerMaxPri[cl.Layer] = cl.Priority
			}
		}
	}
	rendered := strings.TrimRight(b.String(), "\n")
	tel, warnings := analyzeSteeringComposition(len(facts.Directives), verified, verifyDropped, expiredCount, rawLayers, layerBytes, layerMaxPri, rendered, profile)

	c.mu.Lock()
	if len(c.bySwarm) >= maxCachedSteerSwarms {
		clear(c.bySwarm)
	}
	ce := c.bySwarm[facts.SwarmID]
	if !ce.matches(facts.SwarmID, epoch, l0Hash, dirsFP, authFP, curH) {
		ce = &cachedSteerEpoch{
			swarmID: facts.SwarmID, epoch: epoch, l0Hash: l0Hash, dirsFingerprint: dirsFP, authFingerprint: authFP,
			maxExpiredHeight: maxExpH, nextExpiryHeight: nextExpH, verified: verified, verifyDropped: verifyDropped, expiredCount: expiredCount, contentByKey: contentByKey,
			memberStacks: make(map[string]cachedSteerStack, 8),
		}
		c.bySwarm[facts.SwarmID] = ce
	}
	if len(ce.memberStacks) >= 128 {
		clear(ce.memberStacks)
	}
	ce.memberStacks[profKey] = cachedSteerStack{
		effHash:   effHash,
		layers:    slices.Clone(out),
		rendered:  rendered,
		telemetry: cloneSteerTelemetry(tel),
		warnings:  slices.Clone(warnings),
	}
	c.mu.Unlock()
	return SteeringComposeReport{
		EffHash:   effHash,
		Layers:    out,
		Rendered:  rendered,
		Telemetry: tel,
		Warnings:  warnings,
	}
}
func FingerprintFields(fields ...string) (out [32]byte) {
	w := &sha256FieldWriter{h: sha256.New()}
	for _, f := range fields {
		w.str(f)
	}
	copy(out[:], w.h.Sum(nil))
	return
}
