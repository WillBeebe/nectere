package server

import (
	"cmp"
	"container/list"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/harness"
	"github.com/WillBeebe/nectere/internal/swarm"
)

const (
	maxHookUICacheEntries   = 2048
	maxHookUIScanSwarms     = 16
	maxHookUIAttentionCards = 4
	maxHookUITitleRunes     = 80
	maxHookUISummaryRunes   = 140
	nectereBoardAuxURI      = "sidecar://nectere/dag_runner/?view=aux"
)

type (
	hookNoticeKind    string
	hookSystemMessage struct {
		SystemMessage string            `json:"systemMessage"`
		Metadata      map[string]string `json:"metadata,omitempty"`
	}
	hookInjectedStep struct {
		SystemMessage *hookSystemMessage `json:"systemMessage,omitempty"`
	}
	hookNoticeKey struct {
		convID, entityID string
		kind             hookNoticeKind
	}
	hookUICache struct {
		mu         sync.Mutex
		maxEntries int
		entries    map[hookNoticeKey]*list.Element
		order      *list.List
	}
)

const (
	hookNoticeSwarmPill hookNoticeKind = "swarm_pill"
	hookNoticeAttention hookNoticeKind = "attention"
)

func newHookUICache(maxEntries int) *hookUICache {
	return &hookUICache{maxEntries: cmp.Or(maxEntries, maxHookUICacheEntries), entries: make(map[hookNoticeKey]*list.Element), order: list.New()}
}

func (c *hookUICache) markOnce(key hookNoticeKey) bool {
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.entries == nil {
		c.entries = make(map[hookNoticeKey]*list.Element)
	}
	if c.order == nil {
		c.order = list.New()
	}
	if elem, ok := c.entries[key]; ok {
		c.order.MoveToFront(elem)
		return false
	}
	for limit := cmp.Or(c.maxEntries, maxHookUICacheEntries); c.order.Len() >= limit; {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		c.order.Remove(oldest)
		if oldKey, ok := oldest.Value.(hookNoticeKey); ok {
			delete(c.entries, oldKey)
		}
	}
	c.entries[key] = c.order.PushFront(key)
	return true
}

func (s *Server) hookNoticeCache() *hookUICache {
	s.hookUIOnce.Do(func() { s.hookUICache = newHookUICache(maxHookUICacheEntries) })
	return s.hookUICache
}

func buildHookInjectSteps(modelMsg string, uiSteps []hookInjectedStep) []hookInjectedStep {
	if modelMsg == "" && len(uiSteps) == 0 {
		return nil
	}
	steps := make([]hookInjectedStep, 0, len(uiSteps)+1)
	if modelMsg != "" {
		steps = append(steps, hookInjectedStep{SystemMessage: &hookSystemMessage{SystemMessage: modelMsg}})
	}
	return append(steps, uiSteps...)
}

func (s *Server) buildPreInvocationUISteps(convID string) []hookInjectedStep {
	convID = strings.TrimSpace(convID)
	if s == nil || s.cfg.Swarms == nil || activeconv.IsSyntheticConvID(convID) {
		return nil
	}
	mems := s.cfg.Swarms.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return nil
	}
	mdStep := func(md string) hookInjectedStep {
		return hookInjectedStep{SystemMessage: &hookSystemMessage{Metadata: map[string]string{"user_markdown": md}}}
	}
	nativeBoard := true // Legacy Antigravity clients predate driver metadata.
	if driver, ok := s.cfg.LS.(interface{ DriverMeta() harness.Meta }); ok {
		nativeBoard = driver.DriverMeta().Capabilities.SupportsAuxPane
	}
	cache, seen := s.hookNoticeCache(), make(map[string]bool, len(mems))
	var steps []hookInjectedStep
	attentionEmitted := 0
	for i, cm := range mems {
		if i >= maxHookUIScanSwarms || seen[cm.SwarmID] {
			continue
		}
		seen[cm.SwarmID] = true
		snap, ok := s.cfg.Swarms.GetSwarm(cm.SwarmID)
		if !ok || !isActivelyInvolvedSwarmMember(snap, cm.MemberName, convID) {
			continue
		}
		if cache.markOnce(hookNoticeKey{convID: convID, kind: hookNoticeSwarmPill, entityID: snap.SwarmID}) {
			steps = append(steps, mdStep(formatSwarmBoardPill(snap.SwarmID, snap.Title, nativeBoard)))
		}
		for _, ev := range snap.Attention {
			if attentionEmitted >= maxHookUIAttentionCards {
				break
			}
			eid := snap.SwarmID + ":" + firstNonEmpty(ev.ID, fmt.Sprintf("%s:%s:%s", strings.TrimSpace(ev.Kind), strings.TrimSpace(ev.MemberName), strings.TrimSpace(ev.Summary)))
			eid += ":" + ev.Revision
			if ev.Pending && ev.DecisionState == "" && swarm.IsEscalatableAttentionKind(ev.Kind) && cache.markOnce(hookNoticeKey{convID: convID, kind: hookNoticeAttention, entityID: eid}) {
				steps = append(steps, mdStep(formatAttentionBanner(snap.SwarmID, ev, nativeBoard)))
				attentionEmitted++
			}
		}
	}
	return steps
}

func isActivelyInvolvedSwarmMember(snap *swarm.SwarmSnapshot, memberName, convID string) bool {
	if snap == nil || snap.Status != swarm.SwarmStatusActive {
		return false
	}
	m := snap.Members[memberName]
	for _, cand := range snap.Members {
		if m == nil && cand != nil && cand.ConversationID == convID {
			m = cand
			break
		}
	}
	if m == nil || m.State == swarm.MemberStateKilled {
		return false
	}
	if m.Role == swarm.RoleCoordinator || (convID != "" && snap.CoordinatorConvID == convID) || m.State == swarm.MemberStateWorking {
		return true
	}
	for _, t := range snap.Tasks {
		inReview := t != nil && (t.Status == swarm.TaskStatusReported || t.Status == swarm.TaskStatusReviewed)
		if t != nil && ((t.Assignee == m.Name && (t.Status == swarm.TaskStatusActive || inReview)) || (inReview && slices.Contains(t.RequiredWitnesses, m.Name))) {
			return true
		}
	}
	for _, ac := range snap.Accords {
		if ac != nil && strings.EqualFold(string(ac.Phase), "open") && slices.Contains(ac.Voters, m.Name) {
			return true
		}
	}
	return false
}

func swarmAuxLink(swarmID string) string {
	if trimmed := strings.TrimSpace(swarmID); trimmed != "" {
		return nectereBoardAuxURI + "&swarm=" + url.QueryEscape(trimmed)
	}
	return nectereBoardAuxURI
}

func hookBoardAction(swarmID, label string, native bool) string {
	if native {
		return "[" + label + "](" + swarmAuxLink(swarmID) + ")"
	}
	return "Select Open on the Nectere card"
}

func formatSwarmBoardPill(swarmID, title string, native bool) string {
	cleanTitle := strings.ReplaceAll(firstNonEmpty(sanitizeInlineSummary(title, maxHookUITitleRunes), "Nexum Swarm"), "`", "'")
	cleanID := strings.ReplaceAll(sanitizeInlineSummary(swarmID, 64), "`", "'")
	return fmt.Sprintf("> **%s** · Swarm `%s` (`%s`)", hookBoardAction(swarmID, "Open Nectere Board", native), cleanTitle, cleanID)
}

func formatAttentionBanner(swarmID string, ev swarm.AttentionEvent, native bool) string {
	summary := sanitizeInlineSummary(ev.Summary, maxHookUISummaryRunes)
	if summary == "" {
		kind, member := sanitizeInlineSummary(ev.Kind, 48), sanitizeInlineSummary(ev.MemberName, 40)
		summary = cmp.Or(kind, "Human review requested")
		if kind != "" && member != "" {
			summary = fmt.Sprintf("%s (@%s)", kind, member)
		}
	}
	return fmt.Sprintf("> **Nectere Action Needed:** %s · %s", summary, hookBoardAction(swarmID, "Inspect in Nectere", native))
}

func sanitizeInlineSummary(raw string, maxRunes int) string {
	cleaned := strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, raw)
	collapsed := strings.Join(strings.Fields(cleaned), " ")
	if runes := []rune(collapsed); maxRunes > 0 && len(runes) > maxRunes {
		if maxRunes <= 3 {
			return string(runes[:maxRunes])
		}
		return string(runes[:maxRunes-3]) + "..."
	}
	return collapsed
}
