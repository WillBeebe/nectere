package server

import (
	"container/list"
	"fmt"
	"net/url"
	"strings"
	"sync"

	"github.com/WillBeebe/nectere/internal/activeconv"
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

// hookSystemMessage matches exa.hooks_pb.HookSystemMessage in protojson camelCase.
// SystemMessage is intentionally non-omitempty so an empty string ("") is
// marshaled explicitly, injecting 0 model tokens while displaying metadata.user_markdown.
type hookSystemMessage struct {
	SystemMessage string            `json:"systemMessage"`
	Metadata      map[string]string `json:"metadata,omitempty"`
}

// hookInjectedStep matches exa.hooks_pb.HookInjectedStep in protojson camelCase.
type hookInjectedStep struct {
	SystemMessage *hookSystemMessage `json:"systemMessage,omitempty"`
}

type hookNoticeKind string

const (
	hookNoticeSwarmPill hookNoticeKind = "swarm_pill"
	hookNoticeAttention hookNoticeKind = "attention"
)

type hookNoticeKey struct {
	convID   string
	kind     hookNoticeKind
	entityID string
}

// hookUICache tracks already-emitted UI-only hook notices in a bounded,
// thread-safe LRU so each notice is surfaced at most once per (conversationId, kind, entityID).
type hookUICache struct {
	mu         sync.Mutex
	maxEntries int
	entries    map[hookNoticeKey]*list.Element
	order      *list.List
}

func newHookUICache(maxEntries int) *hookUICache {
	if maxEntries <= 0 {
		maxEntries = maxHookUICacheEntries
	}
	return &hookUICache{
		maxEntries: maxEntries,
		entries:    make(map[hookNoticeKey]*list.Element),
		order:      list.New(),
	}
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
	maxEntries := c.maxEntries
	if maxEntries <= 0 {
		maxEntries = maxHookUICacheEntries
	}
	if elem, ok := c.entries[key]; ok {
		c.order.MoveToFront(elem)
		return false
	}
	for c.order.Len() >= maxEntries {
		oldest := c.order.Back()
		if oldest == nil {
			break
		}
		c.order.Remove(oldest)
		if oldKey, ok := oldest.Value.(hookNoticeKey); ok {
			delete(c.entries, oldKey)
		}
	}
	elem := c.order.PushFront(key)
	c.entries[key] = elem
	return true
}

func (s *Server) hookNoticeCache() *hookUICache {
	s.hookUIOnce.Do(func() {
		s.hookUICache = newHookUICache(maxHookUICacheEntries)
	})
	return s.hookUICache
}

func newModelSystemMessageStep(msg string) hookInjectedStep {
	return hookInjectedStep{
		SystemMessage: &hookSystemMessage{
			SystemMessage: msg,
		},
	}
}

func newUserMarkdownStep(markdown string) hookInjectedStep {
	return hookInjectedStep{
		SystemMessage: &hookSystemMessage{
			SystemMessage: "",
			Metadata: map[string]string{
				"user_markdown": markdown,
			},
		},
	}
}

func buildHookInjectSteps(modelMsg string, uiSteps []hookInjectedStep) []hookInjectedStep {
	if modelMsg == "" && len(uiSteps) == 0 {
		return nil
	}
	total := len(uiSteps)
	if modelMsg != "" {
		total++
	}
	steps := make([]hookInjectedStep, 0, total)
	if modelMsg != "" {
		steps = append(steps, newModelSystemMessageStep(modelMsg))
	}
	steps = append(steps, uiSteps...)
	return steps
}

// buildPreInvocationUISteps builds deduplicated, zero-model-token UI-only cards
// (once-per-swarm AuxPane pill + once-per-event critical Attention deep link) for
// conversations actively enrolled in a live Nexum Swarm. Solo, synthetic, killed,
// and terminal-swarm conversations receive nil.
func (s *Server) buildPreInvocationUISteps(convID string) []hookInjectedStep {
	if s == nil || s.cfg.Swarms == nil {
		return nil
	}
	convID = strings.TrimSpace(convID)
	if activeconv.IsSyntheticConvID(convID) {
		return nil
	}
	mems := s.cfg.Swarms.MembershipsForConversation(convID)
	if len(mems) == 0 {
		return nil
	}

	cache := s.hookNoticeCache()
	seenSwarms := make(map[string]bool, len(mems))
	var steps []hookInjectedStep
	attentionEmitted := 0

	for i, cm := range mems {
		if i >= maxHookUIScanSwarms {
			break
		}
		if seenSwarms[cm.SwarmID] {
			continue
		}
		seenSwarms[cm.SwarmID] = true

		snap, ok := s.cfg.Swarms.GetSwarm(cm.SwarmID)
		if !ok || snap == nil || snap.Status != swarm.SwarmStatusActive {
			continue
		}
		if !isActivelyInvolvedSwarmMember(snap, cm.MemberName, convID) {
			continue
		}

		if cache.markOnce(hookNoticeKey{
			convID:   convID,
			kind:     hookNoticeSwarmPill,
			entityID: snap.SwarmID,
		}) {
			steps = append(steps, newUserMarkdownStep(formatSwarmBoardPill(snap.SwarmID, snap.Title)))
		}

		for _, ev := range snap.Attention {
			if attentionEmitted >= maxHookUIAttentionCards {
				break
			}
			if !ev.Pending || !swarm.IsEscalatableAttentionKind(ev.Kind) {
				continue
			}
			entityID := snap.SwarmID + ":" + attentionEntityID(ev)
			if cache.markOnce(hookNoticeKey{
				convID:   convID,
				kind:     hookNoticeAttention,
				entityID: entityID,
			}) {
				steps = append(steps, newUserMarkdownStep(formatAttentionBanner(snap.SwarmID, ev)))
				attentionEmitted++
			}
		}
	}

	return steps
}

// isActivelyInvolvedSwarmMember reports whether convID either started the swarm
// (coordinator) or is a live non-killed member actively involved in an in-flight
// turn, task lease, witness review, or open Accord ballot. Idle/parked members
// with no active assignment and unrelated workspace conversations return false.
func isActivelyInvolvedSwarmMember(snap *swarm.SwarmSnapshot, memberName, convID string) bool {
	if snap == nil || snap.Status != swarm.SwarmStatusActive {
		return false
	}
	m := snap.Members[memberName]
	if m == nil {
		for _, cand := range snap.Members {
			if cand != nil && cand.ConversationID == convID {
				m = cand
				break
			}
		}
	}
	if m == nil || m.State == swarm.MemberStateKilled {
		return false
	}
	// 1. Conversation that started the swarm (@coordinator).
	if m.Role == swarm.RoleCoordinator || (convID != "" && snap.CoordinatorConvID == convID) {
		return true
	}
	// 2. Actively working right now.
	if m.State == swarm.MemberStateWorking {
		return true
	}
	// 3. Assigned to an active/in-review task OR required witness on a currently reported/reviewed task.
	for _, t := range snap.Tasks {
		if t == nil {
			continue
		}
		if t.Assignee == m.Name && (t.Status == swarm.TaskStatusActive || t.Status == swarm.TaskStatusReported || t.Status == swarm.TaskStatusReviewed) {
			return true
		}
		if t.Status == swarm.TaskStatusReported || t.Status == swarm.TaskStatusReviewed {
			for _, w := range t.RequiredWitnesses {
				if w == m.Name {
					return true
				}
			}
		}
	}
	// 4. Eligible voter on an open Accord.
	for _, ac := range snap.Accords {
		if ac == nil || !strings.EqualFold(string(ac.Phase), "open") {
			continue
		}
		for _, v := range ac.Voters {
			if v == m.Name {
				return true
			}
		}
	}
	return false
}

func attentionEntityID(ev swarm.AttentionEvent) string {
	if id := strings.TrimSpace(ev.ID); id != "" {
		return id
	}
	return fmt.Sprintf("%s:%s:%s",
		strings.TrimSpace(ev.Kind),
		strings.TrimSpace(ev.MemberName),
		strings.TrimSpace(ev.Summary),
	)
}

func formatSwarmBoardPill(swarmID, title string) string {
	cleanTitle := sanitizeInlineCode(title, maxHookUITitleRunes)
	if cleanTitle == "" {
		cleanTitle = "Nexum Swarm"
	}
	cleanID := sanitizeInlineCode(swarmID, 64)
	return fmt.Sprintf("> **[Open Nectere Board](%s)** · Swarm `%s` (`%s`)", nectereBoardAuxURI, cleanTitle, cleanID)
}

func formatAttentionBanner(swarmID string, ev swarm.AttentionEvent) string {
	summary := sanitizeInlineSummary(ev.Summary, maxHookUISummaryRunes)
	if summary == "" {
		kind := sanitizeInlineSummary(ev.Kind, 48)
		member := sanitizeInlineSummary(ev.MemberName, 40)
		switch {
		case kind != "" && member != "":
			summary = fmt.Sprintf("%s (@%s)", kind, member)
		case kind != "":
			summary = kind
		default:
			summary = "Human review requested"
		}
	}
	deepLink := fmt.Sprintf("%s&swarm=%s", nectereBoardAuxURI, url.QueryEscape(strings.TrimSpace(swarmID)))
	return fmt.Sprintf("> **Nectere Action Needed:** %s · [Inspect in Nectere](%s)", summary, deepLink)
}

func sanitizeInlineCode(raw string, maxRunes int) string {
	clean := sanitizeInlineSummary(raw, maxRunes)
	return strings.ReplaceAll(clean, "`", "'")
}

func sanitizeInlineSummary(raw string, maxRunes int) string {
	var b strings.Builder
	for _, r := range raw {
		if r < 0x20 || r == 0x7f {
			b.WriteByte(' ')
			continue
		}
		b.WriteRune(r)
	}
	collapsed := strings.Join(strings.Fields(b.String()), " ")
	if maxRunes <= 0 {
		return collapsed
	}
	runes := []rune(collapsed)
	if len(runes) <= maxRunes {
		return collapsed
	}
	if maxRunes <= 3 {
		return string(runes[:maxRunes])
	}
	return string(runes[:maxRunes-3]) + "..."
}
