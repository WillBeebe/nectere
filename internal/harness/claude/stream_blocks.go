package claude

import (
	"fmt"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/harness"
)

type streamedMsgState struct {
	itemID           string
	buf              strings.Builder
	consolidatedText string
}

func handleAssistantEvent(
	st *sessionState,
	turnGen uint64,
	ev TurnEvent,
	nowStr string,
	streamedByMsgID map[string]*streamedMsgState,
	activeAnon **streamedMsgState,
	lastSegmentText *string,
) bool {
	return handleStreamableBlock(
		st,
		turnGen,
		"asst",
		"assistant",
		"assistant",
		ev,
		nowStr,
		streamedByMsgID,
		activeAnon,
		lastSegmentText,
	)
}

func handleStreamableBlock(
	st *sessionState,
	turnGen uint64,
	idPrefix string,
	role string,
	kind string,
	ev TurnEvent,
	nowStr string,
	byMsgID map[string]*streamedMsgState,
	activeAnon **streamedMsgState,
	lastSegmentText *string,
) bool {
	isAssistant := kind != "thinking"

	if ev.IsDelta {
		if ev.Text == "" {
			return false
		}
		var sm *streamedMsgState
		if ev.ItemID != "" {
			sm = byMsgID[ev.ItemID]
			if sm == nil {
				itemID := ev.ItemID
				if !isAssistant {
					itemID = ev.ItemID + ":think"
				}
				if _, exists := st.itemIndex[itemID]; exists {
					itemID = fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
				}
				sm = &streamedMsgState{itemID: itemID}
				byMsgID[ev.ItemID] = sm
			}
		} else {
			if *activeAnon == nil {
				*activeAnon = &streamedMsgState{
					itemID: fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1),
				}
			}
			sm = *activeAnon
		}
		sm.buf.WriteString(ev.Text)
		if lastSegmentText != nil {
			*lastSegmentText = sm.buf.String()
		}
		st.appendItemDelta(sm.itemID, role, kind, ev.Text)
		return true
	}

	trimmedEv := strings.TrimSpace(ev.Text)

	// 1. Keyed consolidated event matching an earlier streamed message_start/delta.
	if ev.ItemID != "" {
		if sm := byMsgID[ev.ItemID]; sm != nil {
			if idx, ok := st.itemIndex[sm.itemID]; ok && idx >= 0 && idx < len(st.items) {
				trimmedBuf := strings.TrimSpace(sm.buf.String())
				if trimmedEv == trimmedBuf || trimmedEv == "" ||
					(sm.consolidatedText != "" && trimmedEv == strings.TrimSpace(sm.consolidatedText)) {
					st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
					if isAssistant && lastSegmentText != nil {
						*lastSegmentText = st.items[idx].Text
					}
				} else if strings.HasPrefix(ev.Text, sm.buf.String()) {
					st.items[idx].Text = ev.Text
					st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
					if isAssistant {
						st.lastReply = ev.Text
						if lastSegmentText != nil {
							*lastSegmentText = ev.Text
						}
					}
					sm.buf.Reset()
					sm.buf.WriteString(ev.Text)
				} else {
					st.items[idx].Status = "completed"
					newID := fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
					st.upsertItem(harness.TranscriptItem{
						ID:        newID,
						Role:      role,
						Kind:      kind,
						Text:      ev.Text,
						Status:    firstNonEmpty(ev.Status, "completed"),
						Timestamp: nowStr,
					})
					if isAssistant && ev.Text != "" {
						st.lastReply = ev.Text
						if lastSegmentText != nil {
							*lastSegmentText = ev.Text
						}
					}
					sm.consolidatedText = ev.Text
				}
				return true
			}
		}
	}

	// 2. Unkeyed consolidated event matching an active anonymous delta buffer.
	if ev.ItemID == "" && *activeAnon != nil && (*activeAnon).buf.Len() > 0 {
		sm := *activeAnon
		if idx, ok := st.itemIndex[sm.itemID]; ok && idx >= 0 && idx < len(st.items) {
			trimmedBuf := strings.TrimSpace(sm.buf.String())
			if trimmedEv == trimmedBuf || trimmedEv == "" {
				st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
				if isAssistant && lastSegmentText != nil {
					*lastSegmentText = st.items[idx].Text
				}
			} else if strings.HasPrefix(ev.Text, sm.buf.String()) {
				st.items[idx].Text = ev.Text
				st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
				if isAssistant {
					st.lastReply = ev.Text
					if lastSegmentText != nil {
						*lastSegmentText = ev.Text
					}
				}
			} else {
				st.items[idx].Status = "completed"
				newID := fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
				st.upsertItem(harness.TranscriptItem{
					ID:        newID,
					Role:      role,
					Kind:      kind,
					Text:      ev.Text,
					Status:    firstNonEmpty(ev.Status, "completed"),
					Timestamp: nowStr,
				})
				if isAssistant && ev.Text != "" {
					st.lastReply = ev.Text
					if lastSegmentText != nil {
						*lastSegmentText = ev.Text
					}
				}
			}
		}
		*activeAnon = nil
		return true
	}

	if trimmedEv == "" {
		return false
	}
	if lastSegmentText != nil && *lastSegmentText != "" && trimmedEv == strings.TrimSpace(*lastSegmentText) {
		return true
	}

	itemID := firstNonEmpty(ev.ItemID, fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1))
	if !isAssistant && ev.ItemID != "" {
		itemID = ev.ItemID + ":think"
	}
	if idx, exists := st.itemIndex[itemID]; exists && idx >= 0 && idx < len(st.items) {
		if strings.TrimSpace(st.items[idx].Text) == trimmedEv {
			st.items[idx].Status = firstNonEmpty(ev.Status, "completed")
			return true
		}
		itemID = fmt.Sprintf("%s-%d-%d", idPrefix, turnGen, len(st.items)+1)
	}
	st.upsertItem(harness.TranscriptItem{
		ID:        itemID,
		Role:      role,
		Kind:      kind,
		Text:      ev.Text,
		Status:    firstNonEmpty(ev.Status, "completed"),
		Timestamp: nowStr,
	})
	if isAssistant {
		st.lastReply = ev.Text
		if lastSegmentText != nil {
			*lastSegmentText = ev.Text
		}
	}
	return true
}
