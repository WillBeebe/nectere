package opencode

import (
	"bytes"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/harness"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

func parseOpenCodeStreamLine(line []byte) (TurnEvent, bool) {
	var m map[string]any
	if json.Unmarshal(line, &m) != nil || m == nil {
		return TurnEvent{}, false
	}
	typ := strings.ToLower(firstNonEmpty(strVal(m["type"]), strVal(m["event"])))
	if typ == "" {
		return TurnEvent{}, false
	}
	part := jMap(m["part"])
	sid := firstNonEmpty(
		strVal(m["sessionID"]),
		strVal(m["session_id"]),
		strVal(m["sessionId"]),
	)
	if sid == "" && part != nil {
		sid = firstNonEmpty(strVal(part["sessionID"]), strVal(part["session_id"]), strVal(part["sessionId"]))
	}
	itemID := firstNonEmpty(strVal(m["item_id"]), strVal(m["itemId"]), strVal(m["id"]), strVal(m["messageID"]))
	if part != nil && itemID == "" {
		itemID = firstNonEmpty(strVal(part["id"]), strVal(part["messageID"]))
	}
	callID := firstNonEmpty(strVal(m["callID"]), strVal(m["call_id"]), strVal(m["callId"]))
	if part != nil && callID == "" {
		callID = firstNonEmpty(strVal(part["callID"]), strVal(part["call_id"]), strVal(part["callId"]))
	}

	ev := TurnEvent{
		Type:      typ,
		Subtype:   strings.ToLower(strVal(m["subtype"])),
		SessionID: sid,
		ItemID:    itemID,
		CallID:    callID,
		Model:     firstNonEmpty(strVal(m["model"]), strVal(m["modelID"])),
		Timestamp: formatTimestampAny(m["timestamp"], m["created_at"]),
	}
	if part != nil && ev.Model == "" {
		ev.Model = firstNonEmpty(strVal(part["model"]), strVal(part["modelID"]))
	}

	switch typ {
	case "step_start", "step-start", "system":
		ev.Type = "system"
		isErr, _ := m["is_error"].(bool)
		if isErr || ev.Subtype == "error" || m["error"] != nil {
			ev.IsError = true
			ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["error_message"]), strVal(m["message"]), strVal(m["text"]))
		}
		return ev, true

	case "text":
		ev.Type = "assistant"
		if part != nil {
			ev.Text = firstNonEmpty(rawStrVal(part["text"]), rawStrVal(part["delta"]))
			if d, ok := part["delta"].(string); ok && d != "" {
				ev.IsDelta = true
			}
			if st := strVal(part["status"]); st != "" {
				ev.Status = st
			}
		}
		if ev.Text == "" {
			ev.Text = extractOpenCodeMessageText(m)
		}
		if d, ok := m["delta"].(bool); ok && d {
			ev.IsDelta = true
		} else if ds, ok := m["delta"].(string); ok && ds != "" {
			ev.IsDelta = true
			if ev.Text == "" {
				ev.Text = ds
			}
		}
		return ev, true

	case "reasoning", "thinking":
		ev.Type = "thinking"
		if part != nil {
			ev.Text = firstNonEmpty(rawStrVal(part["text"]), rawStrVal(part["delta"]))
			if d, ok := part["delta"].(string); ok && d != "" {
				ev.IsDelta = true
			}
		}
		if ev.Text == "" {
			ev.Text = firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["delta"]))
			if _, ok := m["delta"].(string); ok && strVal(m["delta"]) != "" {
				ev.IsDelta = true
			}
		}
		return ev, true

	case "assistant":
		if deltaFlag, ok := m["delta"].(bool); ok {
			ev.IsDelta = deltaFlag
		} else if ds, ok := m["delta"].(string); ok && ds != "" {
			ev.IsDelta = true
		} else if ev.Subtype == "delta" {
			ev.IsDelta = true
		}
		if msgMap := jMap(m["message"]); msgMap != nil && ev.ItemID == "" {
			ev.ItemID = firstNonEmpty(strVal(msgMap["id"]), strVal(msgMap["model_call_id"]))
		}
		ev.Text = extractOpenCodeMessageText(m)
		if ev.Text == "" {
			if ds, ok := m["delta"].(string); ok {
				ev.Text = ds
			}
		}
		if ev.Subtype == "completed" {
			ev.Status = "completed"
		}
		return ev, true

	case "user":
		ev.Text = extractOpenCodeMessageText(m)
		return ev, true

	case "tool_use", "tool_call", "tool_result", "tool":
		ev.Type = "tool_call"
		var toolErr string
		if part != nil {
			ev.ToolName, ev.Status, ev.Text = extractOpenCodeToolPart(part)
			if stMap := jMap(part["state"]); stMap != nil {
				toolErr = firstNonEmpty(extractErrorMsg(stMap["error"]), strVal(stMap["error"]))
			}
			if toolErr == "" {
				toolErr = extractErrorMsg(part["error"])
			}
		} else {
			tc := jMap(m["tool_call"])
			if tc == nil {
				tc = jMap(m["toolCall"])
			}
			if tc != nil {
				ev.ToolName, ev.Status, ev.Text = extractOpenCodeToolPart(tc)
				if stMap := jMap(tc["state"]); stMap != nil {
					toolErr = firstNonEmpty(extractErrorMsg(stMap["error"]), strVal(stMap["error"]))
				}
				if toolErr == "" {
					toolErr = extractErrorMsg(tc["error"])
				}
			} else {
				ev.ToolName = firstNonEmpty(strVal(m["tool"]), strVal(m["tool_name"]), strVal(m["name"]), "tool")
				ev.Status = firstNonEmpty(strVal(m["status"]), ev.Subtype)
				ev.Text = firstNonEmpty(strVal(m["output"]), strVal(m["text"]))
			}
		}
		if isErr, _ := m["is_error"].(bool); isErr || toolErr != "" || isToolErrorStatus(ev.Status) || m["error"] != nil {
			ev.IsError = true
			ev.ErrorMessage = firstNonEmpty(toolErr, extractErrorMsg(m["error"]), strVal(m["error_message"]), ev.Status)
		}
		return ev, true

	case "step_finish", "step-finish":
		ev.Type = "step_finish"
		if part != nil {
			ev.Subtype = firstNonEmpty(strVal(part["reason"]), ev.Subtype)
			if tokMap := jMap(part["tokens"]); tokMap != nil {
				u := parseOpenCodeUsage(tokMap)
				ev.Usage = &u
			}
		}
		if ev.Usage == nil {
			if uMap := firstMap(m["usage"], m["tokens"]); uMap != nil {
				u := parseOpenCodeUsage(uMap)
				ev.Usage = &u
			}
		}
		return ev, true

	case "result":
		isErr, _ := m["is_error"].(bool)
		ev.IsError = isErr || ev.Subtype == "error"
		ev.Text = firstNonEmpty(rawStrVal(m["result"]), rawStrVal(m["text"]), rawStrVal(m["message"]))
		if ev.IsError {
			ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["error_message"]), ev.Text)
		}
		if uMap := firstMap(m["usage"], m["tokens"]); uMap != nil {
			u := parseOpenCodeUsage(uMap)
			ev.Usage = &u
		}
		return ev, true

	case "error":
		ev.IsError = true
		ev.ErrorMessage = firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["message"]), strVal(m["text"]), "opencode error")
		return ev, true

	default:
		ev.Text = firstNonEmpty(strVal(m["text"]), strVal(m["message"]))
		return ev, true
	}
}

func extractOpenCodeToolPart(p map[string]any) (toolName, status, text string) {
	toolName = firstNonEmpty(strVal(p["tool"]), strVal(p["name"]), strVal(p["toolName"]), strVal(p["tool_name"]))
	if stMap := jMap(p["state"]); stMap != nil {
		status = strVal(stMap["status"])
		text = firstNonEmpty(strVal(stMap["output"]), strVal(stMap["error"]), strVal(stMap["title"]))
		if text == "" {
			if inp := jMap(stMap["input"]); inp != nil {
				text = firstNonEmpty(strVal(inp["command"]), strVal(inp["filePath"]), strVal(inp["path"]), strVal(inp["pattern"]))
			}
		}
	}
	if status == "" {
		status = strVal(p["status"])
	}
	if text == "" {
		text = firstNonEmpty(strVal(p["output"]), strVal(p["text"]))
	}
	if toolName == "" {
		toolName = "tool"
	}
	return toolName, status, text
}

func extractOpenCodeMessageText(m map[string]any) string {
	if s, ok := m["text"].(string); ok && s != "" {
		return s
	}
	if msgMap := jMap(m["message"]); msgMap != nil {
		if s, ok := msgMap["text"].(string); ok && s != "" {
			return s
		}
		if s, ok := msgMap["content"].(string); ok && s != "" {
			return s
		}
		if arr, ok := msgMap["content"].([]any); ok {
			return joinContentParts(arr)
		}
	}
	if s, ok := m["content"].(string); ok && s != "" {
		return s
	}
	if arr, ok := m["content"].([]any); ok {
		return joinContentParts(arr)
	}
	return ""
}

func joinContentParts(parts []any) string {
	var b strings.Builder
	for _, el := range parts {
		if pm := jMap(el); pm != nil {
			if t, ok := pm["text"].(string); ok && t != "" {
				b.WriteString(t)
			} else if t, ok := pm["message"].(string); ok && t != "" {
				b.WriteString(t)
			}
		}
	}
	return b.String()
}

func extractErrorMsg(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		var statusCode int64
		if data := jMap(x["data"]); data != nil {
			statusCode = int64Val(data, "statusCode", "status_code", "status")
			if msg := firstNonEmpty(strVal(data["message"]), strVal(data["error"]), strVal(data["detail"])); msg != "" {
				if statusCode == http.StatusTooManyRequests && !isRateLimitText(msg) {
					return fmt.Sprintf("HTTP 429: %s", msg)
				}
				return msg
			}
		}
		if statusCode == 0 {
			statusCode = int64Val(x, "statusCode", "status_code", "status")
		}
		msg := firstNonEmpty(strVal(x["message"]), strVal(x["error"]), strVal(x["detail"]), strVal(x["name"]))
		if statusCode == http.StatusTooManyRequests {
			if msg == "" {
				return "HTTP 429 rate limited"
			}
			if !isRateLimitText(msg) {
				return fmt.Sprintf("HTTP 429: %s", msg)
			}
		}
		return msg
	default:
		return ""
	}
}

func parseOpenCodeUsage(m map[string]any) lsclient.TokenUsage {
	u := lsclient.TokenUsage{
		InputTokens:      int64Val(m, "input", "inputTokens", "input_tokens", "prompt_tokens"),
		CacheReadTokens:  int64Val(m, "cacheReadTokens", "cache_read_tokens", "cachedInputTokens", "cached_input_tokens"),
		CacheWriteTokens: int64Val(m, "cacheWriteTokens", "cache_write_tokens"),
		OutputTokens:     int64Val(m, "output", "outputTokens", "output_tokens", "completion_tokens"),
		ThinkingTokens:   int64Val(m, "reasoning", "thinkingTokens", "thinking_tokens", "reasoningTokens", "reasoning_tokens"),
		ModelCalls:       max(int(int64Val(m, "modelCalls", "model_calls")), 1),
	}
	if cache := jMap(m["cache"]); cache != nil {
		if u.CacheReadTokens == 0 {
			u.CacheReadTokens = int64Val(cache, "read", "cacheRead", "cache_read")
		}
		if u.CacheWriteTokens == 0 {
			u.CacheWriteTokens = int64Val(cache, "write", "cacheWrite", "cache_write")
		}
	}
	return u
}

func parseOpenCodeExport(raw []byte) []harness.TranscriptItem {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil
	}
	if trimmed[0] == '{' {
		var doc struct {
			Items    []harness.TranscriptItem `json:"items"`
			Messages []struct {
				ID      string          `json:"id"`
				Role    string          `json:"role"`
				Text    string          `json:"text"`
				Content json.RawMessage `json:"content"`
				Info    struct {
					ID   string `json:"id"`
					Role string `json:"role"`
					Time struct {
						Created any `json:"created"`
					} `json:"time"`
				} `json:"info"`
				Parts []map[string]any `json:"parts"`
			} `json:"messages"`
		}
		if json.Unmarshal(trimmed, &doc) == nil {
			if len(doc.Items) > 0 {
				return doc.Items
			}
			if len(doc.Messages) > 0 {
				var items []harness.TranscriptItem
				for i, msg := range doc.Messages {
					msgID := firstNonEmpty(msg.Info.ID, msg.ID, fmt.Sprintf("msg-%d", i+1))
					role := firstNonEmpty(msg.Info.Role, msg.Role, "assistant")
					ts := formatTimestampAny(msg.Info.Time.Created)
					if len(msg.Parts) == 0 {
						txt := strings.TrimSpace(msg.Text)
						if txt == "" && len(bytes.TrimSpace(msg.Content)) > 0 {
							var strContent string
							if json.Unmarshal(msg.Content, &strContent) == nil {
								txt = strings.TrimSpace(strContent)
							} else {
								var arrContent []any
								if json.Unmarshal(msg.Content, &arrContent) == nil {
									txt = strings.TrimSpace(joinContentParts(arrContent))
								}
							}
						}
						if txt != "" {
							items = append(items, harness.TranscriptItem{
								ID:        msgID,
								Role:      role,
								Kind:      role,
								Text:      txt,
								Status:    "completed",
								Timestamp: ts,
							})
						}
						continue
					}
					for j, part := range msg.Parts {
						ptyp := strings.ToLower(strVal(part["type"]))
						pid := firstNonEmpty(strVal(part["id"]), fmt.Sprintf("%s-p%d", msgID, j+1))
						switch ptyp {
						case "tool", "tool_call", "tool_use":
							tName, tStatus, tText := extractOpenCodeToolPart(part)
							items = append(items, harness.TranscriptItem{
								ID:        firstNonEmpty(strVal(part["callID"]), pid),
								Role:      "tool",
								Kind:      "tool_call",
								ToolName:  tName,
								Text:      tText,
								Status:    firstNonEmpty(tStatus, "completed"),
								Timestamp: ts,
							})
						case "reasoning", "thinking":
							if txt := strings.TrimSpace(rawStrVal(part["text"])); txt != "" {
								items = append(items, harness.TranscriptItem{
									ID:        pid,
									Role:      "assistant",
									Kind:      "thinking",
									Text:      txt,
									Status:    "completed",
									Timestamp: ts,
								})
							}
						case "text", "":
							if txt := strings.TrimSpace(rawStrVal(part["text"])); txt != "" {
								items = append(items, harness.TranscriptItem{
									ID:        pid,
									Role:      role,
									Kind:      role,
									Text:      txt,
									Status:    "completed",
									Timestamp: ts,
								})
							}
						}
					}
				}
				return items
			}
		}
	}
	return harness.ParseTranscriptJSONL(trimmed)
}

func formatTimestampAny(vals ...any) string {
	for _, v := range vals {
		switch x := v.(type) {
		case string:
			if t := strings.TrimSpace(x); t != "" {
				return t
			}
		case float64:
			if x > 0 {
				if x > 1e12 {
					return time.UnixMilli(int64(x)).UTC().Format(time.RFC3339)
				}
				return time.Unix(int64(x), 0).UTC().Format(time.RFC3339)
			}
		case int64:
			if x > 0 {
				if x > 1e12 {
					return time.UnixMilli(x).UTC().Format(time.RFC3339)
				}
				return time.Unix(x, 0).UTC().Format(time.RFC3339)
			}
		}
	}
	return ""
}
