package claudebidi

import (
	"encoding/json"
	"fmt"
	"net/http"
	"strconv"
	"strings"
)

type streamToolBlock struct {
	callID      string
	toolName    string
	input       map[string]any
	partialJSON strings.Builder
}

type controlAck struct {
	RequestID string
	Subtype   string
	Error     string
	Response  map[string]any
}

type claudeStreamParser struct {
	currentMsgID string
	currentModel string
	blockTypes   map[int]string
	toolBlocks   map[int]*streamToolBlock
}

func newClaudeStreamParser() *claudeStreamParser {
	return &claudeStreamParser{
		blockTypes: make(map[int]string),
		toolBlocks: make(map[int]*streamToolBlock),
	}
}

func (p *claudeStreamParser) parseLine(line []byte) ([]TurnEvent, *controlAck) {
	var m map[string]any
	if json.Unmarshal(line, &m) != nil || m == nil {
		return nil, nil
	}
	typ := strings.ToLower(firstNonEmpty(strVal(m["type"]), strVal(m["event"])))
	if typ == "" {
		return nil, nil
	}

	if typ == "control_response" {
		return nil, parseControlResponse(m)
	}

	base := TurnEvent{
		Type:           typ,
		Subtype:        strings.ToLower(strVal(m["subtype"])),
		SessionID:      firstNonEmpty(strVal(m["session_id"]), strVal(m["sessionId"])),
		ItemID:         firstNonEmpty(strVal(m["uuid"]), strVal(m["item_id"]), strVal(m["id"])),
		Model:          strVal(m["model"]),
		PermissionMode: firstNonEmpty(strVal(m["permissionMode"]), strVal(m["permission_mode"])),
		TranscriptPath: firstNonEmpty(strVal(m["transcript_path"]), strVal(m["transcriptPath"])),
		Timestamp:      firstNonEmpty(strVal(m["timestamp"]), strVal(m["created_at"])),
	}

	switch typ {
	case "system":
		base.Text = firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["message"]))
		base.MCPServers = parseMCPServerStatuses(m["mcp_servers"])
		for _, srv := range base.MCPServers {
			if strings.EqualFold(srv.Name, "nectere") {
				st := strings.ToLower(strings.TrimSpace(srv.Status))
				if st != "" && st != "connected" && st != "ok" && st != "ready" {
					base.FailedMCPServer = srv.Name
					base.Status = st
					base.IsError = true
					base.ErrorMessage = fmt.Sprintf("claude: mcp_server %q failed (status=%s)", srv.Name, st)
				}
				break
			}
		}
		return []TurnEvent{base}, nil

	case "control_request":
		req := jMap(m["request"])
		reqID := firstNonEmpty(strVal(m["request_id"]), strVal(m["requestId"]))
		sub := strings.ToLower(firstNonEmpty(strVal(req["subtype"]), base.Subtype))
		var rawInput map[string]any
		if req != nil {
			rawInput = cloneAnyMap(jMap(req["input"]))
		}
		ev := TurnEvent{
			Type:                  "control_request",
			Subtype:               sub,
			SessionID:             base.SessionID,
			RequestID:             reqID,
			ToolName:              firstNonEmpty(strVal(req["tool_name"]), strVal(req["toolName"])),
			CallID:                firstNonEmpty(strVal(req["tool_use_id"]), strVal(req["toolUseID"]), strVal(req["call_id"])),
			ToolInput:             rawInput,
			PermissionSuggestions: cloneAnySlice(anySlice(req["permission_suggestions"])),
			BlockedPath:           firstNonEmpty(strVal(req["blocked_path"]), strVal(req["blockedPath"])),
			DecisionReason:        firstNonEmpty(strVal(req["decision_reason"]), strVal(req["decisionReason"])),
			Text:                  summarizeToolInput(rawInput),
			Timestamp:             base.Timestamp,
		}
		return []TurnEvent{ev}, nil

	case "stream_event":
		return p.parseStreamEvent(m, base), nil

	case "assistant":
		return p.parseAssistantLine(m, base), nil

	case "user":
		return parseUserLine(m, base), nil

	case "rate_limit_event":
		return parseRateLimitEvent(m, base), nil

	case "result":
		isErr, _ := m["is_error"].(bool)
		base.IsError = isErr || strings.HasPrefix(base.Subtype, "error")
		base.Text = firstNonEmpty(rawStrVal(m["result"]), rawStrVal(m["text"]), rawStrVal(m["message"]))
		base.TotalCostUSD = floatVal(m, "total_cost_usd", "totalCostUsd")
		base.DurationMS = int64Val(m, "duration_ms", "durationMs")
		base.NumTurns = int(int64Val(m, "num_turns", "numTurns"))
		if base.IsError {
			errMsg := firstNonEmpty(
				extractErrorMsg(m["error"]),
				firstStringInSlice(m["errors"]),
				strVal(m["error_message"]),
				base.Text,
				"claude turn failed",
			)
			base.ErrorMessage = errMsg
			if isRateLimitText(errMsg) {
				base.IsRateLimit = true
			}
		}
		if usageMap := jMap(m["usage"]); usageMap != nil {
			u := parseClaudeUsage(usageMap)
			if base.NumTurns > 0 {
				u.ModelCalls = base.NumTurns
			}
			base.Usage = &u
		} else if modelUsage := jMap(m["modelUsage"]); len(modelUsage) > 0 {
			u := parseClaudeModelUsage(modelUsage)
			if base.NumTurns > 0 {
				u.ModelCalls = base.NumTurns
			}
			base.Usage = &u
		}
		return []TurnEvent{base}, nil

	case "error":
		base.IsError = true
		errMsg := firstNonEmpty(extractErrorMsg(m["error"]), strVal(m["message"]), strVal(m["text"]), "claude error")
		base.ErrorMessage = errMsg
		base.IsRateLimit = isRateLimitErrorPayload(m["error"], errMsg)
		return []TurnEvent{base}, nil

	default:
		base.Text = firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["message"]))
		return []TurnEvent{base}, nil
	}
}

func parseControlResponse(m map[string]any) *controlAck {
	respMap := jMap(m["response"])
	if respMap == nil {
		reqID := firstNonEmpty(strVal(m["request_id"]), strVal(m["requestId"]))
		if reqID == "" {
			return nil
		}
		return &controlAck{
			RequestID: reqID,
			Subtype:   strings.ToLower(strVal(m["subtype"])),
			Error:     extractErrorMsg(m["error"]),
		}
	}
	return &controlAck{
		RequestID: firstNonEmpty(strVal(respMap["request_id"]), strVal(respMap["requestId"]), strVal(m["request_id"])),
		Subtype:   strings.ToLower(firstNonEmpty(strVal(respMap["subtype"]), strVal(m["subtype"]))),
		Error:     firstNonEmpty(extractErrorMsg(respMap["error"]), strVal(respMap["error_message"])),
		Response:  cloneAnyMap(jMap(respMap["response"])),
	}
}

func parseMCPServerStatuses(raw any) []MCPServerStatus {
	arr, ok := raw.([]any)
	if !ok || len(arr) == 0 {
		return nil
	}
	out := make([]MCPServerStatus, 0, len(arr))
	for _, el := range arr {
		srv := jMap(el)
		if srv == nil {
			continue
		}
		name := strVal(srv["name"])
		if name == "" {
			continue
		}
		out = append(out, MCPServerStatus{
			Name:   name,
			Status: strVal(srv["status"]),
			Error:  firstNonEmpty(strVal(srv["error"]), extractErrorMsg(srv["error"])),
		})
	}
	return out
}

func (p *claudeStreamParser) parseStreamEvent(root map[string]any, base TurnEvent) []TurnEvent {
	evMap := jMap(root["event"])
	if evMap == nil {
		return nil
	}
	evType := strings.ToLower(strVal(evMap["type"]))
	switch evType {
	case "message_start":
		if msg := jMap(evMap["message"]); msg != nil {
			if id := strVal(msg["id"]); id != "" {
				p.currentMsgID = id
			}
			if mdl := strVal(msg["model"]); mdl != "" {
				p.currentModel = mdl
			}
		}
		clear(p.blockTypes)
		clear(p.toolBlocks)
		return nil

	case "content_block_start":
		idx := int(int64Val(evMap, "index"))
		cb := jMap(evMap["content_block"])
		if cb == nil {
			return nil
		}
		cbType := strings.ToLower(strVal(cb["type"]))
		p.blockTypes[idx] = cbType
		msgID := p.currentMsgID
		switch cbType {
		case "tool_use":
			callID := firstNonEmpty(strVal(cb["id"]), strVal(cb["tool_use_id"]))
			toolName := firstNonEmpty(strVal(cb["name"]), "tool_call")
			inputMap := cloneAnyMap(jMap(cb["input"]))
			p.toolBlocks[idx] = &streamToolBlock{
				callID:   callID,
				toolName: toolName,
				input:    inputMap,
			}
			return []TurnEvent{{
				Type:      "tool_call",
				Subtype:   "started",
				SessionID: base.SessionID,
				ItemID:    msgID,
				CallID:    callID,
				Model:     firstNonEmpty(base.Model, p.currentModel),
				ToolName:  toolName,
				ToolInput: inputMap,
				Text:      summarizeToolInput(inputMap),
				Status:    "inProgress",
				Timestamp: base.Timestamp,
			}}
		case "text":
			if txt := rawStrVal(cb["text"]); txt != "" {
				return []TurnEvent{{
					Type:      "assistant",
					SessionID: base.SessionID,
					ItemID:    msgID,
					Model:     firstNonEmpty(base.Model, p.currentModel),
					Text:      txt,
					IsDelta:   true,
					Timestamp: base.Timestamp,
				}}
			}
		case "thinking":
			if th := rawStrVal(cb["thinking"]); th != "" {
				return []TurnEvent{{
					Type:      "thinking",
					SessionID: base.SessionID,
					ItemID:    msgID,
					Model:     firstNonEmpty(base.Model, p.currentModel),
					Text:      th,
					IsDelta:   true,
					Timestamp: base.Timestamp,
				}}
			}
		}
		return nil

	case "content_block_delta":
		idx := int(int64Val(evMap, "index"))
		delta := jMap(evMap["delta"])
		if delta == nil {
			return nil
		}
		deltaType := strings.ToLower(strVal(delta["type"]))
		msgID := p.currentMsgID
		switch deltaType {
		case "text_delta":
			txt := rawStrVal(delta["text"])
			if txt == "" {
				return nil
			}
			return []TurnEvent{{
				Type:      "assistant",
				SessionID: base.SessionID,
				ItemID:    msgID,
				Model:     firstNonEmpty(base.Model, p.currentModel),
				Text:      txt,
				IsDelta:   true,
				Timestamp: base.Timestamp,
			}}
		case "thinking_delta":
			th := rawStrVal(delta["thinking"])
			if th == "" {
				return nil
			}
			return []TurnEvent{{
				Type:      "thinking",
				SessionID: base.SessionID,
				ItemID:    msgID,
				Model:     firstNonEmpty(base.Model, p.currentModel),
				Text:      th,
				IsDelta:   true,
				Timestamp: base.Timestamp,
			}}
		case "input_json_delta":
			if tb := p.toolBlocks[idx]; tb != nil {
				tb.partialJSON.WriteString(rawStrVal(delta["partial_json"]))
			}
		}
		return nil

	case "content_block_stop":
		idx := int(int64Val(evMap, "index"))
		if tb := p.toolBlocks[idx]; tb != nil {
			delete(p.toolBlocks, idx)
			if raw := strings.TrimSpace(tb.partialJSON.String()); raw != "" {
				var parsed map[string]any
				if json.Unmarshal([]byte(raw), &parsed) == nil && parsed != nil {
					tb.input = parsed
					return []TurnEvent{{
						Type:      "tool_call",
						Subtype:   "input_ready",
						SessionID: base.SessionID,
						ItemID:    p.currentMsgID,
						CallID:    tb.callID,
						Model:     firstNonEmpty(base.Model, p.currentModel),
						ToolName:  tb.toolName,
						ToolInput: cloneAnyMap(parsed),
						Text:      summarizeToolInput(parsed),
						Status:    "inProgress",
						Timestamp: base.Timestamp,
					}}
				}
			}
		}
		return nil

	case "message_stop":
		p.currentMsgID = ""
		p.currentModel = ""
		clear(p.blockTypes)
		clear(p.toolBlocks)
		return nil

	default:
		return nil
	}
}

func (p *claudeStreamParser) parseAssistantLine(m map[string]any, base TurnEvent) []TurnEvent {
	var out []TurnEvent

	msgMap := jMap(m["message"])
	msgID := base.ItemID
	model := base.Model
	if msgMap != nil {
		if mid := strVal(msgMap["id"]); mid != "" {
			msgID = mid
		}
		if mdl := strVal(msgMap["model"]); mdl != "" {
			model = mdl
		}
	}

	if errVal, hasErr := m["error"]; hasErr && errVal != nil {
		errMsg := extractErrorMsg(errVal)
		if errMsg != "" {
			out = append(out, TurnEvent{
				Type:         "error",
				SessionID:    base.SessionID,
				ItemID:       msgID,
				Model:        model,
				IsError:      true,
				IsRateLimit:  isRateLimitErrorPayload(errVal, errMsg),
				ErrorMessage: errMsg,
				Timestamp:    base.Timestamp,
			})
		}
	}

	var textParts []string
	var thinkParts []string
	var toolEvents []TurnEvent

	if msgMap != nil {
		switch content := msgMap["content"].(type) {
		case string:
			if content != "" {
				textParts = append(textParts, content)
			}
		case []any:
			for _, el := range content {
				block := jMap(el)
				if block == nil {
					continue
				}
				bType := strings.ToLower(strVal(block["type"]))
				switch bType {
				case "text":
					if t := rawStrVal(block["text"]); t != "" {
						textParts = append(textParts, t)
					}
				case "thinking":
					if t := rawStrVal(block["thinking"]); t != "" {
						thinkParts = append(thinkParts, t)
					}
				case "tool_use":
					callID := firstNonEmpty(strVal(block["id"]), strVal(block["tool_use_id"]))
					toolName := firstNonEmpty(strVal(block["name"]), "tool_call")
					inputMap := cloneAnyMap(jMap(block["input"]))
					toolEvents = append(toolEvents, TurnEvent{
						Type:      "tool_call",
						Subtype:   "inProgress",
						SessionID: base.SessionID,
						ItemID:    msgID,
						CallID:    callID,
						Model:     model,
						ToolName:  toolName,
						ToolInput: inputMap,
						Text:      summarizeToolInput(inputMap),
						Status:    "inProgress",
						Timestamp: base.Timestamp,
					})
				}
			}
		}
		if len(textParts) == 0 {
			if t := rawStrVal(msgMap["text"]); t != "" {
				textParts = append(textParts, t)
			}
		}
	} else if t := firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["content"])); t != "" {
		textParts = append(textParts, t)
	}

	if len(thinkParts) > 0 {
		out = append(out, TurnEvent{
			Type:      "thinking",
			SessionID: base.SessionID,
			ItemID:    msgID,
			Model:     model,
			Text:      strings.Join(thinkParts, "\n"),
			Status:    "completed",
			Timestamp: base.Timestamp,
		})
	}
	if len(textParts) > 0 {
		out = append(out, TurnEvent{
			Type:      "assistant",
			SessionID: base.SessionID,
			ItemID:    msgID,
			Model:     model,
			Text:      strings.Join(textParts, ""),
			Status:    "completed",
			Timestamp: base.Timestamp,
		})
	}
	out = append(out, toolEvents...)
	return out
}

func parseUserLine(m map[string]any, base TurnEvent) []TurnEvent {
	msgMap := jMap(m["message"])
	if msgMap == nil {
		if t := firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["content"])); t != "" {
			base.Text = t
			return []TurnEvent{base}
		}
		return nil
	}

	var out []TurnEvent
	var userText []string
	switch content := msgMap["content"].(type) {
	case string:
		if content != "" {
			userText = append(userText, content)
		}
	case []any:
		for _, el := range content {
			block := jMap(el)
			if block == nil {
				continue
			}
			bType := strings.ToLower(strVal(block["type"]))
			switch bType {
			case "tool_result":
				callID := firstNonEmpty(strVal(block["tool_use_id"]), strVal(block["call_id"]), strVal(block["id"]))
				isErr, _ := block["is_error"].(bool)
				status := "completed"
				if isErr {
					status = "error"
				}
				out = append(out, TurnEvent{
					Type:      "tool_result",
					SessionID: base.SessionID,
					ItemID:    base.ItemID,
					CallID:    callID,
					Text:      extractToolResultText(block["content"]),
					IsError:   isErr,
					Status:    status,
					Timestamp: base.Timestamp,
				})
			case "text":
				if t := rawStrVal(block["text"]); t != "" {
					userText = append(userText, t)
				}
			}
		}
	}
	if len(userText) > 0 {
		ev := base
		ev.Text = strings.Join(userText, "\n")
		out = append(out, ev)
	}
	return out
}

func parseRateLimitEvent(m map[string]any, base TurnEvent) []TurnEvent {
	info := jMap(m["rate_limit_info"])
	statusStr := strings.ToLower(firstNonEmpty(strVal(info["status"]), strVal(m["status"])))
	errMsg := firstNonEmpty(extractErrorMsg(m["error"]), strVal(info["message"]), strVal(m["message"]), strVal(m["text"]))
	code := int(int64Val(m, "code", "status_code", "statusCode"))
	isErr, _ := m["is_error"].(bool)

	if (statusStr == "allowed" || statusStr == "allowed_warning") && !isErr && code != http.StatusTooManyRequests && errMsg == "" {
		return nil
	}

	if errMsg == "" {
		if info != nil {
			if rlType := strVal(info["rateLimitType"]); rlType != "" {
				errMsg = fmt.Sprintf("rate limit rejected (%s)", rlType)
			}
		}
		if errMsg == "" {
			errMsg = "rate limit exceeded (429)"
		}
	}
	base.Type = "rate_limit"
	base.IsError = true
	base.IsRateLimit = true
	base.ErrorMessage = errMsg
	return []TurnEvent{base}
}

func extractToolResultText(v any) string {
	switch x := v.(type) {
	case string:
		return x
	case []any:
		var parts []string
		for _, el := range x {
			if m := jMap(el); m != nil {
				if t := firstNonEmpty(rawStrVal(m["text"]), rawStrVal(m["content"])); t != "" {
					parts = append(parts, t)
				}
			} else if s := rawStrVal(el); s != "" {
				parts = append(parts, s)
			}
		}
		return strings.Join(parts, "\n")
	default:
		return ""
	}
}

func summarizeToolInput(v any) string {
	m := jMap(v)
	if m == nil {
		return ""
	}
	if s := firstNonEmpty(strVal(m["command"]), strVal(m["file_path"]), strVal(m["path"]), strVal(m["notebook_path"]), strVal(m["pattern"]), strVal(m["query"])); s != "" {
		return s
	}
	if len(m) == 0 {
		return ""
	}
	b, err := json.Marshal(m)
	if err != nil {
		return ""
	}
	return string(b)
}

func isRateLimitText(msg string) bool {
	low := strings.ToLower(strings.TrimSpace(msg))
	if low == "" {
		return false
	}
	return strings.Contains(low, "rate limit") ||
		strings.Contains(low, "rate_limit") ||
		strings.Contains(low, "too many requests") ||
		strings.Contains(low, "resource_exhausted") ||
		strings.Contains(low, "quota exceeded") ||
		strings.Contains(low, "http 429") ||
		strings.Contains(low, "status 429") ||
		strings.Contains(low, "status: 429") ||
		strings.Contains(low, "code 429") ||
		strings.Contains(low, "error 429") ||
		strings.Contains(low, "error: 429") ||
		strings.Contains(low, "(429)") ||
		strings.Contains(low, " 429 ") ||
		strings.HasPrefix(low, "429 ") ||
		strings.HasSuffix(low, " 429") ||
		low == "429"
}

func isRateLimitErrorPayload(errVal any, errMsg string) bool {
	if isRateLimitText(errMsg) {
		return true
	}
	if m := jMap(errVal); m != nil {
		if int(int64Val(m, "status", "status_code", "code")) == http.StatusTooManyRequests {
			return true
		}
		typ := strings.ToLower(strVal(m["type"]))
		if strings.Contains(typ, "rate_limit") {
			return true
		}
	}
	return false
}

func extractErrorMsg(v any) string {
	switch x := v.(type) {
	case string:
		return strings.TrimSpace(x)
	case map[string]any:
		return firstNonEmpty(strVal(x["message"]), strVal(x["error"]), strVal(x["detail"]), strVal(x["type"]))
	default:
		return ""
	}
}

func firstStringInSlice(v any) string {
	arr, ok := v.([]any)
	if !ok {
		return ""
	}
	for _, el := range arr {
		if s := strVal(el); s != "" {
			return s
		}
		if m := jMap(el); m != nil {
			if s := extractErrorMsg(m); s != "" {
				return s
			}
		}
	}
	return ""
}

func parseClaudeUsage(m map[string]any) TokenUsage {
	return TokenUsage{
		InputTokens:      int64Val(m, "input_tokens", "inputTokens", "prompt_tokens"),
		CacheReadTokens:  int64Val(m, "cache_read_input_tokens", "cacheReadInputTokens", "cache_read_tokens", "cacheReadTokens", "cached_input_tokens"),
		CacheWriteTokens: int64Val(m, "cache_creation_input_tokens", "cacheCreationInputTokens", "cache_creation_tokens", "cacheCreationTokens", "cache_write_tokens", "cacheWriteTokens"),
		OutputTokens:     int64Val(m, "output_tokens", "outputTokens", "completion_tokens"),
		ThinkingTokens:   int64Val(m, "thinking_tokens", "thinkingTokens", "reasoning_tokens", "reasoningTokens"),
		ModelCalls:       max(int(int64Val(m, "model_calls", "modelCalls", "num_turns", "numTurns")), 1),
	}
}

func parseClaudeModelUsage(modelUsage map[string]any) TokenUsage {
	var total TokenUsage
	for _, raw := range modelUsage {
		if m := jMap(raw); m != nil {
			total.Add(parseClaudeUsage(m))
		}
	}
	total.ModelCalls = max(total.ModelCalls, 1)
	return total
}

func int64Val(m map[string]any, keys ...string) int64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return int64(n)
		case int64:
			return n
		case int:
			return int64(n)
		case json.Number:
			if parsed, err := n.Int64(); err == nil {
				return parsed
			}
		case string:
			if parsed, err := strconv.ParseInt(strings.TrimSpace(n), 10, 64); err == nil {
				return parsed
			}
		}
	}
	return 0
}

func floatVal(m map[string]any, keys ...string) float64 {
	for _, k := range keys {
		v, ok := m[k]
		if !ok || v == nil {
			continue
		}
		switch n := v.(type) {
		case float64:
			return n
		case float32:
			return float64(n)
		case int64:
			return float64(n)
		case int:
			return float64(n)
		case json.Number:
			if parsed, err := n.Float64(); err == nil {
				return parsed
			}
		case string:
			if parsed, err := strconv.ParseFloat(strings.TrimSpace(n), 64); err == nil {
				return parsed
			}
		}
	}
	return 0
}

func jMap(v any) map[string]any { m, _ := v.(map[string]any); return m }
func anySlice(v any) []any       { s, _ := v.([]any); return s }
func strVal(v any) string        { s, _ := v.(string); return strings.TrimSpace(s) }
func rawStrVal(v any) string     { s, _ := v.(string); return s }

func firstNonEmpty(vals ...string) string {
	for _, s := range vals {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}
