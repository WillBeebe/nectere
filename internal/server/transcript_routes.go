package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"net/http"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

type driverCapabilities struct {
	SupportsAuxPane           bool   `json:"supports_aux_pane"`
	SupportsProactiveQuota    bool   `json:"supports_proactive_quota"`
	SupportsStreamableHTTPMCP bool   `json:"supports_streamable_http_mcp"`
	SupportsThreadFork        bool   `json:"supports_thread_fork"`
	SupportsTranscriptRead    bool   `json:"supports_transcript_read"`
	CrossFamilyNative         bool   `json:"cross_family_native"`
	ModelProfile              string `json:"model_profile,omitempty"`
}

type driverMeta struct {
	Name         string             `json:"name"`
	DisplayName  string             `json:"display_name,omitempty"`
	Endpoint     string             `json:"endpoint,omitempty"`
	Connected    bool               `json:"connected"`
	Capabilities driverCapabilities `json:"capabilities"`
}

type transcriptItem struct {
	ID        string `json:"id,omitempty"`
	Role      string `json:"role,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Text      string `json:"text,omitempty"`
	ToolName  string `json:"tool_name,omitempty"`
	Status    string `json:"status,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
}

type transcriptPayload struct {
	ConversationID string           `json:"conversation_id"`
	Driver         string           `json:"driver,omitempty"`
	Title          string           `json:"title,omitempty"`
	Status         string           `json:"status,omitempty"`
	UpdatedAt      string           `json:"updated_at,omitempty"`
	Items          []transcriptItem `json:"items"`
}

func defaultAntigravityDriverMeta(connected bool) driverMeta {
	return driverMeta{
		Name:        activeconv.AntigravityHostID,
		DisplayName: "Antigravity",
		Connected:   connected,
		Capabilities: driverCapabilities{
			SupportsAuxPane:           true,
			SupportsProactiveQuota:    true,
			SupportsStreamableHTTPMCP: true,
			SupportsThreadFork:        true,
			SupportsTranscriptRead:    true,
			CrossFamilyNative:         true,
			ModelProfile:              activeconv.AntigravityHostID,
		},
	}
}

func (s *Server) probeLSConnected(ctx context.Context) bool {
	if s == nil || s.cfg.LS == nil {
		return false
	}
	if sp, ok := s.cfg.LS.(interface{ CachedModelStatus() (int, bool) }); ok {
		_, okConn := sp.CachedModelStatus()
		return okConn
	}
	pctx, cancel := context.WithTimeout(ctx, 100*time.Millisecond)
	defer cancel()
	_, err := s.cfg.LS.GetModels(pctx)
	return err == nil
}

// resolveDriverMeta uses structural reflection on s.cfg.LS for DriverMeta()
// without introducing a compile-time dependency on internal/harness, falling
// back to Antigravity metadata when DriverMeta() is absent.
func (s *Server) resolveDriverMeta(ctx context.Context) driverMeta {
	if s == nil || s.cfg.LS == nil {
		return defaultAntigravityDriverMeta(false)
	}
	if meta, ok := reflectDriverMeta(s.cfg.LS); ok {
		if strings.TrimSpace(meta.Name) == "" {
			meta.Name = activeconv.AntigravityHostID
		}
		return meta
	}
	return defaultAntigravityDriverMeta(s.probeLSConnected(ctx))
}

func (s *Server) handleGetDriver(w http.ResponseWriter, r *http.Request) {
	writeJSON(w, http.StatusOK, s.resolveDriverMeta(r.Context()))
}

func (s *Server) handleGetTranscript(w http.ResponseWriter, r *http.Request) {
	convID := strings.TrimSpace(r.PathValue("conv_id"))
	if convID == "" {
		writeErr(w, http.StatusBadRequest, "conversation id is required")
		return
	}
	limit := 0
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		n, ok := parseOptPosInt(rawLimit)
		if !ok {
			writeErr(w, http.StatusBadRequest, "invalid limit")
			return
		}
		limit = n
	}
	meta := s.resolveDriverMeta(r.Context())
	driverName := firstNonEmpty(meta.Name, activeconv.AntigravityHostID)

	if s.cfg.LS == nil {
		if tr, ok := s.archivedTranscriptFallback(convID, driverName, limit); ok {
			writeJSON(w, http.StatusOK, tr)
			return
		}
		writeErr(w, http.StatusServiceUnavailable, "language server unavailable")
		return
	}

	if tr, hasMethod, err := reflectGetTranscriptTail(r.Context(), s.cfg.LS, convID, limit); hasMethod {
		if err == nil && tr != nil {
			tr.ConversationID = firstNonEmpty(tr.ConversationID, convID)
			tr.Driver = firstNonEmpty(tr.Driver, driverName)
			tr.Title = firstNonEmpty(tr.Title, s.swarmConvTitle(convID))
			tr.Items = nonNilSlice(tr.Items)
			applyTranscriptLimit(tr, limit)
			writeJSON(w, http.StatusOK, tr)
			return
		}
		if err != nil && !containsAnyFold(err.Error(), "unsupported", "not implemented") {
			if tr, ok := s.archivedTranscriptFallback(convID, driverName, limit); ok {
				writeJSON(w, http.StatusOK, tr)
				return
			}
			writeErr(w, statusForTranscriptErr(err), err.Error())
			return
		}
	}

	snap, err := s.cfg.LS.GetCascadeTrajectory(r.Context(), convID)
	if err != nil {
		if tr, ok := s.summaryTranscriptFallback(r.Context(), convID, driverName, limit); ok {
			applyTranscriptLimit(tr, limit)
			writeJSON(w, http.StatusOK, tr)
			return
		}
		if tr, ok := s.archivedTranscriptFallback(convID, driverName, limit); ok {
			writeJSON(w, http.StatusOK, tr)
			return
		}
		writeErr(w, statusForTranscriptErr(err), err.Error())
		return
	}
	tr := transcriptFromSnapshot(convID, driverName, s.swarmConvTitle(convID), snap)
	applyTranscriptLimit(tr, limit)
	writeJSON(w, http.StatusOK, tr)
}

func (s *Server) archivedTranscriptFallback(convID, driverName string, limit int) (*transcriptPayload, bool) {
	if s == nil || s.cfg.Swarms == nil || strings.TrimSpace(convID) == "" {
		return nil, false
	}
	tryRead := func(swarmID, swarmTitle, memberName, updatedAt string) (*transcriptPayload, bool) {
		if swarmID == "" || memberName == "" {
			return nil, false
		}
		raw, _, err := s.cfg.Swarms.ReadArchivedTranscript(swarmID, memberName)
		if err != nil {
			return nil, false
		}
		items := parseArchivedTranscriptReader(bytes.NewReader(raw), limit)
		return &transcriptPayload{
			ConversationID: convID,
			Driver:         driverName,
			Title:          "@" + memberName + " (" + firstNonEmpty(swarmTitle, swarmID) + ")",
			Status:         "archived",
			UpdatedAt:      updatedAt,
			Items:          nonNilSlice(items),
		}, true
	}

	if snap, memberName, ok := s.cfg.Swarms.ResolveByConversation(convID); ok && snap != nil && memberName != "" {
		updatedAt := ""
		if mem := snap.Members[memberName]; mem != nil && !mem.LastActiveAt.IsZero() {
			updatedAt = mem.LastActiveAt.UTC().Format(time.RFC3339)
		} else if !snap.UpdatedAt.IsZero() {
			updatedAt = snap.UpdatedAt.UTC().Format(time.RFC3339)
		}
		if tr, hit := tryRead(snap.SwarmID, snap.Title, memberName, updatedAt); hit {
			return tr, true
		}
	}

	// Killed members are removed from the live byConv index, so scan persisted swarms newest-first.
	for _, snap := range s.cfg.Swarms.ListSwarms() {
		if snap == nil || len(snap.Members) == 0 {
			continue
		}
		for _, mName := range slices.Sorted(maps.Keys(snap.Members)) {
			mem := snap.Members[mName]
			if mem == nil || mem.ConversationID != convID {
				continue
			}
			updatedAt := ""
			if !mem.LastActiveAt.IsZero() {
				updatedAt = mem.LastActiveAt.UTC().Format(time.RFC3339)
			} else if !snap.UpdatedAt.IsZero() {
				updatedAt = snap.UpdatedAt.UTC().Format(time.RFC3339)
			}
			if tr, hit := tryRead(snap.SwarmID, snap.Title, mem.Name, updatedAt); hit {
				return tr, true
			}
		}
	}
	return nil, false
}

func parseArchivedTranscriptReader(r io.Reader, limit int) []transcriptItem {
	if r == nil {
		return nil
	}
	br := bufio.NewReaderSize(r, 32*1024)
	var (
		items   []transcriptItem
		ring    []transcriptItem
		ringIdx int
		ringCnt int
	)
	if limit > 0 {
		ring = make([]transcriptItem, limit)
	}
	for idx := 0; ; {
		lineBytes, err := br.ReadBytes('\n')
		if trimmed := bytes.TrimSpace(lineBytes); len(trimmed) > 0 {
			item := parseArchivedTranscriptLine(idx, trimmed)
			idx++
			if limit > 0 {
				ring[ringIdx] = item
				ringIdx = (ringIdx + 1) % limit
				if ringCnt < limit {
					ringCnt++
				}
			} else {
				items = append(items, item)
			}
		}
		if err != nil {
			break
		}
	}
	if limit > 0 {
		if ringCnt == 0 {
			return nil
		}
		out := make([]transcriptItem, ringCnt)
		start := 0
		if ringCnt == limit {
			start = ringIdx
		}
		for i := range ringCnt {
			out[i] = ring[(start+i)%limit]
		}
		return out
	}
	return items
}

func parseArchivedTranscriptLine(index int, line []byte) transcriptItem {
	var obj map[string]any
	if err := json.Unmarshal(line, &obj); err != nil || obj == nil {
		return transcriptItem{
			ID:   "line-" + strconv.Itoa(index),
			Kind: "raw",
			Text: string(line),
		}
	}
	item := transcriptItem{
		ID:        archivedFirstStr(obj, "id", "item_id", "call_id", "step_id"),
		Kind:      archivedFirstStr(obj, "kind", "type", "event"),
		Role:      archivedFirstStr(obj, "role", "author"),
		ToolName:  archivedFirstStr(obj, "tool_name", "tool", "name"),
		Status:    archivedFirstStr(obj, "status"),
		Timestamp: archivedFirstStr(obj, "timestamp", "ts", "created_at", "time"),
	}
	if payload, ok := obj["payload"].(map[string]any); ok {
		item.ID = firstNonEmpty(item.ID, archivedFirstStr(payload, "id", "item_id", "call_id"))
		if item.Kind == "" || item.Kind == "response_item" || item.Kind == "event_msg" {
			item.Kind = firstNonEmpty(archivedFirstStr(payload, "type", "kind"), item.Kind)
		}
		item.Role = firstNonEmpty(item.Role, archivedFirstStr(payload, "role", "author"))
		item.ToolName = firstNonEmpty(item.ToolName, archivedFirstStr(payload, "tool_name", "tool", "name"))
		item.Status = firstNonEmpty(item.Status, archivedFirstStr(payload, "status"))
		item.Timestamp = firstNonEmpty(item.Timestamp, archivedFirstStr(payload, "timestamp", "ts", "created_at", "time"))
	}
	if tc, ok := obj["toolCall"].(map[string]any); ok {
		item.ToolName = firstNonEmpty(item.ToolName, archivedFirstStr(tc, "name", "toolName", "tool"))
		item.ID = firstNonEmpty(item.ID, archivedFirstStr(tc, "id", "callId"))
	}
	if item.ID == "" {
		if stepNum, ok := archivedStepIndex(obj); ok {
			item.ID = "step-" + stepNum
		}
	}
	item.Text = extractArchivedTranscriptText(obj)
	if item.Role == "" {
		item.Role = inferArchivedRoleFromKind(item.Kind)
	}
	return item
}

func archivedStepIndex(obj map[string]any) (string, bool) {
	for _, key := range []string{"step", "stepIndex", "step_index"} {
		switch v := obj[key].(type) {
		case float64:
			return strconv.FormatInt(int64(v), 10), true
		case int:
			return strconv.Itoa(v), true
		case int64:
			return strconv.FormatInt(v, 10), true
		case json.Number:
			if s := strings.TrimSpace(v.String()); s != "" {
				return s, true
			}
		case string:
			if s := strings.TrimSpace(v); s != "" {
				return s, true
			}
		}
	}
	return "", false
}

func archivedFirstStr(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok {
			if t := strings.TrimSpace(s); t != "" {
				return t
			}
		}
	}
	return ""
}

func extractArchivedTranscriptText(obj map[string]any) string {
	if direct := archivedFirstStr(obj, "text", "msg", "message", "output", "summary"); direct != "" {
		return direct
	}
	if s, ok := obj["content"].(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	if msgMap, ok := obj["message"].(map[string]any); ok {
		if t := extractArchivedTranscriptText(msgMap); t != "" {
			return t
		}
	}
	if pr, ok := obj["plannerResponse"].(map[string]any); ok {
		if t := archivedFirstStr(pr, "modifiedResponse", "response"); t != "" {
			return t
		}
	}
	if ui, ok := obj["userInput"].(map[string]any); ok {
		if t := archivedFirstStr(ui, "userResponse", "text"); t != "" {
			return t
		}
		if parts, ok := ui["items"].([]any); ok {
			if joined := joinArchivedContentText(parts); joined != "" {
				return joined
			}
		}
	}
	if rc, ok := obj["runCommand"].(map[string]any); ok {
		if t := archivedFirstStr(rc, "commandLine", "command", "combinedOutput"); t != "" {
			return t
		}
	}
	if em, ok := obj["errorMessage"].(map[string]any); ok {
		if inner, ok := em["error"].(map[string]any); ok {
			if t := archivedFirstStr(inner, "userErrorMessage", "message"); t != "" {
				return t
			}
		}
	}
	if payload, ok := obj["payload"].(map[string]any); ok {
		if t := extractArchivedTranscriptText(payload); t != "" {
			return t
		}
	}
	if parts, ok := obj["content"].([]any); ok {
		if joined := joinArchivedContentText(parts); joined != "" {
			return joined
		}
	}
	return ""
}

func joinArchivedContentText(parts []any) string {
	var b strings.Builder
	for _, p := range parts {
		m, ok := p.(map[string]any)
		if !ok {
			continue
		}
		if t := archivedFirstStr(m, "text", "message"); t != "" {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(t)
		}
	}
	return b.String()
}

func inferArchivedRoleFromKind(kind string) string {
	low := strings.ToLower(strings.TrimSpace(kind))
	switch {
	case low == "":
		return ""
	case strings.Contains(low, "user_input") || strings.Contains(low, "user_message") || low == "usermessage" || low == "user":
		return "user"
	case strings.Contains(low, "planner_response") || strings.Contains(low, "agent_message") || low == "agentmessage" || low == "assistant":
		return "assistant"
	case strings.Contains(low, "tool") || strings.Contains(low, "command") || strings.Contains(low, "function_call"):
		return "tool"
	case strings.Contains(low, "system") || strings.Contains(low, "error"):
		return "system"
	default:
		return ""
	}
}

func (s *Server) summaryTranscriptFallback(ctx context.Context, convID, driverName string, limit int) (*transcriptPayload, bool) {
	if s == nil || s.cfg.LS == nil {
		return nil, false
	}
	trajs, err := s.cfg.LS.GetAllCascadeTrajectories(ctx)
	if err == nil && trajs != nil {
		if sum, ok := trajs[convID]; ok {
			items := make([]transcriptItem, 0, len(sum.WaitingSteps))
			for _, ws := range sum.WaitingSteps {
				items = append(items, waitingStepToTranscriptItem(ws))
			}
			tr := &transcriptPayload{
				ConversationID: firstNonEmpty(sum.CascadeID, convID),
				Driver:         driverName,
				Title:          s.swarmConvTitle(convID),
				Status:         sum.Status,
				Items:          items,
			}
			applyTranscriptLimit(tr, limit)
			return tr, true
		}
	}
	return nil, false
}

func (s *Server) swarmConvTitle(convID string) string {
	if s == nil || s.cfg.Swarms == nil || strings.TrimSpace(convID) == "" {
		return ""
	}
	snap, memberName, ok := s.cfg.Swarms.ResolveByConversation(convID)
	if !ok || snap == nil {
		return ""
	}
	if memberName != "" {
		return "@" + memberName + " (" + firstNonEmpty(snap.Title, snap.SwarmID) + ")"
	}
	return firstNonEmpty(snap.Title, snap.SwarmID)
}

func applyTranscriptLimit(tr *transcriptPayload, limit int) {
	if tr == nil || limit <= 0 || len(tr.Items) <= limit {
		return
	}
	tr.Items = tr.Items[len(tr.Items)-limit:]
}

func statusForTranscriptErr(err error) int {
	switch {
	case err == nil:
		return http.StatusOK
	case errors.Is(err, context.DeadlineExceeded):
		return http.StatusGatewayTimeout
	case errors.Is(err, context.Canceled):
		return http.StatusRequestTimeout
	case containsAnyFold(err.Error(), "not found", "unknown conversation", "unknown thread", "no such"):
		return http.StatusNotFound
	case containsAnyFold(err.Error(), "offline", "unavailable"):
		return http.StatusServiceUnavailable
	default:
		return http.StatusBadGateway
	}
}

func transcriptFromSnapshot(convID, driverName, title string, snap *lsclient.TrajectorySnapshot) *transcriptPayload {
	items := []transcriptItem{}
	if snap == nil {
		return &transcriptPayload{
			ConversationID: convID,
			Driver:         driverName,
			Title:          title,
			Items:          items,
		}
	}
	for _, ws := range snap.WaitingSteps {
		items = append(items, waitingStepToTranscriptItem(ws))
	}
	if reply := strings.TrimSpace(snap.LastReply); reply != "" {
		items = append(items, transcriptItem{
			ID:     "last-reply",
			Role:   "assistant",
			Kind:   "planner_response",
			Text:   reply,
			Status: snap.Status,
		})
	}
	if lastErr := strings.TrimSpace(snap.LastError); lastErr != "" {
		items = append(items, transcriptItem{
			ID:     "last-error",
			Role:   "system",
			Kind:   "error",
			Text:   lastErr,
			Status: "error",
		})
	}
	return &transcriptPayload{
		ConversationID: firstNonEmpty(snap.CascadeID, convID),
		Driver:         driverName,
		Title:          title,
		Status:         snap.Status,
		Items:          items,
	}
}

func waitingStepToTranscriptItem(ws lsclient.WaitingStep) transcriptItem {
	var textParts []string
	for _, q := range ws.Questions {
		if q.Question != "" {
			textParts = append(textParts, q.Question)
		}
	}
	if len(textParts) == 0 && len(ws.PermissionSpec) > 0 {
		if b, err := json.Marshal(ws.PermissionSpec); err == nil {
			textParts = append(textParts, string(b))
		}
	}
	return transcriptItem{
		ID:     fmt.Sprintf("waiting-%d", ws.StepIndex),
		Role:   "assistant",
		Kind:   firstNonEmpty(ws.Kind, ws.StepType, "waiting"),
		Text:   strings.Join(textParts, "\n"),
		Status: "waiting",
	}
}

// reflectDriverMeta invokes DriverMeta() structurally on any driver implementation
// (e.g. harness.Driver) without importing internal/harness.
func reflectDriverMeta(target any) (driverMeta, bool) {
	if target == nil {
		return driverMeta{}, false
	}
	v := reflect.ValueOf(target)
	if !v.IsValid() || (v.Kind() == reflect.Ptr && v.IsNil()) {
		return driverMeta{}, false
	}
	m := v.MethodByName("DriverMeta")
	if !m.IsValid() || m.Type().NumIn() != 0 || m.Type().NumOut() != 1 {
		return driverMeta{}, false
	}
	res := m.Call(nil)[0]
	if !res.IsValid() {
		return driverMeta{}, false
	}
	for res.Kind() == reflect.Interface || res.Kind() == reflect.Ptr {
		if res.IsNil() {
			return driverMeta{}, false
		}
		res = res.Elem()
	}
	if res.Kind() != reflect.Struct {
		var meta driverMeta
		if b, err := json.Marshal(res.Interface()); err == nil && json.Unmarshal(b, &meta) == nil {
			return meta, true
		}
		return driverMeta{}, false
	}
	meta := driverMeta{
		Name:        readStructString(res, "Name"),
		DisplayName: readStructString(res, "DisplayName"),
		Endpoint:    readStructString(res, "Endpoint"),
		Connected:   readStructBool(res, "Connected"),
	}
	if caps := res.FieldByName("Capabilities"); caps.IsValid() {
		for caps.Kind() == reflect.Ptr && !caps.IsNil() {
			caps = caps.Elem()
		}
		if caps.Kind() == reflect.Struct {
			meta.Capabilities = driverCapabilities{
				SupportsAuxPane:           readStructBool(caps, "SupportsAuxPane"),
				SupportsProactiveQuota:    readStructBool(caps, "SupportsProactiveQuota"),
				SupportsStreamableHTTPMCP: readStructBool(caps, "SupportsStreamableHTTPMCP"),
				SupportsThreadFork:        readStructBool(caps, "SupportsThreadFork"),
				SupportsTranscriptRead:    readStructBool(caps, "SupportsTranscriptRead"),
				CrossFamilyNative:         readStructBool(caps, "CrossFamilyNative"),
				ModelProfile:              readStructString(caps, "ModelProfile"),
			}
		}
	}
	return meta, true
}

// reflectGetTranscriptTail invokes GetTranscriptTail(ctx, convID, limit)
// structurally when limit > 0 and the driver implements harness.TailTranscriptProvider,
// falling back to GetTranscript(ctx, convID) otherwise.
func reflectGetTranscriptTail(ctx context.Context, target any, convID string, limit int) (*transcriptPayload, bool, error) {
	if target == nil {
		return nil, false, nil
	}
	v := reflect.ValueOf(target)
	if !v.IsValid() || (v.Kind() == reflect.Ptr && v.IsNil()) {
		return nil, false, nil
	}
	if limit > 0 {
		if m := v.MethodByName("GetTranscriptTail"); m.IsValid() {
			mt := m.Type()
			ctxType := reflect.TypeFor[context.Context]()
			errType := reflect.TypeFor[error]()
			if mt.NumIn() == 3 && ctxType.AssignableTo(mt.In(0)) && mt.In(1).Kind() == reflect.String &&
				mt.In(2).Kind() == reflect.Int && mt.NumOut() == 2 && mt.Out(1).Implements(errType) {
				outs := m.Call([]reflect.Value{reflect.ValueOf(ctx), reflect.ValueOf(convID), reflect.ValueOf(limit)})
				return decodeReflectedTranscript(outs)
			}
		}
	}
	return reflectGetTranscript(ctx, target, convID)
}

// reflectGetTranscript invokes GetTranscript(ctx, convID) structurally on any
// driver implementing harness.TranscriptProvider without importing internal/harness.
func reflectGetTranscript(ctx context.Context, target any, convID string) (*transcriptPayload, bool, error) {
	if target == nil {
		return nil, false, nil
	}
	v := reflect.ValueOf(target)
	if !v.IsValid() || (v.Kind() == reflect.Ptr && v.IsNil()) {
		return nil, false, nil
	}
	m := v.MethodByName("GetTranscript")
	if !m.IsValid() {
		return nil, false, nil
	}
	mt := m.Type()
	ctxType := reflect.TypeFor[context.Context]()
	errType := reflect.TypeFor[error]()
	if mt.NumIn() != 2 || !ctxType.AssignableTo(mt.In(0)) || mt.In(1).Kind() != reflect.String ||
		mt.NumOut() != 2 || !mt.Out(1).Implements(errType) {
		return nil, false, nil
	}
	outs := m.Call([]reflect.Value{reflect.ValueOf(ctx), reflect.ValueOf(convID)})
	return decodeReflectedTranscript(outs)
}

func decodeReflectedTranscript(outs []reflect.Value) (*transcriptPayload, bool, error) {
	if !outs[1].IsNil() {
		return nil, true, outs[1].Interface().(error)
	}
	res := outs[0]
	for res.IsValid() && (res.Kind() == reflect.Interface || res.Kind() == reflect.Ptr) {
		if res.IsNil() {
			return nil, true, nil
		}
		res = res.Elem()
	}
	if !res.IsValid() {
		return nil, true, nil
	}
	if res.Kind() != reflect.Struct {
		var tr transcriptPayload
		if b, err := json.Marshal(res.Interface()); err == nil && json.Unmarshal(b, &tr) == nil {
			tr.Items = nonNilSlice(tr.Items)
			return &tr, true, nil
		}
		return nil, true, errors.New("unsupported transcript return value")
	}

	tr := &transcriptPayload{
		ConversationID: readStructString(res, "ConversationID"),
		Driver:         readStructString(res, "Driver"),
		Title:          readStructString(res, "Title"),
		Status:         readStructString(res, "Status"),
		UpdatedAt:      readStructString(res, "UpdatedAt"),
		Items:          []transcriptItem{},
	}
	if itemsField := res.FieldByName("Items"); itemsField.IsValid() && itemsField.Kind() == reflect.Slice {
		tr.Items = make([]transcriptItem, 0, itemsField.Len())
		for i := 0; i < itemsField.Len(); i++ {
			elem := itemsField.Index(i)
			for elem.Kind() == reflect.Ptr || elem.Kind() == reflect.Interface {
				if elem.IsNil() {
					break
				}
				elem = elem.Elem()
			}
			if !elem.IsValid() || elem.Kind() != reflect.Struct {
				continue
			}
			tr.Items = append(tr.Items, transcriptItem{
				ID:        readStructString(elem, "ID"),
				Role:      readStructString(elem, "Role"),
				Kind:      readStructString(elem, "Kind"),
				Text:      readStructString(elem, "Text"),
				ToolName:  readStructString(elem, "ToolName"),
				Status:    readStructString(elem, "Status"),
				Timestamp: readStructString(elem, "Timestamp"),
			})
		}
	}
	return tr, true, nil
}

func readStructString(v reflect.Value, field string) string {
	f := v.FieldByName(field)
	if f.IsValid() && f.Kind() == reflect.String {
		return f.String()
	}
	return ""
}

func readStructBool(v reflect.Value, field string) bool {
	f := v.FieldByName(field)
	if f.IsValid() && f.Kind() == reflect.Bool {
		return f.Bool()
	}
	return false
}
