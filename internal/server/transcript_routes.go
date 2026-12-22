package server

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

const (
	defaultTranscriptLimit = 200
	maxTranscriptLimit     = 2000
	maxTranscriptInitCap   = 256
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
	limit := defaultTranscriptLimit
	if rawLimit := strings.TrimSpace(r.URL.Query().Get("limit")); rawLimit != "" {
		n, ok := parseOptPosInt(rawLimit)
		if !ok {
			writeErr(w, http.StatusBadRequest, "invalid limit")
			return
		}
		if n > maxTranscriptLimit {
			n = maxTranscriptLimit
		}
		limit = n
	}
	meta := s.resolveDriverMeta(r.Context())
	driverName := firstNonEmpty(meta.Name, activeconv.AntigravityHostID)

	if s.cfg.LS == nil {
		if tr, ok := s.archivedTranscriptFallback(convID, driverName, limit); ok {
			writeJSONCompressed(w, r, http.StatusOK, tr, true)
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
			writeJSONCompressed(w, r, http.StatusOK, tr, true)
			return
		}
		if err != nil && !containsAnyFold(err.Error(), "unsupported", "not implemented") {
			if tr, ok := s.archivedTranscriptFallback(convID, driverName, limit); ok {
				writeJSONCompressed(w, r, http.StatusOK, tr, true)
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
			writeJSONCompressed(w, r, http.StatusOK, tr, true)
			return
		}
		if tr, ok := s.archivedTranscriptFallback(convID, driverName, limit); ok {
			writeJSONCompressed(w, r, http.StatusOK, tr, true)
			return
		}
		writeErr(w, statusForTranscriptErr(err), err.Error())
		return
	}
	tr := transcriptFromSnapshot(convID, driverName, s.swarmConvTitle(convID), snap)
	applyTranscriptLimit(tr, limit)
	writeJSONCompressed(w, r, http.StatusOK, tr, true)
}

func (s *Server) archivedTranscriptFallback(convID, driverName string, limit int) (*transcriptPayload, bool) {
	if s == nil || s.cfg.Swarms == nil || strings.TrimSpace(convID) == "" {
		return nil, false
	}
	loc, ok := s.cfg.Swarms.ResolveArchivedTranscript(convID)
	if !ok || loc.SwarmID == "" || loc.MemberName == "" {
		return nil, false
	}
	rc, _, err := s.cfg.Swarms.OpenArchivedTranscript(loc.SwarmID, loc.MemberName)
	if err != nil {
		return nil, false
	}
	defer func() { _ = rc.Close() }()
	items := parseArchivedTranscriptReader(rc, limit)
	return &transcriptPayload{
		ConversationID: convID,
		Driver:         driverName,
		Title:          "@" + loc.MemberName + " (" + firstNonEmpty(loc.SwarmTitle, loc.SwarmID) + ")",
		Status:         "archived",
		UpdatedAt:      loc.UpdatedAt,
		Items:          nonNilSlice(items),
	}, true
}

func parseArchivedTranscriptReader(r io.Reader, limit int) []transcriptItem {
	if r == nil {
		return nil
	}
	if limit <= 0 {
		limit = defaultTranscriptLimit
	} else if limit > maxTranscriptLimit {
		limit = maxTranscriptLimit
	}
	br := bufio.NewReaderSize(r, 32*1024)
	initCap := min(limit, maxTranscriptInitCap)
	ring := make([]transcriptItem, 0, initCap)
	ringIdx := 0
	wrapped := false
	for idx := 0; ; {
		lineBytes, err := br.ReadBytes('\n')
		if trimmed := bytes.TrimSpace(lineBytes); len(trimmed) > 0 {
			item := parseArchivedTranscriptLine(idx, trimmed)
			idx++
			if len(ring) < limit {
				ring = append(ring, item)
			} else {
				ring[ringIdx] = item
				ringIdx = (ringIdx + 1) % limit
				wrapped = true
			}
		}
		if err != nil {
			break
		}
	}
	if len(ring) == 0 {
		return nil
	}
	if !wrapped || ringIdx == 0 {
		return ring
	}
	out := make([]transcriptItem, len(ring))
	n := copy(out, ring[ringIdx:])
	copy(out[n:], ring[:ringIdx])
	return out
}

type archivedStepVal string

func (s *archivedStepVal) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	if trimmed[0] == '"' {
		var str string
		if err := json.Unmarshal(trimmed, &str); err == nil {
			*s = archivedStepVal(strings.TrimSpace(str))
		}
		return nil
	}
	var num float64
	if err := json.Unmarshal(trimmed, &num); err == nil {
		*s = archivedStepVal(strconv.FormatInt(int64(num), 10))
	}
	return nil
}

type archivedTextPart struct {
	Text    string `json:"text"`
	Message string `json:"message"`
}

type archivedContentVal struct {
	Text  string
	Parts []archivedTextPart
}

func (c *archivedContentVal) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	switch trimmed[0] {
	case '"':
		var str string
		if err := json.Unmarshal(trimmed, &str); err == nil {
			c.Text = strings.TrimSpace(str)
		}
	case '[':
		var parts []archivedTextPart
		if err := json.Unmarshal(trimmed, &parts); err == nil {
			c.Parts = parts
		}
	}
	return nil
}

type archivedPlannerResp struct {
	ModifiedResponse string `json:"modifiedResponse"`
	Response         string `json:"response"`
}

type archivedUserInput struct {
	UserResponse string             `json:"userResponse"`
	Text         string             `json:"text"`
	Items        []archivedTextPart `json:"items"`
}

type archivedRunCommand struct {
	CommandLine    string `json:"commandLine"`
	Command        string `json:"command"`
	CombinedOutput string `json:"combinedOutput"`
}

type archivedErrorInner struct {
	UserErrorMessage string `json:"userErrorMessage"`
	Message          string `json:"message"`
}

type archivedErrorMessage struct {
	Error *archivedErrorInner `json:"error"`
}

type archivedToolCall struct {
	Name     string `json:"name"`
	ToolName string `json:"toolName"`
	Tool     string `json:"tool"`
	ID       string `json:"id"`
	CallID   string `json:"callId"`
}

type archivedMessageVal struct {
	Text string
	Obj  *archivedTranscriptRecord
}

func (m *archivedMessageVal) UnmarshalJSON(data []byte) error {
	trimmed := bytes.TrimSpace(data)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil
	}
	switch trimmed[0] {
	case '"':
		var str string
		if err := json.Unmarshal(trimmed, &str); err == nil {
			m.Text = strings.TrimSpace(str)
		}
	case '{':
		var rec archivedTranscriptRecord
		if err := json.Unmarshal(trimmed, &rec); err == nil {
			m.Obj = &rec
		}
	}
	return nil
}

type archivedTranscriptRecord struct {
	ID              string                    `json:"id"`
	ItemID          string                    `json:"item_id"`
	CallID          string                    `json:"call_id"`
	StepID          string                    `json:"step_id"`
	Kind            string                    `json:"kind"`
	Type            string                    `json:"type"`
	Event           string                    `json:"event"`
	Role            string                    `json:"role"`
	Author          string                    `json:"author"`
	ToolName        string                    `json:"tool_name"`
	Tool            string                    `json:"tool"`
	Name            string                    `json:"name"`
	Status          string                    `json:"status"`
	Timestamp       string                    `json:"timestamp"`
	TS              string                    `json:"ts"`
	CreatedAt       string                    `json:"created_at"`
	Time            string                    `json:"time"`
	Step            archivedStepVal           `json:"step"`
	StepIndex       archivedStepVal           `json:"stepIndex"`
	StepIndexSnake  archivedStepVal           `json:"step_index"`
	Text            string                    `json:"text"`
	Msg             string                    `json:"msg"`
	Message         archivedMessageVal        `json:"message"`
	Output          string                    `json:"output"`
	Summary         string                    `json:"summary"`
	Content         archivedContentVal        `json:"content"`
	PlannerResponse *archivedPlannerResp      `json:"plannerResponse"`
	UserInput       *archivedUserInput        `json:"userInput"`
	RunCommand      *archivedRunCommand       `json:"runCommand"`
	ErrorMessage    *archivedErrorMessage     `json:"errorMessage"`
	ToolCall        *archivedToolCall         `json:"toolCall"`
	Payload         *archivedTranscriptRecord `json:"payload"`
}

func firstTrimmed(vals ...string) string {
	for _, s := range vals {
		if t := strings.TrimSpace(s); t != "" {
			return t
		}
	}
	return ""
}

func joinArchivedParts(parts []archivedTextPart) string {
	var b strings.Builder
	for _, p := range parts {
		if t := firstTrimmed(p.Text, p.Message); t != "" {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(t)
		}
	}
	return b.String()
}

func extractArchivedRecordText(rec *archivedTranscriptRecord, depth int) string {
	if rec == nil || depth > 4 {
		return ""
	}
	if direct := firstTrimmed(rec.Text, rec.Msg, rec.Message.Text, rec.Output, rec.Summary); direct != "" {
		return direct
	}
	if rec.Content.Text != "" {
		return rec.Content.Text
	}
	if rec.Message.Obj != nil {
		if t := extractArchivedRecordText(rec.Message.Obj, depth+1); t != "" {
			return t
		}
	}
	if rec.PlannerResponse != nil {
		if t := firstTrimmed(rec.PlannerResponse.ModifiedResponse, rec.PlannerResponse.Response); t != "" {
			return t
		}
	}
	if rec.UserInput != nil {
		if t := firstTrimmed(rec.UserInput.UserResponse, rec.UserInput.Text); t != "" {
			return t
		}
		if joined := joinArchivedParts(rec.UserInput.Items); joined != "" {
			return joined
		}
	}
	if rec.RunCommand != nil {
		if t := firstTrimmed(rec.RunCommand.CommandLine, rec.RunCommand.Command, rec.RunCommand.CombinedOutput); t != "" {
			return t
		}
	}
	if rec.ErrorMessage != nil && rec.ErrorMessage.Error != nil {
		if t := firstTrimmed(rec.ErrorMessage.Error.UserErrorMessage, rec.ErrorMessage.Error.Message); t != "" {
			return t
		}
	}
	if rec.Payload != nil {
		if t := extractArchivedRecordText(rec.Payload, depth+1); t != "" {
			return t
		}
	}
	if len(rec.Content.Parts) > 0 {
		if joined := joinArchivedParts(rec.Content.Parts); joined != "" {
			return joined
		}
	}
	return ""
}

func parseArchivedTranscriptLine(index int, line []byte) transcriptItem {
	if len(line) == 0 || line[0] != '{' {
		return transcriptItem{
			ID:   "line-" + strconv.Itoa(index),
			Kind: "raw",
			Text: string(line),
		}
	}
	var rec archivedTranscriptRecord
	if err := json.Unmarshal(line, &rec); err != nil {
		return transcriptItem{
			ID:   "line-" + strconv.Itoa(index),
			Kind: "raw",
			Text: string(line),
		}
	}
	item := transcriptItem{
		ID:        firstTrimmed(rec.ID, rec.ItemID, rec.CallID, rec.StepID),
		Kind:      firstTrimmed(rec.Kind, rec.Type, rec.Event),
		Role:      firstTrimmed(rec.Role, rec.Author),
		ToolName:  firstTrimmed(rec.ToolName, rec.Tool, rec.Name),
		Status:    firstTrimmed(rec.Status),
		Timestamp: firstTrimmed(rec.Timestamp, rec.TS, rec.CreatedAt, rec.Time),
	}
	if p := rec.Payload; p != nil {
		item.ID = firstNonEmpty(item.ID, firstTrimmed(p.ID, p.ItemID, p.CallID))
		if item.Kind == "" || item.Kind == "response_item" || item.Kind == "event_msg" {
			item.Kind = firstNonEmpty(firstTrimmed(p.Type, p.Kind), item.Kind)
		}
		item.Role = firstNonEmpty(item.Role, firstTrimmed(p.Role, p.Author))
		item.ToolName = firstNonEmpty(item.ToolName, firstTrimmed(p.ToolName, p.Tool, p.Name))
		item.Status = firstNonEmpty(item.Status, firstTrimmed(p.Status))
		item.Timestamp = firstNonEmpty(item.Timestamp, firstTrimmed(p.Timestamp, p.TS, p.CreatedAt, p.Time))
	}
	if tc := rec.ToolCall; tc != nil {
		item.ToolName = firstNonEmpty(item.ToolName, firstTrimmed(tc.Name, tc.ToolName, tc.Tool))
		item.ID = firstNonEmpty(item.ID, firstTrimmed(tc.ID, tc.CallID))
	}
	if item.ID == "" {
		if stepNum := firstTrimmed(string(rec.Step), string(rec.StepIndex), string(rec.StepIndexSnake)); stepNum != "" {
			item.ID = "step-" + stepNum
		}
	}
	item.Text = extractArchivedRecordText(&rec, 0)
	if item.Role == "" {
		item.Role = inferArchivedRoleFromKind(item.Kind)
	}
	return item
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
	sid, ok := s.cfg.Swarms.SwarmIDForConversation(convID)
	if !ok {
		return ""
	}
	snap, ok := s.cfg.Swarms.GetSwarmReadOnly(sid)
	if !ok || snap == nil {
		return ""
	}
	for _, mem := range snap.Members {
		if mem != nil && mem.ConversationID == convID && mem.Name != "" {
			return "@" + mem.Name + " (" + firstNonEmpty(snap.Title, snap.SwarmID) + ")"
		}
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
		tr.Items = make([]transcriptItem, 0, min(itemsField.Len(), maxTranscriptInitCap))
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
