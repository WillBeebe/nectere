// Package harness defines the host-agnostic runtime driver registry,
// capabilities metadata, transcript abstraction, and Driver interface used by
// Nectere across Antigravity and external CLI hosts (such as Codex and Cursor).
package harness

import (
	"bufio"
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io"
	"maps"
	"os"
	"slices"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/lsclient"
)

const (
	// HostAntigravity is the stable wire ID for the Antigravity Language Server host driver.
	HostAntigravity = activeconv.AntigravityHostID
	// HostCodex identifies the OpenAI Codex host driver.
	HostCodex = "codex"
	// HostCursor identifies the Cursor IDE / CLI host driver.
	HostCursor = "cursor"
	// HostClaude identifies the Claude Code CLI / Desktop host driver.
	HostClaude = "claude"
	// HostOpenCode identifies the OpenCode CLI / Desktop / Web host driver.
	HostOpenCode = "opencode"
	// HostAuto enables automatic host detection from NECTERE_HOST and runtime env.
	HostAuto = "auto"

	// EnvHost overrides the active host driver ("antigravity", "codex", "cursor", "claude", "opencode", or "auto").
	EnvHost = "NECTERE_HOST"
)

var (
	// ErrOffline indicates a driver was constructed in degraded offline mode
	// without a live host connection or client.
	ErrOffline = errors.New("harness: driver is offline")
	// ErrClosed indicates an operation was attempted after Driver.Close.
	ErrClosed = errors.New("harness: driver is closed")
	// ErrNotRegistered indicates no Factory is registered for the resolved host.
	ErrNotRegistered = errors.New("harness: host driver is not registered")
	// ErrUnsupported indicates an operation is unsupported by the active host driver.
	ErrUnsupported = errors.New("harness: operation not supported by host driver")
)

// Capabilities describes the runtime features supported by a host driver.
type Capabilities struct {
	SupportsAuxPane           bool   `json:"supports_aux_pane"`
	SupportsProactiveQuota    bool   `json:"supports_proactive_quota"`
	SupportsStreamableHTTPMCP bool   `json:"supports_streamable_http_mcp"`
	SupportsThreadFork        bool   `json:"supports_thread_fork"`
	SupportsTranscriptRead    bool   `json:"supports_transcript_read"`
	CrossFamilyNative         bool   `json:"cross_family_native"`
	ModelProfile              string `json:"model_profile,omitempty"`
}

// Meta identifies a host driver instance, connection status, and capabilities.
type Meta struct {
	Name         string       `json:"name"`
	DisplayName  string       `json:"display_name,omitempty"`
	Endpoint     string       `json:"endpoint,omitempty"`
	Connected    bool         `json:"connected"`
	Capabilities Capabilities `json:"capabilities"`
}

// TranscriptItem represents a normalized entry (message, tool call, step, or
// event) inside a host conversation transcript.
type TranscriptItem struct {
	ID        string `json:"id,omitempty"`
	Role      string `json:"role,omitempty"`
	Kind      string `json:"kind,omitempty"`
	Text      string `json:"text,omitempty"`
	ToolName  string `json:"tool_name,omitempty"`
	Status    string `json:"status,omitempty"`
	Timestamp string `json:"timestamp,omitempty"`
}

// Transcript holds normalized transcript items and metadata for a host conversation.
type Transcript struct {
	ConversationID string           `json:"conversation_id"`
	Driver         string           `json:"driver,omitempty"`
	Title          string           `json:"title,omitempty"`
	Status         string           `json:"status,omitempty"`
	UpdatedAt      string           `json:"updated_at,omitempty"`
	Items          []TranscriptItem `json:"items"`
}

// TranscriptProvider is an optional Driver capability interface for fetching a
// conversation's transcript across host harnesses.
type TranscriptProvider interface {
	GetTranscript(ctx context.Context, conversationID string) (*Transcript, error)
}

// TailTranscriptProvider is an optional TranscriptProvider extension that bounds
// transcript reads to the newest limit items (when limit > 0) without loading
// the full transcript into memory.
type TailTranscriptProvider interface {
	GetTranscriptTail(ctx context.Context, conversationID string, limit int) (*Transcript, error)
}

// Driver is the host-agnostic runtime interface consumed by Nectere.
// It embeds lsclient.API for 100% drop-in compatibility with existing engine,
// coordinator, swarm, server, MCP, and Comlink callers, and adds host metadata
// and lifecycle teardown.
type Driver interface {
	lsclient.API
	DriverMeta() Meta
	Close() error
}

// Config configures opening a Driver via Open.
type Config struct {
	Host                string
	PluginRoot          string
	DataDir             string
	AgentsDir           string
	CodexBin            string
	CursorBin           string
	ClaudeBin           string
	OpenCodeBin         string
	ApprovalPolicy      string
	MCPURL              string
	CodexArgs           []string
	CursorArgs          []string
	ClaudeArgs          []string
	OpenCodeArgs        []string
	ExtraEnv            map[string]string
	AgentPromptResolver func(agentName string) string
	ExecTokenResolver   func(convID string) string

	// Optional host-specific configuration fields.
	PluginDataDir string
	BrainDir      string
	WorkspaceDir  string
	Endpoint      string
	AuthToken     string
	LSClient      *lsclient.Client
	RequireOnline bool
	Options       map[string]any
}

// LookupEnv looks up key in Config.ExtraEnv before falling back to os.LookupEnv.
func (c Config) LookupEnv(key string) (string, bool) {
	if key == "" {
		return "", false
	}
	if c.ExtraEnv != nil {
		if v, ok := c.ExtraEnv[key]; ok {
			return v, true
		}
	}
	return os.LookupEnv(key)
}

// CloneEnvMap returns a shallow copy of Config.ExtraEnv (or nil when empty).
func (c Config) CloneEnvMap() map[string]string {
	if len(c.ExtraEnv) == 0 {
		return nil
	}
	return maps.Clone(c.ExtraEnv)
}

// ParseTranscriptJSONL decodes raw JSONL transcript bytes into normalized
// TranscriptItem records while tolerating non-JSON or arbitrarily long lines.
func ParseTranscriptJSONL(raw []byte) []TranscriptItem {
	if len(bytes.TrimSpace(raw)) == 0 {
		return nil
	}
	return ParseTranscriptReader(bytes.NewReader(raw), 0, 0)
}

// ParseTranscriptReader streams JSONL transcript lines from r without buffering
// the full file in memory. When maxBytes > 0, scanning stops at maxBytes (ignoring
// any partial line that crosses the cap). When limit > 0, only the newest limit
// items are retained via a bounded ring buffer.
func ParseTranscriptReader(r io.Reader, maxBytes int64, limit int) []TranscriptItem {
	if r == nil {
		return nil
	}
	if maxBytes > 0 {
		r = io.LimitReader(r, maxBytes+1)
	}
	reader := bufio.NewReaderSize(r, 32*1024)

	var (
		items   []TranscriptItem
		ring    []TranscriptItem
		ringIdx int
		ringCnt int
		readTot int64
	)
	if limit > 0 {
		ring = make([]TranscriptItem, limit)
	}

	for idx := 0; ; {
		lineBytes, err := reader.ReadBytes('\n')
		readTot += int64(len(lineBytes))
		if maxBytes > 0 && readTot > maxBytes {
			// Drop any trailing partial line that crossed maxBytes (matching
			// LastIndexByte('\n') truncation without buffering maxBytes).
			break
		}
		trimmed := bytes.TrimSpace(lineBytes)
		if len(trimmed) > 0 {
			item := parseTranscriptLine(idx, trimmed)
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
		out := make([]TranscriptItem, ringCnt)
		start := 0
		if ringCnt == limit {
			start = ringIdx
		}
		for i := range ringCnt {
			out[i] = ring[(start+i)%limit]
		}
		return slices.Clone(out)
	}
	return items
}

type tailRawLine struct {
	data   []byte
	offset int64
}

// joinReversedCarry concatenates prefix followed by revParts in reverse order in
// a single O(L) allocation, avoiding O(L^2 / chunkSize) repeated reallocations
// on multi-megabyte single lines.
func joinReversedCarry(prefix []byte, revParts [][]byte, revTotal int) []byte {
	total := len(prefix) + revTotal
	if total == 0 {
		return nil
	}
	if len(revParts) == 0 {
		return prefix
	}
	if len(prefix) == 0 && len(revParts) == 1 {
		return revParts[0]
	}
	combined := make([]byte, total)
	off := copy(combined, prefix)
	for i := len(revParts) - 1; i >= 0; i-- {
		off += copy(combined[off:], revParts[i])
	}
	return combined
}

// ReadTranscriptTailFile reads normalized transcript items from f without calling
// io.ReadAll on up to maxBytes. When limit > 0, it performs a reverse tail-scan
// from EOF using bounded 64 KiB chunks (joining multi-chunk lines once in O(L))
// and returns slices.Clone of the newest limit items. For non-JSON raw lines,
// fallback IDs use "line-<i>" when the entire file was scanned from BOF, and
// stable byte-offset IDs ("line-off-<byteOffset>") on partial tail scans so IDs
// do not shift as new lines are appended. When limit <= 0, it streams via
// ParseTranscriptReader.
func ReadTranscriptTailFile(f *os.File, fileSize, maxBytes int64, limit int) ([]TranscriptItem, error) {
	if f == nil {
		return nil, nil
	}
	if limit <= 0 {
		return ParseTranscriptReader(f, maxBytes, 0), nil
	}
	if fileSize <= 0 {
		return nil, nil
	}
	if maxBytes <= 0 {
		maxBytes = 128 << 20
	}

	const tailChunkSize = 64 * 1024
	buf := make([]byte, tailChunkSize)
	lines := make([]tailRawLine, 0, min(limit, 64))
	var carryParts [][]byte
	var carryBytes int
	pos := fileSize
	lastEnd := 0
	var scanned int64

	for pos > 0 && scanned < maxBytes && len(lines) < limit {
		step := min(int64(tailChunkSize), pos, maxBytes-scanned)
		if step <= 0 {
			break
		}
		start := pos - step
		n, err := f.ReadAt(buf[:step], start)
		if n > 0 {
			if n < int(step) {
				// Concurrent truncation left a gap before previous chunks; discard partial carry.
				carryParts = carryParts[:0]
				carryBytes = 0
			}
			chunk := buf[:n]
			scanned += int64(n)
			pos = start
			end := len(chunk)
			for end > 0 && len(lines) < limit {
				nl := bytes.LastIndexByte(chunk[:end], '\n')
				if nl >= 0 {
					seg := chunk[nl+1 : end]
					lineOffset := start + int64(nl+1)
					if len(carryParts) > 0 {
						joined := joinReversedCarry(seg, carryParts, carryBytes)
						carryParts = carryParts[:0]
						carryBytes = 0
						if trimmed := bytes.TrimSpace(joined); len(trimmed) > 0 {
							lines = append(lines, tailRawLine{data: trimmed, offset: lineOffset})
						}
					} else if trimmed := bytes.TrimSpace(seg); len(trimmed) > 0 {
						lines = append(lines, tailRawLine{data: bytes.Clone(trimmed), offset: lineOffset})
					}
					end = nl
				} else {
					seg := chunk[:end]
					if len(seg) > 0 {
						carryParts = append(carryParts, bytes.Clone(seg))
						carryBytes += len(seg)
					}
					end = 0
				}
			}
			lastEnd = end
		}
		if err != nil && !errors.Is(err, io.EOF) {
			return nil, err
		}
		if n == 0 {
			break
		}
	}

	if pos == 0 && lastEnd == 0 && len(carryParts) > 0 && len(lines) < limit {
		joined := joinReversedCarry(nil, carryParts, carryBytes)
		if trimmed := bytes.TrimSpace(joined); len(trimmed) > 0 {
			lines = append(lines, tailRawLine{data: trimmed, offset: 0})
		}
	}
	if len(lines) == 0 {
		return nil, nil
	}
	slices.Reverse(lines)
	scannedAllFromBOF := pos == 0 && lastEnd == 0
	items := make([]TranscriptItem, len(lines))
	for i, l := range lines {
		rawID := ""
		if !scannedAllFromBOF {
			rawID = "line-off-" + strconv.FormatInt(l.offset, 10)
		}
		items[i] = parseTranscriptLineWithRawID(i, rawID, l.data)
	}
	return slices.Clone(items), nil
}

func parseTranscriptLine(index int, line []byte) TranscriptItem {
	return parseTranscriptLineWithRawID(index, "", line)
}

func parseTranscriptLineWithRawID(index int, rawID string, line []byte) TranscriptItem {
	var obj map[string]any
	if err := json.Unmarshal(line, &obj); err != nil || obj == nil {
		id := rawID
		if id == "" {
			id = "line-" + strconv.Itoa(index)
		}
		return TranscriptItem{
			ID:   id,
			Kind: "raw",
			Text: string(line),
		}
	}

	item := TranscriptItem{
		ID:        firstStr(obj, "id", "item_id", "call_id", "step_id"),
		Kind:      firstStr(obj, "kind", "type", "event"),
		Role:      firstStr(obj, "role", "author"),
		ToolName:  firstStr(obj, "tool_name", "tool", "name"),
		Status:    firstStr(obj, "status"),
		Timestamp: firstStr(obj, "timestamp", "ts", "created_at", "time"),
	}

	if payload, ok := obj["payload"].(map[string]any); ok {
		if item.ID == "" {
			item.ID = firstStr(payload, "id", "item_id", "call_id")
		}
		if item.Kind == "" || item.Kind == "response_item" || item.Kind == "event_msg" {
			if pk := firstStr(payload, "type", "kind"); pk != "" {
				item.Kind = pk
			}
		}
		if item.Role == "" {
			item.Role = firstStr(payload, "role", "author")
		}
		if item.ToolName == "" {
			item.ToolName = firstStr(payload, "tool_name", "tool", "name")
		}
		if item.Status == "" {
			item.Status = firstStr(payload, "status")
		}
		if item.Timestamp == "" {
			item.Timestamp = firstStr(payload, "timestamp", "ts", "created_at", "time")
		}
	}

	if msgMap, ok := obj["message"].(map[string]any); ok {
		if item.ID == "" {
			item.ID = firstStr(msgMap, "id", "item_id", "call_id")
		}
		if item.Role == "" {
			item.Role = firstStr(msgMap, "role", "author")
		}
		if item.ToolName == "" {
			item.ToolName = firstStr(msgMap, "tool_name", "tool", "name")
		}
		if item.Status == "" {
			item.Status = firstStr(msgMap, "status")
		}
	}

	if tc, ok := obj["toolCall"].(map[string]any); ok {
		if item.ToolName == "" {
			item.ToolName = firstStr(tc, "name", "toolName", "tool")
		}
		if item.ID == "" {
			item.ID = firstStr(tc, "id", "callId")
		}
	}

	if item.ID == "" {
		if stepNum, ok := stepIndexString(obj); ok {
			item.ID = "step-" + stepNum
		}
	}

	item.Text = extractTranscriptText(obj)
	if item.Role == "" {
		item.Role = inferRoleFromKind(item.Kind)
	}
	return item
}

func stepIndexString(obj map[string]any) (string, bool) {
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

func firstStr(m map[string]any, keys ...string) string {
	for _, k := range keys {
		if s, ok := m[k].(string); ok {
			if t := strings.TrimSpace(s); t != "" {
				return t
			}
		}
	}
	return ""
}

func extractTranscriptText(obj map[string]any) string {
	if direct := firstStr(obj, "text", "msg", "message", "output", "summary"); direct != "" {
		return direct
	}
	if s, ok := obj["content"].(string); ok && strings.TrimSpace(s) != "" {
		return strings.TrimSpace(s)
	}
	if pr, ok := obj["plannerResponse"].(map[string]any); ok {
		if t := firstStr(pr, "modifiedResponse", "response"); t != "" {
			return t
		}
	}
	if ui, ok := obj["userInput"].(map[string]any); ok {
		if t := firstStr(ui, "userResponse", "text"); t != "" {
			return t
		}
		if parts, ok := ui["items"].([]any); ok {
			if joined := joinContentText(parts); joined != "" {
				return joined
			}
		}
	}
	if rc, ok := obj["runCommand"].(map[string]any); ok {
		if t := firstStr(rc, "commandLine", "command", "combinedOutput"); t != "" {
			return t
		}
	}
	if em, ok := obj["errorMessage"].(map[string]any); ok {
		if inner, ok := em["error"].(map[string]any); ok {
			if t := firstStr(inner, "userErrorMessage", "message"); t != "" {
				return t
			}
		}
	}
	if msgMap, ok := obj["message"].(map[string]any); ok {
		if t := extractTranscriptText(msgMap); t != "" {
			return t
		}
	}
	if payload, ok := obj["payload"].(map[string]any); ok {
		if t := extractTranscriptText(payload); t != "" {
			return t
		}
		if parts, ok := payload["content"].([]any); ok {
			if joined := joinContentText(parts); joined != "" {
				return joined
			}
		}
	}
	if parts, ok := obj["content"].([]any); ok {
		if joined := joinContentText(parts); joined != "" {
			return joined
		}
	}
	return ""
}

func joinContentText(parts []any) string {
	var b strings.Builder
	for _, p := range parts {
		m, ok := p.(map[string]any)
		if !ok {
			continue
		}
		if t := firstStr(m, "text", "message"); t != "" {
			if b.Len() > 0 {
				b.WriteByte('\n')
			}
			b.WriteString(t)
		}
	}
	return b.String()
}

func sanitizeDriverFariText(s string) string {
	for i := 0; i < len(s); i++ {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

func inferRoleFromKind(kind string) string {
	low := sanitizeDriverFariText(strings.ToLower(strings.TrimSpace(kind)))
	in := DefaultDecideDriverRoleFromKindInput()
	if len(low) <= 2048 {
		in.Kind = low
		res, err := DecideDriverRoleFromKind(in)
		if err != nil || res == "none" {
			return ""
		}
		return res
	}
	in.CanExact = []uint16{0}
	prior := "none"
	const step = 2048 - 64
	for off := 0; off < len(low); off += step {
		end := min(off+2048, len(low))
		in.Kind = low[off:end]
		in.PriorRole = prior
		res, err := DecideDriverRoleFromKind(in)
		if err == nil {
			prior = res
		}
		if end == len(low) {
			break
		}
	}
	if prior == "none" {
		return ""
	}
	return prior
}
