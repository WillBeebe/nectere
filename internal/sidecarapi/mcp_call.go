package sidecarapi

import (
	"bytes"
	"crypto/subtle"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"log"
	"net/http"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/reviewhttp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// DecodeJSONWithWriter decodes a bounded JSON body (up to reviewhttp.MaxJSONBodyBytes),
// returning nil for nil or whitespace-only bodies.
func DecodeJSONWithWriter(w http.ResponseWriter, r *http.Request, dst any) error {
	if r == nil || r.Body == nil {
		return nil
	}
	reader := http.MaxBytesReader(w, r.Body, reviewhttp.MaxJSONBodyBytes)
	raw, err := io.ReadAll(reader)
	if err != nil || len(bytes.TrimSpace(raw)) == 0 {
		return err
	}
	return json.Unmarshal(raw, dst)
}

// WriteDecodeErr translates MaxBytesError to HTTP 413 and other decode errors to HTTP 400.
func WriteDecodeErr(w http.ResponseWriter, err error, badMsg string) {
	var maxErr *http.MaxBytesError
	if errors.As(err, &maxErr) {
		WriteErr(w, http.StatusRequestEntityTooLarge, "request body too large")
		return
	}
	msg := strings.TrimSpace(badMsg)
	if msg == "" {
		msg = err.Error()
	}
	WriteErr(w, http.StatusBadRequest, msg)
}

// ParseRawMCPArgsObject parses a JSON object into raw field values while
// tolerating empty/whitespace or null input (returning nil, nil) and rejecting
// non-objects, duplicate keys, and trailing tokens.
func ParseRawMCPArgsObject(raw json.RawMessage) (map[string]json.RawMessage, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	dec := json.NewDecoder(bytes.NewReader(trimmed))
	tok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	delim, ok := tok.(json.Delim)
	if !ok || delim != '{' {
		return nil, errors.New("mcp arguments must be a JSON object")
	}
	out := make(map[string]json.RawMessage)
	for dec.More() {
		keyTok, err := dec.Token()
		if err != nil {
			return nil, err
		}
		key, ok := keyTok.(string)
		if !ok {
			return nil, errors.New("mcp argument key must be a string")
		}
		if _, dup := out[key]; dup {
			return nil, fmt.Errorf("duplicate mcp argument key %q", key)
		}
		var val json.RawMessage
		if err := dec.Decode(&val); err != nil {
			return nil, err
		}
		out[key] = val
	}
	endTok, err := dec.Token()
	if err != nil {
		return nil, err
	}
	if endTok != json.Delim('}') {
		return nil, errors.New("expected closing brace for mcp arguments")
	}
	if _, err := dec.Token(); err != io.EOF {
		return nil, errors.New("unexpected trailing data in mcp arguments")
	}
	return out, nil
}

// BindExecTokenToMCPRawArgs prevents POST /api/mcp/call callers authenticated via
// an HTTP exec bearer token from smuggling a different, null, non-string, or
// case-variant _caller_exec_token in raw JSON arguments, and injects the
// verified header token when omitted.
func BindExecTokenToMCPRawArgs(r *http.Request, args map[string]json.RawMessage) (map[string]json.RawMessage, string) {
	ec, ok := ExecContextFromRequest(r)
	if !ok {
		return args, ""
	}
	if args == nil {
		args = make(map[string]json.RawMessage, 1)
	}
	for k := range args {
		if k != activeconv.CallerExecTokenField && strings.EqualFold(k, activeconv.CallerExecTokenField) {
			return nil, "exec token mismatch between HTTP header and MCP arguments"
		}
	}
	if rawTok, exists := args[activeconv.CallerExecTokenField]; exists {
		var bodyTok string
		trimmed := bytes.TrimSpace(rawTok)
		if len(trimmed) > 0 && !bytes.Equal(trimmed, []byte("null")) {
			if err := json.Unmarshal(trimmed, &bodyTok); err != nil {
				return nil, "exec token mismatch between HTTP header and MCP arguments"
			}
		}
		bodyTok = strings.TrimSpace(bodyTok)
		if subtle.ConstantTimeCompare([]byte(bodyTok), []byte(ec.Token)) != 1 {
			return nil, "exec token mismatch between HTTP header and MCP arguments"
		}
		return args, ""
	}
	encoded, err := json.Marshal(ec.Token)
	if err != nil {
		return nil, "exec token encoding failed"
	}
	args[activeconv.CallerExecTokenField] = json.RawMessage(encoded)
	return args, ""
}

// RawArgsToMetaMap converts raw JSON arguments into a decoded map using json.Number.
func RawArgsToMetaMap(raw map[string]json.RawMessage) map[string]any {
	if len(raw) == 0 {
		return nil
	}
	out := make(map[string]any, len(raw))
	for k, v := range raw {
		trimmed := bytes.TrimSpace(v)
		if len(trimmed) == 0 {
			continue
		}
		var val any
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		dec.UseNumber()
		if err := dec.Decode(&val); err == nil {
			out[k] = val
		}
	}
	return out
}

// FirstMCPText returns the first non-empty text block in res, truncated to 240 bytes.
func FirstMCPText(res mcp.CallResult) string {
	for _, b := range res.Content {
		if t := strings.TrimSpace(b.Text); t != "" {
			if len(t) > 240 {
				return t[:240] + "..."
			}
			return t
		}
	}
	return ""
}

// ContainsAnyFold reports whether msg contains any substr case-insensitively.
func ContainsAnyFold(msg string, substrs ...string) bool {
	lo := strings.ToLower(msg)
	return slices.ContainsFunc(substrs, func(s string) bool { return strings.Contains(lo, s) })
}

// IsHMACRejectionText reports whether msg describes a caller identity or exec token rejection.
func IsHMACRejectionText(msg string) bool {
	return ContainsAnyFold(msg, "caller identity verification failed", "invalid caller identity signature",
		"unverified caller identity", "exec token verification failed", "exec token binding failed", "exec token scope mismatch")
}

// IsDiskErrorText reports whether msg matches a filesystem space, quota, read-only, or I/O error.
func IsDiskErrorText(msg string) bool {
	return ContainsAnyFold(msg, "no space left on device", "enospc", "disk quota exceeded", "read-only file system", "input/output error")
}

// HandleMCPCall serves POST /api/mcp/call with strict raw argument validation,
// FariTaskRole restriction, exec-token binding, sidecar header auth propagation,
// error/latency logging, and optional DashboardLink / OnMCPToolSuccess hooks.
func (c Config) HandleMCPCall(w http.ResponseWriter, r *http.Request) {
	if c.MCP == nil {
		WriteErr(w, http.StatusServiceUnavailable, "MCP executor unavailable")
		return
	}
	var rawBody json.RawMessage
	if err := DecodeJSONWithWriter(w, r, &rawBody); err != nil {
		WriteDecodeErr(w, err, "")
		return
	}
	topFields, err := ParseRawMCPArgsObject(rawBody)
	if err != nil {
		WriteDecodeErr(w, err, "")
		return
	}
	var reqName string
	if rawName, ok := topFields["name"]; ok && len(bytes.TrimSpace(rawName)) > 0 && !bytes.Equal(bytes.TrimSpace(rawName), []byte("null")) {
		if err := json.Unmarshal(rawName, &reqName); err != nil {
			WriteDecodeErr(w, err, "")
			return
		}
	}
	rawArgs, err := ParseRawMCPArgsObject(topFields["arguments"])
	if err != nil {
		WriteDecodeErr(w, err, "")
		return
	}
	if ec, ok := ExecContextFromRequest(r); ok && ec.Claims.Role == swarm.FariTaskRole && mcp.NormalizeToolName(reqName) != "nex_fari" {
		WriteErr(w, http.StatusForbidden, "remote task permits only nex_fari")
		return
	}
	if reqName == mcp.DashboardLinkTool && c.DashboardLink != nil {
		reviewhttp.WriteJSON(w, http.StatusOK, c.DashboardLink(r, RawArgsToMetaMap(rawArgs)))
		return
	}
	boundRawArgs, bindErr := BindExecTokenToMCPRawArgs(r, rawArgs)
	if bindErr != "" {
		WriteErr(w, http.StatusForbidden, bindErr)
		return
	}
	start := time.Now()
	execCtx := r.Context()
	if c.IsSidecarHeaderAuth(r) {
		execCtx = mcp.WithSidecarTokenAuth(execCtx)
		execCtx = mcp.WithBridgeSession(execCtx, r.Header.Get(mcp.HeaderBridgeSession))
	}
	res := c.MCP.ExecuteRaw(execCtx, reqName, boundRawArgs)
	dur := time.Since(start)
	if res.IsError {
		errMsg, kind := FirstMCPText(res), "mcp_error"
		if IsHMACRejectionText(errMsg) {
			kind = "hmac_rejected"
		} else if IsDiskErrorText(errMsg) {
			kind = "disk_error"
		}
		log.Printf("[nectere/error] %s tool=%s duration_ms=%d error=%q", kind, reqName, dur.Milliseconds(), errMsg)
	}
	if dur > c.slowThreshold() {
		log.Printf("[nectere/rpc] slow_mcp tool=%s is_error=%v duration_ms=%d", reqName, res.IsError, dur.Milliseconds())
	}
	if !res.IsError && c.OnMCPToolSuccess != nil {
		c.OnMCPToolSuccess(reqName, RawArgsToMetaMap(boundRawArgs), res)
	}
	reviewhttp.WriteJSON(w, http.StatusOK, res)
}
