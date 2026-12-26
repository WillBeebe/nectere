package exthelper

import (
	"encoding/json"
	"errors"
	"fmt"
	"net"
	"net/url"
	"os"
	"strings"
	"time"
)

const (
	// ProtocolVersion is the Style #3 interactive executable agent NDJSON protocol version.
	ProtocolVersion = 1
	// MaxProtocolLineBytes is the scanner limit for a single frame, including its newline.
	MaxProtocolLineBytes = 8 << 20

	// ExecAuthEnvelopeVersion is the canonical schema version for ExecAuthEnvelope.
	ExecAuthEnvelopeVersion = 1
	// ExecConvIDPrefix marks synthetic conversation IDs derived for executable members.
	ExecConvIDPrefix = "exec:"

	// HeaderExecToken is the loopback HTTP header carrying a member-scoped exec bearer token.
	HeaderExecToken = "X-Nectere-Exec-Token"
	// CallerExecTokenField is the MCP call argument key carrying the member-scoped exec token.
	CallerExecTokenField = "_caller_exec_token"

	EnvExecAuthEnvelope  = "NECTERE_EXEC_AUTH_ENVELOPE"
	EnvExecSidecarURL    = "NECTERE_SIDECAR_URL"
	EnvExecToken         = "NECTERE_EXEC_TOKEN"
	EnvExecSwarmID       = "NECTERE_SWARM_ID"
	EnvExecMemberName    = "NECTERE_MEMBER_NAME"
	EnvExecRole          = "NECTERE_MEMBER_ROLE"
	EnvExecPublicID      = "NECTERE_PUBLIC_ID"
	EnvExecConvID        = "NECTERE_CONV_ID"
	EnvExecWorkspaceRoot = "NECTERE_WORKSPACE_ROOT"
)

// ErrInvalidExecAuthEnvelope reports a malformed, incomplete, or non-loopback
// ExecAuthEnvelope. Authority verification against live state stays in Nectere.
var ErrInvalidExecAuthEnvelope = errors.New("nectere execauth: invalid Style #3 executable auth envelope")

// sensitiveSubprocessEnvKeys lists host and sidecar authentication/control
// environment variables stripped before running helper child subprocesses.
// Proxy variables (HTTP_PROXY, HTTPS_PROXY, NO_PROXY) are preserved so child
// tools honor sandbox egress settings while HTTPClient bypasses proxies for
// loopback sidecar traffic.
var sensitiveSubprocessEnvKeys = map[string]struct{}{
	"ANTIGRAVITY_SIDECAR_UI_TOKEN": {},
	"ANTIGRAVITY_CSRF_TOKEN":       {},
	"ANTIGRAVITY_LS_ADDRESS":       {},
	"NECTERE_RUNTIME_FILE":         {},
	"ANTIGRAVITY_DAG_RUNTIME_FILE": {},
}

// ExecAuthEnvelope is the canonical member-scoped identity delivered in an init
// frame or bootstrap environment. Never log the raw token or forward it to child
// processes. Token issuance, live verification, grant decisions, revocation, and
// host policy remain in the Nectere host.
type ExecAuthEnvelope struct {
	Version        int       `json:"version"`
	SidecarURL     string    `json:"sidecar_url"`
	ExecToken      string    `json:"exec_token"`
	SwarmID        string    `json:"swarm_id"`
	MemberName     string    `json:"member_name"`
	Role           string    `json:"role"`
	PublicID       string    `json:"public_id"`
	ConversationID string    `json:"conversation_id,omitempty"`
	WorkspaceRoot  string    `json:"workspace_root,omitempty"`
	ExpiresAt      time.Time `json:"expires_at,omitempty"`
}

// Normalize returns a canonical copy of e with whitespace trimmed, trailing
// slashes removed from SidecarURL, Version defaulted to ExecAuthEnvelopeVersion,
// and ConversationID derived from SwarmID and MemberName when omitted.
func (e ExecAuthEnvelope) Normalize() ExecAuthEnvelope {
	for _, p := range []*string{
		&e.SidecarURL, &e.ExecToken, &e.SwarmID, &e.MemberName,
		&e.Role, &e.PublicID, &e.ConversationID, &e.WorkspaceRoot,
	} {
		*p = strings.TrimSpace(*p)
	}
	e.SidecarURL = strings.TrimRight(e.SidecarURL, "/")
	if e.Version == 0 {
		e.Version = ExecAuthEnvelopeVersion
	}
	if e.ConversationID == "" && e.SwarmID != "" && e.MemberName != "" {
		e.ConversationID = ExecConvID(e.SwarmID, e.MemberName)
	}
	return e
}

// Validate checks structural, control-character, version, and loopback URL
// invariants on e.
func (e ExecAuthEnvelope) Validate() error {
	return ValidateExecAuthEnvelope(e)
}

// String redacts ExecToken so accidental %v/%s formatting cannot leak credentials.
func (e ExecAuthEnvelope) String() string {
	tok := ""
	if e.ExecToken != "" {
		tok = "[REDACTED]"
	}
	return fmt.Sprintf(
		"ExecAuthEnvelope{Version:%d SidecarURL:%q ExecToken:%q SwarmID:%q MemberName:%q Role:%q PublicID:%q ConversationID:%q WorkspaceRoot:%q}",
		e.Version, e.SidecarURL, tok, e.SwarmID, e.MemberName, e.Role, e.PublicID, e.ConversationID, e.WorkspaceRoot,
	)
}

// GoString redacts ExecToken so %#v formatting cannot leak credentials.
func (e ExecAuthEnvelope) GoString() string {
	return e.String()
}

// ExecConvID constructs the canonical synthetic conversation ID for an
// executable member.
func ExecConvID(swarmID, memberName string) string {
	s, m := strings.TrimSpace(swarmID), strings.TrimSpace(memberName)
	if s == "" || m == "" {
		return ""
	}
	return ExecConvIDPrefix + s + ":" + m
}

// IsExecConvID reports whether convID has the executable member prefix.
func IsExecConvID(convID string) bool {
	return strings.HasPrefix(strings.TrimSpace(convID), ExecConvIDPrefix)
}

// IsLoopbackURL reports whether rawURL is an http or https URL without userinfo
// targeting the local loopback interface (localhost, 127.0.0.0/8, or ::1).
func IsLoopbackURL(rawURL string) bool {
	u, err := url.Parse(strings.TrimSpace(rawURL))
	if err != nil {
		return false
	}
	scheme := strings.ToLower(u.Scheme)
	if scheme != "http" && scheme != "https" {
		return false
	}
	if u.User != nil {
		return false
	}
	host := strings.TrimSpace(u.Hostname())
	if host == "" {
		return false
	}
	if strings.EqualFold(host, "localhost") {
		return true
	}
	ip := net.ParseIP(host)
	return ip != nil && ip.IsLoopback()
}

func hasControlChar(s string) bool {
	return strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 || r == 0x7f })
}

// ValidateExecAuthEnvelope checks version, control-character, loopback URL, and
// mandatory member-scoping fields of env.
func ValidateExecAuthEnvelope(env ExecAuthEnvelope) error {
	if env.Version != 0 && env.Version != ExecAuthEnvelopeVersion {
		return fmt.Errorf("%w: unsupported version %d", ErrInvalidExecAuthEnvelope, env.Version)
	}
	for _, s := range []string{
		env.SidecarURL, env.ExecToken, env.SwarmID, env.MemberName,
		env.Role, env.PublicID, env.ConversationID, env.WorkspaceRoot,
	} {
		if hasControlChar(s) {
			return fmt.Errorf("%w: control character in auth envelope", ErrInvalidExecAuthEnvelope)
		}
	}
	n := env.Normalize()
	if n.SidecarURL == "" || !IsLoopbackURL(n.SidecarURL) {
		return fmt.Errorf("%w: sidecar_url %q must be a valid loopback URL", ErrInvalidExecAuthEnvelope, n.SidecarURL)
	}
	if u, err := url.Parse(n.SidecarURL); err != nil || u.RawQuery != "" || u.Fragment != "" {
		return fmt.Errorf("%w: sidecar_url %q must not include query or fragment", ErrInvalidExecAuthEnvelope, n.SidecarURL)
	}
	if n.ExecToken == "" || n.SwarmID == "" || n.MemberName == "" || n.Role == "" || n.PublicID == "" {
		return fmt.Errorf("%w: exec_token, swarm_id, member_name, role, and public_id are required", ErrInvalidExecAuthEnvelope)
	}
	return nil
}

// MarshalExecAuthEnvelope validates, normalizes, and JSON-encodes env.
func MarshalExecAuthEnvelope(env ExecAuthEnvelope) (string, error) {
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return "", err
	}
	b, err := json.Marshal(env.Normalize())
	if err != nil {
		return "", fmt.Errorf("%w: %v", ErrInvalidExecAuthEnvelope, err)
	}
	return string(b), nil
}

// ParseExecAuthEnvelope parses and validates either a bare ExecAuthEnvelope JSON
// payload or an init-frame wrapper {"exec_auth": ...}.
func ParseExecAuthEnvelope(raw []byte) (ExecAuthEnvelope, error) {
	trimmed := strings.TrimSpace(string(raw))
	if trimmed == "" {
		return ExecAuthEnvelope{}, fmt.Errorf("%w: empty payload", ErrInvalidExecAuthEnvelope)
	}
	var env ExecAuthEnvelope
	var wrapper struct {
		ExecAuth *ExecAuthEnvelope `json:"exec_auth"`
	}
	if err := json.Unmarshal([]byte(trimmed), &wrapper); err == nil && wrapper.ExecAuth != nil {
		env = *wrapper.ExecAuth
	} else if err := json.Unmarshal([]byte(trimmed), &env); err != nil {
		return ExecAuthEnvelope{}, fmt.Errorf("%w: %v", ErrInvalidExecAuthEnvelope, err)
	}
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return ExecAuthEnvelope{}, err
	}
	return env.Normalize(), nil
}

// ExecAuthEnvelopeToEnv serializes env into KEY=VALUE environment entries for
// launching an authenticated helper process.
func ExecAuthEnvelopeToEnv(env ExecAuthEnvelope) ([]string, error) {
	raw, err := MarshalExecAuthEnvelope(env)
	if err != nil {
		return nil, err
	}
	n := env.Normalize()
	out := []string{
		EnvExecAuthEnvelope + "=" + raw,
		EnvExecSidecarURL + "=" + n.SidecarURL,
		EnvExecToken + "=" + n.ExecToken,
		EnvExecSwarmID + "=" + n.SwarmID,
		EnvExecMemberName + "=" + n.MemberName,
		EnvExecRole + "=" + n.Role,
		EnvExecPublicID + "=" + n.PublicID,
		EnvExecConvID + "=" + n.ConversationID,
	}
	if n.WorkspaceRoot != "" {
		out = append(out, EnvExecWorkspaceRoot+"="+n.WorkspaceRoot)
	}
	return out, nil
}

// ParseExecAuthEnvelopeFromEnv reads and validates an ExecAuthEnvelope from
// environment lookup getenv (defaulting to os.Getenv). When none of the primary
// bootstrap variables (NECTERE_EXEC_AUTH_ENVELOPE, NECTERE_SIDECAR_URL, or
// NECTERE_EXEC_TOKEN) are set, it returns (zero, false, nil).
func ParseExecAuthEnvelopeFromEnv(getenv func(string) string) (ExecAuthEnvelope, bool, error) {
	if getenv == nil {
		getenv = os.Getenv
	}
	rawEnv := strings.TrimSpace(getenv(EnvExecAuthEnvelope))
	if rawEnv == "" && strings.TrimSpace(getenv(EnvExecSidecarURL)) == "" && strings.TrimSpace(getenv(EnvExecToken)) == "" {
		return ExecAuthEnvelope{}, false, nil
	}
	var env ExecAuthEnvelope
	if rawEnv != "" {
		if err := json.Unmarshal([]byte(rawEnv), &env); err != nil {
			return ExecAuthEnvelope{}, true, fmt.Errorf("%w: parse %s: %v", ErrInvalidExecAuthEnvelope, EnvExecAuthEnvelope, err)
		}
	}
	for _, kv := range []struct {
		key string
		dst *string
	}{
		{EnvExecSidecarURL, &env.SidecarURL},
		{EnvExecToken, &env.ExecToken},
		{EnvExecSwarmID, &env.SwarmID},
		{EnvExecMemberName, &env.MemberName},
		{EnvExecRole, &env.Role},
		{EnvExecPublicID, &env.PublicID},
		{EnvExecConvID, &env.ConversationID},
		{EnvExecWorkspaceRoot, &env.WorkspaceRoot},
	} {
		if v := strings.TrimSpace(getenv(kv.key)); v != "" {
			*kv.dst = v
		}
	}
	if err := ValidateExecAuthEnvelope(env); err != nil {
		return ExecAuthEnvelope{}, true, err
	}
	return env.Normalize(), true, nil
}

// ExtractAndStripExecToken reads and removes CallerExecTokenField from args.
// It performs field extraction only; token verification remains in the host.
func ExtractAndStripExecToken(args map[string]any) (string, bool) {
	if args == nil {
		return "", false
	}
	raw, ok := args[CallerExecTokenField]
	if !ok {
		return "", false
	}
	delete(args, CallerExecTokenField)
	s, _ := raw.(string)
	s = strings.TrimSpace(s)
	return s, s != ""
}

// NormalizeToolName strips host/MCP server prefixes from Nectere tool names,
// returning the canonical bare tool name (for example "nex_witness_review").
func NormalizeToolName(name string) string {
	n := strings.TrimSpace(name)
	if strings.HasPrefix(n, "mcp_") {
		if idx := strings.Index(n, "_nex_"); idx >= 0 {
			return n[idx+1:]
		}
		return strings.TrimPrefix(n, "mcp_nectere_")
	}
	if strings.HasPrefix(n, "nectere_nex_") {
		return n[len("nectere_"):]
	}
	for _, sep := range []string{"_nectere_nex_", "-nectere_nex_"} {
		if idx := strings.Index(n, sep); idx >= 0 {
			return n[idx+len("_nectere_"):]
		}
	}
	return n
}

// SanitizedSubprocessEnv returns a copy of base with host/sidecar secret
// variables removed and any keys defined in extra replaced by the entries from
// extra (preserving order of surviving base entries followed by extra).
func SanitizedSubprocessEnv(base, extra []string) []string {
	drop := make(map[string]struct{}, len(sensitiveSubprocessEnvKeys)+len(extra))
	for k := range sensitiveSubprocessEnvKeys {
		drop[k] = struct{}{}
	}
	for _, kv := range extra {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			drop[strings.ToUpper(kv[:idx])] = struct{}{}
		}
	}
	out := make([]string, 0, len(base)+len(extra))
	for _, kv := range base {
		if idx := strings.IndexByte(kv, '='); idx > 0 {
			if _, blocked := drop[strings.ToUpper(kv[:idx])]; blocked {
				continue
			}
		}
		out = append(out, kv)
	}
	out = append(out, extra...)
	return out
}

// SubprocessEnv removes host and member credentials before running a child
// process from inside a helper.
func SubprocessEnv(base []string) []string {
	out := SanitizedSubprocessEnv(base, nil)
	kept := out[:0]
	for _, s := range out {
		key, _, _ := strings.Cut(s, "=")
		if !strings.EqualFold(key, EnvExecAuthEnvelope) && !strings.EqualFold(key, EnvExecToken) {
			kept = append(kept, s)
		}
	}
	return kept
}
