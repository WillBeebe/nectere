package comlinkbridge

import (
	"bytes"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/swarm"
)

const (
	// EnvAllowedOperators configures the fail-closed comma-separated list of peer numbers
	// (optionally pinned with @<ed25519_pub_hex>) permitted to issue remote swarm control ops.
	EnvAllowedOperators = "NECTERE_COMLINK_ALLOWED_OPERATORS"
	// EnvOperatorsInheritParents optionally inherits NECTERE_COMLINK_ALLOWED_PARENTS entries
	// into the operator allowlist when explicitly set to "1"/"true"/"yes"/"on".
	EnvOperatorsInheritParents = "NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS"

	// Remote swarm control-plane Comlink op names encoded inside remoteOpMessage.
	OpSwarmList        = "swarm_list"
	OpSwarmListResp    = "swarm_list_resp"
	OpSwarmInit        = "swarm_init"
	OpSwarmInitResp    = "swarm_init_resp"
	OpSwarmJoin        = "swarm_join"
	OpSwarmJoinResp    = "swarm_join_resp"
	OpSwarmRPC         = "swarm_rpc"
	OpSwarmRPCResp     = "swarm_rpc_resp"
	OpMemberWake       = "member_wake"
	OpOperatorRead     = "operator_read"
	OpOperatorReadResp = "operator_read_resp"

	remoteSessionTokenVersion      = 1
	remoteSessionTokenPrefix       = "nst1"
	remoteSessionHMACDomain        = "nectere:remote_session_token:v1\x00"
	DefaultRemoteSessionTTL        = 12 * time.Hour
	DefaultRemoteRPCTimeout        = 15 * time.Second
	RemoteControlSpillThreshold    = 44 * 1024
	remoteSessionMaxFutureSkewSecs = 60
)

var (
	// ErrOperatorNotAllowed indicates the peer is not authorized to invoke remote swarm control ops.
	ErrOperatorNotAllowed = errors.New("comlinkbridge: peer not in NECTERE_COMLINK_ALLOWED_OPERATORS allowlist")
	// ErrOperatorReadDenied indicates an OpOperatorRead method/action is outside the strict read-only allowlist.
	ErrOperatorReadDenied = errors.New("comlinkbridge: operator read method not allowlisted")
	// ErrRemoteSessionInvalid indicates a missing, malformed, or signature-invalid RemoteSessionToken.
	ErrRemoteSessionInvalid = errors.New("comlinkbridge: invalid remote session token")
	// ErrRemoteSessionExpired indicates the RemoteSessionToken has passed its expiration timestamp.
	ErrRemoteSessionExpired = fmt.Errorf("%w: token expired", ErrRemoteSessionInvalid)
	// ErrRemoteSessionScopeMismatch indicates the RemoteSessionToken claims do not match the request scope.
	ErrRemoteSessionScopeMismatch = fmt.Errorf("%w: token scope mismatch", ErrRemoteSessionInvalid)
	// ErrPacketSpillUnavailable indicates an oversized RPC payload cannot be transferred without PacketMeshFetcher.
	ErrPacketSpillUnavailable = errors.New("comlinkbridge: RPC payload exceeds inline frame limit and PacketMeshFetcher is unavailable")
	// ErrRemoteControlCorrupt indicates malformed remote control wire framing or payload bytes.
	ErrRemoteControlCorrupt = errors.New("comlinkbridge: malformed remote control payload")
	// ErrRemoteControlCorrelation indicates an unexpected, expired, or mismatched response frame.
	ErrRemoteControlCorrelation = errors.New("comlinkbridge: unmatched remote control response")
)

// IsRemoteControlOp reports whether op is one of the remote swarm control-plane ops.
func IsRemoteControlOp(op string) bool {
	switch op {
	case OpSwarmList, OpSwarmListResp,
		OpSwarmInit, OpSwarmInitResp,
		OpSwarmJoin, OpSwarmJoinResp,
		OpSwarmRPC, OpSwarmRPCResp,
		OpMemberWake,
		OpOperatorRead, OpOperatorReadResp:
		return true
	default:
		return false
	}
}

// ParseAllowedOperators parses a NECTERE_COMLINK_ALLOWED_OPERATORS specification using
// the same fail-closed syntax as NECTERE_COMLINK_ALLOWED_PARENTS (<peer128>[=<pubhex>],...).
func ParseAllowedOperators(raw string) (map[string]string, error) {
	return parsePeerAllowlist(raw, EnvAllowedOperators)
}

// OperatorsInheritParentsFromEnv reports whether NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS
// explicitly opts into inheriting parent peers as operators. Defaults to false.
func OperatorsInheritParentsFromEnv() bool {
	return parseEnvFlag(os.Getenv(EnvOperatorsInheritParents))
}

func parseEnvFlag(raw string) bool {
	switch strings.ToLower(strings.TrimSpace(raw)) {
	case "1", "true", "yes", "on":
		return true
	default:
		return false
	}
}

// ParseAllowedOperatorsFromEnv reads both NECTERE_COMLINK_ALLOWED_OPERATORS and
// NECTERE_COMLINK_OPERATORS_INHERIT_PARENTS from the environment.
func ParseAllowedOperatorsFromEnv() (map[string]string, bool, error) {
	allowed, err := ParseAllowedOperators(os.Getenv(EnvAllowedOperators))
	if err != nil {
		return nil, false, err
	}
	return allowed, OperatorsInheritParentsFromEnv(), nil
}

// MergeOperatorAllowlists merges explicit operator allowlist entries with parent peers
// when inheritParents is true, failing closed on conflicting Ed25519 key pins.
func MergeOperatorAllowlists(explicit, parents map[string]string, inheritParents bool) (map[string]string, error) {
	out := make(map[string]string, len(explicit)+len(parents))
	if inheritParents {
		for peerNum, pin := range parents {
			out[peerNum] = pin
		}
	}
	for peerNum, pin := range explicit {
		if existingPin, ok := out[peerNum]; ok && existingPin != "" && pin != "" && existingPin != pin {
			return nil, fmt.Errorf("%w: conflicting key pins for peer %.16s across %s and %s",
				ErrPeerKeyPinMismatch, peerNum, EnvAllowedOperators, EnvAllowedParents)
		}
		if pin != "" {
			out[peerNum] = pin
		} else if _, ok := out[peerNum]; !ok {
			out[peerNum] = ""
		}
	}
	return out, nil
}

// RemoteSessionClaims carries signed capability claims scoping a remote member/operator session.
type RemoteSessionClaims struct {
	Version   int    `json:"v"`
	TokenID   string `json:"jti"`
	SwarmID   string `json:"swarm_id"`
	Peer      string `json:"peer"`
	Member    string `json:"member_name"`
	Role      string `json:"role"`
	ConvID    string `json:"conv_id,omitempty"`
	HostKind  string `json:"host_kind,omitempty"`
	IssuedAt  int64  `json:"iat"`
	ExpiresAt int64  `json:"exp"`
}

// RemoteSessionScope identifies the expected authorization scope verified against token claims.
// Non-empty fields are strictly enforced; empty fields do not widen missing claims on the token.
type RemoteSessionScope struct {
	SwarmID    string
	Peer       string
	MemberName string
	Role       string
	ConvID     string
	HostKind   string
}

// GenerateRemoteSessionSecret creates a fresh 256-bit HMAC secret for RemoteSessionToken signing.
func GenerateRemoteSessionSecret() ([]byte, error) {
	secret := make([]byte, 32)
	if _, err := rand.Read(secret); err != nil {
		return nil, fmt.Errorf("generate remote session secret: %w", err)
	}
	return secret, nil
}

// MintRemoteSessionToken issues an HMAC-SHA256 signed scoped RemoteSessionToken.
func MintRemoteSessionToken(secret []byte, claims RemoteSessionClaims, ttl time.Duration, now time.Time) (string, error) {
	if len(secret) == 0 {
		return "", errors.New("comlinkbridge: remote session secret is required")
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	if ttl <= 0 {
		ttl = DefaultRemoteSessionTTL
	}

	norm := RemoteSessionClaims{
		Version:  remoteSessionTokenVersion,
		TokenID:  strings.TrimSpace(claims.TokenID),
		SwarmID:  strings.TrimSpace(claims.SwarmID),
		Peer:     strings.TrimSpace(claims.Peer),
		Member:   strings.ToLower(strings.TrimSpace(claims.Member)),
		Role:     strings.ToLower(strings.TrimSpace(claims.Role)),
		ConvID:   strings.TrimSpace(claims.ConvID),
		HostKind: strings.ToLower(strings.TrimSpace(claims.HostKind)),
	}
	if norm.SwarmID == "" || norm.Peer == "" || norm.Member == "" || norm.Role == "" {
		return "", fmt.Errorf("%w: claims require swarm_id, peer, member_name, and role", ErrRemoteSessionInvalid)
	}
	if norm.TokenID == "" {
		norm.TokenID = "rst-" + generateRandomHex(12)
	}
	if claims.IssuedAt > 0 {
		norm.IssuedAt = claims.IssuedAt
	} else {
		norm.IssuedAt = now.Unix()
	}
	if claims.ExpiresAt > 0 {
		norm.ExpiresAt = claims.ExpiresAt
	} else {
		ttlSecs := int64(ttl / time.Second)
		if ttlSecs <= 0 {
			ttlSecs = 1
		}
		norm.ExpiresAt = norm.IssuedAt + ttlSecs
	}
	if norm.ExpiresAt <= norm.IssuedAt {
		return "", fmt.Errorf("%w: expiry must follow issued_at", ErrRemoteSessionInvalid)
	}

	rawJSON, err := json.Marshal(norm)
	if err != nil {
		return "", err
	}
	claimsB64 := base64.RawURLEncoding.EncodeToString(rawJSON)
	sig := computeRemoteSessionHMAC(secret, claimsB64)
	return remoteSessionTokenPrefix + "." + claimsB64 + "." + base64.RawURLEncoding.EncodeToString(sig), nil
}

// VerifyRemoteSessionToken performs constant-time HMAC-SHA256 verification, timestamp/expiry checks,
// and strict scope enforcement on a RemoteSessionToken.
func VerifyRemoteSessionToken(secret []byte, token string, scope RemoteSessionScope, now time.Time) (RemoteSessionClaims, error) {
	if len(secret) == 0 {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	trimmed := strings.TrimSpace(token)
	if trimmed == "" || trimmed != token {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	parts := strings.Split(trimmed, ".")
	if len(parts) != 3 || parts[0] != remoteSessionTokenPrefix || parts[1] == "" || parts[2] == "" {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	gotSig, err := base64.RawURLEncoding.DecodeString(parts[2])
	if err != nil || len(gotSig) != sha256.Size {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	wantSig := computeRemoteSessionHMAC(secret, parts[1])
	if !hmac.Equal(gotSig, wantSig) {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}

	rawJSON, err := base64.RawURLEncoding.DecodeString(parts[1])
	if err != nil {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	var claims RemoteSessionClaims
	dec := json.NewDecoder(strings.NewReader(string(rawJSON)))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&claims); err != nil {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}
	if claims.Version != remoteSessionTokenVersion ||
		claims.TokenID == "" ||
		claims.SwarmID == "" ||
		claims.Peer == "" ||
		claims.Member == "" ||
		claims.Role == "" ||
		claims.IssuedAt <= 0 ||
		claims.ExpiresAt <= claims.IssuedAt {
		return RemoteSessionClaims{}, ErrRemoteSessionInvalid
	}

	if now.IsZero() {
		now = time.Now().UTC()
	}
	nowUnix := now.Unix()
	if claims.IssuedAt > nowUnix+remoteSessionMaxFutureSkewSecs {
		return RemoteSessionClaims{}, fmt.Errorf("%w: issued in the future", ErrRemoteSessionInvalid)
	}
	if nowUnix >= claims.ExpiresAt {
		return RemoteSessionClaims{}, ErrRemoteSessionExpired
	}

	if err := checkRemoteSessionScope(claims, scope); err != nil {
		return RemoteSessionClaims{}, err
	}
	return claims, nil
}

func computeRemoteSessionHMAC(secret []byte, claimsB64 string) []byte {
	mac := hmac.New(sha256.New, secret)
	_, _ = mac.Write([]byte(remoteSessionHMACDomain))
	_, _ = mac.Write([]byte(claimsB64))
	return mac.Sum(nil)
}

func equalConstantTimeStr(a, b string) bool {
	return subtle.ConstantTimeCompare([]byte(a), []byte(b)) == 1
}

func checkRemoteSessionScope(claims RemoteSessionClaims, scope RemoteSessionScope) error {
	checks := []struct {
		field string
		want  string
		got   string
	}{
		{"swarm_id", strings.TrimSpace(scope.SwarmID), claims.SwarmID},
		{"peer", strings.TrimSpace(scope.Peer), claims.Peer},
		{"member_name", strings.ToLower(strings.TrimSpace(scope.MemberName)), strings.ToLower(strings.TrimSpace(claims.Member))},
		{"role", strings.ToLower(strings.TrimSpace(scope.Role)), strings.ToLower(strings.TrimSpace(claims.Role))},
		{"conv_id", strings.TrimSpace(scope.ConvID), claims.ConvID},
		{"host_kind", strings.ToLower(strings.TrimSpace(scope.HostKind)), strings.ToLower(strings.TrimSpace(claims.HostKind))},
	}
	for _, c := range checks {
		if c.want == "" {
			continue
		}
		if !equalConstantTimeStr(c.got, c.want) {
			return fmt.Errorf("%w: %s mismatch", ErrRemoteSessionScopeMismatch, c.field)
		}
	}
	return nil
}

// RemotePayloadSpillRef references an oversized RPC payload transferred via PacketMeshFetcher.
type RemotePayloadSpillRef struct {
	StreamID     string `json:"stream_id"`
	SwarmID      string `json:"swarm_id,omitempty"`
	TotalSHA256  string `json:"total_sha256"`
	TotalBytes   int64  `json:"total_bytes"`
	MerkleRoot   string `json:"merkle_root,omitempty"`
	AuthorPubHex string `json:"author_pub_hex,omitempty"`
}

// Wire payloads encoded inside remoteOpMessage.Payload for remote swarm control-plane ops.

type SwarmListOpPayload struct {
	RequestID string                       `json:"request_id"`
	Request   swarm.RemoteSwarmListRequest `json:"request"`
}

type SwarmListRespPayload struct {
	RequestID string                      `json:"request_id"`
	OK        bool                        `json:"ok"`
	Result    swarm.RemoteSwarmListResult `json:"result,omitempty"`
	Error     string                      `json:"error,omitempty"`
}

type SwarmInitOpPayload struct {
	RequestID string                       `json:"request_id"`
	Request   swarm.RemoteSwarmInitRequest `json:"request"`
}

type SwarmInitRespPayload struct {
	RequestID string                      `json:"request_id"`
	OK        bool                        `json:"ok"`
	Result    swarm.RemoteSwarmInitResult `json:"result,omitempty"`
	Error     string                      `json:"error,omitempty"`
}

type SwarmJoinOpPayload struct {
	RequestID string                          `json:"request_id"`
	Request   swarm.JoinExternalMemberRequest `json:"request"`
}

type SwarmJoinRespPayload struct {
	RequestID string                         `json:"request_id"`
	OK        bool                           `json:"ok"`
	Result    swarm.JoinExternalMemberResult `json:"result,omitempty"`
	Error     string                         `json:"error,omitempty"`
}

type SwarmRPCOpPayload struct {
	RequestID    string                 `json:"request_id"`
	SwarmID      string                 `json:"swarm_id"`
	Method       string                 `json:"method"`
	MemberName   string                 `json:"member_name,omitempty"`
	ConvID       string                 `json:"conv_id,omitempty"`
	SessionToken string                 `json:"session_token,omitempty"`
	Params       json.RawMessage        `json:"params,omitempty"`
	Spill        *RemotePayloadSpillRef `json:"spill,omitempty"`
}

type SwarmRPCRespPayload struct {
	RequestID string                 `json:"request_id"`
	SwarmID   string                 `json:"swarm_id,omitempty"`
	Method    string                 `json:"method,omitempty"`
	OK        bool                   `json:"ok"`
	Result    json.RawMessage        `json:"result,omitempty"`
	Error     string                 `json:"error,omitempty"`
	Spill     *RemotePayloadSpillRef `json:"spill,omitempty"`
}

type MemberWakeOpPayload struct {
	Notification swarm.MemberWakeNotification `json:"notification"`
}

// OperatorReadRequest configures an allowlisted read-only RPC over OpOperatorRead.
type OperatorReadRequest struct {
	SwarmID string          `json:"swarm_id,omitempty"`
	Method  string          `json:"method"`
	Params  json.RawMessage `json:"params,omitempty"`
}

// OperatorReadResult returns the outcome of an OpOperatorRead call.
type OperatorReadResult struct {
	SwarmID  string          `json:"swarm_id,omitempty"`
	Method   string          `json:"method,omitempty"`
	OK       bool            `json:"ok"`
	Result   json.RawMessage `json:"result,omitempty"`
	Error    string          `json:"error,omitempty"`
	Spilled  bool            `json:"spilled,omitempty"`
	StreamID string          `json:"stream_id,omitempty"`
}

// OperatorReadOpPayload transports an allowlisted read-only operator RPC request over Comlink.
type OperatorReadOpPayload struct {
	RequestID string                 `json:"request_id"`
	SwarmID   string                 `json:"swarm_id,omitempty"`
	Method    string                 `json:"method"`
	Params    json.RawMessage        `json:"params,omitempty"`
	Spill     *RemotePayloadSpillRef `json:"spill,omitempty"`
}

// OperatorReadRespPayload returns the result (or PacketMeshFetcher spill ref) of OpOperatorRead.
type OperatorReadRespPayload struct {
	RequestID string                 `json:"request_id"`
	SwarmID   string                 `json:"swarm_id,omitempty"`
	Method    string                 `json:"method,omitempty"`
	OK        bool                   `json:"ok"`
	Result    json.RawMessage        `json:"result,omitempty"`
	Error     string                 `json:"error,omitempty"`
	Spill     *RemotePayloadSpillRef `json:"spill,omitempty"`
}

// IsAllowedOperatorRead strictly permits ONLY the 8 read-only MCP methods over
// Comlink OpOperatorRead: nex_swarm_status, nex_board_read, nex_artifact_read,
// nex_proof_export, nex_blackboard_query, nex_federation_peers,
// nex_workspace(action=status), and nex_worker_manage(action=models).
func IsAllowedOperatorRead(method string, params json.RawMessage) bool {
	switch strings.ToLower(strings.TrimSpace(method)) {
	case "nex_swarm_status",
		"nex_board_read",
		"nex_artifact_read",
		"nex_proof_export",
		"nex_blackboard_query",
		"nex_federation_peers":
		return true
	case "nex_workspace":
		return extractOperatorReadAction(params) == "status"
	case "nex_worker_manage":
		return extractOperatorReadAction(params) == "models"
	default:
		return false
	}
}

func extractOperatorReadAction(params json.RawMessage) string {
	trimmed := bytes.TrimSpace(params)
	if len(trimmed) == 0 {
		return ""
	}
	var m map[string]any
	if err := json.Unmarshal(trimmed, &m); err != nil || len(m) == 0 {
		return ""
	}
	action := ""
	found := false
	for k, v := range m {
		if !strings.EqualFold(strings.TrimSpace(k), "action") {
			continue
		}
		s, ok := v.(string)
		if !ok {
			return ""
		}
		norm := strings.ToLower(strings.TrimSpace(s))
		if found && norm != action {
			return ""
		}
		action = norm
		found = true
	}
	if !found {
		return ""
	}
	return action
}

func encodeRemoteControlOp(opName, msgID, reqID, swarmID, memberName, convID string, payload any) (remoteOpMessage, error) {
	rawPayload, err := json.Marshal(payload)
	if err != nil {
		return remoteOpMessage{}, err
	}
	return remoteOpMessage{
		NectereOp:    opName,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        msgID,
		OperationID:  reqID,
		SwarmID:      swarmID,
		MemberName:   memberName,
		ConvID:       convID,
		Payload:      rawPayload,
	}, nil
}

func decodeRemoteControlPayload[T any](op remoteOpMessage) (T, error) {
	var zero T
	if len(op.Payload) == 0 {
		return zero, fmt.Errorf("%w: missing payload on %s", ErrRemoteControlCorrupt, op.NectereOp)
	}
	var out T
	if err := json.Unmarshal(op.Payload, &out); err != nil {
		return zero, fmt.Errorf("%w: decode %s payload: %v", ErrRemoteControlCorrupt, op.NectereOp, err)
	}
	return out, nil
}

func rcNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
