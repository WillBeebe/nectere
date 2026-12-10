package swarm

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/internal/activeconv"
	"github.com/WillBeebe/nectere/internal/execauth"
)

const defaultExecSidecarURL = "http://127.0.0.1:0"

// isStyle3ExecutableAgent reports whether agentName is one of the shipped
// Wave-1 pure Style #3 command_spec executable agents (0 LLM tokens).
func isStyle3ExecutableAgent(agentName string) bool {
	switch strings.ToLower(strings.TrimSpace(agentName)) {
	case "zero-token-gate-witness",
		"crypto-proof-verifier",
		"throughput-pacer-daemon",
		"tree-budget-treasurer":
		return true
	default:
		return false
	}
}

func execEnvelopeMapKey(swarmID, memberName string) string {
	s := strings.TrimSpace(swarmID)
	m := strings.TrimSpace(memberName)
	if s == "" || m == "" {
		return ""
	}
	return s + "\x00" + m
}

// SetExecAuthIssuer configures the NC-2 Style #3 member-scoped token issuer
// shared with mcp.Executor and server.Server.
func (m *Manager) SetExecAuthIssuer(issuer *execauth.Issuer) {
	if m == nil {
		return
	}
	m.execAuthMu.Lock()
	m.execAuth = issuer
	m.execAuthMu.Unlock()
}

// ExecAuthIssuer returns the Manager's NC-2 execauth.Issuer, lazily deriving a
// domain-separated fallback issuer from the Manager's vault key when running in
// standalone unit tests that did not call SetExecAuthIssuer explicitly.
func (m *Manager) ExecAuthIssuer() *execauth.Issuer {
	if m == nil {
		return nil
	}
	m.execAuthMu.RLock()
	iss := m.execAuth
	m.execAuthMu.RUnlock()
	if iss != nil {
		return iss
	}
	m.execAuthMu.Lock()
	defer m.execAuthMu.Unlock()
	if m.execAuth != nil {
		return m.execAuth
	}
	if len(m.vaultKey) == 0 {
		return nil
	}
	sum := sha256.Sum256(append([]byte("nectere-execauth-key/v1|"), m.vaultKey...))
	derived, err := execauth.NewIssuer(hex.EncodeToString(sum[:]))
	if err != nil {
		return nil
	}
	m.execAuth = derived
	return m.execAuth
}

// SetSidecarURL configures the loopback sidecar base URL stamped into minted
// Style #3 ExecAuthEnvelopes. Rejects non-loopback URLs fail-closed.
func (m *Manager) SetSidecarURL(rawURL string) error {
	if m == nil {
		return errors.New("swarm manager unavailable")
	}
	trimmed := strings.TrimRight(strings.TrimSpace(rawURL), "/")
	if trimmed != "" && !activeconv.IsLoopbackURL(trimmed) {
		return fmt.Errorf("execauth: refusing non-loopback sidecar URL %q", rawURL)
	}
	m.execAuthMu.Lock()
	m.sidecarURL = trimmed
	m.execAuthMu.Unlock()
	return nil
}

// SidecarURL returns the configured loopback sidecar base URL (or a loopback
// placeholder in offline unit tests).
func (m *Manager) SidecarURL() string {
	if m == nil {
		return defaultExecSidecarURL
	}
	m.execAuthMu.RLock()
	u := m.sidecarURL
	m.execAuthMu.RUnlock()
	if u == "" {
		return defaultExecSidecarURL
	}
	return u
}

// ExecAuthEnvelope returns the in-memory minted NC-2 ExecAuthEnvelope for a
// live Style #3 executable member. Envelopes are never persisted to disk or
// exposed in SwarmSnapshot so bearer tokens never leak via state.json or status APIs.
func (m *Manager) ExecAuthEnvelope(swarmID, memberName string) (activeconv.ExecAuthEnvelope, bool) {
	if m == nil {
		return activeconv.ExecAuthEnvelope{}, false
	}
	k := execEnvelopeMapKey(swarmID, normalizeMemberName(memberName))
	if k == "" {
		return activeconv.ExecAuthEnvelope{}, false
	}
	m.execAuthMu.RLock()
	env, ok := m.execEnvelopes[k]
	m.execAuthMu.RUnlock()
	return env, ok
}

func (m *Manager) mintExecAuthForMember(swarmID, memberName, role, pubID, convID, wsRoot string, ttl time.Duration) (activeconv.ExecAuthEnvelope, execauth.Claims, error) {
	iss := m.ExecAuthIssuer()
	if iss == nil {
		return activeconv.ExecAuthEnvelope{}, execauth.Claims{}, execauth.ErrMissingKey
	}
	tok, claims, err := iss.Mint(execauth.MintRequest{
		SwarmID:        swarmID,
		MemberName:     memberName,
		Role:           role,
		PublicID:       pubID,
		ConversationID: convID,
		TTL:            ttl,
	})
	if err != nil {
		return activeconv.ExecAuthEnvelope{}, execauth.Claims{}, err
	}
	env := activeconv.ExecAuthEnvelope{
		Version:        activeconv.ExecAuthEnvelopeVersion,
		SidecarURL:     m.SidecarURL(),
		ExecToken:      tok,
		SwarmID:        swarmID,
		MemberName:     memberName,
		Role:           role,
		PublicID:       pubID,
		ConversationID: convID,
		WorkspaceRoot:  strings.TrimSpace(wsRoot),
		ExpiresAt:      time.Unix(claims.ExpiresAt, 0).UTC(),
	}.Normalize()
	if err := activeconv.ValidateExecAuthEnvelope(env); err != nil {
		iss.RevokeToken(claims.TokenID, env.ExpiresAt)
		return activeconv.ExecAuthEnvelope{}, execauth.Claims{}, err
	}
	k := execEnvelopeMapKey(swarmID, memberName)
	m.execAuthMu.Lock()
	if m.execEnvelopes == nil {
		m.execEnvelopes = make(map[string]activeconv.ExecAuthEnvelope)
	}
	m.execEnvelopes[k] = env
	m.execAuthMu.Unlock()
	return env, claims, nil
}

// RotateExecToken atomically revokes all prior tokens for (swarmID, memberName),
// mints a fresh member-scoped exec token at generation+1, updates non-secret
// audit metadata on MemberRecord, and returns the updated ExecAuthEnvelope.
func (m *Manager) RotateExecToken(swarmID, memberName string, ttl time.Duration) (activeconv.ExecAuthEnvelope, error) {
	if m == nil {
		return activeconv.ExecAuthEnvelope{}, errors.New("swarm manager unavailable")
	}
	name := normalizeMemberName(memberName)
	ls, err := m.getLive(swarmID)
	if err != nil {
		return activeconv.ExecAuthEnvelope{}, err
	}
	ls.mu.Lock()
	mem := ls.state.Members[name]
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("member @%s is not active in swarm %q", name, swarmID)
	}
	if mem.Transport != TransportExec && !activeconv.IsExecConvID(mem.ConversationID) {
		ls.mu.Unlock()
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("member @%s in swarm %q is not a Style #3 executable member", name, swarmID)
	}
	role := mem.Role
	pubID := mem.PublicID
	convID := mem.ConversationID
	wsRoot := ""
	if mem.Worktree != nil && mem.Worktree.Path != "" {
		wsRoot = mem.Worktree.Path
	} else if len(ls.state.WorkspaceURIs) > 0 {
		wsRoot = strings.TrimPrefix(ls.state.WorkspaceURIs[0], "file://")
	}
	ls.mu.Unlock()

	iss := m.ExecAuthIssuer()
	if iss == nil {
		return activeconv.ExecAuthEnvelope{}, execauth.ErrMissingKey
	}
	tok, claims, err := iss.RotateMember(execauth.MintRequest{
		SwarmID:        swarmID,
		MemberName:     name,
		Role:           role,
		PublicID:       pubID,
		ConversationID: convID,
		TTL:            ttl,
	})
	if err != nil {
		return activeconv.ExecAuthEnvelope{}, err
	}
	exp := time.Unix(claims.ExpiresAt, 0).UTC()
	env := activeconv.ExecAuthEnvelope{
		Version:        activeconv.ExecAuthEnvelopeVersion,
		SidecarURL:     m.SidecarURL(),
		ExecToken:      tok,
		SwarmID:        swarmID,
		MemberName:     name,
		Role:           role,
		PublicID:       pubID,
		ConversationID: convID,
		WorkspaceRoot:  wsRoot,
		ExpiresAt:      exp,
	}.Normalize()
	if err := activeconv.ValidateExecAuthEnvelope(env); err != nil {
		iss.RevokeToken(claims.TokenID, exp)
		return activeconv.ExecAuthEnvelope{}, err
	}

	m.execAuthMu.Lock()
	if m.execEnvelopes == nil {
		m.execEnvelopes = make(map[string]activeconv.ExecAuthEnvelope)
	}
	m.execEnvelopes[execEnvelopeMapKey(swarmID, name)] = env
	m.execAuthMu.Unlock()

	ls.mu.Lock()
	if cur := ls.state.Members[name]; cur != nil && cur.State != MemberStateKilled {
		cur.ExecTokenID = claims.TokenID
		cur.ExecTokenExpiresAt = &exp
		cur.ExecTokenGeneration = claims.Generation
		ls.dirtySet.MarkMember(name)
		_ = ls.flushDirtyLocked()
	}
	ls.mu.Unlock()
	return env, nil
}

func (m *Manager) revokeExecMember(swarmID, memberName string) {
	if m == nil {
		return
	}
	name := normalizeMemberName(memberName)
	k := execEnvelopeMapKey(swarmID, name)
	m.execAuthMu.Lock()
	iss := m.execAuth
	if k != "" && m.execEnvelopes != nil {
		delete(m.execEnvelopes, k)
	}
	m.execAuthMu.Unlock()
	if iss != nil {
		iss.RevokeMember(swarmID, name)
	}
}

func (m *Manager) revokeExecSwarm(swarmID string) {
	if m == nil || strings.TrimSpace(swarmID) == "" {
		return
	}
	prefix := strings.TrimSpace(swarmID) + "\x00"
	m.execAuthMu.Lock()
	iss := m.execAuth
	for k := range m.execEnvelopes {
		if strings.HasPrefix(k, prefix) {
			delete(m.execEnvelopes, k)
		}
	}
	m.execAuthMu.Unlock()
	if iss != nil {
		iss.RevokeSwarm(swarmID)
	}
}

// VerifyExecMemberBinding validates that verified execauth.Claims correspond to
// a live, non-killed Style #3 member in swarmID whose (swarm_id, member_name,
// role, public_id, conv_id) match live swarm state in constant time.
// Always fails closed on any discrepancy or terminal swarm/member state.
func (m *Manager) VerifyExecMemberBinding(claims execauth.Claims) (*MemberRecord, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if err := claims.Validate(); err != nil {
		return nil, err
	}
	ls, err := m.getLive(claims.SwarmID)
	if err != nil {
		return nil, fmt.Errorf("execauth: swarm %q unavailable: %w", claims.SwarmID, err)
	}
	ls.mu.RLock()
	defer ls.mu.RUnlock()
	if ls.state == nil || ls.state.Status != SwarmStatusActive {
		return nil, fmt.Errorf("execauth: swarm %q is not active", claims.SwarmID)
	}
	mem := ls.state.Members[claims.MemberName]
	if mem == nil {
		return nil, fmt.Errorf("execauth: member @%s not enrolled in swarm %q", claims.MemberName, claims.SwarmID)
	}
	if mem.State == MemberStateKilled {
		return nil, fmt.Errorf("execauth: member @%s in swarm %q is killed", claims.MemberName, claims.SwarmID)
	}
	if err := execauth.VerifyScope(claims, ls.state.SwarmID, mem.Name, mem.Role, mem.PublicID); err != nil {
		return nil, err
	}
	if mem.ExecTokenGeneration > 0 && claims.Generation < mem.ExecTokenGeneration {
		return nil, fmt.Errorf("%w: token generation %d superseded by persisted member generation %d",
			execauth.ErrTokenRevoked, claims.Generation, mem.ExecTokenGeneration)
	}
	wantConv := mem.ConversationID
	if wantConv == "" {
		wantConv = activeconv.ExecConvID(ls.state.SwarmID, mem.Name)
	}
	if strings.TrimSpace(claims.ConversationID) == "" || subtle.ConstantTimeCompare([]byte(claims.ConversationID), []byte(wantConv)) != 1 {
		return nil, fmt.Errorf("%w: conv_id mismatch", execauth.ErrScopeMismatch)
	}
	return cloneMember(mem), nil
}
