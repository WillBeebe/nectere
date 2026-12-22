package swarm

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/faritext"
	"github.com/WillBeebe/nectere/v2/internal/swarm/lifecycle"
)

const defaultExecSidecarURL = "http://127.0.0.1:0"

func isStyle3ExecutableAgent(agentName string) bool {
	res, err := DecideStyle3ExecutableAgent(DecideStyle3ExecutableAgentInput{
		Agent: faritext.Keyword(agentName),
	})
	return err == nil && res.Verdict == "yes"
}

func execEnvelopeMapKey(swarmID, memberName string) string {
	s, m := strings.TrimSpace(swarmID), strings.TrimSpace(memberName)
	if s == "" || m == "" {
		return ""
	}
	return s + "\x00" + m
}

// SetExecAuthIssuer configures the NC-2 Style #3 member-scoped token issuer.
func (m *Manager) SetExecAuthIssuer(issuer *execauth.Issuer) {
	if m == nil {
		return
	}
	m.execAuthMu.Lock()
	m.execAuth = issuer
	m.execAuthMu.Unlock()
}

// ExecAuthIssuer returns the Manager's NC-2 execauth.Issuer, deriving a fallback issuer from vaultKey if unset.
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
	if m.execAuth != nil || len(m.vaultKey) == 0 {
		return m.execAuth
	}
	sum := sha256.Sum256(append([]byte("nectere-execauth-key/v1|"), m.vaultKey...))
	if derived, err := execauth.NewIssuer(hex.EncodeToString(sum[:])); err == nil {
		m.execAuth = derived
	}
	return m.execAuth
}

// SetSidecarURL configures the loopback sidecar base URL stamped into Style #3 ExecAuthEnvelopes.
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

// SidecarURL returns the configured loopback sidecar base URL.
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

// ExecAuthEnvelope returns the in-memory minted NC-2 ExecAuthEnvelope for a Style #3 executable member.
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

func (m *Manager) buildAndStoreExecEnvelope(req execauth.MintRequest, rotate bool, wsRoot string) (activeconv.ExecAuthEnvelope, execauth.Claims, error) {
	iss := m.ExecAuthIssuer()
	if iss == nil {
		return activeconv.ExecAuthEnvelope{}, execauth.Claims{}, execauth.ErrMissingKey
	}
	var (
		tok    string
		claims execauth.Claims
		err    error
	)
	if rotate {
		tok, claims, err = iss.RotateMember(req)
	} else {
		tok, claims, err = iss.Mint(req)
	}
	if err != nil {
		return activeconv.ExecAuthEnvelope{}, execauth.Claims{}, err
	}
	exp := time.Unix(claims.ExpiresAt, 0).UTC()
	env := activeconv.ExecAuthEnvelope{
		Version:        activeconv.ExecAuthEnvelopeVersion,
		SidecarURL:     m.SidecarURL(),
		ExecToken:      tok,
		SwarmID:        req.SwarmID,
		MemberName:     req.MemberName,
		Role:           req.Role,
		PublicID:       req.PublicID,
		ConversationID: req.ConversationID,
		WorkspaceRoot:  strings.TrimSpace(wsRoot),
		ExpiresAt:      exp,
	}.Normalize()
	if err := activeconv.ValidateExecAuthEnvelope(env); err != nil {
		iss.RevokeToken(claims.TokenID, exp)
		return activeconv.ExecAuthEnvelope{}, execauth.Claims{}, err
	}
	m.execAuthMu.Lock()
	if m.execEnvelopes == nil {
		m.execEnvelopes = make(map[string]activeconv.ExecAuthEnvelope)
	}
	k := execEnvelopeMapKey(req.SwarmID, req.MemberName)
	if old, ok := m.execEnvelopes[k]; ok && m.execEnvelopesByConv != nil {
		if oldCID := strings.TrimSpace(old.ConversationID); oldCID != "" && oldCID != strings.TrimSpace(env.ConversationID) {
			delete(m.execEnvelopesByConv, oldCID)
		}
	}
	m.execEnvelopes[k] = env
	if cid := strings.TrimSpace(env.ConversationID); cid != "" {
		if m.execEnvelopesByConv == nil {
			m.execEnvelopesByConv = make(map[string]activeconv.ExecAuthEnvelope)
		}
		m.execEnvelopesByConv[cid] = env
	}
	m.execAuthMu.Unlock()
	return env, claims, nil
}

// LookupExecTokenByConv returns the active minted bearer exec token bound to convID.
//
// If the stored envelope has expired, it is RENEWED in place (same member,
// same conversation, same generation semantics) before being returned. Before
// this renewal existed, a swarm longer than execauth.DefaultTTL (15 minutes)
// lost every worker's bearer token: LookupExecTokenByConv returned "" for an
// expired envelope, internal/harness/opencode/transport.go buildEnv then set
// no NECTERE_EXEC_TOKEN, OpenCode sent an empty bearer, and the server
// answered auth_rejected -- so workers could read the board but could never
// report work. On swarm swm-20261214-031656-85cdbb24 that stranded 34 tasks
// for hours.
func (m *Manager) LookupExecTokenByConv(convID string) (string, bool) {
	if m == nil {
		return "", false
	}
	cid := strings.TrimSpace(convID)
	if cid == "" {
		return "", false
	}
	m.execAuthMu.RLock()
	env, ok := m.execEnvelopesByConv[cid]
	m.execAuthMu.RUnlock()
	if !ok || strings.TrimSpace(env.ExecToken) == "" {
		return "", false
	}
	if !env.ExpiresAt.IsZero() && time.Now().UTC().After(env.ExpiresAt) {
		// Expired: try to renew rather than stranding the member.
		if renewed, ok := m.renewExecTokenForConv(env); ok {
			return renewed, true
		}
		return "", false
	}
	return env.ExecToken, true
}

// renewExecTokenForConv re-mints the exec token for an expired envelope,
// preserving the member's identity (swarm, member, role, public id, conv).
func (m *Manager) renewExecTokenForConv(env activeconv.ExecAuthEnvelope) (string, bool) {
	swarmID := strings.TrimSpace(env.SwarmID)
	memberName := strings.TrimSpace(env.MemberName)
	convID := strings.TrimSpace(env.ConversationID)
	if swarmID == "" || memberName == "" || convID == "" {
		return "", false
	}
	ls, err := m.getLive(swarmID)
	if err != nil {
		return "", false
	}
	ls.mu.Lock()
	mem := ls.aggregate.Member(memberName)
	if mem == nil || mem.State == MemberStateKilled {
		ls.mu.Unlock()
		return "", false
	}
	role := mem.Role
	pubID := strings.TrimSpace(mem.PublicID)
	wsRoot := strings.TrimSpace(env.WorkspaceRoot)
	prevGeneration := mem.ExecTokenGeneration
	ls.mu.Unlock()

	newEnv, _, err := m.mintExecAuthForMember(swarmID, memberName, role, pubID,
		convID, wsRoot, 0, prevGeneration, true)
	if err != nil {
		return "", false
	}
	if tok := strings.TrimSpace(newEnv.ExecToken); tok != "" {
		return tok, true
	}
	return "", false
}

func (m *Manager) mintExecAuthForMember(swarmID, memberName, role, pubID, convID, wsRoot string, ttl time.Duration, previousGeneration uint64, replacement bool) (activeconv.ExecAuthEnvelope, execauth.Claims, error) {
	var generation uint64
	if replacement {
		if previousGeneration >= ^uint64(0)-2 {
			return activeconv.ExecAuthEnvelope{}, execauth.Claims{}, errors.New("execauth: token generation exhausted")
		}
		generation = previousGeneration + 1
	}
	return m.buildAndStoreExecEnvelope(execauth.MintRequest{
		SwarmID: swarmID, MemberName: memberName, Role: role, PublicID: pubID, ConversationID: convID, TTL: ttl,
		Generation: generation,
	}, replacement, wsRoot)
}

// RotateExecToken revokes prior tokens for (swarmID, memberName) and mints generation+1.
func (m *Manager) RotateExecToken(swarmID, memberName string, ttl time.Duration) (activeconv.ExecAuthEnvelope, error) {
	return m.rotateExecTokenForEnrollment(swarmID, memberName, ttl, lifecycle.EnrollmentObservation{})
}
func (m *Manager) rotateExecTokenForEnrollment(swarmID, memberName string, ttl time.Duration, enrolled lifecycle.EnrollmentObservation) (activeconv.ExecAuthEnvelope, error) {
	if m == nil {
		return activeconv.ExecAuthEnvelope{}, errors.New("swarm manager unavailable")
	}
	name := normalizeMemberName(memberName)
	ls, err := m.getLive(swarmID)
	if err != nil {
		return activeconv.ExecAuthEnvelope{}, err
	}
	ls.mu.Lock()
	defer ls.mu.Unlock()
	mem := ls.aggregate.Member(name)
	if ls.aggregate.Status() != SwarmStatusActive || mem == nil || mem.State == MemberStateKilled {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("member @%s is not active in swarm %q", name, swarmID)
	}
	if enrolled.Name != "" && !enrolled.Matches(mem) {
		return activeconv.ExecAuthEnvelope{}, errors.New("executable enrollment changed")
	}
	isHTTPMCPLLM := mem.Transport != TransportComlink &&
		(mem.ExecTokenID != "" || mem.ExecTokenGeneration > 0 || driverNeedsHTTPMCPExecAuth(m.ls))
	if mem.Transport != TransportExec && !activeconv.IsExecConvID(mem.ConversationID) && !isHTTPMCPLLM {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("member @%s in swarm %q is not an exec-auth eligible member", name, swarmID)
	}
	if mem.ExecTokenGeneration == ^uint64(0) {
		return activeconv.ExecAuthEnvelope{}, errors.New("execauth: token generation exhausted")
	}
	req := execauth.MintRequest{
		SwarmID: swarmID, MemberName: name, Role: mem.Role, PublicID: mem.PublicID, ConversationID: mem.ConversationID, TTL: ttl,
		Generation: mem.ExecTokenGeneration + 1,
	}
	wsRoot := ""
	if mem.Worktree != nil && mem.Worktree.Path != "" {
		wsRoot = mem.Worktree.Path
	} else if len(ls.aggregate.WorkspaceURIs()) > 0 {
		wsRoot = strings.TrimPrefix(ls.aggregate.WorkspaceURIs()[0], "file://")
	}
	// Minting is local cryptography and in-memory issuer/cache mutation. Keep the
	// aggregate lock through it: validating only after RotateMember would already
	// have revoked a replacement identity's or concurrent successor's token.
	// Lock order is aggregate -> execAuthMu / issuer; neither takes ls.mu.
	env, claims, err := m.buildAndStoreExecEnvelope(req, true, wsRoot)
	if err != nil {
		return activeconv.ExecAuthEnvelope{}, err
	}
	if _, err := ls.aggregate.InstallExecCredential(lifecycle.ExecCredentialInstallation{
		Expected: lifecycle.ObserveEnrollment(mem), PreviousGeneration: mem.ExecTokenGeneration,
		TokenID: claims.TokenID, Generation: claims.Generation, ExpiresAt: env.ExpiresAt,
	}); err != nil {
		m.revokeExecMember(swarmID, name)
		return activeconv.ExecAuthEnvelope{}, err
	}
	ls.dirtySet.MarkMember(name)
	if err := ls.flushDirtyLocked(); err != nil {
		m.revokeExecMember(swarmID, name)
		return activeconv.ExecAuthEnvelope{}, err
	}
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
		if old, ok := m.execEnvelopes[k]; ok && m.execEnvelopesByConv != nil {
			if cid := strings.TrimSpace(old.ConversationID); cid != "" {
				delete(m.execEnvelopesByConv, cid)
			}
		}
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
	if pool := m.execProcesses.Load(); pool != nil {
		pool.StopSwarm(swarmID)
	}
	prefix := strings.TrimSpace(swarmID) + "\x00"
	m.execAuthMu.Lock()
	iss := m.execAuth
	for k, old := range m.execEnvelopes {
		if strings.HasPrefix(k, prefix) {
			if cid := strings.TrimSpace(old.ConversationID); cid != "" && m.execEnvelopesByConv != nil {
				delete(m.execEnvelopesByConv, cid)
			}
			delete(m.execEnvelopes, k)
		}
	}
	m.execAuthMu.Unlock()
	if iss != nil {
		iss.RevokeSwarm(swarmID)
	}
}

// VerifyExecMemberBinding validates claims against live swarm state in constant time fail-closed.
func (m *Manager) VerifyExecMemberBinding(claims execauth.Claims) (*MemberRecord, error) {
	if m == nil {
		return nil, errors.New("swarm manager unavailable")
	}
	if claims.Role == FariTaskRole {
		return nil, execauth.ErrScopeMismatch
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
	if !ls.aggregate.Hydrated() || ls.aggregate.Status() != SwarmStatusActive {
		return nil, fmt.Errorf("execauth: swarm %q is not active", claims.SwarmID)
	}
	mem := ls.aggregate.Member(claims.MemberName)
	if mem == nil {
		return nil, fmt.Errorf("execauth: member @%s not enrolled in swarm %q", claims.MemberName, claims.SwarmID)
	}
	if mem.State == MemberStateKilled {
		return nil, fmt.Errorf("execauth: member @%s in swarm %q is killed", claims.MemberName, claims.SwarmID)
	}
	if err := execauth.VerifyScope(claims, ls.aggregate.SwarmID(), mem.Name, mem.Role, mem.PublicID); err != nil {
		return nil, err
	}
	if mem.ExecTokenGeneration > 0 && claims.Generation < mem.ExecTokenGeneration {
		return nil, fmt.Errorf("%w: token generation %d superseded by persisted member generation %d",
			execauth.ErrTokenRevoked, claims.Generation, mem.ExecTokenGeneration)
	}
	wantConv := mem.ConversationID
	if wantConv == "" {
		wantConv = activeconv.ExecConvID(ls.aggregate.SwarmID(), mem.Name)
	}
	if strings.TrimSpace(claims.ConversationID) == "" || subtle.ConstantTimeCompare([]byte(claims.ConversationID), []byte(wantConv)) != 1 {
		return nil, fmt.Errorf("%w: conv_id mismatch", execauth.ErrScopeMismatch)
	}
	return cloneMember(mem), nil
}
