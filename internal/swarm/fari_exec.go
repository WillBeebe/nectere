package swarm

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"errors"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
)

// FariTaskRole is an exec-token purpose. It is never a local member role.
const FariTaskRole = "remote_fari_task"

// FariTaskGrant lives only for one inbound run. The host starts a cascade
// before its real ID exists, so only initialization and discovery can use an
// unbound grant. The bearer never appears in tags, snapshots or the board.
type FariTaskGrant struct {
	dispatchID string
	ctx        context.Context
	holder     *remoteControlHolder
	issuer     *execauth.Issuer
	claims     execauth.Claims
	token      string
	convID     string // guarded by holder.mu
}

func (m *Manager) NewFariTaskGrant(ctx context.Context, swarmID, memberName, dispatchID string) (*FariTaskGrant, error) {
	if dispatchID == "" || ctx == nil || ctx.Err() != nil || m == nil || m.closing.Load() {
		return nil, errors.New("fari: no active task")
	}
	var nonce [32]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return nil, err
	}
	scope := hex.EncodeToString(nonce[:])
	iss := m.ExecAuthIssuer()
	token, claims, err := iss.Mint(execauth.MintRequest{
		SwarmID: swarmID, MemberName: memberName, Role: FariTaskRole, PublicID: scope,
		ConversationID: "fari-task:" + scope, TTL: execauth.MaxTTL,
	})
	if err != nil {
		return nil, err
	}
	h := getRemoteControlHolder(m, true)
	g := &FariTaskGrant{dispatchID: dispatchID, ctx: ctx, holder: h, issuer: iss, claims: claims, token: token}
	h.mu.Lock()
	if h.fariTasks == nil {
		h.fariTasks = make(map[string]*FariTaskGrant)
	}
	h.fariTasks[scope] = g
	h.mu.Unlock()
	return g, nil
}

func (g *FariTaskGrant) Scope() string { return g.claims.PublicID }

func (g *FariTaskGrant) Bind(convID string) {
	h := g.holder
	h.mu.Lock()
	defer h.mu.Unlock()
	if g.convID == "" && h.fariTasks[g.Scope()] == g && g.ctx.Err() == nil {
		g.convID = strings.TrimSpace(convID)
	}
}

func (g *FariTaskGrant) Close() {
	h := g.holder
	h.mu.Lock()
	delete(h.fariTasks, g.Scope())
	h.mu.Unlock()
	g.issuer.RevokeToken(g.claims.TokenID, time.Unix(g.claims.ExpiresAt, 0))
}

// FariTaskToken resolves a launch scope only inside the trusted host driver.
func (m *Manager) FariTaskToken(scope string) string {
	h := getRemoteControlHolder(m, false)
	if h == nil || m.closing.Load() {
		return ""
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	if g := h.fariTasks[scope]; g != nil && g.ctx.Err() == nil && time.Now().Unix() < g.claims.ExpiresAt {
		return g.token
	}
	return ""
}

// FariTaskCaller accepts only verified claims matching the exact current
// grant. A blank ID means the host is still starting and cannot call tools.
func (m *Manager) FariTaskCaller(claims execauth.Claims) (string, bool) {
	_, conv, ok := m.fariTaskGrant(claims)
	return conv, ok
}

func (m *Manager) fariTaskGrant(claims execauth.Claims) (*FariTaskGrant, string, bool) {
	h := getRemoteControlHolder(m, false)
	if h == nil || m.closing.Load() || claims.Role != FariTaskRole {
		return nil, "", false
	}
	h.mu.RLock()
	defer h.mu.RUnlock()
	g := h.fariTasks[claims.PublicID]
	if g == nil || g.claims != claims || g.ctx.Err() != nil || time.Now().Unix() >= claims.ExpiresAt {
		return nil, "", false
	}
	return g, g.convID, true
}

// Only locally verified task credentials install a dispatch binding.
// A cascade ID may be reused by a driver or by a different host.
type fariTaskDispatchKey struct{}

func FariTaskDispatchID(ctx context.Context) string {
	id, _ := ctx.Value(fariTaskDispatchKey{}).(string)
	return id
}

func (m *Manager) FariTaskContext(ctx context.Context, claims execauth.Claims) (context.Context, string, bool) {
	g, conv, ok := m.fariTaskGrant(claims)
	if !ok || conv == "" {
		return ctx, "", false
	}
	return context.WithValue(ctx, fariTaskDispatchKey{}, g.dispatchID), conv, true
}

// NativeFariTaskClaims looks up an active grant for hosts where a trusted
// PreToolUse hook authenticates the cascade instead of an HTTP exec bearer.
// A matching but ambiguous or revoked grant must never fall through to local
// caller resolution. Verify the grant again when installing its task context.
func (m *Manager) NativeFariTaskClaims(cascadeID string) (execauth.Claims, bool, error) {
	if m == nil || cascadeID == "" {
		return execauth.Claims{}, false, nil
	}
	h := getRemoteControlHolder(m, false)
	if h == nil {
		return execauth.Claims{}, false, nil
	}
	var match *FariTaskGrant
	h.mu.RLock()
	for _, g := range h.fariTasks {
		if g.convID != cascadeID {
			continue
		}
		if match != nil {
			h.mu.RUnlock()
			return execauth.Claims{}, true, errors.New("ambiguous remote Fari task")
		}
		match = g
	}
	h.mu.RUnlock()
	if match == nil {
		return execauth.Claims{}, false, nil
	}
	claims, err := match.issuer.Verify(match.token)
	if err != nil || match.ctx.Err() != nil || m.closing.Load() {
		return execauth.Claims{}, true, errors.New("inactive remote Fari task")
	}
	return claims, true, nil
}
