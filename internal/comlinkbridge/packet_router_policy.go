package comlinkbridge

import (
	"fmt"
	"slices"
	"strings"
)

// SetDefaultKindPolicy sets (or clears when nil/empty) the node-default PacketKindPolicy
// enforced across all peers on this router.
func (r *PacketRouter) SetDefaultKindPolicy(policy *PacketKindPolicy) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	if policy != nil {
		if err := policy.Validate(); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	if policy == nil || policy.IsEmpty() {
		r.defaultKindPolicy = nil
		return nil
	}
	cp := policy.Clone()
	r.defaultKindPolicy = &cp
	return nil
}

// DefaultKindPolicy returns a clone of the node-default PacketKindPolicy, or nil if unset.
func (r *PacketRouter) DefaultKindPolicy() *PacketKindPolicy {
	if r == nil {
		return nil
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil || r.defaultKindPolicy.IsEmpty() {
		return nil
	}
	cp := r.defaultKindPolicy.Clone()
	return &cp
}

// SetPeerKindPolicy sets (or clears when nil/empty) a peer-scoped PacketKindPolicy
// intersected with the node-default policy for peerID.
func (r *PacketRouter) SetPeerKindPolicy(peerID string, policy *PacketKindPolicy) error {
	if r == nil {
		return ErrMeshRouterClosed
	}
	peerID = strings.TrimSpace(peerID)
	if !validPacketToken(peerID, false) {
		return fmt.Errorf("%w: invalid peer_id %q", ErrInvalidPacket, peerID)
	}
	if policy != nil {
		if err := policy.Validate(); err != nil {
			return err
		}
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.closed {
		return ErrMeshRouterClosed
	}
	if policy == nil || policy.IsEmpty() {
		delete(r.peerKindPolicies, peerID)
		return nil
	}
	cp := policy.Clone()
	r.peerKindPolicies[peerID] = &cp
	return nil
}

// PeerKindPolicy returns a clone of the effective PacketKindPolicy for peerID, or nil if unrestricted.
func (r *PacketRouter) PeerKindPolicy(peerID string) *PacketKindPolicy {
	if r == nil {
		return nil
	}
	return r.effectiveKindPolicy(strings.TrimSpace(peerID))
}

// StreamKind returns the verified PacketKind known for (swarmID, streamID), if any.
func (r *PacketRouter) StreamKind(swarmID, streamID string) (PacketKind, bool) {
	if r == nil {
		return "", false
	}
	return r.lookupStreamKind(routerStreamKey{SwarmID: swarmID, StreamID: streamID})
}

// FilterAllowedPeers returns the subset of peers whose effective PacketKindPolicy permits kind.
func (r *PacketRouter) FilterAllowedPeers(kind PacketKind, peers []string) []string {
	if r == nil || len(peers) == 0 {
		return peers
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		return peers
	}
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || trimmed == r.nodeID {
			continue
		}
		if r.checkPeerKindLocked(trimmed, kind) == nil {
			out = append(out, p)
		}
	}
	return out
}

func (r *PacketRouter) filterAllowedPeersForStream(sk routerStreamKey, peers []string) []string {
	if r == nil || len(peers) == 0 {
		return peers
	}
	r.mu.Lock()
	noPolicies := r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0
	r.mu.Unlock()
	if noPolicies {
		return peers
	}
	kind, hasKind := r.lookupStreamKind(sk)
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		return peers
	}
	out := make([]string, 0, len(peers))
	for _, p := range peers {
		trimmed := strings.TrimSpace(p)
		if trimmed == "" || trimmed == r.nodeID {
			continue
		}
		pol := r.effectiveKindPolicyLocked(trimmed)
		if pol != nil {
			if hasKind {
				if pol.Allows(kind) != nil {
					continue
				}
			} else if len(pol.AllowedKinds) > 0 {
				continue
			}
		}
		out = append(out, p)
	}
	return out
}

func intersectKindPolicies(a, b PacketKindPolicy) PacketKindPolicy {
	var denied []PacketKind
	addDenied := func(k PacketKind) {
		if k.Valid() && !slices.Contains(denied, k) {
			denied = append(denied, k)
		}
	}
	for _, k := range a.DeniedKinds {
		addDenied(k)
	}
	for _, k := range b.DeniedKinds {
		addDenied(k)
	}
	if len(a.AllowedKinds) == 0 && len(b.AllowedKinds) == 0 {
		return PacketKindPolicy{DeniedKinds: denied}
	}
	var allowed []PacketKind
	for _, k := range AllPacketKinds() {
		if slices.Contains(denied, k) {
			continue
		}
		if len(a.AllowedKinds) > 0 && !slices.Contains(a.AllowedKinds, k) {
			continue
		}
		if len(b.AllowedKinds) > 0 && !slices.Contains(b.AllowedKinds, k) {
			continue
		}
		allowed = append(allowed, k)
	}
	if len(allowed) == 0 {
		// Disjoint non-empty allowlists must deny all kinds rather than turning
		// into an empty AllowedKinds slice (which means allow-all).
		return PacketKindPolicy{DeniedKinds: AllPacketKinds()}
	}
	return PacketKindPolicy{
		AllowedKinds: allowed,
		DeniedKinds:  denied,
	}
}

func (r *PacketRouter) effectiveKindPolicyLocked(peerID string) *PacketKindPolicy {
	def := r.defaultKindPolicy
	if def != nil && def.IsEmpty() {
		def = nil
	}
	var peer *PacketKindPolicy
	if peerID != "" {
		peer = r.peerKindPolicies[peerID]
		if peer != nil && peer.IsEmpty() {
			peer = nil
		}
	}
	if def == nil && peer == nil {
		return nil
	}
	if def == nil {
		cp := peer.Clone()
		return &cp
	}
	if peer == nil {
		cp := def.Clone()
		return &cp
	}
	merged := intersectKindPolicies(*def, *peer)
	return &merged
}

func (r *PacketRouter) effectiveKindPolicy(peerID string) *PacketKindPolicy {
	r.mu.Lock()
	defer r.mu.Unlock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		return nil
	}
	return r.effectiveKindPolicyLocked(peerID)
}

func (r *PacketRouter) checkPeerKindLocked(peerID string, kind PacketKind) error {
	pol := r.effectiveKindPolicyLocked(peerID)
	if pol == nil {
		return nil
	}
	return pol.Allows(kind)
}

func (r *PacketRouter) checkPeerKindPolicy(peerID string, kind PacketKind) error {
	r.mu.Lock()
	if r.defaultKindPolicy == nil && len(r.peerKindPolicies) == 0 {
		r.mu.Unlock()
		return nil
	}
	err := r.checkPeerKindLocked(peerID, kind)
	r.mu.Unlock()
	return err
}

func (r *PacketRouter) recordStreamKindLocked(sk routerStreamKey, kind PacketKind) {
	if !kind.Valid() || sk.StreamID == "" {
		return
	}
	if existing, ok := r.streamKinds[sk]; ok {
		if existing != kind {
			r.streamKinds[sk] = kind
		}
		return
	}
	for len(r.streamKinds) >= defaultRouterDedupCap && len(r.streamKindOrder) > 0 {
		victim := r.streamKindOrder[0]
		r.streamKindOrder = r.streamKindOrder[1:]
		delete(r.streamKinds, victim)
	}
	r.streamKinds[sk] = kind
	r.streamKindOrder = append(r.streamKindOrder, sk)
}

func (r *PacketRouter) recordStreamKind(sk routerStreamKey, kind PacketKind) {
	if !kind.Valid() || sk.StreamID == "" {
		return
	}
	r.mu.Lock()
	r.recordStreamKindLocked(sk, kind)
	r.mu.Unlock()
}

func (r *PacketRouter) lookupStreamKindLocked(sk routerStreamKey) (PacketKind, bool) {
	if k, ok := r.streamKinds[sk]; ok && k.Valid() {
		return k, true
	}
	if mf, ok := r.manifests[sk]; ok && mf.Kind.Valid() {
		return mf.Kind, true
	}
	if seal, ok := r.seals[sk]; ok && seal.Kind.Valid() {
		return seal.Kind, true
	}
	return "", false
}

func (r *PacketRouter) lookupStreamKind(sk routerStreamKey) (PacketKind, bool) {
	r.mu.Lock()
	k, ok := r.lookupStreamKindLocked(sk)
	r.mu.Unlock()
	if ok {
		return k, true
	}
	if r.cache != nil {
		if pkt, cached, err := r.cache.Get(sk.SwarmID, sk.StreamID, 0); err == nil && cached && pkt.Kind.Valid() {
			r.recordStreamKind(sk, pkt.Kind)
			return pkt.Kind, true
		}
	}
	return "", false
}
