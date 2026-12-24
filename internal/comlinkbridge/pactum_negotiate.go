package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/pactum"
)

const (
	defaultSpeculumExecTimeout      = 30 * time.Second
	maxSpeculumExecTimeout          = 5 * time.Minute
	maxSpeculumExecPayloadBytes     = 48 * 1024
	defaultPactumWindowDurationSecs = 3600
)

var (
	// ErrPactumConflict shares sentinel identity with swarm.ErrPactumConflict.
	ErrPactumConflict = swarm.ErrPactumConflict
	// ErrStaleAmendment aliases pactum.ErrStaleAmendment for stale revision or predecessor replays.
	ErrStaleAmendment = pactum.ErrStaleAmendment
	// ErrPactumAgreementMissing is returned when attenuation is requested without a bound session agreement.
	ErrPactumAgreementMissing = errors.New("comlinkbridge: no active pactum agreement cached for peer")
	// ErrPactumPeerApprovalRequired is returned when two-party binding lacks the peer's approval.
	ErrPactumPeerApprovalRequired = errors.New("comlinkbridge: peer pactum approval required to bind agreement")
	// ErrSpeculumExecDisabled is returned when a peer has no SpeculumExecHandler registered.
	ErrSpeculumExecDisabled = errors.New("comlinkbridge: remote speculum execution disabled on peer")

	_ PactumBoundary               = (*CircuitPactumBoundary)(nil)
	_ swarm.RemoteSpeculumExecutor = (*PeerSessions)(nil)
	_ swarm.RemoteSpeculumExecutor = (*FederationBridge)(nil)
)

// IsSpeculumExecOp reports whether op is a Speculum remote execution wire op
// (OpSpeculumExecReq / OpSpeculumExecResp).
func IsSpeculumExecOp(op string) bool {
	return op == OpSpeculumExecReq || op == OpSpeculumExecResp
}

// PactumConflictError reports an infeasible two-party Pactum policy intersection
// or mismatched boundary agreement. It implements Permanent() bool = true so
// remote dispatch retries abort immediately without leaking peer execution slots.
type PactumConflictError struct {
	PeerNumber string
	Conflicts  []pactum.Conflict
	Detail     string
}

func (e *PactumConflictError) Error() string {
	if e == nil {
		return ErrPactumConflict.Error()
	}
	var parts []string
	for _, c := range e.Conflicts {
		if c.Field != "" && c.Code != "" {
			parts = append(parts, fmt.Sprintf("%s(%s): %s", c.Field, c.Code, c.Message))
		} else if c.Field != "" {
			parts = append(parts, c.Field+": "+c.Message)
		} else if c.Message != "" {
			parts = append(parts, c.Message)
		}
	}
	if len(parts) > 0 {
		return fmt.Sprintf("%s: %s", ErrPactumConflict.Error(), strings.Join(parts, "; "))
	}
	if strings.TrimSpace(e.Detail) != "" {
		return fmt.Sprintf("%s: %s", ErrPactumConflict.Error(), strings.TrimSpace(e.Detail))
	}
	return ErrPactumConflict.Error()
}

func (e *PactumConflictError) Unwrap() error   { return ErrPactumConflict }
func (e *PactumConflictError) Permanent() bool { return true }

// PermanentPactumError wraps a non-retryable Pactum verification error (such as
// pactum.ErrStaleAmendment or signature failure) so dispatch loops fail fast.
type PermanentPactumError struct {
	Err error
}

func (e *PermanentPactumError) Error() string {
	if e == nil || e.Err == nil {
		return ErrPactumConflict.Error()
	}
	return e.Err.Error()
}

func (e *PermanentPactumError) Unwrap() error   { return e.Err }
func (e *PermanentPactumError) Permanent() bool { return true }

// PactumBoundary negotiates, attenuates, caches, and verifies signed two-party
// Pactum agreements across Comlink peer circuits.
type PactumBoundary interface {
	NegotiateSession(peerNum string, local, remote pactum.Policy, localKey pactum.Keypair, peerPub string) (*pactum.Agreement, []pactum.Conflict, error)
	EnsureAttenuatedAgreement(ctx context.Context, peerNum string, prev *pactum.Agreement, taskPolicy pactum.Policy, localKey pactum.Keypair, peerPub string) (*pactum.Agreement, error)
	VerifyInboundDispatch(peerNum, agreementDigest string, rev int, amendment *pactum.Agreement, pinnedKeys map[string]string) error
}

// PactumRemoteApprover obtains a peer's signed Approval for a newly negotiated
// Pactum proposal (used when attenuating a session agreement to Revision+1).
type PactumRemoteApprover func(ctx context.Context, peerNum string, proposal pactum.Proposal) (pactum.Approval, error)

// CircuitPactumBoundary implements PactumBoundary using a two-tier per-circuit
// cache (hostCircuit.pactumAgreement and hostCircuit.pactumPeerPolicy).
type CircuitPactumBoundary struct {
	sessions *PeerSessions

	mu               sync.Mutex
	localPolicy      *pactum.Policy
	agreements       map[string]*pactum.Agreement // fallback when circuit is absent
	peerPolicies     map[string]*pactum.Policy    // fallback when circuit is absent
	pendingApprovals map[string]pactum.Approval   // key: peerNum + "\x00" + proposalDigest
	remoteApprover   PactumRemoteApprover
}

// NewPactumBoundary creates a PactumBoundary backed by sessions' hostCircuits
// (or an in-memory map when sessions is nil).
func NewPactumBoundary(sessions *PeerSessions) *CircuitPactumBoundary {
	return &CircuitPactumBoundary{
		sessions:         sessions,
		agreements:       make(map[string]*pactum.Agreement),
		peerPolicies:     make(map[string]*pactum.Policy),
		pendingApprovals: make(map[string]pactum.Approval),
	}
}

var (
	pactumBoundariesMu sync.RWMutex
	pactumBoundaries   = make(map[weak.Pointer[PeerSessions]]*CircuitPactumBoundary)
)

func cleanupPactumBoundary(wp weak.Pointer[PeerSessions]) {
	pactumBoundariesMu.Lock()
	delete(pactumBoundaries, wp)
	pactumBoundariesMu.Unlock()
}

// PactumBoundary returns the lazily initialized CircuitPactumBoundary for f.
func (f *PeerSessions) PactumBoundary() *CircuitPactumBoundary {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	pactumBoundariesMu.RLock()
	b := pactumBoundaries[wp]
	pactumBoundariesMu.RUnlock()
	if b != nil {
		return b
	}
	pactumBoundariesMu.Lock()
	b = pactumBoundaries[wp]
	if b == nil {
		b = NewPactumBoundary(f)
		pactumBoundaries[wp] = b
		runtime.AddCleanup(f, cleanupPactumBoundary, wp)
	}
	pactumBoundariesMu.Unlock()
	return b
}

// SetLocalPactumPolicy configures this host's Pactum policy for Comlink join,
// child attenuation, and dispatch checks.
func (f *PeerSessions) SetLocalPactumPolicy(p *pactum.Policy) {
	if f == nil {
		return
	}
	b := f.PactumBoundary()
	b.SetLocalPolicy(p)
}

// LocalPactumPolicy returns a deep copy of this host's configured Pactum policy, or nil.
func (f *PeerSessions) LocalPactumPolicy() *pactum.Policy {
	if f == nil {
		return nil
	}
	return f.PactumBoundary().LocalPolicy()
}

// SetPeerPactumPolicy caches a peer's Pactum policy on its hostCircuit (and fallback cache).
func (f *PeerSessions) SetPeerPactumPolicy(peerNum string, p *pactum.Policy) {
	if f == nil {
		return
	}
	f.PactumBoundary().SetPeerPolicy(peerNum, p)
}

// PeerPactumPolicy returns a deep copy of peerNum's cached Pactum policy.
func (f *PeerSessions) PeerPactumPolicy(peerNum string) *pactum.Policy {
	if f == nil {
		return nil
	}
	return f.PactumBoundary().PeerPolicy(peerNum)
}

// CachedPactumAgreement returns a deep copy of peerNum's active cached Pactum agreement.
func (f *PeerSessions) CachedPactumAgreement(peerNum string) *pactum.Agreement {
	if f == nil {
		return nil
	}
	return f.PactumBoundary().CachedAgreement(peerNum)
}

// SetLocalPolicy sets the local host's Pactum policy on b.
func (b *CircuitPactumBoundary) SetLocalPolicy(p *pactum.Policy) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.localPolicy = clonePactumPolicy(p)
	b.mu.Unlock()
}

// LocalPolicy returns a deep copy of b's local Pactum policy, or nil.
func (b *CircuitPactumBoundary) LocalPolicy() *pactum.Policy {
	if b == nil {
		return nil
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return clonePactumPolicy(b.localPolicy)
}

// SetRemoteApprover installs a callback used to obtain a peer's signed Approval
// when negotiating an attenuated amendment.
func (b *CircuitPactumBoundary) SetRemoteApprover(fn PactumRemoteApprover) {
	if b == nil {
		return
	}
	b.mu.Lock()
	b.remoteApprover = fn
	b.mu.Unlock()
}

// RegisterPeerApproval stages an already-received peer Approval keyed by
// (peerNum, approval.ProposalDigest) so NegotiateSession / EnsureAttenuatedAgreement
// can bind it without an extra round trip.
func (b *CircuitPactumBoundary) RegisterPeerApproval(peerNum string, app pactum.Approval) {
	if b == nil || strings.TrimSpace(peerNum) == "" || strings.TrimSpace(app.ProposalDigest) == "" {
		return
	}
	b.mu.Lock()
	b.pendingApprovals[strings.TrimSpace(peerNum)+"\x00"+app.ProposalDigest] = app
	b.mu.Unlock()
}

func (b *CircuitPactumBoundary) popPeerApproval(peerNum, proposalDigest string) (pactum.Approval, bool) {
	b.mu.Lock()
	defer b.mu.Unlock()
	k := strings.TrimSpace(peerNum) + "\x00" + proposalDigest
	app, ok := b.pendingApprovals[k]
	if ok {
		delete(b.pendingApprovals, k)
	}
	return app, ok
}

// SetPeerPolicy stores a deep copy of p on peerNum's hostCircuit (and fallback map).
func (b *CircuitPactumBoundary) SetPeerPolicy(peerNum string, p *pactum.Policy) {
	if b == nil {
		return
	}
	peerNum = strings.TrimSpace(peerNum)
	if peerNum == "" {
		return
	}
	cp := clonePactumPolicy(p)
	if b.sessions != nil {
		b.sessions.mu.Lock()
		if c := b.sessions.circuits[peerNum]; c != nil {
			c.pactumPeerPolicy = clonePactumPolicy(cp)
		}
		b.sessions.mu.Unlock()
	}
	b.mu.Lock()
	if cp == nil {
		delete(b.peerPolicies, peerNum)
	} else {
		b.peerPolicies[peerNum] = cp
	}
	b.mu.Unlock()
}

// PeerPolicy returns a deep copy of peerNum's cached Pactum policy.
func (b *CircuitPactumBoundary) PeerPolicy(peerNum string) *pactum.Policy {
	if b == nil {
		return nil
	}
	peerNum = strings.TrimSpace(peerNum)
	if peerNum == "" {
		return nil
	}
	if b.sessions != nil {
		b.sessions.mu.Lock()
		var p *pactum.Policy
		if c := b.sessions.circuits[peerNum]; c != nil && c.pactumPeerPolicy != nil {
			p = clonePactumPolicy(c.pactumPeerPolicy)
		}
		b.sessions.mu.Unlock()
		if p != nil {
			return p
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return clonePactumPolicy(b.peerPolicies[peerNum])
}

// CachedAgreement returns a deep copy of peerNum's active cached Pactum Agreement.
func (b *CircuitPactumBoundary) CachedAgreement(peerNum string) *pactum.Agreement {
	if b == nil {
		return nil
	}
	peerNum = strings.TrimSpace(peerNum)
	if peerNum == "" {
		return nil
	}
	if b.sessions != nil {
		b.sessions.mu.Lock()
		var ag *pactum.Agreement
		if c := b.sessions.circuits[peerNum]; c != nil && c.pactumAgreement != nil {
			ag = clonePactumAgreement(c.pactumAgreement)
		}
		b.sessions.mu.Unlock()
		if ag != nil {
			return ag
		}
	}
	b.mu.Lock()
	defer b.mu.Unlock()
	return clonePactumAgreement(b.agreements[peerNum])
}

// storeAgreementMonotonic commits next onto hostCircuit.pactumAgreement (and fallback map)
// strictly when next.Revision is newer than (or equal with identical digest to) any
// concurrently committed agreement. Never downgrades an active revision.
func (b *CircuitPactumBoundary) storeAgreementMonotonic(peerNum string, next *pactum.Agreement, peerPolicy *pactum.Policy) error {
	if b == nil || next == nil {
		return nil
	}
	peerNum = strings.TrimSpace(peerNum)
	if peerNum == "" {
		return errors.New("comlinkbridge: empty peer number for pactum cache")
	}
	checkAndCommit := func(cur *pactum.Agreement) (*pactum.Agreement, error) {
		if cur != nil {
			if next.Revision < cur.Revision {
				return cur, &PermanentPactumError{Err: fmt.Errorf("%w: revision %d < active revision %d", pactum.ErrStaleAmendment, next.Revision, cur.Revision)}
			}
			if next.Revision == cur.Revision && next.AgreementDigest != cur.AgreementDigest {
				return cur, &PactumConflictError{PeerNumber: peerNum, Detail: fmt.Sprintf("conflicting revision %d agreement digest", next.Revision)}
			}
			if next.Revision > cur.Revision && next.PredecessorDigest != cur.AgreementDigest {
				return cur, &PermanentPactumError{Err: fmt.Errorf("%w: predecessor digest %s != active %s", pactum.ErrStaleAmendment, next.PredecessorDigest, cur.AgreementDigest)}
			}
		}
		return clonePactumAgreement(next), nil
	}

	b.mu.Lock()
	committed, err := checkAndCommit(b.agreements[peerNum])
	if err != nil {
		b.mu.Unlock()
		return err
	}
	if b.sessions != nil {
		b.sessions.mu.Lock()
		if c := b.sessions.circuits[peerNum]; c != nil {
			cCommitted, cErr := checkAndCommit(c.pactumAgreement)
			if cErr != nil {
				b.sessions.mu.Unlock()
				b.mu.Unlock()
				return cErr
			}
			c.pactumAgreement = cCommitted
			if peerPolicy != nil {
				c.pactumPeerPolicy = clonePactumPolicy(peerPolicy)
			}
		}
		b.sessions.mu.Unlock()
	}
	b.agreements[peerNum] = committed
	if peerPolicy != nil {
		b.peerPolicies[peerNum] = clonePactumPolicy(peerPolicy)
	}
	b.mu.Unlock()
	return nil
}

// NegotiateSession computes the commutative Revision-1 Pactum intersection between
// local and remote policies, binds both parties' Ed25519 approvals against pinned keys,
// and caches the verified Agreement + remote policy on the peer circuit.
func (b *CircuitPactumBoundary) NegotiateSession(
	peerNum string,
	local, remote pactum.Policy,
	localKey pactum.Keypair,
	peerPub string,
) (*pactum.Agreement, []pactum.Conflict, error) {
	res, err := pactum.Negotiate(local, remote)
	if err != nil {
		return nil, nil, &PermanentPactumError{Err: err}
	}
	if !res.Feasible || res.Proposal == nil {
		return nil, res.Conflicts, &PactumConflictError{PeerNumber: peerNum, Conflicts: res.Conflicts}
	}
	prop := *res.Proposal
	localApp, err := pactum.ApproveProposal(prop, localKey, "")
	if err != nil {
		return nil, nil, &PermanentPactumError{Err: fmt.Errorf("approve local session proposal: %w", err)}
	}
	peerApp, ok := b.popPeerApproval(peerNum, prop.ProposalDigest)
	if !ok {
		b.mu.Lock()
		approver := b.remoteApprover
		b.mu.Unlock()
		if approver != nil {
			peerApp, err = approver(context.Background(), peerNum, prop)
			if err != nil {
				return nil, nil, err
			}
			ok = true
		}
	}
	if !ok {
		return nil, nil, &PermanentPactumError{Err: ErrPactumPeerApprovalRequired}
	}

	trustedKeys := map[string]string{
		localKey.PartyID: localKey.PublicKey,
		remote.PartyID:   peerPub,
	}
	ag, err := pactum.BindApprovals(prop, []pactum.Approval{localApp, peerApp}, trustedKeys, nil)
	if err != nil {
		return nil, nil, &PermanentPactumError{Err: fmt.Errorf("bind session approvals: %w", err)}
	}
	if err := pactum.VerifyAgreement(ag, trustedKeys, pactum.VerifyOptions{}); err != nil {
		return nil, nil, &PermanentPactumError{Err: fmt.Errorf("verify session agreement: %w", err)}
	}
	if err := b.storeAgreementMonotonic(peerNum, &ag, &remote); err != nil {
		return nil, nil, err
	}
	return clonePactumAgreement(&ag), nil, nil
}

// NegotiateSessionWithApproval is a convenience helper when the caller already has
// the peer's deterministic Approval from an inbound frame (e.g. OpSwarmJoin).
func (b *CircuitPactumBoundary) NegotiateSessionWithApproval(
	peerNum string,
	local, remote pactum.Policy,
	localKey pactum.Keypair,
	peerPub string,
	peerApproval pactum.Approval,
) (*pactum.Agreement, []pactum.Conflict, error) {
	b.RegisterPeerApproval(peerNum, peerApproval)
	return b.NegotiateSession(peerNum, local, remote, localKey, peerPub)
}

// EnsureAttenuatedAgreement reuses prev (or the cached circuit Agreement) in 0 RTTs
// whenever taskPolicy is already satisfied by prev.Terms. When taskPolicy is stricter,
// it negotiates Revision = prev.Revision + 1 via pactum.NegotiateAmendmentVerified,
// binds approvals, verifies via VerifyAmendmentAgainstCurrent, and atomically advances
// the cached circuit agreement.
func (b *CircuitPactumBoundary) EnsureAttenuatedAgreement(
	ctx context.Context,
	peerNum string,
	prev *pactum.Agreement,
	taskPolicy pactum.Policy,
	localKey pactum.Keypair,
	peerPub string,
) (*pactum.Agreement, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	active := clonePactumAgreement(prev)
	if active == nil {
		active = b.CachedAgreement(peerNum)
	}
	if active == nil {
		return nil, &PermanentPactumError{Err: ErrPactumAgreementMissing}
	}
	if err := taskPolicy.Validate(); err != nil {
		return nil, &PermanentPactumError{Err: err}
	}
	if PolicyCoveredByTerms(taskPolicy, active.Terms) {
		return active, nil
	}

	peerPartyID := otherAgreementParty(active.Terms.Parties, localKey.PartyID)
	if peerPartyID == "" {
		return nil, &PermanentPactumError{Err: fmt.Errorf("%w: local party %q not in active agreement", pactum.ErrPartyMismatch, localKey.PartyID)}
	}
	peerPolicyPtr := b.PeerPolicy(peerNum)
	var peerPolicy pactum.Policy
	if peerPolicyPtr != nil && peerPolicyPtr.PartyID == peerPartyID {
		peerPolicy = *peerPolicyPtr
	} else {
		peerPolicy = policyFromAgreedTerms(peerPartyID, active.Terms)
	}

	trustedKeys := map[string]string{
		localKey.PartyID: localKey.PublicKey,
		peerPartyID:      peerPub,
	}
	res, err := pactum.NegotiateAmendmentVerified(*active, trustedKeys, taskPolicy, peerPolicy)
	if err != nil {
		return nil, &PermanentPactumError{Err: err}
	}
	if !res.Feasible || res.Proposal == nil {
		return nil, &PactumConflictError{PeerNumber: peerNum, Conflicts: res.Conflicts}
	}
	prop := *res.Proposal
	localApp, err := pactum.ApproveProposal(prop, localKey, "")
	if err != nil {
		return nil, &PermanentPactumError{Err: fmt.Errorf("approve attenuated proposal: %w", err)}
	}
	peerApp, ok := b.popPeerApproval(peerNum, prop.ProposalDigest)
	if !ok {
		b.mu.Lock()
		approver := b.remoteApprover
		b.mu.Unlock()
		if approver != nil {
			peerApp, err = approver(ctx, peerNum, prop)
			if err != nil {
				return nil, err
			}
			ok = true
		}
	}
	if !ok {
		return nil, &PermanentPactumError{Err: ErrPactumPeerApprovalRequired}
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	amended, err := pactum.BindApprovals(prop, []pactum.Approval{localApp, peerApp}, trustedKeys, active)
	if err != nil {
		return nil, &PermanentPactumError{Err: fmt.Errorf("bind attenuated approvals: %w", err)}
	}
	if err := pactum.VerifyAmendmentAgainstCurrent(amended, *active, trustedKeys); err != nil {
		return nil, &PermanentPactumError{Err: err}
	}
	if err := b.storeAgreementMonotonic(peerNum, &amended, nil); err != nil {
		return nil, err
	}
	return clonePactumAgreement(&amended), nil
}

// VerifyInboundDispatch enforces Pactum agreement freshness and signature validity
// strictly before execution slot reservation. Stale revisions or superseded
// predecessor digests return pactum.ErrStaleAmendment (permanent).
func (b *CircuitPactumBoundary) VerifyInboundDispatch(
	peerNum, agreementDigest string,
	rev int,
	amendment *pactum.Agreement,
	pinnedKeys map[string]string,
) error {
	agreementDigest = strings.TrimSpace(agreementDigest)
	current := b.CachedAgreement(peerNum)

	if amendment != nil {
		if current != nil {
			if amendment.Revision == current.Revision && amendment.AgreementDigest == current.AgreementDigest {
				if err := pactum.VerifyAgreement(*amendment, pinnedKeys, pactum.VerifyOptions{}); err != nil {
					return &PermanentPactumError{Err: err}
				}
				if (agreementDigest != "" && agreementDigest != amendment.AgreementDigest) || (rev > 0 && rev != amendment.Revision) {
					return &PactumConflictError{PeerNumber: peerNum, Detail: "dispatch metadata mismatches attached agreement"}
				}
				return nil
			}
			if err := pactum.VerifyAmendmentAgainstCurrent(*amendment, *current, pinnedKeys); err != nil {
				return &PermanentPactumError{Err: err}
			}
		} else {
			if err := pactum.VerifyAgreement(*amendment, pinnedKeys, pactum.VerifyOptions{}); err != nil {
				return &PermanentPactumError{Err: err}
			}
		}
		if (agreementDigest != "" && agreementDigest != amendment.AgreementDigest) || (rev > 0 && rev != amendment.Revision) {
			return &PactumConflictError{PeerNumber: peerNum, Detail: "dispatch metadata mismatches attached amendment"}
		}
		return b.storeAgreementMonotonic(peerNum, amendment, nil)
	}

	if current == nil {
		if agreementDigest == "" && rev == 0 {
			return nil
		}
		return &PactumConflictError{
			PeerNumber: peerNum,
			Detail:     fmt.Sprintf("dispatch references uncached agreement %s (rev %d)", agreementDigest, rev),
		}
	}

	if agreementDigest == "" || rev <= 0 {
		return &PactumConflictError{
			PeerNumber: peerNum,
			Detail:     fmt.Sprintf("missing pactum agreement digest or revision for bound circuit (active rev %d)", current.Revision),
		}
	}
	if rev < current.Revision {
		return &PermanentPactumError{
			Err: fmt.Errorf("%w: dispatch revision %d < active revision %d", pactum.ErrStaleAmendment, rev, current.Revision),
		}
	}
	if current.PredecessorDigest != "" && agreementDigest == current.PredecessorDigest {
		return &PermanentPactumError{
			Err: fmt.Errorf("%w: dispatch replayed superseded predecessor digest %s (active rev %d)", pactum.ErrStaleAmendment, agreementDigest, current.Revision),
		}
	}
	if rev > current.Revision {
		return &PactumConflictError{
			PeerNumber: peerNum,
			Detail:     fmt.Sprintf("dispatch revision %d exceeds active revision %d without signed amendment", rev, current.Revision),
		}
	}
	if agreementDigest != current.AgreementDigest {
		return &PactumConflictError{
			PeerNumber: peerNum,
			Detail:     fmt.Sprintf("dispatch agreement digest %s mismatches active %s", agreementDigest, current.AgreementDigest),
		}
	}
	return nil
}

// PolicyCoveredByTerms reports whether agreed already satisfies every constraint
// declared in req (so req can run under agreed in 0 extra RTTs without amendment).
func PolicyCoveredByTerms(req pactum.Policy, agreed pactum.Terms) bool {
	if req.Tools != nil {
		if !stringSliceSubset(req.Tools.Required, agreed.Tools.Required) {
			return false
		}
		if !stringSliceSubset(req.Tools.Required, agreed.Tools.Allowed) {
			return false
		}
		if !stringSliceSubset(agreed.Tools.Allowed, req.Tools.Allowed) {
			return false
		}
	}
	if len(req.DataRegions) > 0 && !stringSliceSubset(agreed.DataRegions, req.DataRegions) {
		return false
	}
	if req.Budget != nil {
		if req.Budget.Currency != nil && !strings.EqualFold(*req.Budget.Currency, agreed.Budget.Currency) {
			return false
		}
		if req.Budget.MinCents != nil && agreed.Budget.MinCents < *req.Budget.MinCents {
			return false
		}
		if req.Budget.MaxCents != nil && agreed.Budget.MaxCents > *req.Budget.MaxCents {
			return false
		}
	}
	if req.CompletionWindow != nil {
		if req.CompletionWindow.Earliest != nil {
			reqT, err1 := time.Parse(time.RFC3339Nano, *req.CompletionWindow.Earliest)
			agT, err2 := time.Parse(time.RFC3339Nano, agreed.CompletionWindow.Earliest)
			if err1 != nil || err2 != nil || agT.Before(reqT) {
				return false
			}
		}
		if req.CompletionWindow.Latest != nil {
			reqT, err1 := time.Parse(time.RFC3339Nano, *req.CompletionWindow.Latest)
			agT, err2 := time.Parse(time.RFC3339Nano, agreed.CompletionWindow.Latest)
			if err1 != nil || err2 != nil || agT.After(reqT) {
				return false
			}
		}
		if req.CompletionWindow.MinDurationSeconds != nil && agreed.CompletionWindow.MinDurationSeconds < *req.CompletionWindow.MinDurationSeconds {
			return false
		}
		if req.CompletionWindow.MaxDurationSeconds != nil && agreed.CompletionWindow.MaxDurationSeconds > *req.CompletionWindow.MaxDurationSeconds {
			return false
		}
	}
	if req.Review != nil {
		if req.Review.MinReviewers != nil && agreed.Review.MinReviewers < *req.Review.MinReviewers {
			return false
		}
		if req.Review.MaxReviewers != nil && agreed.Review.MaxReviewers > *req.Review.MaxReviewers {
			return false
		}
		if req.Review.RequireIndependentWitness != nil && *req.Review.RequireIndependentWitness && !agreed.Review.RequireIndependentWitness {
			return false
		}
		if req.Review.RequireHumanApproval != nil && *req.Review.RequireHumanApproval && !agreed.Review.RequireHumanApproval {
			return false
		}
		if !stringSliceSubset(req.Review.RequiredModes, agreed.Review.RequiredModes) {
			return false
		}
		if !stringSliceSubset(agreed.Review.AllowedModes, req.Review.AllowedModes) {
			return false
		}
	}
	return true
}

func stringSliceSubset(sub, sup []string) bool {
	if len(sub) == 0 {
		return true
	}
	set := make(map[string]struct{}, len(sup))
	for _, item := range sup {
		set[item] = struct{}{}
	}
	for _, item := range sub {
		if _, ok := set[item]; !ok {
			return false
		}
	}
	return true
}

func otherAgreementParty(parties []string, self string) string {
	for _, p := range parties {
		if p != self {
			return p
		}
	}
	return ""
}

func policyFromAgreedTerms(partyID string, t pactum.Terms) pactum.Policy {
	cur := t.Budget.Currency
	minCents := t.Budget.MinCents
	maxCents := t.Budget.MaxCents
	earliest := t.CompletionWindow.Earliest
	latest := t.CompletionWindow.Latest
	minDur := t.CompletionWindow.MinDurationSeconds
	maxDur := t.CompletionWindow.MaxDurationSeconds
	minRev := t.Review.MinReviewers
	maxRev := t.Review.MaxReviewers
	reqWit := t.Review.RequireIndependentWitness
	reqHum := t.Review.RequireHumanApproval
	return pactum.Policy{
		Schema:  pactum.PolicySchema,
		PartyID: partyID,
		Tools: &pactum.ToolPolicy{
			Allowed:  slices.Clone(t.Tools.Allowed),
			Required: slices.Clone(t.Tools.Required),
		},
		DataRegions: slices.Clone(t.DataRegions),
		Budget: &pactum.BudgetPolicy{
			Currency: &cur,
			MinCents: &minCents,
			MaxCents: &maxCents,
		},
		CompletionWindow: &pactum.CompletionWindowPolicy{
			Earliest:           &earliest,
			Latest:             &latest,
			MinDurationSeconds: &minDur,
			MaxDurationSeconds: &maxDur,
		},
		Review: &pactum.ReviewPolicy{
			MinReviewers:              &minRev,
			MaxReviewers:              &maxRev,
			RequireIndependentWitness: &reqWit,
			RequireHumanApproval:      &reqHum,
			AllowedModes:              slices.Clone(t.Review.AllowedModes),
			RequiredModes:             slices.Clone(t.Review.RequiredModes),
		},
	}
}

// NarrowPolicyForChild derives an attenuated child Pactum policy from base using
// a child DelegationGrant's Policy.DefaultChildShareBps, Policy.TTLSeconds,
// ExpiresAtUTC, and ancestor witness floor.
func NarrowPolicyForChild(base pactum.Policy, grant *swarm.DelegationGrant, ancestorWitnessIDs []string, permPolicy string) pactum.Policy {
	out := *clonePactumPolicy(&base)
	if grant != nil {
		shareBps := int64(grant.Policy.DefaultChildShareBps)
		if out.Budget != nil && out.Budget.MaxCents != nil && shareBps > 0 && shareBps < 10000 {
			minCents := int64(0)
			if out.Budget.MinCents != nil {
				minCents = *out.Budget.MinCents
			}
			narrowed := (*out.Budget.MaxCents * shareBps) / 10000
			if narrowed < minCents {
				narrowed = minCents
			}
			out.Budget.MaxCents = &narrowed
		}
		if out.CompletionWindow != nil && grant.Policy.TTLSeconds > 0 {
			ttl := int64(grant.Policy.TTLSeconds)
			if out.CompletionWindow.MaxDurationSeconds == nil || ttl < *out.CompletionWindow.MaxDurationSeconds {
				minDur := int64(0)
				if out.CompletionWindow.MinDurationSeconds != nil {
					minDur = *out.CompletionWindow.MinDurationSeconds
				}
				if ttl < minDur {
					ttl = minDur
				}
				out.CompletionWindow.MaxDurationSeconds = &ttl
			}
		}
		if out.CompletionWindow != nil && strings.TrimSpace(grant.ExpiresAtUTC) != "" {
			if expT, err := time.Parse(time.RFC3339Nano, strings.TrimSpace(grant.ExpiresAtUTC)); err == nil {
				expStr := expT.UTC().Format(time.RFC3339)
				if out.CompletionWindow.Latest == nil {
					out.CompletionWindow.Latest = &expStr
				} else if curLatest, err2 := time.Parse(time.RFC3339Nano, *out.CompletionWindow.Latest); err2 == nil && expT.Before(curLatest) {
					if out.CompletionWindow.Earliest == nil {
						out.CompletionWindow.Latest = &expStr
					} else if curEarliest, err3 := time.Parse(time.RFC3339Nano, *out.CompletionWindow.Earliest); err3 == nil && !expT.Before(curEarliest) {
						out.CompletionWindow.Latest = &expStr
					}
				}
			}
		}
	}
	if out.Review != nil && len(ancestorWitnessIDs) > 0 {
		reqWit := true
		out.Review.RequireIndependentWitness = &reqWit
		if out.Review.MinReviewers != nil && *out.Review.MinReviewers < 1 {
			one := 1
			out.Review.MinReviewers = &one
		}
	}
	_ = permPolicy
	return out
}

// NarrowPolicyForTask derives a task-specific Pactum policy from base, escalating
// witness floors when witnessCount exceeds base.Review.MinReviewers.
func NarrowPolicyForTask(base pactum.Policy, task *swarm.TaskRecord, witnessCount int) pactum.Policy {
	out := *clonePactumPolicy(&base)
	if out.Review != nil && witnessCount > 0 {
		curMin := 0
		if out.Review.MinReviewers != nil {
			curMin = *out.Review.MinReviewers
		}
		if witnessCount > curMin {
			w := witnessCount
			out.Review.MinReviewers = &w
			reqWit := true
			out.Review.RequireIndependentWitness = &reqWit
		}
	}
	_ = task
	return out
}

// PactumKeypairFromIdentity derives a canonical pactum.Keypair from a Nexum Ed25519 Identity.
func PactumKeypairFromIdentity(partyID string, id nex.Identity) (pactum.Keypair, error) {
	partyID = strings.TrimSpace(partyID)
	if partyID == "" {
		return pactum.Keypair{}, errors.New("comlinkbridge: party_id is required for pactum keypair")
	}
	if len(id.Signing) != ed25519.PrivateKeySize {
		return pactum.Keypair{}, errors.New("comlinkbridge: invalid Ed25519 signing key length")
	}
	priv := ed25519.PrivateKey(id.Signing)
	pub := priv.Public().(ed25519.PublicKey)
	return pactum.Keypair{
		Schema:     pactum.KeypairSchema,
		PartyID:    partyID,
		PublicKey:  base64.StdEncoding.EncodeToString(pub),
		PrivateKey: base64.StdEncoding.EncodeToString(priv),
	}, nil
}

// PactumPublicKeyFromNex encodes a Nexum public signing key into Pactum's base64 format.
func PactumPublicKeyFromNex(pub *nex.Public) (string, error) {
	if pub == nil || len(pub.Signing) != ed25519.PublicKeySize {
		return "", errors.New("comlinkbridge: invalid peer Ed25519 public key")
	}
	return base64.StdEncoding.EncodeToString(pub.Signing), nil
}

// LocalPactumKeypair derives a Pactum Keypair from f's daemon Ed25519 identity.
func (f *PeerSessions) LocalPactumKeypair(partyID string) (pactum.Keypair, error) {
	if f == nil {
		return pactum.Keypair{}, errors.New("comlinkbridge: nil PeerSessions")
	}
	f.mu.Lock()
	id := f.daemonID
	defaultParty := strings.TrimSpace(f.selfNumber)
	if defaultParty == "" {
		defaultParty = f.daemonPub.ID()
	}
	f.mu.Unlock()
	if strings.TrimSpace(partyID) == "" {
		partyID = defaultParty
	}
	return PactumKeypairFromIdentity(partyID, id)
}

// PeerPactumPinnedKeys builds the pinned Ed25519 keyring {localPartyID: localPubB64, peerPartyID: peerPubB64}
// from f's daemon key and peerNum's verified hostCircuit peerPub.
func (f *PeerSessions) PeerPactumPinnedKeys(peerNum, localPartyID, peerPartyID string) (map[string]string, error) {
	if f == nil {
		return nil, errors.New("comlinkbridge: nil PeerSessions")
	}
	f.mu.Lock()
	localPub := f.daemonPub
	defaultLocal := strings.TrimSpace(f.selfNumber)
	if defaultLocal == "" {
		defaultLocal = localPub.ID()
	}
	var peerPub *nex.Public
	if c := f.circuits[strings.TrimSpace(peerNum)]; c != nil {
		peerPub = c.peerPub
	}
	f.mu.Unlock()

	if strings.TrimSpace(localPartyID) == "" {
		localPartyID = defaultLocal
	}
	if strings.TrimSpace(peerPartyID) == "" {
		peerPartyID = strings.TrimSpace(peerNum)
	}
	localB64, err := PactumPublicKeyFromNex(&localPub)
	if err != nil {
		return nil, err
	}
	peerB64, err := PactumPublicKeyFromNex(peerPub)
	if err != nil {
		return nil, err
	}
	return map[string]string{
		localPartyID: localB64,
		peerPartyID:  peerB64,
	}, nil
}

func clonePactumPolicy(p *pactum.Policy) *pactum.Policy {
	if p == nil {
		return nil
	}
	cp := *p
	if p.Tools != nil {
		t := pactum.ToolPolicy{
			Allowed:  slices.Clone(p.Tools.Allowed),
			Required: slices.Clone(p.Tools.Required),
		}
		cp.Tools = &t
	}
	if p.DataRegions != nil {
		cp.DataRegions = slices.Clone(p.DataRegions)
	}
	if p.Budget != nil {
		b := pactum.BudgetPolicy{}
		if p.Budget.Currency != nil {
			v := *p.Budget.Currency
			b.Currency = &v
		}
		if p.Budget.MinCents != nil {
			v := *p.Budget.MinCents
			b.MinCents = &v
		}
		if p.Budget.MaxCents != nil {
			v := *p.Budget.MaxCents
			b.MaxCents = &v
		}
		cp.Budget = &b
	}
	if p.CompletionWindow != nil {
		w := pactum.CompletionWindowPolicy{}
		if p.CompletionWindow.Earliest != nil {
			v := *p.CompletionWindow.Earliest
			w.Earliest = &v
		}
		if p.CompletionWindow.Latest != nil {
			v := *p.CompletionWindow.Latest
			w.Latest = &v
		}
		if p.CompletionWindow.MinDurationSeconds != nil {
			v := *p.CompletionWindow.MinDurationSeconds
			w.MinDurationSeconds = &v
		}
		if p.CompletionWindow.MaxDurationSeconds != nil {
			v := *p.CompletionWindow.MaxDurationSeconds
			w.MaxDurationSeconds = &v
		}
		cp.CompletionWindow = &w
	}
	if p.Review != nil {
		r := pactum.ReviewPolicy{
			AllowedModes:  slices.Clone(p.Review.AllowedModes),
			RequiredModes: slices.Clone(p.Review.RequiredModes),
		}
		if p.Review.MinReviewers != nil {
			v := *p.Review.MinReviewers
			r.MinReviewers = &v
		}
		if p.Review.MaxReviewers != nil {
			v := *p.Review.MaxReviewers
			r.MaxReviewers = &v
		}
		if p.Review.RequireIndependentWitness != nil {
			v := *p.Review.RequireIndependentWitness
			r.RequireIndependentWitness = &v
		}
		if p.Review.RequireHumanApproval != nil {
			v := *p.Review.RequireHumanApproval
			r.RequireHumanApproval = &v
		}
		cp.Review = &r
	}
	return &cp
}

func clonePactumAgreement(ag *pactum.Agreement) *pactum.Agreement {
	if ag == nil {
		return nil
	}
	cp := *ag
	cp.Terms.Parties = slices.Clone(ag.Terms.Parties)
	cp.Terms.Tools.Allowed = slices.Clone(ag.Terms.Tools.Allowed)
	cp.Terms.Tools.Required = slices.Clone(ag.Terms.Tools.Required)
	cp.Terms.DataRegions = slices.Clone(ag.Terms.DataRegions)
	cp.Terms.Review.AllowedModes = slices.Clone(ag.Terms.Review.AllowedModes)
	cp.Terms.Review.RequiredModes = slices.Clone(ag.Terms.Review.RequiredModes)
	cp.Approvals = slices.Clone(ag.Approvals)
	return &cp
}

// --- Speculum Remote Execution Wire Ops (OpSpeculumExecReq / OpSpeculumExecResp) ---

// SpeculumExecHandler executes verified inbound OpSpeculumExecReq requests on a host daemon.
type SpeculumExecHandler func(ctx context.Context, meta InboundMessageContext, req swarm.RemoteSpeculumExecRequest) (swarm.RemoteSpeculumExecResult, error)

type pendingSpeculumExec struct {
	peerNum string
	ch      chan swarm.RemoteSpeculumExecResult
}

type peerSpeculumExecState struct {
	mu      sync.Mutex
	handler SpeculumExecHandler
	pending map[string]pendingSpeculumExec
}

var (
	speculumExecMu     sync.RWMutex
	speculumExecStates = make(map[weak.Pointer[PeerSessions]]*peerSpeculumExecState)
)

func cleanupPeerSpeculumExecState(wp weak.Pointer[PeerSessions]) {
	speculumExecMu.Lock()
	delete(speculumExecStates, wp)
	speculumExecMu.Unlock()
}

func (f *PeerSessions) getOrCreateSpeculumExecState() *peerSpeculumExecState {
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	speculumExecMu.RLock()
	st := speculumExecStates[wp]
	speculumExecMu.RUnlock()
	if st != nil {
		return st
	}
	speculumExecMu.Lock()
	st = speculumExecStates[wp]
	if st == nil {
		st = &peerSpeculumExecState{
			pending: make(map[string]pendingSpeculumExec),
		}
		speculumExecStates[wp] = st
		runtime.AddCleanup(f, cleanupPeerSpeculumExecState, wp)
	}
	speculumExecMu.Unlock()
	return st
}

func (f *PeerSessions) loadSpeculumExecState() *peerSpeculumExecState {
	if f == nil {
		return nil
	}
	defer runtime.KeepAlive(f)
	wp := weak.Make(f)
	speculumExecMu.RLock()
	st := speculumExecStates[wp]
	speculumExecMu.RUnlock()
	return st
}

// SetSpeculumExecHandler installs or clears the local handler for verified inbound
// OpSpeculumExecReq frames.
func (f *PeerSessions) SetSpeculumExecHandler(fn SpeculumExecHandler) {
	if f == nil {
		return
	}
	st := f.getOrCreateSpeculumExecState()
	st.mu.Lock()
	st.handler = fn
	st.mu.Unlock()
}

// ExecuteSpeculumRemote implements swarm.RemoteSpeculumExecutor, sending a bounded
// OpSpeculumExecReq to a verified Comlink v2 peer and awaiting OpSpeculumExecResp.
func (f *PeerSessions) ExecuteSpeculumRemote(ctx context.Context, peer string, req swarm.RemoteSpeculumExecRequest) (swarm.RemoteSpeculumExecResult, error) {
	if f == nil {
		return swarm.RemoteSpeculumExecResult{}, errors.New("comlinkbridge: nil PeerSessions")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if len(req.ExecutionReqRaw) == 0 {
		return swarm.RemoteSpeculumExecResult{}, errors.New("comlinkbridge: speculum execution_req_raw is required")
	}
	peerNum, protoVer, err := f.ensureRemoteControlCircuit(ctx, peer)
	if err != nil {
		return swarm.RemoteSpeculumExecResult{}, err
	}
	if protoVer != ComlinkProtoV2 {
		return swarm.RemoteSpeculumExecResult{}, fmt.Errorf("%w: peer %.16s uses protocol v%d (require v2)", ErrRemoteParentUnsupported, peerNum, protoVer)
	}
	reqID := strings.TrimSpace(req.RequestID)
	if reqID == "" {
		reqID = "sp-exec-" + generateRandomHex(12)
	}
	req.RequestID = reqID
	payloadBytes, err := json.Marshal(req)
	if err != nil {
		return swarm.RemoteSpeculumExecResult{}, fmt.Errorf("marshal speculum_exec_req: %w", err)
	}
	if len(payloadBytes) > maxSpeculumExecPayloadBytes {
		return swarm.RemoteSpeculumExecResult{}, fmt.Errorf("comlinkbridge: speculum_exec_req payload exceeds %d bytes", maxSpeculumExecPayloadBytes)
	}

	st := f.getOrCreateSpeculumExecState()
	ch := make(chan swarm.RemoteSpeculumExecResult, 1)
	st.mu.Lock()
	st.pending[reqID] = pendingSpeculumExec{peerNum: peerNum, ch: ch}
	st.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pending, reqID)
		st.mu.Unlock()
	}()

	msg := remoteOpMessage{
		NectereOp:    OpSpeculumExecReq,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		OperationID:  reqID,
		SwarmID:      strings.TrimSpace(req.SwarmID),
		TaskName:     strings.TrimSpace(req.TaskName),
		Payload:      payloadBytes,
	}
	if err := f.sendV2RawOp(ctx, peerNum, msg, false); err != nil {
		return swarm.RemoteSpeculumExecResult{}, err
	}

	timeout := defaultSpeculumExecTimeout
	if req.TimeoutMs > 0 {
		d := time.Duration(req.TimeoutMs) * time.Millisecond
		if d > maxSpeculumExecTimeout {
			d = maxSpeculumExecTimeout
		}
		timeout = d
	}
	waitCtx := ctx
	var cancel context.CancelFunc
	if _, hasDeadline := ctx.Deadline(); !hasDeadline {
		waitCtx, cancel = context.WithTimeout(ctx, timeout)
		defer cancel()
	}
	select {
	case resp := <-ch:
		if strings.TrimSpace(resp.Error) != "" {
			return resp, errors.New(resp.Error)
		}
		return resp, nil
	case <-waitCtx.Done():
		return swarm.RemoteSpeculumExecResult{}, fmt.Errorf("remote speculum_exec_req %q timed out: %w", reqID, waitCtx.Err())
	}
}

// HandleSpeculumExecOp routes verified inbound OpSpeculumExecReq and OpSpeculumExecResp frames.
func (f *PeerSessions) HandleSpeculumExecOp(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	if f == nil {
		return nil
	}
	switch op.NectereOp {
	case OpSpeculumExecResp:
		if len(op.Payload) == 0 || len(op.Payload) > maxSpeculumExecPayloadBytes {
			return errors.New("comlinkbridge: invalid speculum_exec_resp payload size")
		}
		var resp swarm.RemoteSpeculumExecResult
		if err := json.Unmarshal(op.Payload, &resp); err != nil {
			return fmt.Errorf("decode speculum_exec_resp: %w", err)
		}
		reqID := strings.TrimSpace(resp.RequestID)
		if reqID == "" {
			reqID = strings.TrimSpace(op.OperationID)
		}
		if reqID == "" {
			return errors.New("comlinkbridge: missing request_id in speculum_exec_resp")
		}
		resp.PeerNumber = peerNum
		st := f.loadSpeculumExecState()
		if st == nil {
			return nil
		}
		st.mu.Lock()
		entry, ok := st.pending[reqID]
		if ok && entry.peerNum == peerNum {
			delete(st.pending, reqID)
		} else {
			ok = false
		}
		st.mu.Unlock()
		if !ok {
			return fmt.Errorf("%w: unexpected speculum_exec_resp req_id=%q from %.16s", ErrRemoteControlCorrelation, reqID, peerNum)
		}
		select {
		case entry.ch <- resp:
		default:
		}
		return nil

	case OpSpeculumExecReq:
		if len(op.Payload) == 0 || len(op.Payload) > maxSpeculumExecPayloadBytes {
			return errors.New("comlinkbridge: invalid speculum_exec_req payload size")
		}
		var req swarm.RemoteSpeculumExecRequest
		if err := json.Unmarshal(op.Payload, &req); err != nil {
			return fmt.Errorf("decode speculum_exec_req: %w", err)
		}
		reqID := strings.TrimSpace(req.RequestID)
		if reqID == "" {
			reqID = strings.TrimSpace(op.OperationID)
		}
		if reqID == "" {
			return errors.New("comlinkbridge: missing request_id in speculum_exec_req")
		}
		req.RequestID = reqID

		f.mu.Lock()
		c := f.circuits[peerNum]
		var meta InboundMessageContext
		verified := false
		if c != nil && c.protoVersion == ComlinkProtoV2 && c.helloVerified {
			verified = true
			meta = InboundMessageContext{
				PeerNumber:   peerNum,
				PeerPub:      c.peerPub,
				PeerPubID:    c.peerPubID,
				CallID:       callID,
				ProtoVersion: c.protoVersion,
				MsgID:        op.MsgID,
			}
		}
		f.mu.Unlock()
		if !verified || (!f.IsAllowedParent(peerNum, meta.PeerPubID) && !f.IsAllowedWorker(peerNum, meta.PeerPubID)) {
			return ErrPeerNotAllowed
		}

		sendResp := func(res swarm.RemoteSpeculumExecResult) error {
			res.RequestID = reqID
			raw, err := json.Marshal(res)
			if err != nil {
				return err
			}
			return f.sendV2RawOp(ctx, peerNum, remoteOpMessage{
				NectereOp:    OpSpeculumExecResp,
				ProtoVersion: ComlinkProtoV2,
				MsgID:        newMsgID(),
				OperationID:  reqID,
				SwarmID:      strings.TrimSpace(req.SwarmID),
				TaskName:     strings.TrimSpace(req.TaskName),
				Payload:      raw,
			}, false)
		}

		st := f.loadSpeculumExecState()
		var handler SpeculumExecHandler
		if st != nil {
			st.mu.Lock()
			handler = st.handler
			st.mu.Unlock()
		}
		if handler == nil {
			_ = sendResp(swarm.RemoteSpeculumExecResult{RequestID: reqID, Error: ErrSpeculumExecDisabled.Error()})
			return ErrSpeculumExecDisabled
		}
		res, err := handler(ctx, meta, req)
		if err != nil {
			if strings.TrimSpace(res.Error) == "" {
				res.Error = err.Error()
			}
			_ = sendResp(res)
			return err
		}
		return sendResp(res)
	}
	return nil
}
