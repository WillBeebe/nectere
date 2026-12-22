package v3

import (
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	// BallotPrivacyTwoPhaseSealed enables Nexum v3 TwoPhaseSealedAccord
	// (Phase-1 dynamic ProposeOption + AttestEvidence -> FreezeProposals ->
	// Phase-2 binary NXOR01 CDS94 voting -> Tally).
	BallotPrivacyTwoPhaseSealed nex.BallotPrivacy = "two_phase_sealed"

	// BallotPrivacyThresholdPaillier enables (t,n)-Threshold Paillier DKG over
	// TwoPhaseSealedAccord with zero single-host private-key custody.
	BallotPrivacyThresholdPaillier nex.BallotPrivacy = "threshold_paillier"
)

var (
	// ErrV3AccordNotFound is returned when a v3 Accord is not registered.
	ErrV3AccordNotFound = errors.New("v3 accord not found")
	// ErrV3AccordExists is returned when opening a duplicate (swarmID, gateID) v3 Accord.
	ErrV3AccordExists = errors.New("v3 accord already exists")
	// ErrV3ThresholdDisabled is returned when threshold operations are invoked on a non-threshold Accord.
	ErrV3ThresholdDisabled = errors.New("v3 accord does not have threshold Paillier DKG enabled")
	// ErrV3ThresholdEnabled is returned when single-host Tally is attempted on a threshold Accord.
	ErrV3ThresholdEnabled = errors.New("v3 threshold accord forbids single-host private-key tally")
	// ErrV3ThresholdBundleRequired is returned when opening a threshold Accord without a public-only ThresholdPublicBundle.
	ErrV3ThresholdBundleRequired = errors.New("v3 threshold accord requires pre-distributed ThresholdPublicBundle (zero single-host key custody)")
)

// IsV3AccordPrivacy reports whether p selects a Nexum v3 TwoPhase / Threshold Accord mode.
func IsV3AccordPrivacy(p nex.BallotPrivacy) bool {
	return p == BallotPrivacyTwoPhaseSealed || p == BallotPrivacyThresholdPaillier
}

// ThresholdAuthorityCustodian isolates a single authority's verifiable secret share
// from (t,n)-Threshold Paillier DKG so zero single-host private-key custody exists.
type ThresholdAuthorityCustodian struct {
	mu               sync.Mutex
	index            int
	actor            string
	public           nex.Public
	providerIdentity nex.HEProviderIdentity
	wiped            bool
	signPartial      func(authorities []nex.ThresholdAuthority, snap nex.TwoPhaseThresholdSnapshot, authority nex.Identity, createdAt int64) (nex.TwoPhaseThresholdPartialDecryption, error)
	wipeFn           func()
}

// ProviderIdentity returns the immutable HE provider identity bound to this custodian.
func (c *ThresholdAuthorityCustodian) ProviderIdentity() nex.HEProviderIdentity {
	if c == nil {
		return nex.HEProviderIdentity{}
	}
	return c.providerIdentity
}

// IsWiped reports whether this custodian's isolated secret share has been wiped.
func (c *ThresholdAuthorityCustodian) IsWiped() bool {
	if c == nil {
		return true
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.wiped
}

// Index returns the 1-based threshold share index held by this custodian.
func (c *ThresholdAuthorityCustodian) Index() int {
	if c == nil {
		return 0
	}
	return c.index
}

// Actor returns the Ed25519 Public.ID() bound to this share custodian.
func (c *ThresholdAuthorityCustodian) Actor() string {
	if c == nil {
		return ""
	}
	return c.actor
}

// Public returns the authority's cloned public key record.
func (c *ThresholdAuthorityCustodian) Public() nex.Public {
	if c == nil {
		return nex.Public{}
	}
	return nex.Public{
		Signing:    slices.Clone(c.public.Signing),
		Encryption: slices.Clone(c.public.Encryption),
	}
}

// ComputePartial verifies authority matches this custodian and computes ONLY this
// authority's Ed25519-signed Chaum-Pedersen partial decryption over snap.
func (c *ThresholdAuthorityCustodian) ComputePartial(
	authorities []nex.ThresholdAuthority,
	snap nex.TwoPhaseThresholdSnapshot,
	authority nex.Identity,
	createdAt int64,
) (nex.TwoPhaseThresholdPartialDecryption, error) {
	if c == nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, nex.ErrTwoPhaseAuthority
	}
	pub, err := authority.Public()
	if err != nil || pub.ID() != c.actor {
		return nex.TwoPhaseThresholdPartialDecryption{}, nex.ErrTwoPhaseAuthority
	}
	if createdAt <= 0 {
		createdAt = time.Now().UTC().Unix()
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.wiped || c.signPartial == nil {
		return nex.TwoPhaseThresholdPartialDecryption{}, errors.New("threshold key share has been wiped")
	}
	return c.signPartial(authorities, snap, authority, createdAt)
}

// Wipe zeroes the isolated secret share held by this custodian.
func (c *ThresholdAuthorityCustodian) Wipe() {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	if !c.wiped && c.wipeFn != nil {
		c.wipeFn()
	}
	c.wiped = true
	c.signPartial = nil
	c.wipeFn = nil
}

// ThresholdPublicBundle carries ONLY public (t,n)-Threshold Paillier DKG parameters
// (safe-prime modulus N, subgroup generator V, t, n, Feldman commitments, verification
// keys v_i, and threshold authority public identities). It contains ZERO secret shares
// and can be distributed safely to a non-custodial V3AccordManager or coordinator daemon.
type ThresholdPublicBundle struct {
	Threshold   int                      `json:"threshold"`
	Total       int                      `json:"total"`
	PublicKey   json.RawMessage          `json:"threshold_public_key"`
	Authorities []nex.ThresholdAuthority `json:"threshold_authorities"`
}

// Clone returns a deep copy of b (or nil).
func (b *ThresholdPublicBundle) Clone() *ThresholdPublicBundle {
	if b == nil {
		return nil
	}
	return &ThresholdPublicBundle{
		Threshold:   b.Threshold,
		Total:       b.Total,
		PublicKey:   slices.Clone(b.PublicKey),
		Authorities: CloneThresholdAuthorities(b.Authorities),
	}
}

// ApplyThresholdPublicBundleWithHandle strictly parses b.PublicKey into an
// opaque ThresholdPublicKeyHandle, verifies threshold/roster cardinalities,
// and applies it to spec without inspecting internal HE key fields.
func ApplyThresholdPublicBundleWithHandle(spec *nex.TwoPhaseSealedAccordSpec, b *ThresholdPublicBundle) (*nex.ThresholdPublicKeyHandle, error) {
	if spec == nil || b == nil || len(b.PublicKey) == 0 || len(b.Authorities) < 2 {
		return nil, ErrV3ThresholdBundleRequired
	}
	pkHandle, err := nex.ParseThresholdPublicKeyJSON(b.PublicKey)
	if err != nil {
		return nil, fmt.Errorf("decode threshold public key: %w", err)
	}
	if b.Threshold > 0 && b.Threshold != pkHandle.Threshold() {
		return nil, fmt.Errorf("%w: bundle threshold=%d mismatches key threshold=%d", ErrV3ThresholdBundleRequired, b.Threshold, pkHandle.Threshold())
	}
	if (b.Total > 0 && b.Total != pkHandle.Total()) || len(b.Authorities) != pkHandle.Total() {
		return nil, fmt.Errorf("%w: authority roster size (%d) mismatches key total (%d)", ErrV3ThresholdBundleRequired, len(b.Authorities), pkHandle.Total())
	}
	if err := pkHandle.ApplyToSpec(spec, CloneThresholdAuthorities(b.Authorities)); err != nil {
		return nil, fmt.Errorf("apply threshold public key: %w", err)
	}
	return pkHandle, nil
}

func ApplyThresholdPublicBundleToSpec(spec *nex.TwoPhaseSealedAccordSpec, b *ThresholdPublicBundle) error {
	_, err := ApplyThresholdPublicBundleWithHandle(spec, b)
	return err
}

// ThresholdDKGCustody is a transient (t,n)-Threshold Paillier DKG ceremony container
// holding public committee metadata, provider identity, and split per-authority
// ThresholdAuthorityCustodian instances until each authority claims its own
// custodian via TakeCustodian.
type ThresholdDKGCustody struct {
	mu               sync.Mutex
	threshold        int
	total            int
	providerIdentity nex.HEProviderIdentity
	authorities      []nex.ThresholdAuthority
	pubBundle        *ThresholdPublicBundle
	custodians       map[string]*ThresholdAuthorityCustodian
}

const (
	defaultThresholdPoolMaxPerShape = 4
	defaultThresholdPoolRefill      = 2
	defaultThresholdPoolMaxShapes   = 16
)

type thresholdPoolKey struct {
	bits      int
	threshold int
	total     int
}

type thresholdKeyPool struct {
	mu         sync.Mutex
	pool       *nex.ThresholdDealerPool
	suppressed map[thresholdPoolKey]bool
	inflight   map[thresholdPoolKey]int
}

func newThresholdKeyPool() *thresholdKeyPool {
	return &thresholdKeyPool{
		pool:       nex.NewThresholdDealerPool(defaultThresholdPoolMaxPerShape, defaultThresholdPoolMaxShapes),
		suppressed: make(map[thresholdPoolKey]bool),
		inflight:   make(map[thresholdPoolKey]int),
	}
}

var defaultThresholdKeyPool = newThresholdKeyPool()

func normalizeThresholdPoolKey(bits, threshold, total int) thresholdPoolKey {
	if bits == 0 {
		bits = 3072
	}
	return thresholdPoolKey{bits: bits, threshold: threshold, total: total}
}

// WarmThresholdKeyPool asynchronously pre-generates up to count unbound DKG dealers
// for the given (bits, threshold, total) configuration using the default provider.
func WarmThresholdKeyPool(bits, threshold, total, count int) {
	_ = WarmThresholdKeyPoolWithProvider(nex.HEProviderIDReferenceMathBig, bits, threshold, total, count, false)
}

// WarmThresholdKeyPoolWithProvider asynchronously pre-generates up to count unbound
// DKG dealers isolated by provider identity when the provider review gate passes.
func WarmThresholdKeyPoolWithProvider(providerID string, bits, threshold, total, count int, enforce bool) error {
	if bits == 0 {
		bits = 3072
	}
	if bits < 3072 || bits > 8192 || bits%2 != 0 {
		return nex.ErrHEProviderWidthUnsupported
	}
	if threshold < 2 || total < threshold {
		return nex.ErrAccordSpec
	}
	k := normalizeThresholdPoolKey(bits, threshold, total)
	if _, err := nex.ValidateHEProviderReadiness(providerID, nex.HECustodyRequirement{
		Mode:         nex.BallotPrivacyThresholdPaillier,
		LocalCustody: true,
		ModulusBits:  bits,
		Threshold:    threshold,
		Total:        total,
		Enforce:      enforce,
	}); err != nil {
		return err
	}
	if count <= 0 {
		count = defaultThresholdPoolRefill
	}
	if count > defaultThresholdPoolMaxPerShape {
		count = defaultThresholdPoolMaxPerShape
	}
	defaultThresholdKeyPool.warm(providerID, k, count, enforce)
	return nil
}

func (p *thresholdKeyPool) isSuppressed(k thresholdPoolKey) bool {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.suppressed[k]
}

func (p *thresholdKeyPool) warm(providerID string, k thresholdPoolKey, target int, enforce bool) {
	if p == nil || k.bits < 3072 || k.threshold < 2 || k.total < k.threshold || p.isSuppressed(k) {
		return
	}
	if target > defaultThresholdPoolMaxPerShape {
		target = defaultThresholdPoolMaxPerShape
	}
	p.mu.Lock()
	if p.inflight[k] >= defaultThresholdPoolMaxPerShape {
		p.mu.Unlock()
		return
	}
	p.inflight[k]++
	p.mu.Unlock()

	go func() {
		defer func() {
			p.mu.Lock()
			p.inflight[k]--
			if p.inflight[k] <= 0 {
				delete(p.inflight, k)
			}
			p.mu.Unlock()
		}()
		_ = p.pool.Warm(providerID, k.bits, k.threshold, k.total, target, enforce)
	}()
}

func (p *thresholdKeyPool) acquire(providerID string, bits, threshold, total int, enforce bool) (*nex.ThresholdDealerHandle, bool, error) {
	k := normalizeThresholdPoolKey(bits, threshold, total)
	if providerID == "" {
		providerID = nex.HEProviderIDReferenceMathBig
	}
	readiness, err := nex.ValidateHEProviderReadiness(providerID, nex.HECustodyRequirement{
		Mode:         nex.BallotPrivacyThresholdPaillier,
		LocalCustody: true,
		ModulusBits:  k.bits,
		Threshold:    k.threshold,
		Total:        k.total,
		Enforce:      enforce,
	})
	if err != nil {
		return nil, false, err
	}
	wasWarm := p.pool.AvailableFor(readiness.Identity, k.bits, k.threshold, k.total) > 0
	dealer, err := p.pool.Acquire(providerID, k.bits, k.threshold, k.total, enforce)
	if err != nil {
		return nil, false, err
	}
	if !enforce && !p.isSuppressed(k) {
		p.warm(providerID, k, 1, false)
	}
	return dealer, wasWarm, nil
}

func BuildRealThresholdRoster(threshold int, authorities []nex.Public) ([]nex.ThresholdAuthority, error) {
	n := len(authorities)
	if threshold < 2 || n < threshold {
		return nil, nex.ErrAccordSpec
	}
	seenActor := make(map[string]bool, n)
	seenSig := make(map[string]bool, n)
	roster := make([]nex.ThresholdAuthority, n)
	for i, pub := range authorities {
		if pub.Validate() != nil {
			return nil, nex.ErrAccordSpec
		}
		actor := pub.ID()
		if seenActor[actor] || seenSig[string(pub.Signing)] {
			return nil, nex.ErrAccordSpec
		}
		seenActor[actor] = true
		seenSig[string(pub.Signing)] = true
		roster[i] = nex.ThresholdAuthority{
			Index:  i + 1,
			Actor:  actor,
			Public: nex.Public{Signing: slices.Clone(pub.Signing), Encryption: slices.Clone(pub.Encryption)},
		}
	}
	return roster, nil
}

// NewThresholdDKGCustody runs (threshold, len(authorities))-Threshold Paillier DKG
// using the default provider in non-enforce mode, transferring each share into an
// isolated per-authority ThresholdAuthorityCustodian and disposing the dealer.
func NewThresholdDKGCustody(bits, threshold int, authorities []nex.Public) (*ThresholdDKGCustody, error) {
	return NewThresholdDKGCustodyWithProvider(nex.HEProviderIDReferenceMathBig, bits, threshold, authorities, false)
}

// NewThresholdDKGCustodyWithProvider runs provider-gated (threshold, len(authorities))-
// Threshold Paillier DKG via nex.ThresholdDealerPool / BeginUnboundThresholdDealerSetup,
// failing closed under enforce mode when the provider lacks constant-time review.
func NewThresholdDKGCustodyWithProvider(providerID string, bits, threshold int, authorities []nex.Public, enforce bool) (*ThresholdDKGCustody, error) {
	if threshold == 0 && len(authorities) >= 2 {
		threshold = (len(authorities) / 2) + 1
		if threshold < 2 {
			threshold = 2
		}
	}
	roster, err := BuildRealThresholdRoster(threshold, authorities)
	if err != nil {
		return nil, err
	}
	if bits != 0 && bits < 3072 {
		return nil, fmt.Errorf("threshold Paillier bits (%d) must be >= 3072", bits)
	}

	start := time.Now()
	dealer, fromPool, err := defaultThresholdKeyPool.acquire(providerID, bits, threshold, len(roster), enforce)
	if err != nil {
		return nil, err
	}
	defer dealer.Abort()
	if !fromPool {
		telemetry.Default().Nexum.ObservePaillierKeygen(time.Since(start))
	}

	if err := dealer.BindAuthorities(authorities); err != nil {
		return nil, err
	}
	boundRoster, err := dealer.Authorities()
	if err != nil {
		return nil, err
	}
	pkHandle := dealer.PublicKey()
	if pkHandle == nil {
		return nil, ErrV3ThresholdBundleRequired
	}
	pkJSON, err := pkHandle.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("marshal threshold public key: %w", err)
	}

	custodians := make(map[string]*ThresholdAuthorityCustodian, len(boundRoster))
	for _, realAuth := range boundRoster {
		sh, err := dealer.DetachShare(realAuth.Actor)
		if err != nil || sh == nil {
			for _, c := range custodians {
				c.Wipe()
			}
			return nil, fmt.Errorf("threshold DKG failed to detach share for authority %s: %w", realAuth.Actor, err)
		}
		share := sh
		custodians[realAuth.Actor] = &ThresholdAuthorityCustodian{
			index:            realAuth.Index,
			actor:            realAuth.Actor,
			public:           realAuth.Public,
			providerIdentity: share.ProviderIdentity(),
			signPartial: func(authRoster []nex.ThresholdAuthority, snap nex.TwoPhaseThresholdSnapshot, authority nex.Identity, createdAt int64) (nex.TwoPhaseThresholdPartialDecryption, error) {
				return share.ComputePartial(authRoster, snap, authority, createdAt)
			},
			wipeFn: func() {
				share.Wipe()
			},
		}
	}
	dealer.Abort()

	return &ThresholdDKGCustody{
		threshold:        pkHandle.Threshold(),
		total:            pkHandle.Total(),
		providerIdentity: dealer.ProviderIdentity(),
		authorities:      boundRoster,
		pubBundle: &ThresholdPublicBundle{
			Threshold:   pkHandle.Threshold(),
			Total:       pkHandle.Total(),
			PublicKey:   pkJSON,
			Authorities: CloneThresholdAuthorities(boundRoster),
		},
		custodians: custodians,
	}, nil
}

// ProviderIdentity returns the immutable HE provider identity that generated this ceremony.
func (d *ThresholdDKGCustody) ProviderIdentity() nex.HEProviderIdentity {
	if d == nil {
		return nex.HEProviderIdentity{}
	}
	return d.providerIdentity
}

// PublicBundle returns a cloned pure-public ThresholdPublicBundle containing zero shares.
func (d *ThresholdDKGCustody) PublicBundle() (*ThresholdPublicBundle, error) {
	if d == nil || d.pubBundle == nil {
		return nil, ErrV3ThresholdBundleRequired
	}
	return d.pubBundle.Clone(), nil
}

// TakeCustodian transfers exclusive ownership of actorID's isolated custodian out of
// d and deletes it from d's internal ceremony map.
func (d *ThresholdDKGCustody) TakeCustodian(actorID string) (*ThresholdAuthorityCustodian, bool) {
	if d == nil {
		return nil, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	c, ok := d.custodians[actorID]
	if ok {
		delete(d.custodians, actorID)
	}
	return c, ok
}

// RemainingCount returns how many undetached share custodians remain in d.
func (d *ThresholdDKGCustody) RemainingCount() int {
	if d == nil {
		return 0
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	return len(d.custodians)
}

// WipeUndetached zeroes and drops any share custodians still held in d that were not claimed via TakeCustodian.
func (d *ThresholdDKGCustody) WipeUndetached() {
	if d == nil {
		return
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	for _, c := range d.custodians {
		c.Wipe()
	}
	clear(d.custodians)
}

// Threshold returns t in (t, n).
func (d *ThresholdDKGCustody) Threshold() int {
	if d == nil {
		return 0
	}
	return d.threshold
}

// Total returns n in (t, n).
func (d *ThresholdDKGCustody) Total() int {
	if d == nil {
		return 0
	}
	return d.total
}

// Authorities returns a detached copy of the threshold authority roster.
func (d *ThresholdDKGCustody) Authorities() []nex.ThresholdAuthority {
	if d == nil {
		return nil
	}
	return CloneThresholdAuthorities(d.authorities)
}

// Custodian returns the isolated share custodian for actorID without transferring ownership.
func (d *ThresholdDKGCustody) Custodian(actorID string) (*ThresholdAuthorityCustodian, bool) {
	if d == nil {
		return nil, false
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	c, ok := d.custodians[actorID]
	return c, ok
}

// CustodianActors returns the canonically sorted authority actor IDs holding shares.
func (d *ThresholdDKGCustody) CustodianActors() []string {
	if d == nil {
		return nil
	}
	d.mu.Lock()
	defer d.mu.Unlock()
	out := make([]string, 0, len(d.custodians))
	for actor := range d.custodians {
		out = append(out, actor)
	}
	slices.Sort(out)
	return out
}

// WipeAll zeroes and clears all per-authority secret shares still held in this custody container.
func (d *ThresholdDKGCustody) WipeAll() {
	d.WipeUndetached()
}

func CloneThresholdAuthorities(in []nex.ThresholdAuthority) []nex.ThresholdAuthority {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.ThresholdAuthority, len(in))
	for i, a := range in {
		out[i] = nex.ThresholdAuthority{
			Index: a.Index,
			Actor: a.Actor,
			Public: nex.Public{
				Signing:    slices.Clone(a.Public.Signing),
				Encryption: slices.Clone(a.Public.Encryption),
			},
		}
	}
	return out
}
