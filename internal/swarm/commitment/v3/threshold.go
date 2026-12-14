package v3

import (
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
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
	mu          sync.Mutex
	index       int
	actor       string
	public      nex.Public
	wiped       bool
	signPartial func(authorities []nex.ThresholdAuthority, snap nex.TwoPhaseThresholdSnapshot, authority nex.Identity, createdAt int64) (nex.TwoPhaseThresholdPartialDecryption, error)
	wipeFn      func()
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
		createdAt = time.Now().UTC().UnixNano()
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

func ApplyThresholdPublicBundleToSpec(spec *nex.TwoPhaseSealedAccordSpec, b *ThresholdPublicBundle) error {
	if spec == nil || b == nil || len(b.PublicKey) == 0 || len(b.Authorities) < 2 {
		return ErrV3ThresholdBundleRequired
	}
	wrapper, err := json.Marshal(struct {
		ThresholdPublicKey json.RawMessage `json:"threshold_public_key"`
	}{
		ThresholdPublicKey: b.PublicKey,
	})
	if err != nil {
		return fmt.Errorf("encode threshold public bundle: %w", err)
	}
	var tmp nex.TwoPhaseSealedAccordSpec
	if err := json.Unmarshal(wrapper, &tmp); err != nil {
		return fmt.Errorf("decode threshold public key: %w", err)
	}
	if tmp.ThresholdPublicKey == nil {
		return ErrV3ThresholdBundleRequired
	}
	if err := tmp.ThresholdPublicKey.Validate(); err != nil {
		return fmt.Errorf("invalid threshold public key: %w", err)
	}
	if b.Threshold > 0 && b.Threshold != tmp.ThresholdPublicKey.Threshold {
		return fmt.Errorf("%w: bundle threshold=%d mismatches key threshold=%d", ErrV3ThresholdBundleRequired, b.Threshold, tmp.ThresholdPublicKey.Threshold)
	}
	if (b.Total > 0 && b.Total != tmp.ThresholdPublicKey.Total) || len(b.Authorities) != tmp.ThresholdPublicKey.Total {
		return fmt.Errorf("%w: authority roster size (%d) mismatches key total (%d)", ErrV3ThresholdBundleRequired, len(b.Authorities), tmp.ThresholdPublicKey.Total)
	}
	spec.PaillierPublicKey = tmp.ThresholdPublicKey.NBytes()
	spec.ThresholdPublicKey = tmp.ThresholdPublicKey
	spec.ThresholdAuthorities = CloneThresholdAuthorities(b.Authorities)
	return nil
}

// ThresholdDKGCustody is a transient (t,n)-Threshold Paillier DKG ceremony container
// holding public committee metadata and split per-authority ThresholdAuthorityCustodian
// instances until each authority claims its own custodian via TakeCustodian.
type ThresholdDKGCustody struct {
	mu          sync.Mutex
	threshold   int
	total       int
	authorities []nex.ThresholdAuthority
	pubBundle   *ThresholdPublicBundle
	custodians  map[string]*ThresholdAuthorityCustodian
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
	mu           sync.Mutex
	queues       map[thresholdPoolKey][]*nex.ThresholdKeyDistribution
	inflight     map[thresholdPoolKey]int
	placeholders map[int][]nex.Public
	sem          chan struct{}
}

func newThresholdKeyPool() *thresholdKeyPool {
	conc := min(4, max(2, runtime.GOMAXPROCS(0)/2))
	return &thresholdKeyPool{
		queues:       make(map[thresholdPoolKey][]*nex.ThresholdKeyDistribution),
		inflight:     make(map[thresholdPoolKey]int),
		placeholders: make(map[int][]nex.Public),
		sem:          make(chan struct{}, conc),
	}
}

var defaultThresholdKeyPool = newThresholdKeyPool()

func (p *thresholdKeyPool) placeholderAuthorities(total int) ([]nex.Public, error) {
	p.mu.Lock()
	if cached, ok := p.placeholders[total]; ok && len(cached) == total {
		p.mu.Unlock()
		return cached, nil
	}
	p.mu.Unlock()

	pubs := make([]nex.Public, total)
	for i := range total {
		id, err := nex.NewIdentity()
		if err != nil {
			return nil, fmt.Errorf("generate placeholder threshold authority: %w", err)
		}
		pub, err := id.Public()
		if err != nil {
			return nil, fmt.Errorf("extract placeholder threshold public: %w", err)
		}
		pubs[i] = pub
	}

	p.mu.Lock()
	if cached, ok := p.placeholders[total]; ok && len(cached) == total {
		p.mu.Unlock()
		return cached, nil
	}
	p.placeholders[total] = pubs
	p.mu.Unlock()
	return pubs, nil
}

func normalizeThresholdPoolKey(bits, threshold, total int) thresholdPoolKey {
	if bits == 0 {
		bits = 3072
	}
	return thresholdPoolKey{bits: bits, threshold: threshold, total: total}
}

// WarmThresholdKeyPool asynchronously pre-generates up to count DKG distributions
// for the given (bits, threshold, total) configuration so OpenAccord /
// NewThresholdDKGCustody can bind fresh ThresholdAuthorities in sub-millisecond time.
func WarmThresholdKeyPool(bits, threshold, total, count int) {
	if bits != 0 && bits < 3072 {
		return
	}
	if threshold < 2 || total < threshold {
		return
	}
	if count <= 0 {
		count = defaultThresholdPoolRefill
	}
	if count > defaultThresholdPoolMaxPerShape {
		count = defaultThresholdPoolMaxPerShape
	}
	defaultThresholdKeyPool.warm(normalizeThresholdPoolKey(bits, threshold, total), count)
}

func (p *thresholdKeyPool) warm(k thresholdPoolKey, target int) {
	if p == nil || k.bits < 3072 || k.threshold < 2 || k.total < k.threshold {
		return
	}
	if target > defaultThresholdPoolMaxPerShape {
		target = defaultThresholdPoolMaxPerShape
	}
	p.mu.Lock()
	if len(p.queues) >= defaultThresholdPoolMaxShapes {
		if _, exists := p.queues[k]; !exists {
			p.mu.Unlock()
			return
		}
	}
	have := len(p.queues[k]) + p.inflight[k]
	need := target - have
	if need <= 0 {
		p.mu.Unlock()
		return
	}
	p.inflight[k] += need
	p.mu.Unlock()

	for range need {
		go p.generateAndEnqueue(k)
	}
}

func (p *thresholdKeyPool) generateAndEnqueue(k thresholdPoolKey) {
	defer func() {
		p.mu.Lock()
		p.inflight[k]--
		if p.inflight[k] <= 0 {
			delete(p.inflight, k)
		}
		p.mu.Unlock()
	}()

	placeholders, err := p.placeholderAuthorities(k.total)
	if err != nil {
		return
	}

	p.sem <- struct{}{}
	dist, genErr := nex.NewThresholdKeyDistribution(k.bits, k.threshold, placeholders)
	<-p.sem
	if genErr != nil {
		return
	}

	p.mu.Lock()
	if len(p.queues[k]) >= defaultThresholdPoolMaxPerShape {
		p.mu.Unlock()
		dist.WipeShares()
		return
	}
	p.queues[k] = append(p.queues[k], dist)
	p.mu.Unlock()
}

func (p *thresholdKeyPool) acquire(bits, threshold, total int) (*nex.ThresholdKeyDistribution, bool, error) {
	k := normalizeThresholdPoolKey(bits, threshold, total)
	p.mu.Lock()
	if q := p.queues[k]; len(q) > 0 {
		dist := q[len(q)-1]
		q[len(q)-1] = nil
		q = q[:len(q)-1]
		if len(q) == 0 {
			delete(p.queues, k)
		} else {
			p.queues[k] = q
		}
		p.mu.Unlock()
		p.warm(k, defaultThresholdPoolRefill)
		return dist, true, nil
	}
	p.mu.Unlock()

	placeholders, err := p.placeholderAuthorities(k.total)
	if err != nil {
		return nil, false, err
	}
	dist, err := nex.NewThresholdKeyDistribution(k.bits, k.threshold, placeholders)
	if err != nil {
		return nil, false, err
	}
	p.warm(k, 1)
	return dist, false, nil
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
// via thresholdKeyPool / nex.NewThresholdKeyDistribution (-> he.GenerateThresholdKey),
// transfers every share into an isolated per-authority ThresholdAuthorityCustodian bound
// to authorities, builds the pure-public ThresholdPublicBundle, and wipes the distributor map.
func NewThresholdDKGCustody(bits, threshold int, authorities []nex.Public) (*ThresholdDKGCustody, error) {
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
		// Fail closed using nex validation directly without pooling weak moduli.
		return nil, fmt.Errorf("threshold Paillier bits (%d) must be >= 3072", bits)
	}

	start := time.Now()
	dist, fromPool, err := defaultThresholdKeyPool.acquire(bits, threshold, len(roster))
	if err != nil {
		return nil, err
	}
	defer dist.WipeShares()
	if !fromPool {
		telemetry.Default().Nexum.ObservePaillierKeygen(time.Since(start))
	}

	pk := dist.PublicKey
	pkJSON, err := json.Marshal(pk)
	if err != nil {
		return nil, fmt.Errorf("marshal threshold public key: %w", err)
	}
	if len(dist.Authorities) != len(roster) {
		return nil, fmt.Errorf("threshold DKG authority count mismatch: got %d want %d", len(dist.Authorities), len(roster))
	}
	custodians := make(map[string]*ThresholdAuthorityCustodian, len(roster))
	for i, placeholderAuth := range dist.Authorities {
		sh, ok := dist.TakeShare(placeholderAuth.Actor)
		if !ok || sh == nil || sh.Index != i+1 {
			for _, c := range custodians {
				c.Wipe()
			}
			return nil, fmt.Errorf("threshold DKG failed to produce share for authority %s", roster[i].Actor)
		}
		share := sh
		realAuth := roster[i]
		custodians[realAuth.Actor] = &ThresholdAuthorityCustodian{
			index:  realAuth.Index,
			actor:  realAuth.Actor,
			public: realAuth.Public,
			signPartial: func(authRoster []nex.ThresholdAuthority, snap nex.TwoPhaseThresholdSnapshot, authority nex.Identity, createdAt int64) (nex.TwoPhaseThresholdPartialDecryption, error) {
				return nex.ComputeTwoPhaseThresholdPartial(pk, authRoster, snap, authority, share, createdAt)
			},
			wipeFn: func() {
				share.Wipe()
			},
		}
	}
	dist.WipeShares()

	return &ThresholdDKGCustody{
		threshold:   pk.Threshold,
		total:       pk.Total,
		authorities: roster,
		pubBundle: &ThresholdPublicBundle{
			Threshold:   pk.Threshold,
			Total:       pk.Total,
			PublicKey:   pkJSON,
			Authorities: CloneThresholdAuthorities(roster),
		},
		custodians: custodians,
	}, nil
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
