package swarm

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"
	"slices"
	"strings"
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
		Authorities: cloneThresholdAuthorities(b.Authorities),
	}
}

func applyThresholdPublicBundleToSpec(spec *nex.TwoPhaseSealedAccordSpec, b *ThresholdPublicBundle) error {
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
	spec.ThresholdAuthorities = cloneThresholdAuthorities(b.Authorities)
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

func buildRealThresholdRoster(threshold int, authorities []nex.Public) ([]nex.ThresholdAuthority, error) {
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
	roster, err := buildRealThresholdRoster(threshold, authorities)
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
			Authorities: cloneThresholdAuthorities(roster),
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
	return cloneThresholdAuthorities(d.authorities)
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

type localAuthorityShareRegistry struct {
	mu       sync.RWMutex
	byKey    map[string]*ThresholdAuthorityCustodian
	gateKeys map[string][]string
}

var managerLocalAuthorityShares sync.Map // *Manager -> *localAuthorityShareRegistry

func (m *Manager) localAuthorityShares() *localAuthorityShareRegistry {
	if m == nil {
		return &localAuthorityShareRegistry{
			byKey:    make(map[string]*ThresholdAuthorityCustodian),
			gateKeys: make(map[string][]string),
		}
	}
	if reg, ok := managerLocalAuthorityShares.Load(m); ok {
		return reg.(*localAuthorityShareRegistry)
	}
	fresh := &localAuthorityShareRegistry{
		byKey:    make(map[string]*ThresholdAuthorityCustodian),
		gateKeys: make(map[string][]string),
	}
	actual, _ := managerLocalAuthorityShares.LoadOrStore(m, fresh)
	return actual.(*localAuthorityShareRegistry)
}

func localShareKey(swarmID, gateID, memberName string) string {
	return strings.TrimSpace(swarmID) + "\x00" + sanitizeName(gateID) + "\x00" + normalizeMemberName(memberName)
}

func (m *Manager) storeLocalAuthorityCustodians(swarmID, gateID string, items map[string]*ThresholdAuthorityCustodian) {
	if m == nil || len(items) == 0 {
		return
	}
	reg := m.localAuthorityShares()
	gKey := strings.TrimSpace(swarmID) + "\x00" + sanitizeName(gateID)
	reg.mu.Lock()
	defer reg.mu.Unlock()
	for memberName, cust := range items {
		if cust == nil {
			continue
		}
		k := localShareKey(swarmID, gateID, memberName)
		reg.byKey[k] = cust
		reg.gateKeys[gKey] = append(reg.gateKeys[gKey], k)
	}
}

func (m *Manager) getLocalAuthorityCustodian(swarmID, gateID, memberName string) (*ThresholdAuthorityCustodian, bool) {
	if m == nil {
		return nil, false
	}
	reg := m.localAuthorityShares()
	reg.mu.RLock()
	defer reg.mu.RUnlock()
	c, ok := reg.byKey[localShareKey(swarmID, gateID, memberName)]
	return c, ok
}

func (m *Manager) wipeLocalAuthorityCustodians(swarmID, gateID string) {
	if m == nil {
		return
	}
	reg := m.localAuthorityShares()
	gKey := strings.TrimSpace(swarmID) + "\x00" + sanitizeName(gateID)
	reg.mu.Lock()
	defer reg.mu.Unlock()
	for _, k := range reg.gateKeys[gKey] {
		if c := reg.byKey[k]; c != nil {
			c.Wipe()
			delete(reg.byKey, k)
		}
	}
	delete(reg.gateKeys, gKey)
}

func cloneThresholdAuthorities(in []nex.ThresholdAuthority) []nex.ThresholdAuthority {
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

// V3AccordOpenRequest configures a Nexum v3 TwoPhaseSealedAccord (optionally with
// (t,n)-Threshold Paillier DKG enabled).
type V3AccordOpenRequest struct {
	SwarmID              string                `json:"swarm_id,omitempty"`
	GateID               string                `json:"gate_id"`
	Nonce                string                `json:"nonce,omitempty"`
	Purpose              string                `json:"purpose"`
	Scope                string                `json:"scope,omitempty"`
	Privacy              nex.BallotPrivacy     `json:"privacy,omitempty"` // two_phase_sealed | threshold_paillier
	ThresholdEnabled     bool                  `json:"threshold_enabled,omitempty"`
	Threshold            int                   `json:"threshold,omitempty"`
	ThresholdBits        int                   `json:"threshold_bits,omitempty"`
	PaillierBits         int                   `json:"paillier_bits,omitempty"`
	Participants         []nex.Public          `json:"participants"`
	AuthorizedProposers  []string              `json:"authorized_proposers"`
	AuthorizedAttesters  []string              `json:"authorized_attesters,omitempty"`
	FreezeAuthority      string                `json:"freeze_authority"`
	TallyAuthority       string                `json:"tally_authority"`
	ThresholdAuthorities []nex.Public          `json:"threshold_authorities,omitempty"`
	Voters               []nex.TwoPhaseVoter   `json:"voters"`
	Evidence             []nex.EvidenceSlot    `json:"evidence,omitempty"`
	GenesisOptions       []nex.AccordOption    `json:"genesis_options,omitempty"`
	MinProposals         int                   `json:"min_proposals"`
	MaxOptions           int                   `json:"max_options,omitempty"`
	ProposalCloseAt      int64                 `json:"proposal_close_at,omitempty"`
	BallotMode           nex.BallotMode        `json:"ballot_mode,omitempty"`
	TieBreak             nex.TieBreakPolicy    `json:"tie_break,omitempty"`
	MinApprovalCount     uint64                `json:"min_approval_count,omitempty"`
	MinApprovalWeight    uint64                `json:"min_approval_weight,omitempty"`
	MandatoryRoles       []nex.RoleRequirement `json:"mandatory_roles,omitempty"`
	// Pre-distributed pure-public threshold bundle (zero private shares in V3AccordManager).
	ThresholdPublicBundle *ThresholdPublicBundle `json:"threshold_public_bundle,omitempty"`
	LocalSwarmSplitMode   bool                   `json:"-"`
	// Optional single-authority Paillier key override for non-threshold callers:
	ExternalKey *nex.SealedTallyKey `json:"-"`
}

// V3AccordRecord is a detached, zero-secret snapshot of a v3 TwoPhaseSealedAccord
// (and optional (t,n)-Threshold Paillier DKG state).
type V3AccordRecord struct {
	SwarmID                 string                            `json:"swarm_id,omitempty"`
	GateID                  string                            `json:"gate_id"`
	AccordID                string                            `json:"accord_id"`
	SpecDigest              string                            `json:"spec_digest"`
	Privacy                 nex.BallotPrivacy                 `json:"privacy"`
	ThresholdEnabled        bool                              `json:"threshold_enabled"`
	Threshold               int                               `json:"threshold,omitempty"`
	TotalAuthorities        int                               `json:"total_authorities,omitempty"`
	ThresholdAuthorities    []nex.ThresholdAuthority          `json:"threshold_authorities,omitempty"`
	HasSingleHostTallyKey   bool                              `json:"has_single_host_tally_key"`
	ZeroSingleHostCustody   bool                              `json:"zero_single_host_custody"`
	CustodyMode             string                            `json:"custody_mode,omitempty"`
	Phase                   nex.TwoPhaseAccordPhase           `json:"phase"`
	Options                 []nex.AccordOption                `json:"options,omitempty"`
	ProposalCount           int                               `json:"proposal_count"`
	AttestedEvidence        []nex.VerifiedEvidenceFact        `json:"attested_evidence,omitempty"`
	Freeze                  *nex.FreezeOptionsCommitment      `json:"freeze,omitempty"`
	BallotCount             int                               `json:"ballot_count"`
	VotedActors             []string                          `json:"voted_actors,omitempty"`
	Snapshot                *nex.TwoPhaseThresholdSnapshot    `json:"snapshot,omitempty"`
	PartialCount            int                               `json:"partial_count,omitempty"`
	PartialAuthorityIndices []int                             `json:"partial_authority_indices,omitempty"`
	SingleTally             *nex.TwoPhaseTallyResult          `json:"single_tally,omitempty"`
	ThresholdTally          *nex.TwoPhaseThresholdTallyResult `json:"threshold_tally,omitempty"`
	WinningOptionID         string                            `json:"winning_option_id,omitempty"`
	DeadlockReason          nex.DeadlockReason                `json:"deadlock_reason,omitempty"`
	OptionTallies           []nex.OptionTally                 `json:"option_tallies,omitempty"`
	OfflineVerified         bool                              `json:"offline_verified"`
	CreatedAt               time.Time                         `json:"created_at"`
	UpdatedAt               time.Time                         `json:"updated_at"`
}

type v3AccordEntry struct {
	mu                    sync.Mutex
	tallyMu               sync.Mutex
	swarmID               string
	gateID                string
	accordID              string
	specDigest            string
	privacy               nex.BallotPrivacy
	thresholdEnabled      bool
	threshold             int
	zeroSingleHostCustody bool
	custodyMode           string
	accord                *nex.TwoPhaseSealedAccord
	tallyKey              *nex.SealedTallyKey
	tallyKeyFromPool      bool
	attestedFacts         []nex.VerifiedEvidenceFact
	votedActors           []string
	ballotEpoch           uint64
	castingBallots        int
	snapshotEpoch         uint64
	snapshot              *nex.TwoPhaseThresholdSnapshot
	partials              map[int]nex.TwoPhaseThresholdPartialDecryption
	singleBundle          *nex.TwoPhaseSealedAccordBundle
	thresholdBundle       *nex.TwoPhaseThresholdAccordBundle
	offlineVerified       bool
	lastTS                int64
	createdAt             time.Time
	updatedAt             time.Time
}

// V3AccordManager manages Nexum v3 TwoPhaseSealedAccords and (t,n)-Threshold
// Paillier DKG Accords with per-Accord fine-grained locking and zero private-key leaks.
type V3AccordManager struct {
	mu      sync.RWMutex
	accords map[string]*v3AccordEntry
}

// NewV3AccordManager constructs an empty V3AccordManager.
func NewV3AccordManager() *V3AccordManager {
	return &V3AccordManager{
		accords: make(map[string]*v3AccordEntry),
	}
}

var managerV3Accords sync.Map // *Manager -> *V3AccordManager

// V3Accords returns the V3AccordManager bound to m (lazy-initialized).
func (m *Manager) V3Accords() *V3AccordManager {
	if m == nil {
		return nil
	}
	if v, ok := managerV3Accords.Load(m); ok {
		return v.(*V3AccordManager)
	}
	fresh := NewV3AccordManager()
	actual, _ := managerV3Accords.LoadOrStore(m, fresh)
	return actual.(*V3AccordManager)
}

func v3AccordKey(swarmID, gateID string) string {
	return strings.TrimSpace(swarmID) + ":" + sanitizeName(gateID)
}

func (m *V3AccordManager) getEntry(swarmID, gateID string) (*v3AccordEntry, error) {
	if m == nil {
		return nil, errors.New("nil V3AccordManager")
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return nil, errors.New("gate_id is required")
	}
	key := v3AccordKey(swarmID, gID)
	m.mu.RLock()
	e, ok := m.accords[key]
	m.mu.RUnlock()
	if !ok || e == nil {
		return nil, fmt.Errorf("%w: %s", ErrV3AccordNotFound, gID)
	}
	return e, nil
}

func (e *v3AccordEntry) nextTimestampLocked(explicit int64) int64 {
	if explicit > 0 {
		if explicit > e.lastTS {
			e.lastTS = explicit
		}
		return explicit
	}
	nowSec := time.Now().UTC().Unix()
	if nowSec < 1 {
		nowSec = 1
	}
	if e.lastTS > nowSec {
		nowSec = e.lastTS
	}
	e.lastTS = nowSec
	return nowSec
}

func normalizeV3AccordOptions(gateID string, in []nex.AccordOption) []nex.AccordOption {
	if len(in) == 0 {
		return nil
	}
	out := make([]nex.AccordOption, len(in))
	for i, o := range in {
		co := o
		if co.ID == "" {
			co.ID = sanitizeName(co.Title)
		}
		if co.Title == "" {
			co.Title = "Option: " + co.ID
		}
		if co.Priority == 0 {
			co.Priority = uint32(i + 1)
		}
		if co.Binding.Kind == "" {
			disp := mapDisposition(co.ID)
			co.Binding = nex.OptionBinding{
				Kind:           nex.BindingDisposition,
				Disposition:    disp,
				ActionHash:     nex.Hash(gateID + ":" + co.ID),
				ParametersHash: nex.Hash(fmt.Sprintf(`{"gate":%q,"option":%q}`, gateID, co.ID)),
			}
		} else if co.Binding.Kind == nex.BindingDisposition && co.Binding.ActionHash == "" {
			co.Binding.ActionHash = nex.Hash(gateID + ":" + co.ID)
			if co.Binding.Disposition == "" {
				co.Binding.Disposition = mapDisposition(co.ID)
			}
		}
		out[i] = co
	}
	return out
}

// OpenAccord initializes a v3 TwoPhaseSealedAccord (either single-key Paillier or
// (t,n)-Threshold Paillier DKG with zero single-host private-key custody).
func (m *V3AccordManager) OpenAccord(req V3AccordOpenRequest) (*V3AccordRecord, error) {
	if m == nil {
		return nil, errors.New("nil V3AccordManager")
	}
	gateID := sanitizeName(req.GateID)
	if gateID == "" {
		return nil, errors.New("gate_id is required")
	}
	privacy := req.Privacy
	if privacy == "" {
		if req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil {
			privacy = BallotPrivacyThresholdPaillier
		} else {
			privacy = BallotPrivacyTwoPhaseSealed
		}
	}
	if !IsV3AccordPrivacy(privacy) {
		return nil, fmt.Errorf("invalid v3 accord privacy %q (want %q or %q)", privacy, BallotPrivacyTwoPhaseSealed, BallotPrivacyThresholdPaillier)
	}
	thresholdEnabled := privacy == BallotPrivacyThresholdPaillier || req.ThresholdEnabled || req.Threshold >= 2 || len(req.ThresholdAuthorities) >= 2 || req.ThresholdPublicBundle != nil
	if thresholdEnabled && req.ExternalKey != nil {
		return nil, errors.New("cannot supply single-host ExternalKey when threshold Paillier DKG is enabled")
	}
	if len(req.Participants) < 2 {
		return nil, errors.New("v3 accord requires at least 2 participants")
	}
	if len(req.Voters) == 0 {
		return nil, errors.New("v3 accord requires at least 1 voter")
	}

	key := v3AccordKey(req.SwarmID, gateID)
	m.mu.RLock()
	_, exists := m.accords[key]
	m.mu.RUnlock()
	if exists {
		return nil, fmt.Errorf("%w: %s", ErrV3AccordExists, gateID)
	}

	scope := strings.TrimSpace(req.Scope)
	if scope == "" {
		scope = "swarm/accord/" + gateID
	}
	nonce := sanitizeName(req.Nonce)
	if nonce == "" {
		nonce = sanitizeName("v3-" + gateID)
	}
	ballotMode := req.BallotMode
	if ballotMode == "" {
		ballotMode = nex.BallotSingleChoice
	}
	tieBreak := req.TieBreak
	if tieBreak == "" {
		tieBreak = nex.TieBreakLexicographicID
	}
	genesisOpts := normalizeV3AccordOptions(gateID, req.GenesisOptions)
	minProps := req.MinProposals
	if minProps < 0 {
		return nil, fmt.Errorf("min_proposals must be >= 0 (got %d)", minProps)
	}
	if minProps+len(genesisOpts) < 1 {
		minProps = 1
	}
	maxOpts := req.MaxOptions
	if maxOpts <= 0 {
		maxOpts = minProps + len(genesisOpts)
		if maxOpts < 8 {
			maxOpts = 8
		}
	}
	if maxOpts > maxAccordOptions {
		maxOpts = maxAccordOptions
	}
	if minProps+len(genesisOpts) > maxOpts {
		maxOpts = minProps + len(genesisOpts)
		if maxOpts > maxAccordOptions {
			return nil, fmt.Errorf("min_proposals (%d) + genesis_options (%d) exceeds maxAccordOptions (%d)", minProps, len(genesisOpts), maxAccordOptions)
		}
	}

	accordID := nex.Hash(struct {
		Domain  string `json:"domain"`
		SwarmID string `json:"swarm_id"`
		GateID  string `json:"gate_id"`
		Nonce   string `json:"nonce"`
		Purpose string `json:"purpose"`
	}{
		Domain:  "nectere/v3-accord-id/v1",
		SwarmID: strings.TrimSpace(req.SwarmID),
		GateID:  gateID,
		Nonce:   nonce,
		Purpose: req.Purpose,
	})

	spec := nex.TwoPhaseSealedAccordSpec{
		AccordID:            accordID,
		Nonce:               nonce,
		Purpose:             truncateText(nonEmpty(req.Purpose, "V3 collective decision "+gateID), 240),
		Scope:               scope,
		Participants:        slices.Clone(req.Participants),
		AuthorizedProposers: slices.Clone(req.AuthorizedProposers),
		AuthorizedAttesters: slices.Clone(req.AuthorizedAttesters),
		FreezeAuthority:     req.FreezeAuthority,
		TallyAuthority:      req.TallyAuthority,
		Voters:              slices.Clone(req.Voters),
		Evidence:            slices.Clone(req.Evidence),
		GenesisOptions:      genesisOpts,
		MinProposals:        minProps,
		MaxOptions:          maxOpts,
		ProposalCloseAt:     req.ProposalCloseAt,
		BallotMode:          ballotMode,
		TieBreak:            tieBreak,
		MinApprovalCount:    req.MinApprovalCount,
		MinApprovalWeight:   req.MinApprovalWeight,
		MandatoryRoles:      slices.Clone(req.MandatoryRoles),
	}

	var (
		tallyKey         *nex.SealedTallyKey
		tallyKeyFromPool bool
		tallyKeyUsed     bool
		zeroSingleHost   bool
		custodyMode      string
		thresholdT       int
	)
	if thresholdEnabled {
		if req.ThresholdBits > 0 && req.ThresholdBits < 3072 {
			return nil, fmt.Errorf("threshold_bits (%d) must be >= 3072 for TwoPhaseSealedAccord", req.ThresholdBits)
		}
		if req.ThresholdPublicBundle == nil {
			return nil, ErrV3ThresholdBundleRequired
		}
		if err := applyThresholdPublicBundleToSpec(&spec, req.ThresholdPublicBundle); err != nil {
			return nil, err
		}
		if req.Threshold > 0 && req.Threshold != spec.ThresholdPublicKey.Threshold {
			return nil, fmt.Errorf("%w: requested threshold=%d mismatches bundle threshold=%d", ErrV3ThresholdBundleRequired, req.Threshold, spec.ThresholdPublicKey.Threshold)
		}
		if len(req.ThresholdAuthorities) > 0 {
			if len(req.ThresholdAuthorities) != len(spec.ThresholdAuthorities) {
				return nil, fmt.Errorf("%w: requested %d authorities mismatches bundle authorities (%d)", ErrV3ThresholdBundleRequired, len(req.ThresholdAuthorities), len(spec.ThresholdAuthorities))
			}
			bundleActors := make(map[string]bool, len(spec.ThresholdAuthorities))
			for _, ta := range spec.ThresholdAuthorities {
				bundleActors[ta.Actor] = true
			}
			for _, rp := range req.ThresholdAuthorities {
				if !bundleActors[rp.ID()] {
					return nil, fmt.Errorf("%w: authority %s missing from ThresholdPublicBundle", ErrV3ThresholdBundleRequired, rp.ID())
				}
			}
		}
		thresholdT = spec.ThresholdPublicKey.Threshold
		if req.LocalSwarmSplitMode {
			zeroSingleHost = false
			custodyMode = "local_dkg_split_authorities"
		} else {
			zeroSingleHost = true
			custodyMode = "external_zero_single_host"
		}
	} else {
		zeroSingleHost = false
		custodyMode = "single_host_paillier"
		if req.ExternalKey != nil {
			tallyKey = req.ExternalKey
		} else if req.PaillierBits == 0 || req.PaillierBits == 3072 {
			pool := getDefaultPaillierPool()
			tk, err := pool.Acquire()
			if err != nil {
				return nil, fmt.Errorf("acquire Paillier key: %w", err)
			}
			tallyKey = tk
			tallyKeyFromPool = true
			defer func() {
				if !tallyKeyUsed && tallyKeyFromPool {
					pool.Release(tallyKey)
				}
			}()
		} else {
			start := time.Now()
			tk, err := nex.NewSealedTallyKey(req.PaillierBits)
			if err != nil {
				return nil, fmt.Errorf("generate %d-bit Paillier key: %w", req.PaillierBits, err)
			}
			telemetry.Default().Nexum.ObservePaillierKeygen(time.Since(start))
			tallyKey = tk
		}
		spec.PaillierPublicKey = tallyKey.PublicKey()
	}

	specDigestArr, err := spec.SpecDigest()
	if err != nil {
		return nil, fmt.Errorf("v3 accord spec invalid: %w", err)
	}
	accord, err := nex.NewTwoPhaseSealedAccord(spec)
	if err != nil {
		return nil, fmt.Errorf("NewTwoPhaseSealedAccord: %w", err)
	}

	now := time.Now().UTC()
	entry := &v3AccordEntry{
		swarmID:               strings.TrimSpace(req.SwarmID),
		gateID:                gateID,
		accordID:              accordID,
		specDigest:            fmt.Sprintf("%x", specDigestArr[:]),
		privacy:               privacy,
		thresholdEnabled:      thresholdEnabled,
		threshold:             thresholdT,
		zeroSingleHostCustody: zeroSingleHost,
		custodyMode:           custodyMode,
		accord:                accord,
		tallyKey:              tallyKey,
		tallyKeyFromPool:      tallyKeyFromPool,
		partials:              make(map[int]nex.TwoPhaseThresholdPartialDecryption),
		createdAt:             now,
		updatedAt:             now,
	}

	m.mu.Lock()
	if _, dup := m.accords[key]; dup {
		m.mu.Unlock()
		return nil, fmt.Errorf("%w: %s", ErrV3AccordExists, gateID)
	}
	m.accords[key] = entry
	m.mu.Unlock()
	tallyKeyUsed = true

	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.recordLocked(), nil
}

// ProposeOption signs and appends a Phase-1 dynamic option proposal to the Accord.
func (m *V3AccordManager) ProposeOption(
	swarmID, gateID string,
	proposer nex.Identity,
	opt nex.AccordOption,
	proposedAt int64,
) (*V3AccordRecord, nex.SignedOptionProposal, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.SignedOptionProposal{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	ts := entry.nextTimestampLocked(proposedAt)
	norm := normalizeV3AccordOptions(entry.gateID, []nex.AccordOption{opt})[0]
	prop, err := entry.accord.ProposeOption(proposer, norm, ts)
	if err != nil {
		return nil, nex.SignedOptionProposal{}, err
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), prop, nil
}

// RecordSignedProposal verifies and records a pre-signed Phase-1 option proposal.
func (m *V3AccordManager) RecordSignedProposal(swarmID, gateID string, prop nex.SignedOptionProposal) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	if err := entry.accord.RecordSignedProposal(prop); err != nil {
		return nil, err
	}
	if prop.ProposedAt > entry.lastTS {
		entry.lastTS = prop.ProposedAt
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), nil
}

// AttestEvidence cryptographically replays and records an upstream evidence attestation
// (TaskHandoff or ProtocolBundle) for OptionGuard evaluation before Tally, releasing
// entry.mu around heavy offline verification inside entry.accord.AttestEvidence.
func (m *V3AccordManager) AttestEvidence(
	swarmID, gateID string,
	attester nex.Identity,
	payload nex.AttestPayload,
	height uint64,
) (*V3AccordRecord, nex.VerifiedEvidenceFact, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.VerifiedEvidenceFact{}, err
	}
	entry.mu.Lock()
	accord := entry.accord
	entry.mu.Unlock()

	fact, err := accord.AttestEvidence(attester, payload, height)
	if err != nil {
		return nil, nex.VerifiedEvidenceFact{}, err
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()
	entry.attestedFacts = append(entry.attestedFacts, fact)
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), fact, nil
}

// FreezeProposals canonically sorts Phase-1 options, computes FreezeOptionsCommitment,
// and atomically transitions the Accord from TwoPhaseOpenProposals to TwoPhaseSealedVoting.
func (m *V3AccordManager) FreezeProposals(
	swarmID, gateID string,
	authority nex.Identity,
	freezeTimestamp int64,
) (*V3AccordRecord, nex.FreezeOptionsCommitment, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.FreezeOptionsCommitment{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	ts := entry.nextTimestampLocked(freezeTimestamp)
	freeze, err := entry.accord.FreezeProposals(authority, ts)
	if err != nil {
		return nil, nex.FreezeOptionsCommitment{}, err
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), freeze, nil
}

// CastSealedBallot encrypts a voter's Phase-2 ballot using binary NXOR01 CDS94 proofs
// bound to FreezeOptionsCommitment (lock-free during Paillier encryption) and records it.
func (m *V3AccordManager) CastSealedBallot(
	swarmID, gateID string,
	voter nex.Identity,
	choices map[string]nex.BallotPosition,
	rationaleHash string,
	castAt int64,
) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	if strings.TrimSpace(rationaleHash) == "" {
		rationaleHash = nex.Hash("v3-sealed-ballot")
	}

	entry.mu.Lock()
	if entry.accord.Phase() != nex.TwoPhaseSealedVoting {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhasePhase
	}
	freezePtr := entry.accord.FreezeCommitment()
	if freezePtr == nil {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhasePhase
	}
	bundle := entry.accord.Bundle()
	ts := entry.nextTimestampLocked(castAt)
	entry.mu.Unlock()

	encStart := time.Now()
	ballot, err := nex.EncryptTwoPhaseSealedBallot(bundle.Spec, *freezePtr, voter, choices, rationaleHash, ts)
	if err != nil {
		return nil, err
	}
	telemetry.Default().Nexum.ObservePaillierEncrypt(time.Since(encStart))

	return entry.castAndRecordBallot(ballot, false)
}

func (e *v3AccordEntry) castAndRecordBallot(ballot nex.TwoPhaseSealedBallot, updateLastTS bool) (*V3AccordRecord, error) {
	e.mu.Lock()
	accord := e.accord
	e.castingBallots++
	e.mu.Unlock()

	castErr := accord.CastSealedBallot(ballot)

	e.mu.Lock()
	defer e.mu.Unlock()
	e.castingBallots--
	if castErr != nil {
		return nil, castErr
	}
	e.ballotEpoch++
	if e.thresholdEnabled {
		e.snapshot = nil
		e.snapshotEpoch = 0
		clear(e.partials)
	}
	if updateLastTS && ballot.CastAt > e.lastTS {
		e.lastTS = ballot.CastAt
	}
	if !slices.Contains(e.votedActors, ballot.VoterID) {
		e.votedActors = append(e.votedActors, ballot.VoterID)
	}
	e.updatedAt = time.Now().UTC()
	return e.recordLocked(), nil
}

// SubmitSignedBallot verifies and records a pre-encrypted Phase-2 TwoPhaseSealedBallot,
// releasing entry.mu during CDS94 proof verification inside accord.CastSealedBallot.
func (m *V3AccordManager) SubmitSignedBallot(swarmID, gateID string, ballot nex.TwoPhaseSealedBallot) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	return entry.castAndRecordBallot(ballot, true)
}

// TallySingleAuthority runs homomorphic Paillier tallying with GMR equality proofs
// for non-threshold TwoPhaseSealedAccords without re-holding entry.mu or redundantly
// replaying the full bundle after Tally already proved correctness.
func (m *V3AccordManager) TallySingleAuthority(
	swarmID, gateID string,
	authority nex.Identity,
	talliedAt int64,
) (*V3AccordRecord, nex.TwoPhaseSealedAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.TwoPhaseSealedAccordBundle{}, err
	}
	entry.tallyMu.Lock()
	defer entry.tallyMu.Unlock()

	entry.mu.Lock()
	if entry.thresholdEnabled {
		entry.mu.Unlock()
		return nil, nex.TwoPhaseSealedAccordBundle{}, ErrV3ThresholdEnabled
	}
	if entry.singleBundle != nil && entry.accord.Phase() == nex.TwoPhaseTallied {
		rec := entry.recordLocked()
		bundle := *entry.singleBundle
		entry.mu.Unlock()
		return rec, bundle, nil
	}
	if entry.tallyKey == nil {
		entry.mu.Unlock()
		return nil, nex.TwoPhaseSealedAccordBundle{}, errors.New("missing single-host Paillier tally key")
	}
	ts := entry.nextTimestampLocked(talliedAt)
	accord := entry.accord
	tallyKey := entry.tallyKey
	entry.mu.Unlock()

	tallyStart := time.Now()
	if _, err := accord.Tally(authority, tallyKey, ts); err != nil {
		return nil, nex.TwoPhaseSealedAccordBundle{}, err
	}
	telemetry.Default().Nexum.ObservePaillierTally(time.Since(tallyStart))

	bundle := accord.Bundle()
	entry.mu.Lock()
	defer entry.mu.Unlock()
	entry.singleBundle = &bundle
	entry.offlineVerified = true
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), bundle, nil
}

// PrepareThresholdSnapshot freezes the homomorphic Phase-2 aggregate snapshot using
// only the public ThresholdPublicKey (zero private-key custody), releasing entry.mu during crypto.
func (m *V3AccordManager) PrepareThresholdSnapshot(swarmID, gateID string) (nex.TwoPhaseThresholdSnapshot, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nex.TwoPhaseThresholdSnapshot{}, err
	}
	return entry.getOrComputeThresholdSnapshot()
}

func (e *v3AccordEntry) getOrComputeThresholdSnapshot() (nex.TwoPhaseThresholdSnapshot, error) {
	for {
		e.mu.Lock()
		if !e.thresholdEnabled {
			e.mu.Unlock()
			return nex.TwoPhaseThresholdSnapshot{}, ErrV3ThresholdDisabled
		}
		if e.castingBallots == 0 && e.snapshot != nil && e.snapshotEpoch == e.ballotEpoch {
			snap := cloneThresholdSnapshot(*e.snapshot)
			e.mu.Unlock()
			return snap, nil
		}
		epoch := e.ballotEpoch
		accord := e.accord
		e.mu.Unlock()

		bundle := accord.Bundle()
		snap, err := nex.PrepareTwoPhaseThresholdSnapshot(accord, bundle.Spec.ThresholdPublicKey)
		if err != nil {
			return nex.TwoPhaseThresholdSnapshot{}, err
		}
		snapCopy := cloneThresholdSnapshot(snap)

		e.mu.Lock()
		if e.ballotEpoch == epoch && e.castingBallots == 0 {
			e.snapshot = &snapCopy
			e.snapshotEpoch = epoch
			e.updatedAt = time.Now().UTC()
			e.mu.Unlock()
			return snap, nil
		}
		if e.castingBallots == 0 && e.snapshot != nil && e.snapshotEpoch == e.ballotEpoch {
			cached := cloneThresholdSnapshot(*e.snapshot)
			e.mu.Unlock()
			return cached, nil
		}
		e.mu.Unlock()
		return snap, nil
	}
}

// NextPartialTimestamp allocates a monotonic nanosecond timestamp guaranteed to
// satisfy Nexum v3's strict partial ordering (>= FreezeTimestamp, >= max ballot CastAt)
// without holding any private share material.
func (m *V3AccordManager) NextPartialTimestamp(swarmID, gateID string) (int64, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return 0, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()

	ts := entry.nextTimestampLocked(0)
	bundle := entry.accord.Bundle()
	if bundle.Freeze != nil && ts < bundle.Freeze.FreezeTimestamp {
		ts = bundle.Freeze.FreezeTimestamp
	}
	for _, b := range bundle.Ballots {
		if ts < b.CastAt {
			ts = b.CastAt
		}
	}
	if ts > entry.lastTS {
		entry.lastTS = ts
	}
	return ts, nil
}

// SubmitThresholdPartial offline-verifies one authority's Ed25519-signed
// Chaum-Pedersen partial decryption against the frozen threshold snapshot and records it.
func (m *V3AccordManager) SubmitThresholdPartial(
	swarmID, gateID string,
	partial nex.TwoPhaseThresholdPartialDecryption,
) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}

	entry.mu.Lock()
	if !entry.thresholdEnabled {
		entry.mu.Unlock()
		return nil, ErrV3ThresholdDisabled
	}
	if entry.accord.Phase() != nex.TwoPhaseSealedVoting {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhasePhase
	}
	if _, dup := entry.partials[partial.AuthorityIndex]; dup {
		entry.mu.Unlock()
		return nil, nex.ErrThresholdDuplicateShare
	}
	bundle := entry.accord.Bundle()
	if partial.CreatedAt <= 0 || bundle.Freeze == nil || partial.CreatedAt < bundle.Freeze.FreezeTimestamp {
		entry.mu.Unlock()
		return nil, nex.ErrTwoPhaseTally
	}
	for _, b := range bundle.Ballots {
		if partial.CreatedAt < b.CastAt {
			entry.mu.Unlock()
			return nil, nex.ErrTwoPhaseTally
		}
	}
	entry.mu.Unlock()

	snap, err := entry.getOrComputeThresholdSnapshot()
	if err != nil {
		return nil, err
	}

	if err := nex.VerifyTwoPhaseThresholdPartial(bundle.Spec.ThresholdPublicKey, bundle.Spec.ThresholdAuthorities, snap, partial); err != nil {
		return nil, err
	}

	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.accord.Phase() != nex.TwoPhaseSealedVoting {
		return nil, nex.ErrTwoPhasePhase
	}
	if _, dup := entry.partials[partial.AuthorityIndex]; dup {
		return nil, nex.ErrThresholdDuplicateShare
	}
	if entry.snapshot == nil || entry.snapshot.AggregateDigest != snap.AggregateDigest {
		return nil, nex.ErrTwoPhaseTally
	}
	entry.partials[partial.AuthorityIndex] = partial
	if partial.CreatedAt > entry.lastTS {
		entry.lastTS = partial.CreatedAt
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), nil
}

// FinalizeThresholdTally combines >= t verified Chaum-Pedersen partial decryptions
// via Lagrange interpolation in the exponent (with zero single-host private-key
// custody) and transitions the Accord to TwoPhaseTallied without re-holding entry.mu
// or redundantly replaying full verification afterward.
func (m *V3AccordManager) FinalizeThresholdTally(
	swarmID, gateID string,
	talliedAt int64,
) (*V3AccordRecord, nex.TwoPhaseThresholdAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, nex.TwoPhaseThresholdAccordBundle{}, err
	}
	entry.tallyMu.Lock()
	defer entry.tallyMu.Unlock()

	entry.mu.Lock()
	if !entry.thresholdEnabled {
		entry.mu.Unlock()
		return nil, nex.TwoPhaseThresholdAccordBundle{}, ErrV3ThresholdDisabled
	}
	if entry.thresholdBundle != nil && entry.accord.Phase() == nex.TwoPhaseTallied {
		rec := entry.recordLocked()
		thBundle := *entry.thresholdBundle
		entry.mu.Unlock()
		return rec, thBundle, nil
	}

	accord := entry.accord
	partials := make([]nex.TwoPhaseThresholdPartialDecryption, 0, len(entry.partials))
	for _, p := range entry.partials {
		partials = append(partials, p)
	}
	entry.mu.Unlock()

	bundle := accord.Bundle()
	slices.SortFunc(partials, func(a, b nex.TwoPhaseThresholdPartialDecryption) int {
		if a.AuthorityIndex < b.AuthorityIndex {
			return -1
		}
		if a.AuthorityIndex > b.AuthorityIndex {
			return 1
		}
		return 0
	})

	tallyStart := time.Now()
	thBundle, err := nex.FinalizeTwoPhaseThresholdTally(
		accord,
		bundle.Spec.ThresholdPublicKey,
		bundle.Spec.ThresholdAuthorities,
		partials,
		talliedAt,
	)
	if err != nil {
		return nil, nex.TwoPhaseThresholdAccordBundle{}, err
	}
	telemetry.Default().Nexum.ObservePaillierTally(time.Since(tallyStart))

	entry.mu.Lock()
	defer entry.mu.Unlock()
	entry.thresholdBundle = &thBundle
	entry.offlineVerified = true
	if thBundle.ThresholdTally != nil && thBundle.ThresholdTally.TalliedAt > entry.lastTS {
		entry.lastTS = thBundle.ThresholdTally.TalliedAt
	}
	entry.updatedAt = time.Now().UTC()
	return entry.recordLocked(), thBundle, nil
}

// VerifyAccord performs complete pure public-key offline verification of the
// terminal v3 Accord bundle via VerifiedProofCache (VerifyTwoPhaseThresholdAccordCached
// when threshold-enabled, VerifyTwoPhaseSealedAccordCached otherwise).
func (m *V3AccordManager) VerifyAccord(swarmID, gateID string) error {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return err
	}
	entry.mu.Lock()
	thresholdEnabled := entry.thresholdEnabled
	thBundle := entry.thresholdBundle
	singleBundle := entry.singleBundle
	if !thresholdEnabled && singleBundle == nil {
		b := entry.accord.Bundle()
		singleBundle = &b
	}
	entry.mu.Unlock()

	if thresholdEnabled {
		if thBundle == nil {
			return nex.ErrTwoPhaseTally
		}
		return VerifyTwoPhaseThresholdAccordCached(DefaultProofCache(), *thBundle)
	}
	if singleBundle == nil {
		return nex.ErrTwoPhaseTally
	}
	return VerifyTwoPhaseSealedAccordCached(DefaultProofCache(), *singleBundle)
}

// ExportBundle returns a detached portable TwoPhaseSealedAccordBundle for gateID.
func (m *V3AccordManager) ExportBundle(swarmID, gateID string) (nex.TwoPhaseSealedAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nex.TwoPhaseSealedAccordBundle{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if entry.singleBundle != nil {
		return *entry.singleBundle, nil
	}
	return entry.accord.Bundle(), nil
}

// ExportThresholdBundle returns a detached portable TwoPhaseThresholdAccordBundle for gateID.
func (m *V3AccordManager) ExportThresholdBundle(swarmID, gateID string) (nex.TwoPhaseThresholdAccordBundle, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nex.TwoPhaseThresholdAccordBundle{}, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	if !entry.thresholdEnabled {
		return nex.TwoPhaseThresholdAccordBundle{}, ErrV3ThresholdDisabled
	}
	if entry.thresholdBundle == nil {
		return nex.TwoPhaseThresholdAccordBundle{}, nex.ErrTwoPhaseTally
	}
	return *entry.thresholdBundle, nil
}

// Record returns a detached V3AccordRecord snapshot for gateID.
func (m *V3AccordManager) Record(swarmID, gateID string) (*V3AccordRecord, error) {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return nil, err
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.recordLocked(), nil
}

// HasSingleHostTallyKey reports whether a single-host SealedTallyKey is held for gateID
// (always false for threshold-enabled Accords).
func (m *V3AccordManager) HasSingleHostTallyKey(swarmID, gateID string) bool {
	entry, err := m.getEntry(swarmID, gateID)
	if err != nil {
		return false
	}
	entry.mu.Lock()
	defer entry.mu.Unlock()
	return entry.tallyKey != nil
}

// DeleteAccord removes an Accord registration and clears any tally key reference.
func (m *V3AccordManager) DeleteAccord(swarmID, gateID string) {
	if m == nil {
		return
	}
	gID := sanitizeName(gateID)
	if gID == "" {
		return
	}
	key := v3AccordKey(swarmID, gID)
	m.mu.Lock()
	entry := m.accords[key]
	delete(m.accords, key)
	m.mu.Unlock()
	if entry != nil {
		entry.mu.Lock()
		entry.tallyKey = nil
		entry.mu.Unlock()
	}
}

func (e *v3AccordEntry) recordLocked() *V3AccordRecord {
	bundle := e.accord.Bundle()
	var opts []nex.AccordOption
	if bundle.Freeze != nil {
		opts = slices.Clone(bundle.Freeze.Options)
	} else {
		opts = make([]nex.AccordOption, 0, len(bundle.Spec.GenesisOptions)+len(bundle.Proposals))
		opts = append(opts, bundle.Spec.GenesisOptions...)
		for _, p := range bundle.Proposals {
			opts = append(opts, p.Option)
		}
	}

	partialIndices := make([]int, 0, len(e.partials))
	for idx := range e.partials {
		partialIndices = append(partialIndices, idx)
	}
	slices.Sort(partialIndices)

	rec := &V3AccordRecord{
		SwarmID:                 e.swarmID,
		GateID:                  e.gateID,
		AccordID:                e.accordID,
		SpecDigest:              e.specDigest,
		Privacy:                 e.privacy,
		ThresholdEnabled:        e.thresholdEnabled,
		Threshold:               e.threshold,
		TotalAuthorities:        len(bundle.Spec.ThresholdAuthorities),
		ThresholdAuthorities:    cloneThresholdAuthorities(bundle.Spec.ThresholdAuthorities),
		HasSingleHostTallyKey:   e.tallyKey != nil,
		ZeroSingleHostCustody:   e.zeroSingleHostCustody,
		CustodyMode:             e.custodyMode,
		Phase:                   e.accord.Phase(),
		Options:                 opts,
		ProposalCount:           len(bundle.Proposals),
		AttestedEvidence:        slices.Clone(e.attestedFacts),
		Freeze:                  bundle.Freeze,
		BallotCount:             len(bundle.Ballots),
		VotedActors:             slices.Clone(e.votedActors),
		PartialCount:            len(e.partials),
		PartialAuthorityIndices: partialIndices,
		OfflineVerified:         e.offlineVerified,
		CreatedAt:               e.createdAt,
		UpdatedAt:               e.updatedAt,
	}
	if e.snapshot != nil {
		s := cloneThresholdSnapshot(*e.snapshot)
		rec.Snapshot = &s
	}
	if e.singleBundle != nil && e.singleBundle.Tally != nil {
		tr := *e.singleBundle.Tally
		rec.SingleTally = &tr
		rec.WinningOptionID = tr.WinningOptionID
		rec.DeadlockReason = tr.DeadlockReason
		rec.OptionTallies = slices.Clone(tr.OptionTallies)
	} else if bundle.Tally != nil {
		tr := *bundle.Tally
		rec.SingleTally = &tr
		rec.WinningOptionID = tr.WinningOptionID
		rec.DeadlockReason = tr.DeadlockReason
		rec.OptionTallies = slices.Clone(tr.OptionTallies)
	}
	if e.thresholdBundle != nil && e.thresholdBundle.ThresholdTally != nil {
		tr := *e.thresholdBundle.ThresholdTally
		rec.ThresholdTally = &tr
		rec.WinningOptionID = tr.WinningOptionID
		rec.DeadlockReason = tr.DeadlockReason
		rec.OptionTallies = slices.Clone(tr.OptionTallies)
	}
	return rec
}

func cloneThresholdSnapshot(in nex.TwoPhaseThresholdSnapshot) nex.TwoPhaseThresholdSnapshot {
	out := in
	if len(in.Aggregates) > 0 {
		out.Aggregates = make([]nex.TwoPhaseThresholdOptionAggregate, len(in.Aggregates))
		for i, a := range in.Aggregates {
			ca := nex.TwoPhaseThresholdOptionAggregate{
				OptionID:        a.OptionID,
				ApproveCountCT:  slices.Clone(a.ApproveCountCT),
				ApproveWeightCT: slices.Clone(a.ApproveWeightCT),
				DissentCountCT:  slices.Clone(a.DissentCountCT),
				DissentWeightCT: slices.Clone(a.DissentWeightCT),
			}
			if len(a.RoleAggregates) > 0 {
				ca.RoleAggregates = make([]nex.TwoPhaseThresholdRoleAggregate, len(a.RoleAggregates))
				for j, ra := range a.RoleAggregates {
					ca.RoleAggregates[j] = nex.TwoPhaseThresholdRoleAggregate{
						Role:            ra.Role,
						ApproveCountCT:  slices.Clone(ra.ApproveCountCT),
						ApproveWeightCT: slices.Clone(ra.ApproveWeightCT),
					}
				}
			}
			out.Aggregates[i] = ca
		}
	}
	return out
}

func v3OutcomeToAccordOutcome(
	spec nex.TwoPhaseSealedAccordSpec,
	frozenOpts []nex.AccordOption,
	partCount, partWeight uint64,
	tallies []nex.OptionTally,
	winnerID string,
	deadlock nex.DeadlockReason,
	facts []nex.VerifiedEvidenceFact,
	resolvedHeight uint64,
) *nex.AccordOutcome {
	phase := nex.AccordPhaseDecided
	if winnerID == "" {
		phase = nex.AccordPhaseDeadlocked
	}
	var winningBinding *nex.OptionBinding
	var winningCommitment string
	if winnerID != "" {
		for _, opt := range frozenOpts {
			if opt.ID == winnerID {
				b := opt.Binding
				winningBinding = &b
				winningCommitment = b.Commitment()
				break
			}
		}
	}
	var tiedIDs []string
	if deadlock == nex.DeadlockTie {
		var maxW uint64
		for _, tl := range tallies {
			if tl.Eligible && tl.ApproveWeight > maxW {
				maxW = tl.ApproveWeight
			}
		}
		for _, tl := range tallies {
			if tl.Eligible && tl.ApproveWeight == maxW {
				tiedIDs = append(tiedIDs, tl.OptionID)
			}
		}
	}
	_ = spec
	return &nex.AccordOutcome{
		Phase:               phase,
		WinningOptionID:     winnerID,
		WinningBinding:      winningBinding,
		WinningCommitment:   winningCommitment,
		ParticipatingCount:  partCount,
		ParticipatingWeight: partWeight,
		Tallies:             slices.Clone(tallies),
		EvidenceSummary:     slices.Clone(facts),
		DeadlockReason:      deadlock,
		TiedOptionIDs:       tiedIDs,
		ResolvedAtHeight:    resolvedHeight,
	}
}

func v3RecordToAccordOptionSpecs(opts []nex.AccordOption) []AccordOptionSpec {
	if len(opts) == 0 {
		return nil
	}
	out := make([]AccordOptionSpec, len(opts))
	for i, opt := range opts {
		disp := opt.Binding.Disposition
		if disp == "" {
			disp = mapDisposition(opt.ID)
		}
		out[i] = AccordOptionSpec{
			ID:          opt.ID,
			Title:       opt.Title,
			Disposition: disp,
		}
	}
	return out
}

func v3GuardStatusesFromFacts(opts []nex.AccordOption, facts []nex.VerifiedEvidenceFact) []nex.OptionGuardStatus {
	if len(opts) == 0 {
		return nil
	}
	factMap := make(map[string]nex.VerifiedEvidenceFact, len(facts))
	for _, f := range facts {
		factMap[f.EvidenceID] = f
	}
	out := make([]nex.OptionGuardStatus, len(opts))
	for i, opt := range opts {
		st := nex.OptionGuardStatus{
			OptionID: opt.ID,
			Passed:   true,
		}
		for idx, p := range opt.Guard.AllOf {
			ok, reason := evaluateV3EvidencePredicate(p, factMap)
			if ok {
				if p.Op != nex.GuardNotAttested && !slices.Contains(st.SatisfiedEvidenceIDs, p.EvidenceID) {
					st.SatisfiedEvidenceIDs = append(st.SatisfiedEvidenceIDs, p.EvidenceID)
				}
			} else {
				st.Passed = false
				st.FailedPredicates = append(st.FailedPredicates, nex.PredicateFailure{
					Clause:     "all_of",
					Index:      idx,
					EvidenceID: p.EvidenceID,
					Op:         p.Op,
					Reason:     reason,
				})
			}
		}
		if len(opt.Guard.AnyOf) > 0 {
			anyOK := false
			var anyFails []nex.PredicateFailure
			for idx, p := range opt.Guard.AnyOf {
				ok, reason := evaluateV3EvidencePredicate(p, factMap)
				if ok {
					anyOK = true
					if p.Op != nex.GuardNotAttested && !slices.Contains(st.SatisfiedEvidenceIDs, p.EvidenceID) {
						st.SatisfiedEvidenceIDs = append(st.SatisfiedEvidenceIDs, p.EvidenceID)
					}
				} else {
					anyFails = append(anyFails, nex.PredicateFailure{
						Clause:     "any_of",
						Index:      idx,
						EvidenceID: p.EvidenceID,
						Op:         p.Op,
						Reason:     reason,
					})
				}
			}
			if !anyOK {
				st.Passed = false
				st.FailedPredicates = append(st.FailedPredicates, anyFails...)
			}
		}
		out[i] = st
	}
	return out
}

func evaluateV3EvidencePredicate(p nex.EvidencePredicate, facts map[string]nex.VerifiedEvidenceFact) (bool, string) {
	fact, attested := facts[p.EvidenceID]
	if p.Op == nex.GuardNotAttested {
		if attested {
			return false, "evidence already attested"
		}
		return true, ""
	}
	if !attested {
		return false, "evidence not attested"
	}
	switch p.Op {
	case nex.GuardAttested:
		return true, ""
	case nex.GuardOutcomeIn:
		if slices.Contains(p.Outcomes, fact.Outcome) {
			return true, ""
		}
		return false, fmt.Sprintf("outcome %q not in allowed outcomes", fact.Outcome)
	case nex.GuardNoWitnessDissent:
		if !fact.HasWitnessDissent {
			return true, ""
		}
		return false, "witness dissent present"
	case nex.GuardHasWitnessDissent:
		if fact.HasWitnessDissent {
			return true, ""
		}
		return false, "no witness dissent present"
	case nex.GuardMinGeneration:
		if fact.Generation >= p.MinGeneration {
			return true, ""
		}
		return false, fmt.Sprintf("generation %d < %d", fact.Generation, p.MinGeneration)
	case nex.GuardWitnessReviewed:
		if slices.Contains(fact.ReviewingWitnesses, p.ActorID) {
			return true, ""
		}
		return false, "witness did not review"
	case nex.GuardWitnessApproved:
		if slices.Contains(fact.ReviewingWitnesses, p.ActorID) && !slices.Contains(fact.DissentingWitnesses, p.ActorID) {
			return true, ""
		}
		return false, "witness did not approve"
	case nex.GuardParticipantPresent:
		if slices.Contains(fact.Participants, p.ActorID) {
			return true, ""
		}
		return false, "participant absent"
	case nex.GuardAuthorityMatch:
		if fact.AuthorityID == p.ActorID {
			return true, ""
		}
		return false, "authority mismatch"
	case nex.GuardDispositionIn:
		if slices.Contains(p.Dispositions, fact.Disposition) {
			return true, ""
		}
		return false, "disposition mismatch"
	case nex.GuardArtifactSlot:
		if len(p.Outcomes) > 0 && !slices.Contains(p.Outcomes, fact.Outcome) {
			return false, "outcome mismatch"
		}
		for _, a := range fact.Artifacts {
			if a.Slot == p.Slot && (p.Digest == "" || a.Digest == p.Digest) {
				return true, ""
			}
		}
		for _, a := range fact.ArtifactRefs {
			if a.Name == p.Slot && (p.Digest == "" || a.Ref.Digest == p.Digest) {
				return true, ""
			}
		}
		return false, "artifact slot missing"
	default:
		return false, fmt.Sprintf("unknown guard op %q", p.Op)
	}
}

// jsonRawEqual checks canonical JSON equality for internal sanity helpers.
func jsonRawEqual(a, b any) bool {
	ra, err1 := json.Marshal(a)
	rb, err2 := json.Marshal(b)
	return err1 == nil && err2 == nil && bytes.Equal(ra, rb)
}
