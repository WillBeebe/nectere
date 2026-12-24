package modeldir

import (
	"cmp"
	"crypto/ed25519"
	"crypto/subtle"
	"encoding/base64"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/comlink/forum"
)

// ModelEntry is a verified, active model record stored in ModelDirectory.
type ModelEntry struct {
	Card         ModelCard       `json:"card"`
	Signed       SignedModelCard `json:"signed"`
	CardDigest   string          `json:"card_digest"`
	Disabled     bool            `json:"disabled"`
	RegisteredAt time.Time       `json:"registered_at"`
}

// Clone returns a deep copy of ModelEntry.
func (e ModelEntry) Clone() ModelEntry {
	return ModelEntry{
		Card:         e.Card.Clone(),
		Signed:       e.Signed.Clone(),
		CardDigest:   e.CardDigest,
		Disabled:     e.Disabled,
		RegisteredAt: e.RegisteredAt,
	}
}

// Rejection records why an individual listing in a Forum directory failed admission.
type Rejection struct {
	Index    int    `json:"index"`
	ModelID  string `json:"model_id,omitempty"`
	IssuerID string `json:"issuer_id,omitempty"`
	Revision uint64 `json:"revision,omitempty"`
	Reason   string `json:"reason"`
	Err      error  `json:"-"`
}

// IngestReport summarizes the outcome of ModelDirectory.IngestForumDirectory.
type IngestReport struct {
	TotalInput     int               `json:"total_input"`
	AcceptedCount  int               `json:"accepted_count"`
	RejectedCount  int               `json:"rejected_count"`
	AcceptedModels []string          `json:"accepted_models"`
	Rejections     []Rejection       `json:"rejections"`
	HighWaterMarks map[string]uint64 `json:"high_water_marks"`
}

// DirectoryOption configures a ModelDirectory at construction time.
type DirectoryOption func(*ModelDirectory) error

// WithClock sets the evaluation clock used by ModelDirectory (defaults to time.Now).
func WithClock(clock func() time.Time) DirectoryOption {
	return func(d *ModelDirectory) error {
		if clock == nil {
			return errors.New("modeldir: nil clock")
		}
		d.clock = clock
		return nil
	}
}

// WithMaxClockSkew configures allowed future IssuedAt clock skew (defaults to 0).
func WithMaxClockSkew(skew time.Duration) DirectoryOption {
	return func(d *ModelDirectory) error {
		if skew < 0 {
			return fmt.Errorf("modeldir: max clock skew must be >= 0, got %s", skew)
		}
		d.maxClockSkew = skew
		return nil
	}
}

// WithWatermarks pre-seeds per-model monotonic revision floors across restarts.
func WithWatermarks(revs map[string]uint64) DirectoryOption {
	return func(d *ModelDirectory) error {
		for k, v := range revs {
			d.seedWatermarks[k] = v
		}
		return nil
	}
}

// WithComlinkMotherRoots configures admitted Comlink Mother public keys
// (8-char number prefix -> base64 Ed25519 public key) checked via Credential.Admitted.
func WithComlinkMotherRoots(roots map[string]string) DirectoryOption {
	return func(d *ModelDirectory) error {
		cp := make(map[string]string, len(roots))
		for k, v := range roots {
			cp[k] = v
		}
		d.comlinkRoots = cp
		return nil
	}
}

// WithRequireComlinkIdentity enforces that every registered model card carries
// a valid Comlink Credential and matching Ed25519 signature.
func WithRequireComlinkIdentity(require bool) DirectoryOption {
	return func(d *ModelDirectory) error {
		d.requireComlink = require
		return nil
	}
}

// ModelDirectory is a thread-safe, fail-closed Layer-2 directory of signed ModelCards
// verified against an operator-pinned forum.TrustStore and optional Comlink identities.
type ModelDirectory struct {
	mu             sync.RWMutex
	trust          *forum.TrustStore
	forumDir       *forum.Directory
	clock          func() time.Time
	maxClockSkew   time.Duration
	seedWatermarks map[string]uint64
	comlinkRoots   map[string]string
	requireComlink bool
	entries        map[string]ModelEntry
}

// NewModelDirectory creates a verified ModelDirectory backed by trust.
func NewModelDirectory(trust *forum.TrustStore, opts ...DirectoryOption) (*ModelDirectory, error) {
	if trust == nil {
		return nil, fmt.Errorf("%w: nil trust store", forum.ErrInvalidTrustConfig)
	}
	d := &ModelDirectory{
		trust:          trust,
		clock:          time.Now,
		seedWatermarks: make(map[string]uint64),
		entries:        make(map[string]ModelEntry),
	}
	for _, opt := range opts {
		if opt == nil {
			continue
		}
		if err := opt(d); err != nil {
			return nil, err
		}
	}
	var forumOpts []forum.Option
	if d.maxClockSkew > 0 {
		forumOpts = append(forumOpts, forum.WithMaxClockSkew(d.maxClockSkew))
	}
	if len(d.seedWatermarks) > 0 {
		forumOpts = append(forumOpts, forum.WithWatermarks(d.seedWatermarks))
	}
	fdir, err := forum.NewDirectory(trust, forumOpts...)
	if err != nil {
		return nil, err
	}
	d.forumDir = fdir
	return d, nil
}

// RegisterSigned verifies and registers smc fail-closed at the directory's current clock.
func (d *ModelDirectory) RegisterSigned(smc SignedModelCard) error {
	d.mu.Lock()
	defer d.mu.Unlock()
	return d.registerSignedLocked(smc, d.clock().UTC(), true)
}

// IngestForumDirectory verifies and ingests a forum.DirectoryDocument fail-closed.
// Any rejected listing is excluded from admission and causes a non-nil error.
func (d *ModelDirectory) IngestForumDirectory(doc forum.DirectoryDocument) (IngestReport, error) {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.clock().UTC()
	report := IngestReport{
		TotalInput: len(doc.Listings),
		Rejections: []Rejection{},
	}
	if doc.Schema != forum.DirectorySchemaV1 {
		err := fmt.Errorf("%w: got %q, want %q", ErrInvalidDirectoryDocument, doc.Schema, forum.DirectorySchemaV1)
		return report, err
	}

	// Detect intra-batch equivocation on (PeerID, Revision) before admitting any entry.
	type revKey struct {
		peerID   string
		revision uint64
	}
	seenDigests := make(map[revKey]string, len(doc.Listings))
	equivocating := make(map[revKey]bool)
	for _, sl := range doc.Listings {
		k := revKey{peerID: sl.Listing.PeerID, revision: sl.Listing.Revision}
		dig := forum.ListingDigest(sl.Listing)
		if prev, ok := seenDigests[k]; ok && prev != dig {
			equivocating[k] = true
		} else {
			seenDigests[k] = dig
		}
	}

	acceptedSet := make(map[string]struct{})
	var errs []error
	for i, sl := range doc.Listings {
		k := revKey{peerID: sl.Listing.PeerID, revision: sl.Listing.Revision}
		var err error
		if equivocating[k] {
			// Verify trust/sig first so untrusted junk reports signature/issuer failure rather than equivocation.
			if trustErr := d.trust.VerifySignedListing(sl); trustErr != nil {
				err = trustErr
			} else {
				err = fmt.Errorf("%w: batch contains conflicting listings for peer %q rev %d", forum.ErrEquivocation, sl.Listing.PeerID, sl.Listing.Revision)
			}
		} else {
			var smc SignedModelCard
			smc, err = d.signedCardFromForumListing(sl)
			if err == nil {
				err = d.registerSignedLocked(smc, now, false)
			}
		}
		if err != nil {
			report.RejectedCount++
			if _, stillActive := d.entries[sl.Listing.PeerID]; !stillActive {
				delete(acceptedSet, sl.Listing.PeerID)
			}
			report.Rejections = append(report.Rejections, Rejection{
				Index:    i,
				ModelID:  sl.Listing.PeerID,
				IssuerID: sl.Listing.IssuerID,
				Revision: sl.Listing.Revision,
				Reason:   err.Error(),
				Err:      err,
			})
			errs = append(errs, fmt.Errorf("listing[%d] (%s rev %d): %w", i, sl.Listing.PeerID, sl.Listing.Revision, err))
			continue
		}
		report.AcceptedCount++
		acceptedSet[sl.Listing.PeerID] = struct{}{}
	}

	accepted := make([]string, 0, len(acceptedSet))
	for id := range acceptedSet {
		accepted = append(accepted, id)
	}
	slices.Sort(accepted)
	report.AcceptedModels = accepted
	report.HighWaterMarks = d.forumDir.HighWaterMarks()

	if len(errs) > 0 {
		return report, errors.Join(errs...)
	}
	return report, nil
}

// Get returns a verified, unexpired ModelEntry by modelID.
// Expired or unknown models return false (fail-closed).
func (d *ModelDirectory) Get(modelID string) (ModelEntry, bool) {
	d.mu.RLock()
	defer d.mu.RUnlock()

	now := d.clock().UTC()
	entry, ok := d.entries[modelID]
	if !ok || !d.isValidAt(entry.Card, now) {
		return ModelEntry{}, false
	}
	return entry.Clone(), true
}

// SetDisabled toggles the administrative disabled flag on an unexpired registered model.
func (d *ModelDirectory) SetDisabled(modelID string, disabled bool) error {
	d.mu.Lock()
	defer d.mu.Unlock()

	now := d.clock().UTC()
	entry, ok := d.entries[modelID]
	if !ok {
		return fmt.Errorf("%w: %q", ErrModelNotFound, modelID)
	}
	if !now.Before(entry.Card.ExpiresAt) {
		delete(d.entries, modelID)
		return fmt.Errorf("%w: %q expired at %s", forum.ErrExpired, modelID, entry.Card.ExpiresAt.UTC().Format(time.RFC3339))
	}
	entry.Disabled = disabled
	d.entries[modelID] = entry
	return nil
}

// List returns all enabled, unexpired ModelEntries in deterministic ModelID order.
func (d *ModelDirectory) List() []ModelEntry {
	d.mu.RLock()
	defer d.mu.RUnlock()

	now := d.clock().UTC()
	out := make([]ModelEntry, 0, len(d.entries))
	for _, entry := range d.entries {
		if entry.Disabled || !d.isValidAt(entry.Card, now) {
			continue
		}
		out = append(out, entry.Clone())
	}
	slices.SortFunc(out, func(a, b ModelEntry) int {
		return cmp.Compare(a.Card.Identity.ModelID, b.Card.Identity.ModelID)
	})
	return out
}

// ListAll returns all unexpired ModelEntries (including disabled ones) sorted by ModelID.
func (d *ModelDirectory) ListAll() []ModelEntry {
	d.mu.RLock()
	defer d.mu.RUnlock()

	now := d.clock().UTC()
	out := make([]ModelEntry, 0, len(d.entries))
	for _, entry := range d.entries {
		if !d.isValidAt(entry.Card, now) {
			continue
		}
		out = append(out, entry.Clone())
	}
	slices.SortFunc(out, func(a, b ModelEntry) int {
		return cmp.Compare(a.Card.Identity.ModelID, b.Card.Identity.ModelID)
	})
	return out
}

// HighWaterMarks returns per-model accepted monotonic revision floors.
func (d *ModelDirectory) HighWaterMarks() map[string]uint64 {
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.forumDir.HighWaterMarks()
}

// Select returns the top-ranked eligible model matching req, failing closed if none match.
func (d *ModelDirectory) Select(req ModelRequirement) (ModelEntry, error) {
	matches, err := d.SelectAll(req)
	if err != nil {
		return ModelEntry{}, err
	}
	if len(matches) == 0 {
		return ModelEntry{}, fmt.Errorf("%w", ErrNoEligibleModel)
	}
	return matches[0], nil
}

// SelectAll returns all eligible, enabled, unexpired models matching req in deterministic rank order.
func (d *ModelDirectory) SelectAll(req ModelRequirement) ([]ModelEntry, error) {
	if err := validateRequirement(req); err != nil {
		return nil, err
	}
	d.mu.RLock()
	defer d.mu.RUnlock()
	return d.eligibleLocked(req, d.clock().UTC()), nil
}

// SelectDiversePair selects two eligible models satisfying req with disjoint FailureDomains.
func (d *ModelDirectory) SelectDiversePair(req ModelRequirement) (ModelEntry, ModelEntry, error) {
	set, err := d.SelectDiverseSet(req, 2)
	if err != nil {
		return ModelEntry{}, ModelEntry{}, err
	}
	return set[0], set[1], nil
}

// SelectDiverseSet selects n eligible models satisfying req such that every pair
// has non-conflicting Provider, ServiceEndpoint, ModelFamily, and HostCluster.
// Fails closed with ErrInsufficientDiversity if no pairwise-diverse set of size n exists.
func (d *ModelDirectory) SelectDiverseSet(req ModelRequirement, n int) ([]ModelEntry, error) {
	if n <= 0 {
		return nil, fmt.Errorf("%w: set size must be >= 1, got %d", ErrInsufficientDiversity, n)
	}
	if err := validateRequirement(req); err != nil {
		return nil, err
	}

	d.mu.RLock()
	candidates := d.eligibleLocked(req, d.clock().UTC())
	d.mu.RUnlock()

	if len(candidates) == 0 {
		return nil, fmt.Errorf("%w: no eligible models match requirement", ErrInsufficientDiversity)
	}
	if len(candidates) < n {
		return nil, fmt.Errorf("%w: need %d diverse models, only %d eligible", ErrInsufficientDiversity, n, len(candidates))
	}
	if n == 1 {
		return []ModelEntry{candidates[0]}, nil
	}

	chosen := make([]ModelEntry, 0, n)
	const maxSteps = 200000
	steps := 0

	var search func(start int) bool
	search = func(start int) bool {
		if len(chosen) == n {
			return true
		}
		need := n - len(chosen)
		for i := start; i <= len(candidates)-need; i++ {
			steps++
			if steps > maxSteps {
				return false
			}
			cand := candidates[i]
			conflict := false
			for _, prev := range chosen {
				if prev.Card.Identity.Domain.ConflictsWith(cand.Card.Identity.Domain) {
					conflict = true
					break
				}
			}
			if conflict {
				continue
			}
			chosen = append(chosen, cand)
			if search(i + 1) {
				return true
			}
			chosen = chosen[:len(chosen)-1]
		}
		return false
	}

	if !search(0) {
		var reason string
		if len(candidates) >= 2 {
			reasons := candidates[0].Card.Identity.Domain.ConflictReasons(candidates[1].Card.Identity.Domain)
			if len(reasons) > 0 {
				reason = " (" + strings.Join(reasons, ", ") + ")"
			}
		}
		return nil, fmt.Errorf("%w: could not find %d pairwise-diverse models among %d candidates%s",
			ErrInsufficientDiversity, n, len(candidates), reason)
	}

	return chosen, nil
}

func (d *ModelDirectory) registerSignedLocked(smc SignedModelCard, now time.Time, requireEmbeddedDigest bool) error {
	// 1. Verify Forum signature, trust store membership, and peer allowlist BEFORE
	// inspecting/mutating directory or monotonic revision state.
	if err := d.trust.VerifySignedListing(smc.Listing); err != nil {
		return err
	}

	// 2. Verify CardDigest/field binding to the Forum SignedListing, then card structure.
	card := smc.Card.Clone()
	if err := d.verifyCardListingBinding(card, smc.Listing.Listing, requireEmbeddedDigest); err != nil {
		return err
	}
	if err := card.Validate(); err != nil {
		return err
	}

	// 3. Verify optional (or required) Comlink credential + Ed25519 signature.
	comlinkSig := smc.ComlinkSignature
	if metaSig, ok := smc.Listing.Listing.Metadata[metaComlinkSigKey]; ok {
		if comlinkSig != metaSig {
			return fmt.Errorf("%w: comlink signature differs from listing metadata", ErrInvalidComlinkBinding)
		}
	}
	if err := d.verifyComlinkBinding(card, comlinkSig); err != nil {
		return err
	}

	// 4. Enforce monotonic revisions, replay/equivocation defense, and validity window via Forum.
	if err := d.forumDir.Upsert(smc.Listing, now); err != nil {
		// An authenticated expired newer revision supersedes stale entries in forumDir;
		// mirror that eviction here so Get/Select never expose a superseded card.
		if errors.Is(err, forum.ErrExpired) {
			delete(d.entries, card.Identity.ModelID)
		}
		return err
	}

	// Preserve disabled status across valid monotonic revision upgrades unless caller resets it.
	var prevDisabled bool
	if prev, exists := d.entries[card.Identity.ModelID]; exists {
		prevDisabled = prev.Disabled
	}

	clonedSigned := smc.Clone()
	clonedSigned.ComlinkSignature = comlinkSig
	clonedSigned.Card = card.Clone()

	d.entries[card.Identity.ModelID] = ModelEntry{
		Card:         card,
		Signed:       clonedSigned,
		CardDigest:   CardDigest(card),
		Disabled:     prevDisabled,
		RegisteredAt: now,
	}
	return nil
}

func (d *ModelDirectory) verifyCardListingBinding(card ModelCard, l forum.ServiceListing, requireEmbeddedDigest bool) error {
	if metaDigest, hasDigest := l.Metadata[metaCardDigestKey]; hasDigest {
		want := CardDigest(card)
		if subtle.ConstantTimeCompare([]byte(metaDigest), []byte(want)) != 1 {
			return fmt.Errorf("%w: card digest %s != signed metadata %s", ErrCardDigestMismatch, want, metaDigest)
		}
	} else if requireEmbeddedDigest {
		return fmt.Errorf("%w: signed listing missing %s", ErrCardDigestMismatch, metaCardDigestKey)
	}

	if card.Identity.ModelID != l.PeerID {
		return fmt.Errorf("%w: card model_id %q != listing peer_id %q", ErrCardDigestMismatch, card.Identity.ModelID, l.PeerID)
	}
	if card.IssuerID != l.IssuerID {
		return fmt.Errorf("%w: card issuer_id %q != listing issuer_id %q", ErrCardDigestMismatch, card.IssuerID, l.IssuerID)
	}
	if card.Revision != l.Revision {
		return fmt.Errorf("%w: card revision %d != listing revision %d", ErrCardDigestMismatch, card.Revision, l.Revision)
	}
	if !card.IssuedAt.UTC().Equal(l.IssuedAt.UTC()) {
		return fmt.Errorf("%w: card issued_at %s != listing issued_at %s", ErrCardDigestMismatch, card.IssuedAt.UTC(), l.IssuedAt.UTC())
	}
	if !card.ExpiresAt.UTC().Equal(l.ExpiresAt.UTC()) {
		return fmt.Errorf("%w: card expires_at %s != listing expires_at %s", ErrCardDigestMismatch, card.ExpiresAt.UTC(), l.ExpiresAt.UTC())
	}
	if card.Identity.Domain.Normalize().ServiceEndpoint != normalizeEndpoint(l.Endpoint) {
		return fmt.Errorf("%w: card service_endpoint %q != listing endpoint %q", ErrCardDigestMismatch, card.Identity.Domain.ServiceEndpoint, l.Endpoint)
	}
	if card.CostUnits != l.CostUnits || card.CostUnit != l.CostUnit {
		return fmt.Errorf("%w: card cost (%d %s) != listing cost (%d %s)", ErrCardDigestMismatch, card.CostUnits, card.CostUnit, l.CostUnits, l.CostUnit)
	}
	if card.Availability != l.Availability || card.AvailableSlots != l.AvailableSlots {
		return fmt.Errorf("%w: card availability (%s/%d) != listing (%s/%d)", ErrCardDigestMismatch, card.Availability, card.AvailableSlots, l.Availability, l.AvailableSlots)
	}
	if len(card.Capabilities) != len(l.Capabilities) {
		return fmt.Errorf("%w: card capability count %d != listing %d", ErrCardDigestMismatch, len(card.Capabilities), len(l.Capabilities))
	}
	for i := range card.Capabilities {
		if string(card.Capabilities[i]) != l.Capabilities[i] {
			return fmt.Errorf("%w: card capability[%d] %q != listing %q", ErrCardDigestMismatch, i, card.Capabilities[i], l.Capabilities[i])
		}
	}
	dom := card.Identity.Domain.Normalize()
	for _, kv := range []struct {
		key  string
		want string
		norm func(string) string
	}{
		{metaProviderKey, dom.Provider, normalizeDomainToken},
		{metaEndpointKey, dom.ServiceEndpoint, normalizeEndpoint},
		{metaFamilyKey, dom.ModelFamily, normalizeDomainToken},
		{metaClusterKey, dom.HostCluster, normalizeDomainToken},
	} {
		if got, ok := l.Metadata[kv.key]; ok && kv.norm(got) != kv.want {
			return fmt.Errorf("%w: listing metadata %s=%q != card %q", ErrCardDigestMismatch, kv.key, got, kv.want)
		}
	}
	return nil
}

func (d *ModelDirectory) verifyComlinkBinding(card ModelCard, comlinkSig string) error {
	hasCred := card.Identity.Credential != nil
	hasNum := card.Identity.ComlinkNumber != ""
	hasSig := comlinkSig != ""

	if !hasCred && !hasNum && !hasSig {
		if d.requireComlink {
			return fmt.Errorf("%w: model %q lacks comlink credential and signature", ErrMissingComlinkBinding, card.Identity.ModelID)
		}
		return nil
	}
	if !hasCred || !hasNum || !hasSig {
		return fmt.Errorf("%w: comlink binding requires credential, comlink_number, and signature", ErrInvalidComlinkBinding)
	}
	if err := card.Identity.Credential.Verify(); err != nil {
		return fmt.Errorf("%w: %v", ErrInvalidComlinkBinding, err)
	}
	if card.Identity.ComlinkNumber != card.Identity.Credential.Number {
		return fmt.Errorf("%w: comlink_number mismatch", ErrInvalidComlinkBinding)
	}
	if len(d.comlinkRoots) > 0 {
		if err := card.Identity.Credential.Admitted(d.comlinkRoots); err != nil {
			return fmt.Errorf("%w: comlink mother key not admitted", ErrInvalidComlinkBinding)
		}
	}
	sigBytes, err := base64.StdEncoding.Strict().DecodeString(comlinkSig)
	if err != nil {
		return fmt.Errorf("%w: invalid base64 comlink signature: %v", ErrInvalidComlinkBinding, err)
	}
	if len(sigBytes) != ed25519.SignatureSize {
		return fmt.Errorf("%w: invalid comlink signature length %d", ErrInvalidComlinkBinding, len(sigBytes))
	}
	if !ed25519.Verify(card.Identity.Credential.Owner.Signing, ComlinkBindingBytes(card), sigBytes) {
		return fmt.Errorf("%w: Ed25519 comlink binding signature failed", ErrInvalidComlinkBinding)
	}
	return nil
}

func (d *ModelDirectory) signedCardFromForumListing(sl forum.SignedListing) (SignedModelCard, error) {
	if err := d.trust.VerifySignedListing(sl); err != nil {
		return SignedModelCard{}, err
	}
	l := sl.Listing
	if rawCard, ok := l.Metadata[metaCardJSONKey]; ok {
		card, err := decodeStrictModelCardJSON(rawCard)
		if err != nil {
			return SignedModelCard{}, err
		}
		metaDigest, hasDig := l.Metadata[metaCardDigestKey]
		if !hasDig {
			return SignedModelCard{}, fmt.Errorf("%w: listing missing %s", ErrCardDigestMismatch, metaCardDigestKey)
		}
		gotDig := CardDigest(card)
		if subtle.ConstantTimeCompare([]byte(metaDigest), []byte(gotDig)) != 1 {
			return SignedModelCard{}, fmt.Errorf("%w: embedded card digest %s != signed %s", ErrCardDigestMismatch, gotDig, metaDigest)
		}
		return SignedModelCard{
			Card:             card,
			Listing:          sl,
			ComlinkSignature: l.Metadata[metaComlinkSigKey],
		}, nil
	}

	// Fallback path for minimal Forum listings carrying FailureDomain metadata keys directly.
	caps := make([]Capability, len(l.Capabilities))
	for i, c := range l.Capabilities {
		caps[i] = Capability(c)
	}
	extraMeta := make(map[string]string)
	for k, v := range l.Metadata {
		if strings.HasPrefix(k, "modeldir.") {
			continue
		}
		extraMeta[k] = v
	}
	if len(extraMeta) == 0 {
		extraMeta = nil
	}
	domain := FailureDomain{
		Provider:        firstNonEmpty(l.Metadata[metaProviderKey], l.Metadata["provider"]),
		ServiceEndpoint: firstNonEmpty(l.Metadata[metaEndpointKey], l.Metadata["service_endpoint"], l.Endpoint),
		ModelFamily:     firstNonEmpty(l.Metadata[metaFamilyKey], l.Metadata["model_family"]),
		HostCluster:     firstNonEmpty(l.Metadata[metaClusterKey], l.Metadata["host_cluster"]),
		Region:          firstNonEmpty(l.Metadata[metaRegionKey], l.Metadata["region"]),
		Wrapper:         firstNonEmpty(l.Metadata[metaWrapperKey], l.Metadata["wrapper"]),
	}.Normalize()

	card := ModelCard{
		Schema: ModelCardSchemaV1,
		Identity: ModelIdentity{
			ModelID:     l.PeerID,
			DisplayName: l.DisplayName,
			Domain:      domain,
		},
		IssuerID:       l.IssuerID,
		Revision:       l.Revision,
		IssuedAt:       l.IssuedAt.UTC(),
		ExpiresAt:      l.ExpiresAt.UTC(),
		Capabilities:   caps,
		CostUnits:      l.CostUnits,
		CostUnit:       l.CostUnit,
		Availability:   l.Availability,
		AvailableSlots: l.AvailableSlots,
		Metadata:       extraMeta,
	}
	return SignedModelCard{
		Card:             card,
		Listing:          sl,
		ComlinkSignature: l.Metadata[metaComlinkSigKey],
	}, nil
}

func (d *ModelDirectory) isValidAt(c ModelCard, now time.Time) bool {
	if c.IssuedAt.After(now.Add(d.maxClockSkew)) {
		return false
	}
	if !now.Before(c.ExpiresAt) {
		return false
	}
	return true
}

func (d *ModelDirectory) eligibleLocked(req ModelRequirement, now time.Time) []ModelEntry {
	minAvail := req.MinAvailability
	if minAvail == "" {
		minAvail = forum.AvailabilityBusy
	}
	minSlots := req.MinSlots
	if minSlots == 0 {
		minSlots = 1
	}

	reqCaps := normalizeCapabilities(req.Capabilities)
	allowIssuers := toSet(req.AllowedIssuers, false)
	incProviders := toSet(req.IncludeProviders, true)
	excProviders := toSet(req.ExcludeProviders, true)
	excFamilies := toSet(req.ExcludeFamilies, true)
	excModels := toSet(req.ExcludeModelIDs, false)

	var matches []ModelEntry
	for _, entry := range d.entries {
		if entry.Disabled {
			continue
		}
		c := entry.Card
		if !d.isValidAt(c, now) {
			continue
		}
		if err := c.Identity.Domain.ValidateForDiversity(); err != nil {
			continue
		}
		if c.Availability == forum.AvailabilityOffline || c.Availability.Rank() < minAvail.Rank() {
			continue
		}
		if c.AvailableSlots < minSlots {
			continue
		}
		if req.RequireComlinkIdentity && (c.Identity.Credential == nil || entry.Signed.ComlinkSignature == "") {
			continue
		}
		if !hasAllCapabilities(c, reqCaps) {
			continue
		}
		if req.MinContextTokens > 0 && c.ContextWindowTokens < req.MinContextTokens {
			continue
		}
		if req.MinMaxOutputTokens > 0 && c.MaxOutputTokens < req.MinMaxOutputTokens {
			continue
		}
		if req.MaxInputPerMillionUSD != nil {
			maxIn := *req.MaxInputPerMillionUSD
			if math.IsNaN(maxIn) || math.IsInf(maxIn, 0) || maxIn < 0 || c.Pricing.InputPerMillionUSD > maxIn {
				continue
			}
		}
		if req.MaxOutputPerMillionUSD != nil {
			maxOut := *req.MaxOutputPerMillionUSD
			if math.IsNaN(maxOut) || math.IsInf(maxOut, 0) || maxOut < 0 || c.Pricing.OutputPerMillionUSD > maxOut {
				continue
			}
		}
		if req.CostUnit != "" && c.CostUnit != req.CostUnit {
			continue
		}
		if req.MaxCostUnits != nil && c.CostUnits > *req.MaxCostUnits {
			continue
		}
		if allowIssuers != nil {
			if _, ok := allowIssuers[c.IssuerID]; !ok {
				continue
			}
		}
		dom := c.Identity.Domain.Normalize()
		if incProviders != nil {
			if _, ok := incProviders[dom.Provider]; !ok {
				continue
			}
		}
		if _, bad := excProviders[dom.Provider]; bad {
			continue
		}
		if _, bad := excFamilies[dom.ModelFamily]; bad {
			continue
		}
		if _, bad := excModels[c.Identity.ModelID]; bad {
			continue
		}
		matches = append(matches, entry.Clone())
	}

	slices.SortFunc(matches, compareEntries)
	return matches
}

func compareEntries(a, b ModelEntry) int {
	ca, cb := a.Card, b.Card
	if c := cmp.Compare(cb.Availability.Rank(), ca.Availability.Rank()); c != 0 {
		return c
	}
	if c := cmp.Compare(ca.CostUnits, cb.CostUnits); c != 0 {
		return c
	}
	if c := cmp.Compare(ca.CostUnit, cb.CostUnit); c != 0 {
		return c
	}
	if c := cmp.Compare(cb.AvailableSlots, ca.AvailableSlots); c != 0 {
		return c
	}
	if c := cmp.Compare(len(ca.Capabilities), len(cb.Capabilities)); c != 0 {
		return c
	}
	return cmp.Compare(ca.Identity.ModelID, cb.Identity.ModelID)
}

func validateRequirement(req ModelRequirement) error {
	if req.MinAvailability != "" && !req.MinAvailability.Valid() {
		return fmt.Errorf("%w: invalid min_availability %q", ErrInvalidModelCard, req.MinAvailability)
	}
	if req.MinContextTokens < 0 || req.MinMaxOutputTokens < 0 {
		return fmt.Errorf("%w: negative token requirement", ErrInvalidModelCard)
	}
	if req.MaxInputPerMillionUSD != nil {
		v := *req.MaxInputPerMillionUSD
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("%w: invalid max_input_per_million_usd %v", ErrInvalidModelCard, v)
		}
	}
	if req.MaxOutputPerMillionUSD != nil {
		v := *req.MaxOutputPerMillionUSD
		if math.IsNaN(v) || math.IsInf(v, 0) || v < 0 {
			return fmt.Errorf("%w: invalid max_output_per_million_usd %v", ErrInvalidModelCard, v)
		}
	}
	for i, c := range req.Capabilities {
		norm := c.Normalize()
		if !norm.Valid() {
			return fmt.Errorf("%w: capabilities[%d] %q", ErrInvalidCapability, i, c)
		}
	}
	return nil
}

func hasAllCapabilities(c ModelCard, req []Capability) bool {
	for _, r := range req {
		if !c.HasCapability(r) {
			return false
		}
	}
	return true
}

func toSet(vals []string, lower bool) map[string]struct{} {
	if len(vals) == 0 {
		return nil
	}
	out := make(map[string]struct{}, len(vals))
	for _, v := range vals {
		s := strings.TrimSpace(v)
		if lower {
			s = strings.ToLower(s)
		}
		if s != "" {
			out[s] = struct{}{}
		}
	}
	return out
}

func firstNonEmpty(vals ...string) string {
	for _, v := range vals {
		if strings.TrimSpace(v) != "" {
			return v
		}
	}
	return ""
}
