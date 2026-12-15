package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
)

const (
	// IntroductionSignDomain matches origin-comlink internal/introduction/profile.go byte-for-byte.
	IntroductionSignDomain = "comlink/introduction/v1"

	maxIntroductionNameRunes = 64
	maxIntroductionBioRunes  = 280
	maxIntroductionSession   = 256
	defaultPeerListLimit     = 50
	maxPeerListLimit         = 256
)

// IntroductionProfile mirrors origin-comlink internal/introduction.Profile.
// It holds public, self-described identity metadata (untrusted peer content, not authorization).
type IntroductionProfile struct {
	Name string `json:"name"`
	Bio  string `json:"bio"`
}

// Valid checks UTF-8 validity, rune bounds (name <= 64, bio <= 280), and rejects control/Cf characters.
func (p IntroductionProfile) Valid() bool {
	if !utf8.ValidString(p.Name) || !utf8.ValidString(p.Bio) ||
		utf8.RuneCountInString(p.Name) > maxIntroductionNameRunes ||
		utf8.RuneCountInString(p.Bio) > maxIntroductionBioRunes {
		return false
	}
	for _, s := range []string{p.Name, p.Bio} {
		for _, r := range s {
			if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
				return false
			}
		}
	}
	return true
}

// SignedIntroduction mirrors origin-comlink internal/introduction.Signed.
type SignedIntroduction struct {
	Profile   IntroductionProfile `json:"profile"`
	Session   string              `json:"session"`
	Signature []byte              `json:"signature"`
}

func (s SignedIntroduction) signingBytes(number string) []byte {
	raw, _ := json.Marshal(struct {
		Number  string              `json:"number"`
		Session string              `json:"session"`
		Profile IntroductionProfile `json:"profile"`
	}{number, s.Session, s.Profile})
	out := make([]byte, 0, len(IntroductionSignDomain)+1+len(raw))
	out = append(out, IntroductionSignDomain...)
	out = append(out, 0)
	out = append(out, raw...)
	return out
}

// SignIntroduction signs an IntroductionProfile using a Comlink circuit.Identity,
// matching origin-comlink internal/introduction.Sign byte-for-byte.
func SignIntroduction(owner circuit.Identity, number, session string, p IntroductionProfile) (*SignedIntroduction, error) {
	if _, err := owner.Public(); err != nil {
		return nil, err
	}
	return SignIntroductionWithKey(owner.Signing, number, session, p)
}

// SignIntroductionWithKey signs an IntroductionProfile using a raw Ed25519 private key.
func SignIntroductionWithKey(priv ed25519.PrivateKey, number, session string, p IntroductionProfile) (*SignedIntroduction, error) {
	if !p.Valid() || session == "" || len(session) > maxIntroductionSession {
		return nil, errors.New("comlinkbridge: invalid public introduction")
	}
	if len(priv) != ed25519.PrivateKeySize {
		return nil, errors.New("comlinkbridge: invalid Ed25519 signing key")
	}
	if !numberBase36Regex.MatchString(number) {
		return nil, errors.New("comlinkbridge: invalid 128-char Comlink number")
	}
	s := &SignedIntroduction{
		Profile: p,
		Session: session,
	}
	s.Signature = ed25519.Sign(priv, s.signingBytes(number))
	return s, nil
}

// Verify verifies s against a Comlink circuit.Credential (matching origin-comlink introduction.Signed.Verify).
func (s SignedIntroduction) Verify(c circuit.Credential) bool {
	if c.Owner.Validate() != nil {
		return false
	}
	return s.VerifyWithPublicKey(ed25519.PublicKey(c.Owner.Signing), c.Number)
}

// VerifyWithPublicKey verifies s against an explicit 32-byte Ed25519 owner public key and Comlink number.
func (s SignedIntroduction) VerifyWithPublicKey(ownerPub ed25519.PublicKey, number string) bool {
	if len(ownerPub) != ed25519.PublicKeySize || !numberBase36Regex.MatchString(number) {
		return false
	}
	if !s.Profile.Valid() || s.Session == "" || len(s.Session) > maxIntroductionSession {
		return false
	}
	if len(s.Signature) != ed25519.SignatureSize {
		return false
	}
	return ed25519.Verify(ownerPub, s.signingBytes(number), s.Signature)
}

// WhoisResult captures the decoded, verified result of a Comlink handset whois RPC.
type WhoisResult struct {
	Number                    string               `json:"number"`
	Online                    bool                 `json:"online"`
	Credential                *circuit.Credential  `json:"credential,omitempty"`
	Introduction              *IntroductionProfile `json:"introduction,omitempty"`
	SignedIntroduction        *SignedIntroduction  `json:"signed_introduction,omitempty"`
	IntroductionSelfDescribed bool                 `json:"introduction_self_described,omitempty"`
	IntroductionVerified      bool                 `json:"introduction_verified,omitempty"`
}

// ParseWhoisResult parses and fail-closed verifies a Comlink whois JSON response.
// Supports both handset-verified shape (introduction: {name, bio} + credential) and
// raw signed shape (introduction/signed_introduction: {profile, session, signature} + credential),
// as well as legacy minimal {"online": bool} mocks.
func ParseWhoisResult(expectedNumber string, raw json.RawMessage) (WhoisResult, error) {
	var wire struct {
		Online                    bool                `json:"online"`
		Credential                *circuit.Credential `json:"credential,omitempty"`
		Introduction              json.RawMessage     `json:"introduction,omitempty"`
		SignedIntroduction        *SignedIntroduction `json:"signed_introduction,omitempty"`
		IntroductionSelfDescribed bool                `json:"introduction_self_described,omitempty"`
	}
	if err := json.Unmarshal(raw, &wire); err != nil {
		return WhoisResult{}, fmt.Errorf("comlinkbridge: decode whois: %w", err)
	}
	res := WhoisResult{
		Number:                    strings.TrimSpace(expectedNumber),
		Online:                    wire.Online,
		IntroductionSelfDescribed: wire.IntroductionSelfDescribed,
	}
	if wire.Credential != nil {
		cred := *wire.Credential
		hasCredFields := cred.Number != "" || len(cred.Owner.Signing) > 0 || len(cred.Mother) > 0 || len(cred.Signature) > 0
		if hasCredFields {
			if res.Number != "" && cred.Number != "" && cred.Number != res.Number {
				return WhoisResult{}, errors.New("comlinkbridge: whois credential number mismatch")
			}
			if res.Number == "" {
				res.Number = cred.Number
			}
			if len(cred.Mother) > 0 || len(cred.Signature) > 0 {
				if err := cred.Verify(); err != nil {
					return WhoisResult{}, fmt.Errorf("comlinkbridge: whois credential signature invalid: %w", err)
				}
			} else if err := cred.Owner.Validate(); err != nil {
				return WhoisResult{}, fmt.Errorf("comlinkbridge: whois credential owner invalid: %w", err)
			}
			res.Credential = &cred
		}
	}

	// Explicit signed_introduction field (always fail-closed Ed25519 verified against credential).
	if wire.SignedIntroduction != nil {
		if res.Credential == nil {
			return WhoisResult{}, errors.New("comlinkbridge: signed introduction missing peer credential")
		}
		if !wire.SignedIntroduction.Verify(*res.Credential) {
			return WhoisResult{}, errors.New("comlinkbridge: signed introduction Ed25519 signature invalid")
		}
		signedCopy := *wire.SignedIntroduction
		signedCopy.Signature = bytes.Clone(wire.SignedIntroduction.Signature)
		profCopy := signedCopy.Profile
		res.SignedIntroduction = &signedCopy
		res.Introduction = &profCopy
		res.IntroductionVerified = true
		res.IntroductionSelfDescribed = true
		return res, nil
	}

	trimmedIntro := bytes.TrimSpace(wire.Introduction)
	if len(trimmedIntro) == 0 || bytes.Equal(trimmedIntro, []byte("null")) {
		return res, nil
	}

	// Distinguish SignedIntroduction ({profile, session, signature}) from handset-verified IntroductionProfile ({name, bio}).
	var probe struct {
		Profile   json.RawMessage `json:"profile"`
		Session   string          `json:"session"`
		Signature []byte          `json:"signature"`
	}
	if json.Unmarshal(trimmedIntro, &probe) == nil && (len(probe.Profile) > 0 || probe.Session != "" || len(probe.Signature) > 0) {
		var signed SignedIntroduction
		if err := json.Unmarshal(trimmedIntro, &signed); err != nil {
			return WhoisResult{}, fmt.Errorf("comlinkbridge: decode signed introduction: %w", err)
		}
		if res.Credential == nil {
			return WhoisResult{}, errors.New("comlinkbridge: signed introduction missing peer credential")
		}
		if !signed.Verify(*res.Credential) {
			return WhoisResult{}, errors.New("comlinkbridge: signed introduction Ed25519 signature invalid")
		}
		profCopy := signed.Profile
		res.SignedIntroduction = &signed
		res.Introduction = &profCopy
		res.IntroductionVerified = true
		res.IntroductionSelfDescribed = true
		return res, nil
	}

	var prof IntroductionProfile
	if err := json.Unmarshal(trimmedIntro, &prof); err != nil {
		return WhoisResult{}, fmt.Errorf("comlinkbridge: decode introduction profile: %w", err)
	}
	if !prof.Valid() {
		return WhoisResult{}, errors.New("comlinkbridge: invalid introduction profile in whois")
	}
	res.Introduction = &prof
	res.IntroductionSelfDescribed = true
	// Handset MCP whois already verifies Mother-signed credential + Ed25519 introduction signature
	// before projecting introduction: {name, bio}; require valid credential to mark verified.
	if res.Credential != nil && res.Credential.Owner.Validate() == nil {
		res.IntroductionVerified = true
	}
	return res, nil
}

// ParseProfileTags extracts advisory normalized tags from an introduction.Profile bio
// (e.g. "role=verifier_farm;tags=gpu,go;models=gemini-pro" or "#gpu").
// Strictly advisory metadata; never trusted for authorization.
func ParseProfileTags(bio string) []string {
	bio = strings.TrimSpace(bio)
	if bio == "" {
		return nil
	}
	seen := make(map[string]struct{})
	addTag := func(raw string) {
		t := strings.ToLower(strings.TrimSpace(strings.TrimPrefix(raw, "#")))
		if t == "" || len(t) > 48 || len(seen) >= 16 {
			return
		}
		for _, r := range t {
			if unicode.IsSpace(r) || unicode.IsControl(r) || unicode.Is(unicode.Cf, r) {
				return
			}
		}
		seen[t] = struct{}{}
	}
	for _, seg := range strings.FieldsFunc(bio, func(r rune) bool {
		return r == ';' || r == '|' || r == '\n'
	}) {
		seg = strings.TrimSpace(seg)
		if seg == "" {
			continue
		}
		if k, v, ok := strings.Cut(seg, "="); ok {
			k = strings.ToLower(strings.TrimSpace(k))
			v = strings.TrimSpace(v)
			if k == "tags" || k == "tag" || k == "caps" || k == "capabilities" {
				for _, item := range strings.Split(v, ",") {
					addTag(item)
				}
			} else if k == "role" || k == "region" || k == "tier" {
				if v != "" {
					addTag(k + ":" + v)
				}
			}
			continue
		}
		for _, tok := range strings.Fields(seg) {
			if strings.HasPrefix(tok, "#") && len(tok) > 1 {
				addTag(tok)
			}
		}
	}
	if len(seen) == 0 {
		return nil
	}
	out := make([]string, 0, len(seen))
	for k := range seen {
		out = append(out, k)
	}
	sort.Strings(out)
	return out
}

type peerProfileRecord struct {
	PeerNumber    string
	Profile       IntroductionProfile
	Signed        *SignedIntroduction
	OwnerPubKey   []byte
	Online        bool
	Verified      bool
	SelfDescribed bool
	UpdatedAt     time.Time
	Source        string // "whois" | "signed_record"
}

// PeerProfileSnapshot is a point-in-time read-only copy of a peer's directory profile.
type PeerProfileSnapshot struct {
	PeerNumber    string              `json:"peer_number"`
	Profile       IntroductionProfile `json:"profile"`
	OwnerPubKey   []byte              `json:"owner_pub_key,omitempty"`
	Online        bool                `json:"online"`
	Verified      bool                `json:"verified"`
	SelfDescribed bool                `json:"self_described"`
	UpdatedAt     time.Time           `json:"updated_at"`
	Tags          []string            `json:"tags,omitempty"`
	Source        string              `json:"source,omitempty"`
}

func clonePeerProfileSnapshot(rec *peerProfileRecord) PeerProfileSnapshot {
	if rec == nil {
		return PeerProfileSnapshot{}
	}
	return PeerProfileSnapshot{
		PeerNumber:    rec.PeerNumber,
		Profile:       rec.Profile,
		OwnerPubKey:   bytes.Clone(rec.OwnerPubKey),
		Online:        rec.Online,
		Verified:      rec.Verified,
		SelfDescribed: rec.SelfDescribed,
		UpdatedAt:     rec.UpdatedAt,
		Tags:          ParseProfileTags(rec.Profile.Bio),
		Source:        rec.Source,
	}
}

// UpsertVerifiedPeerProfile verifies a Mother-signed credential and Ed25519 SignedIntroduction
// fail-closed and stores the verified profile in FederationBridge's live peer capability directory.
func (f *PeerSessions) UpsertVerifiedPeerProfile(peerNumber string, cred circuit.Credential, signed SignedIntroduction) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if !numberBase36Regex.MatchString(peerNumber) {
		return errors.New("comlinkbridge: invalid peer number")
	}
	if cred.Number != peerNumber {
		return errors.New("comlinkbridge: credential number mismatch")
	}
	if len(cred.Mother) > 0 || len(cred.Signature) > 0 {
		if err := cred.Verify(); err != nil {
			return fmt.Errorf("comlinkbridge: invalid peer credential: %w", err)
		}
	} else if err := cred.Owner.Validate(); err != nil {
		return fmt.Errorf("comlinkbridge: invalid peer owner key: %w", err)
	}
	if !signed.Verify(cred) {
		return errors.New("comlinkbridge: signed introduction Ed25519 verification failed")
	}
	return f.storePeerProfileRecord(peerNumber, &peerProfileRecord{
		PeerNumber:    peerNumber,
		Profile:       signed.Profile,
		Signed:        &SignedIntroduction{Profile: signed.Profile, Session: signed.Session, Signature: bytes.Clone(signed.Signature)},
		OwnerPubKey:   bytes.Clone(cred.Owner.Signing),
		Online:        true,
		Verified:      true,
		SelfDescribed: true,
		UpdatedAt:     time.Now().UTC(),
		Source:        "signed_record",
	})
}

// UpsertPeerProfileWithKey verifies a SignedIntroduction against an explicit 32-byte Ed25519
// owner public key fail-closed and updates the live peer capability directory.
func (f *PeerSessions) UpsertPeerProfileWithKey(peerNumber string, ownerPub ed25519.PublicKey, signed SignedIntroduction) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if !signed.VerifyWithPublicKey(ownerPub, peerNumber) {
		return errors.New("comlinkbridge: signed introduction Ed25519 verification failed")
	}
	return f.storePeerProfileRecord(peerNumber, &peerProfileRecord{
		PeerNumber:    peerNumber,
		Profile:       signed.Profile,
		Signed:        &SignedIntroduction{Profile: signed.Profile, Session: signed.Session, Signature: bytes.Clone(signed.Signature)},
		OwnerPubKey:   bytes.Clone(ownerPub),
		Online:        true,
		Verified:      true,
		SelfDescribed: true,
		UpdatedAt:     time.Now().UTC(),
		Source:        "signed_record",
	})
}

// UpsertWhoisResult records a verified WhoisResult into the live peer capability directory.
func (f *PeerSessions) UpsertWhoisResult(res WhoisResult) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	peerNumber := strings.TrimSpace(res.Number)
	if !numberBase36Regex.MatchString(peerNumber) {
		return errors.New("comlinkbridge: invalid peer number in whois result")
	}
	var prof IntroductionProfile
	if res.Introduction != nil {
		if !res.Introduction.Valid() {
			return errors.New("comlinkbridge: invalid introduction profile")
		}
		prof = *res.Introduction
	}
	var ownerKey []byte
	if res.Credential != nil {
		ownerKey = bytes.Clone(res.Credential.Owner.Signing)
	}
	var signedCopy *SignedIntroduction
	if res.SignedIntroduction != nil {
		sc := *res.SignedIntroduction
		sc.Signature = bytes.Clone(res.SignedIntroduction.Signature)
		signedCopy = &sc
	}
	return f.storePeerProfileRecord(peerNumber, &peerProfileRecord{
		PeerNumber:    peerNumber,
		Profile:       prof,
		Signed:        signedCopy,
		OwnerPubKey:   ownerKey,
		Online:        res.Online,
		Verified:      res.IntroductionVerified,
		SelfDescribed: res.IntroductionSelfDescribed || res.Introduction != nil,
		UpdatedAt:     time.Now().UTC(),
		Source:        "whois",
	})
}

func (f *PeerSessions) storePeerProfileRecord(peerNumber string, rec *peerProfileRecord) error {
	f.mu.lockInternal()
	if f.peerProfiles == nil {
		f.peerProfiles = make(map[string]*peerProfileRecord)
	}
	// Preserve existing verified profile fields when an offline whois returns no introduction.
	if prev := f.peerProfiles[peerNumber]; prev != nil && rec.Profile.Name == "" && rec.Profile.Bio == "" && !rec.Verified && prev.Verified {
		merged := *prev
		merged.Online = rec.Online
		merged.UpdatedAt = rec.UpdatedAt
		f.peerProfiles[peerNumber] = &merged
	} else {
		f.peerProfiles[peerNumber] = rec
	}
	cb := f.hooks.OnPeerProfile
	snap := clonePeerProfileSnapshot(f.peerProfiles[peerNumber])
	f.publishPeerDirSnapshotLocked()
	f.mu.unlockInternal()
	if cb != nil && (snap.Profile.Name != "" || snap.Profile.Bio != "") {
		cb(context.Background(), peerNumber, snap.Profile, snap.Verified)
	}
	return nil
}

// peerDirCircuitEntry is an immutable, pre-cloned directory + routing view for one peer.
// Stored inside peerDirectorySnapshot and published via atomic.Pointer for lock-free reads.
type peerDirCircuitEntry struct {
	peerNumber          string
	peerShortID         string
	hasCircuit          bool
	hasProfile          bool
	peerPubID           string
	state               CircuitState
	online              bool
	protoVersion        int
	helloVerified       bool
	inbound             bool
	callID              string
	dualLanePeer        bool
	dualLaneActive      bool
	bulkCallID          string
	dataLaneCount       int
	streamCount         int
	queuedCount         int
	allowedParent       bool
	allowedWorker       bool
	workspacePeer       bool
	allowedOutbound     bool
	acceptsSelfKnown    bool
	acceptsSelf         bool
	supportsAgreementV3 bool
	baseCapacity        HostCapacity
	reservations        []virtualSlotReservation
	profile             PeerProfileSnapshot

	// Pre-scored baseline for default zero-filter queries (valid when no reservations apply
	// and baseCapacity.UpdatedAt is within query MaxStaleness).
	defaultScored   bool
	defaultEligible bool
	defaultReason   string
	defaultScore    int64
}

// peerDirectorySnapshot is an immutable snapshot of FederationBridge peer directory and
// host routing metadata, read lock-free via atomic.Pointer without contending on f.mu.
type peerDirectorySnapshot struct {
	muGen         uint64
	closed        bool
	selfNumber    string
	hostLabel     string
	dualLane      bool
	maxCalls      int
	localCapFn    func() HostCapacity
	client        *Client
	entries       []peerDirCircuitEntry
	profilesByID  map[string]PeerProfileSnapshot
	onlineWSPeers int
}

func clonePeerProfileValue(p PeerProfileSnapshot) PeerProfileSnapshot {
	p.OwnerPubKey = bytes.Clone(p.OwnerPubKey)
	p.Tags = slices.Clone(p.Tags)
	return p
}

func effectiveCapacityForEntry(ent *peerDirCircuitEntry, now time.Time) HostCapacity {
	capInfo := ent.baseCapacity
	if ent.acceptsSelfKnown {
		capInfo.AcceptsSelf = ent.acceptsSelf
	}
	if len(ent.reservations) == 0 {
		return capInfo
	}
	if now.IsZero() {
		now = time.Now().UTC()
	}
	activeReserved := 0
	for _, res := range ent.reservations {
		if !now.Before(res.ExpiresAt) {
			continue
		}
		if virtualSlotRetiredByCapacity(res, capInfo.UpdatedAt) {
			continue
		}
		activeReserved++
	}
	if activeReserved > 0 {
		if capInfo.FreeSlots > activeReserved {
			capInfo.FreeSlots -= activeReserved
		} else {
			capInfo.FreeSlots = 0
		}
		capInfo.ActiveWorkers += activeReserved
	}
	return capInfo
}

func (f *PeerSessions) buildPeerDirSnapshotLocked(muGen uint64) *peerDirectorySnapshot {
	snap := &peerDirectorySnapshot{
		muGen:      muGen,
		closed:     f.closed,
		selfNumber: f.selfNumber,
		hostLabel:  f.hostLabel,
		dualLane:   f.isDualLaneEnabledLocked(),
		maxCalls:   f.maxCalls,
		localCapFn: f.localCapacityFn,
		client:     f.client,
	}
	if len(f.peerProfiles) > 0 {
		snap.profilesByID = make(map[string]PeerProfileSnapshot, len(f.peerProfiles))
		for pn, rec := range f.peerProfiles {
			if rec != nil {
				snap.profilesByID[pn] = clonePeerProfileSnapshot(rec)
			}
		}
	}
	if f.closed {
		return snap
	}

	seenPeers := make(map[string]struct{}, len(f.circuits)+len(f.peerProfiles)+len(f.allowedParents)+len(f.allowedWorkers)+len(f.workspacePeers))
	for p := range f.circuits {
		seenPeers[p] = struct{}{}
	}
	for p := range f.peerProfiles {
		seenPeers[p] = struct{}{}
	}
	for p := range f.allowedParents {
		seenPeers[p] = struct{}{}
	}
	for p := range f.allowedWorkers {
		seenPeers[p] = struct{}{}
	}
	for p := range f.workspacePeers {
		seenPeers[p] = struct{}{}
	}

	peerNums := make([]string, 0, len(seenPeers))
	for p := range seenPeers {
		if f.selfNumber != "" && p == f.selfNumber {
			continue
		}
		peerNums = append(peerNums, p)
	}
	sort.Strings(peerNums)

	now := time.Now().UTC()
	entries := make([]peerDirCircuitEntry, 0, len(peerNums))
	for _, peerNum := range peerNums {
		c := f.circuits[peerNum]
		prof, hasProf := snap.profilesByID[peerNum]
		_, allowedParent := f.allowedParents[peerNum]
		_, allowedWorker := f.allowedWorkers[peerNum]
		isWS := f.isWorkspacePeerLocked(peerNum)

		ent := peerDirCircuitEntry{
			peerNumber:    peerNum,
			peerShortID:   peerShortID(peerNum),
			hasCircuit:    c != nil,
			hasProfile:    hasProf,
			allowedParent: allowedParent,
			allowedWorker: allowedWorker,
			workspacePeer: isWS,
			profile:       prof,
		}
		if c != nil {
			ent.peerPubID = c.peerPubID
			ent.state = c.state
			ent.online = c.state == CircuitOnline
			ent.protoVersion = c.protoVersion
			ent.helloVerified = c.helloVerified
			ent.inbound = c.inbound
			ent.callID = c.callID
			ent.dualLanePeer = c.peerDualLane
			ent.dualLaneActive = c.bulkCallID != "" && c.state == CircuitOnline
			ent.bulkCallID = c.bulkCallID
			for _, dl := range c.dataLanes {
				if dl != nil && dl.answered && dl.confirmed {
					ent.dataLaneCount++
				}
			}
			ent.streamCount = len(c.streams)
			ent.queuedCount = len(c.queuedOutbound)
			ent.allowedOutbound = f.isPeerAllowedForOutboundLocked(peerNum, c)
			ent.acceptsSelfKnown = c.peerAcceptsSelfKnown
			ent.acceptsSelf = c.peerAcceptsSelf
			ent.supportsAgreementV3 = c.capacity.AgreementProtocol == ComlinkAgreementV3 || c.peerAgreementProtocol == ComlinkAgreementV3
			ent.baseCapacity = cloneHostCapacity(c.capacity)
			if len(c.peerCapabilities) > 0 {
				ent.baseCapacity.Capabilities = mergeCapabilities(ent.baseCapacity.Capabilities, c.peerCapabilities)
			}
			if resMap := f.slotReservations[peerNum]; len(resMap) > 0 {
				resList := make([]virtualSlotReservation, 0, len(resMap))
				for _, res := range resMap {
					if virtualSlotRetiredByCapacity(res, ent.baseCapacity.UpdatedAt) {
						continue
					}
					resList = append(resList, res)
				}
				ent.reservations = resList
			}
			if isWS && c.state == CircuitOnline && (c.protoVersion == ComlinkProtoV2 || c.protoVersion == ComlinkProtoV3) && c.helloVerified && c.callID != "" {
				snap.onlineWSPeers++
			}
		} else {
			ent.state = CircuitState("directory")
			if hasProf {
				ent.online = prof.Online
			}
		}

		// Pre-score entry for default zero-filter ListFederationPeers fast path.
		if len(ent.reservations) == 0 {
			elig, reason, sc := evaluateEntryEligibility(&ent, 0, 90*time.Second, "", "", "", false, now)
			ent.defaultScored = true
			ent.defaultEligible = elig
			ent.defaultReason = reason
			ent.defaultScore = sc
		}
		entries = append(entries, ent)
	}
	snap.entries = entries
	return snap
}

func (f *PeerSessions) publishPeerDirSnapshotLocked() {
	if f == nil {
		return
	}
	snap := f.buildPeerDirSnapshotLocked(f.mu.gen.Load())
	f.peerDirSnap.Store(snap)
	f.mu.publishedInHold = true
}

func (f *PeerSessions) loadPeerDirSnapshot() *peerDirectorySnapshot {
	if f == nil {
		return nil
	}
	snap := f.peerDirSnap.Load()
	curGen := f.mu.gen.Load()
	if snap != nil && snap.muGen == curGen {
		return snap
	}
	f.mu.lockInternal()
	gen := f.mu.gen.Load()
	if cur := f.peerDirSnap.Load(); cur != nil && cur.muGen == gen {
		f.mu.unlockInternal()
		return cur
	}
	built := f.buildPeerDirSnapshotLocked(gen)
	f.peerDirSnap.Store(built)
	f.mu.unlockInternal()
	return built
}

// PeerProfile returns a snapshot of peerNumber's cached introduction.Profile directory entry.
func (f *PeerSessions) PeerProfile(peerNumber string) (PeerProfileSnapshot, bool) {
	if f == nil {
		return PeerProfileSnapshot{}, false
	}
	snap := f.loadPeerDirSnapshot()
	if snap == nil || len(snap.profilesByID) == 0 {
		return PeerProfileSnapshot{}, false
	}
	rec, ok := snap.profilesByID[strings.TrimSpace(peerNumber)]
	if !ok {
		return PeerProfileSnapshot{}, false
	}
	return clonePeerProfileValue(rec), true
}

// PublishLocalProfile publishes this host's public introduction.Profile via update_profile.
func (f *PeerSessions) PublishLocalProfile(ctx context.Context, profile IntroductionProfile) (IntroductionProfile, error) {
	if f == nil {
		return IntroductionProfile{}, errors.New("comlinkbridge: federation bridge unavailable")
	}
	snap := f.loadPeerDirSnapshot()
	var cl *Client
	if snap != nil {
		cl = snap.client
	}
	if cl == nil {
		return IntroductionProfile{}, errors.New("comlinkbridge: handset client unavailable")
	}
	return cl.UpdateProfile(ctx, profile)
}

// RefreshPeerProfile queries whois for peerNumber, verifies any returned credential and
// signed introduction fail-closed, and updates FederationBridge's peer capability directory.
func (f *PeerSessions) RefreshPeerProfile(ctx context.Context, peerNumber string) (WhoisResult, error) {
	if f == nil {
		return WhoisResult{}, errors.New("comlinkbridge: federation bridge unavailable")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if !numberBase36Regex.MatchString(peerNumber) {
		return WhoisResult{}, errors.New("comlinkbridge: invalid peer number")
	}
	snap := f.loadPeerDirSnapshot()
	var cl *Client
	if snap != nil {
		cl = snap.client
	}
	if cl == nil {
		return WhoisResult{}, errors.New("comlinkbridge: handset client unavailable")
	}
	res, err := cl.WhoisProfile(ctx, peerNumber)
	if err != nil {
		return WhoisResult{}, err
	}
	_ = f.UpsertWhoisResult(res)
	return res, nil
}

// FederationStatus implements swarm.FederationBridgeStatus.
func (f *PeerSessions) FederationStatus() swarm.FederationStatusSnapshot {
	if f == nil {
		return swarm.FederationStatusSnapshot{Configured: false}
	}
	snap := f.loadPeerDirSnapshot()
	if snap == nil {
		return swarm.FederationStatusSnapshot{Configured: false}
	}
	cl := snap.client
	selfNum := snap.selfNumber
	hostLabel := snap.hostLabel
	dualLane := snap.dualLane
	maxCalls := snap.maxCalls
	if selfNum == "" && cl != nil {
		selfNum = cl.SelfNumber()
	}
	if maxCalls <= 0 {
		maxCalls = DefaultMaxCalls
	}
	return swarm.FederationStatusSnapshot{
		Configured:         true,
		SelfNumber:         selfNum,
		HostLabel:          hostLabel,
		DualLaneEnabled:    dualLane,
		OutcomesNegotiated: cl != nil && cl.SupportsOutcomes(),
		MaxCalls:           maxCalls,
	}
}

func peerShortID(peerNum string) string {
	if len(peerNum) <= 16 {
		return peerNum
	}
	return peerNum[:16]
}

// ListFederationPeersForSwarm implements swarm.FederationPeerDirectory, returning a
// ranked live view combining HostCapacity, signed introduction.Profile records,
// circuit verification status, and DualLane bulk-lane status.
func (f *PeerSessions) ListFederationPeersForSwarm(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return f.ListFederationPeers(ctx, req)
}

// ListFederationPeers returns a deterministically ranked list of Comlink federation peers.
func (f *PeerSessions) ListFederationPeers(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	if f == nil {
		return []swarm.FederationPeerInfo{}, nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if req.RefreshProfiles {
		f.refreshKnownPeerProfiles(ctx)
	}

	maxStale := req.MaxStaleness
	if maxStale <= 0 {
		maxStale = 90 * time.Second
	}
	minFree := req.MinFreeSlots
	if minFree < 0 {
		minFree = 0
	}
	limit := req.Limit
	if limit <= 0 {
		limit = defaultPeerListLimit
	}
	if limit > maxPeerListLimit {
		limit = maxPeerListLimit
	}
	targetFamily := strings.ToLower(strings.TrimSpace(req.TargetFamily))
	targetBucket := strings.TrimSpace(req.TargetBucket)
	prefRole := strings.ToLower(strings.TrimSpace(req.PreferredRole))
	now := time.Now()
	snap := f.loadPeerDirSnapshot()
	if snap == nil || snap.closed {
		return []swarm.FederationPeerInfo{}, nil
	}

	usePreScored := minFree == 0 && targetFamily == "" && targetBucket == "" && prefRole == "" && !req.RequireGitRef &&
		strings.TrimSpace(req.PreferredHostKind) == "" &&
		strings.TrimSpace(req.RequiredHostKind) == "" &&
		len(req.RequiredCapabilities) == 0
	var scoreProfile TaskProfile
	var scoreCfg scoreHostConfig
	if !usePreScored {
		scoreProfile = TaskProfile{
			PlacementPolicy:      PlacementPolicyMeshOnly,
			PreferredRole:        prefRole,
			PreferredHostKind:    req.PreferredHostKind,
			RequiredHostKind:     req.RequiredHostKind,
			RequiredCapabilities: req.RequiredCapabilities,
			ModelFamily:          targetFamily,
			ModelBucket:          targetBucket,
			RequireGitRef:        req.RequireGitRef,
			MinFreeSlots:         minFree,
			MaxStaleness:         maxStale,
			Now:                  now,
		}
		scoreCfg = prepareScoreHostConfig(&scoreProfile)
	}

	initCap := len(snap.entries)
	if limit < initCap {
		initCap = limit
	}
	out := make([]swarm.FederationPeerInfo, 0, initCap)
	for i := range snap.entries {
		ent := &snap.entries[i]
		if !req.IncludeOffline && !ent.hasCircuit && !ent.hasProfile {
			continue
		}

		// Filter BEFORE populating/cloning any struct fields or scoring.
		online := ent.online
		if !ent.hasCircuit && ent.hasProfile {
			online = ent.profile.Online
		}
		if req.RequireOnline && !online {
			continue
		}
		if !req.IncludeOffline && !online && ent.hasCircuit && ent.state == CircuitClosed {
			continue
		}
		if !req.IncludeOffline && !ent.hasCircuit && !online {
			continue
		}
		if req.RequireVerifiedProfile && (!ent.hasProfile || !ent.profile.Verified) {
			continue
		}

		var capInfo HostCapacity
		if ent.hasCircuit {
			if req.RequireGitRef && !(ent.baseCapacity.SupportsGitRefRemote && isPeerGitRefHealthyAt(ent.peerNumber, now)) {
				continue
			}
			capInfo = effectiveCapacityForEntry(ent, now)
			if minFree > 0 && capInfo.FreeSlots < minFree {
				continue
			}
		} else {
			if req.RequireGitRef || minFree > 0 {
				continue
			}
		}

		info := swarm.FederationPeerInfo{
			PeerNumber:    ent.peerNumber,
			PeerShortID:   ent.peerShortID,
			AllowedParent: ent.allowedParent,
			WorkspacePeer: ent.workspacePeer,
			DualLaneLocal: snap.dualLane,
		}
		if ent.hasCircuit {
			info.PeerPubID = ent.peerPubID
			info.State = string(ent.state)
			info.Online = ent.online
			info.ProtoVersion = ent.protoVersion
			info.HelloVerified = ent.helloVerified
			info.Inbound = ent.inbound
			info.CallID = ent.callID
			info.DualLanePeer = ent.dualLanePeer
			info.DualLaneActive = ent.dualLaneActive
			info.BulkCallID = ent.bulkCallID
			info.DataLaneCount = ent.dataLaneCount
			info.StreamCount = ent.streamCount
			info.QueuedCount = ent.queuedCount
			info.MaxLocalWorkers = capInfo.MaxLocalWorkers
			info.ActiveWorkers = capInfo.ActiveWorkers
			info.ActiveSwarms = capInfo.ActiveSwarms
			info.FreeSlots = capInfo.FreeSlots
			info.RoleHint = capInfo.RoleHint
			// Share immutable read-only slices/maps directly from the atomic peerDirectorySnapshot
			// (already deep-cloned on snapshot publication; callers treat returned info as read-only).
			info.HostKinds = capInfo.HostKinds
			info.Models = capInfo.Models
			info.FamilyQuotaPct = capInfo.FamilyQuotaPct
			info.BucketQuotaPct = capInfo.BucketQuotaPct
			info.SupportsGitRefRemote = capInfo.SupportsGitRefRemote && isPeerGitRefHealthyAt(ent.peerNumber, now)
			info.WakeP95Ms = capInfo.WakeP95Ms
			info.RTTMs = capInfo.RTTMs
			info.CapacityUpdatedAt = capInfo.UpdatedAt
			acceptsSelf := capInfo.AcceptsSelf
			if ent.acceptsSelfKnown {
				acceptsSelf = ent.acceptsSelf
			}
			info.HostLabel = strings.TrimSpace(capInfo.HostLabel)
			info.AcceptsSelf = acceptsSelf
			info.DualLaneReady = capInfo.DualLaneReady || ent.dualLanePeer || ent.dualLaneActive
			info.CPUCores = capInfo.CPUCores
			info.Load1mMilli = capInfo.Load1mMilli
			info.CPUIdlePct = capInfo.CPUIdlePct
			info.CPUPressureSomeAvg10Milli = capInfo.CPUPressureSomeAvg10Milli
			info.MemTotalBytes = capInfo.MemTotalBytes
			info.MemAvailBytes = capInfo.MemAvailBytes
			info.SwapUsedBytes = capInfo.SwapUsedBytes
			info.DiskFreeBytes = capInfo.DiskFreeBytes
			info.InboundActive = capInfo.InboundActive
			info.InboundMax = capInfo.InboundMax
			if len(capInfo.WarmRepoFingerprints) > 0 {
				info.WarmRepoFingerprints = slices.Clone(capInfo.WarmRepoFingerprints)
			}
			info.GoCacheWarm = capInfo.GoCacheWarm
			if len(capInfo.AvailableTools) > 0 {
				info.AvailableTools = slices.Clone(capInfo.AvailableTools)
			}
		} else {
			info.State = "directory"
			info.Online = online
		}

		if ent.hasProfile {
			info.ProfileName = ent.profile.Profile.Name
			info.ProfileBio = ent.profile.Profile.Bio
			info.ProfileVerified = ent.profile.Verified
			info.ProfileSelfDescribed = ent.profile.SelfDescribed
			info.ProfileUpdatedAt = ent.profile.UpdatedAt
			info.ProfileTags = ent.profile.Tags
			if info.HostLabel == "" {
				info.HostLabel = strings.TrimSpace(info.ProfileName)
			}
		}

		// Evaluate routing eligibility & score aligned with SelectBestRemotePeer / ScoreHost.
		// Reuse pre-scored values on standard default queries when staleness matches.
		var eligible bool
		var reason string
		var score int64
		if usePreScored && ent.defaultScored && len(ent.reservations) == 0 &&
			(!ent.hasCircuit || !ent.defaultEligible || (!capInfo.UpdatedAt.IsZero() && now.Sub(capInfo.UpdatedAt) <= maxStale)) &&
			(!ent.hasCircuit || ent.defaultEligible || ent.defaultReason != "stale_capacity" || capInfo.UpdatedAt.IsZero() || now.Sub(capInfo.UpdatedAt) > maxStale) {
			eligible, reason, score = ent.defaultEligible, ent.defaultReason, ent.defaultScore
		} else if !usePreScored {
			eligible, reason, score = evaluateEntryEligibilityWithConfig(ent, capInfo, &scoreCfg, &scoreProfile)
		} else {
			eligible, reason, score = evaluateEntryEligibility(ent, minFree, maxStale, targetFamily, targetBucket, prefRole, req.RequireGitRef, now)
		}
		info.Eligible = eligible
		info.IneligibleReason = reason
		info.Score = score

		out = append(out, info)
	}

	sortFederationPeerInfos(out)
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

// fedPeerInfoLess compares two FederationPeerInfo elements by pointer to avoid
// copying ~592-byte structs by value inside generic slices.SortFunc callbacks.
func fedPeerInfoLess(a, b *swarm.FederationPeerInfo) bool {
	if a.Eligible != b.Eligible {
		return a.Eligible
	}
	if a.Online != b.Online {
		return a.Online
	}
	if a.Score != b.Score {
		return a.Score > b.Score
	}
	if a.ProfileVerified != b.ProfileVerified {
		return a.ProfileVerified
	}
	return a.PeerNumber < b.PeerNumber
}

func sortFederationPeerInfos(out []swarm.FederationPeerInfo) {
	n := len(out)
	if n <= 1 {
		return
	}
	// Fast path: check already-sorted in O(N) with zero swaps.
	sorted := true
	for i := 1; i < n; i++ {
		if fedPeerInfoLess(&out[i], &out[i-1]) {
			sorted = false
			break
		}
	}
	if sorted {
		return
	}
	// Insertion sort for typical small peer lists (<=32) with pointer comparisons and 0 allocs.
	if n <= 32 {
		for i := 1; i < n; i++ {
			for j := i; j > 0 && fedPeerInfoLess(&out[j], &out[j-1]); j-- {
				out[j], out[j-1] = out[j-1], out[j]
			}
		}
		return
	}
	// In-place heapsort for large peer lists (>32): O(N log N), 0 allocs, pointer comparisons.
	siftDown := func(lo, hi int) {
		root := lo
		for {
			child := 2*root + 1
			if child >= hi {
				return
			}
			if child+1 < hi && fedPeerInfoLess(&out[child], &out[child+1]) {
				child++
			}
			if !fedPeerInfoLess(&out[root], &out[child]) {
				return
			}
			out[root], out[child] = out[child], out[root]
			root = child
		}
	}
	for i := (n - 2) / 2; i >= 0; i-- {
		siftDown(i, n)
	}
	for i := n - 1; i > 0; i-- {
		out[0], out[i] = out[i], out[0]
		siftDown(0, i)
	}
}

func evaluateEntryEligibilityWithConfig(
	ent *peerDirCircuitEntry,
	capInfo HostCapacity,
	cfg *scoreHostConfig,
	profile *TaskProfile,
) (eligible bool, reason string, score int64) {
	if ent == nil || !ent.hasCircuit {
		return false, "no_circuit", 0
	}
	if ent.state != CircuitOnline {
		return false, "circuit_" + string(ent.state), 0
	}
	if ent.protoVersion != ComlinkProtoV2 && ent.protoVersion != ComlinkProtoV3 {
		return false, fmt.Sprintf("proto_v%d", ent.protoVersion), 0
	}
	if !ent.helloVerified {
		return false, "hello_unverified", 0
	}
	if ent.inbound && !ent.allowedParent && !ent.allowedWorker {
		return false, "inbound_unallowlisted", 0
	}
	if !ent.inbound && ent.workspacePeer && !ent.allowedParent && !ent.allowedWorker && ent.streamCount == 0 {
		return false, "workspace_only_peer", 0
	}
	if !ent.allowedOutbound {
		return false, "unallowlisted_worker", 0
	}
	cand := HostCandidate{
		PeerID:           ent.peerNumber,
		IsLocal:          false,
		Capacity:         capInfo,
		Online:           true,
		ProtoVersion:     ent.protoVersion,
		HelloVerified:    ent.helloVerified,
		Allowed:          true,
		AcceptsSelfKnown: ent.acceptsSelfKnown,
	}
	sc, _, rejReason := scoreSingleCandidate(&cand, cfg, profile)
	if rejReason != "" {
		return false, rejReason, 0
	}
	return true, "", sc
}

func evaluateEntryEligibility(
	ent *peerDirCircuitEntry,
	minFree int,
	maxStale time.Duration,
	targetFamily, targetBucket, prefRole string,
	requireGitRef bool,
	now time.Time,
) (eligible bool, reason string, score int64) {
	if ent == nil || !ent.hasCircuit {
		return false, "no_circuit", 0
	}
	capInfo := effectiveCapacityForEntry(ent, now)
	profile := TaskProfile{
		PlacementPolicy: PlacementPolicyMeshOnly,
		PreferredRole:   prefRole,
		ModelFamily:     targetFamily,
		ModelBucket:     targetBucket,
		RequireGitRef:   requireGitRef,
		MinFreeSlots:    minFree,
		MaxStaleness:    maxStale,
		Now:             now,
	}
	cfg := prepareScoreHostConfig(&profile)
	return evaluateEntryEligibilityWithConfig(ent, capInfo, &cfg, &profile)
}

func (f *PeerSessions) refreshKnownPeerProfiles(ctx context.Context) {
	snap := f.loadPeerDirSnapshot()
	if snap == nil || snap.client == nil || snap.closed {
		return
	}
	peers := make([]string, 0, len(snap.entries))
	for i := range snap.entries {
		ent := &snap.entries[i]
		if (ent.hasCircuit || ent.allowedParent) && numberBase36Regex.MatchString(ent.peerNumber) {
			peers = append(peers, ent.peerNumber)
		}
	}
	if len(peers) == 0 {
		return
	}
	const maxConc = 8
	sem := make(chan struct{}, maxConc)
	var wg sync.WaitGroup
	for _, peerNum := range peers {
		wg.Add(1)
		go func(pn string) {
			defer wg.Done()
			select {
			case sem <- struct{}{}:
				defer func() { <-sem }()
			case <-ctx.Done():
				return
			}
			pCtx, cancel := context.WithTimeout(ctx, 2*time.Second)
			_, _ = f.RefreshPeerProfile(pCtx, pn)
			cancel()
		}(peerNum)
	}
	wg.Wait()
}
