package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"fmt"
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
// (e.g. "role=verifier_farm;tags=gpu,go;models=gemini-4" or "#gpu").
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
func (f *FederationBridge) UpsertVerifiedPeerProfile(peerNumber string, cred circuit.Credential, signed SignedIntroduction) error {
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
func (f *FederationBridge) UpsertPeerProfileWithKey(peerNumber string, ownerPub ed25519.PublicKey, signed SignedIntroduction) error {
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
func (f *FederationBridge) UpsertWhoisResult(res WhoisResult) error {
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

func (f *FederationBridge) storePeerProfileRecord(peerNumber string, rec *peerProfileRecord) error {
	f.mu.Lock()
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
	f.mu.Unlock()
	if cb != nil && (snap.Profile.Name != "" || snap.Profile.Bio != "") {
		cb(context.Background(), peerNumber, snap.Profile, snap.Verified)
	}
	return nil
}

// PeerProfile returns a snapshot of peerNumber's cached introduction.Profile directory entry.
func (f *FederationBridge) PeerProfile(peerNumber string) (PeerProfileSnapshot, bool) {
	if f == nil {
		return PeerProfileSnapshot{}, false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	rec := f.peerProfiles[strings.TrimSpace(peerNumber)]
	if rec == nil {
		return PeerProfileSnapshot{}, false
	}
	return clonePeerProfileSnapshot(rec), true
}

// PublishLocalProfile publishes this host's public introduction.Profile via update_profile.
func (f *FederationBridge) PublishLocalProfile(ctx context.Context, profile IntroductionProfile) (IntroductionProfile, error) {
	if f == nil {
		return IntroductionProfile{}, errors.New("comlinkbridge: federation bridge unavailable")
	}
	f.mu.Lock()
	cl := f.client
	f.mu.Unlock()
	if cl == nil {
		return IntroductionProfile{}, errors.New("comlinkbridge: handset client unavailable")
	}
	return cl.UpdateProfile(ctx, profile)
}

// RefreshPeerProfile queries whois for peerNumber, verifies any returned credential and
// signed introduction fail-closed, and updates FederationBridge's peer capability directory.
func (f *FederationBridge) RefreshPeerProfile(ctx context.Context, peerNumber string) (WhoisResult, error) {
	if f == nil {
		return WhoisResult{}, errors.New("comlinkbridge: federation bridge unavailable")
	}
	peerNumber = strings.TrimSpace(peerNumber)
	if !numberBase36Regex.MatchString(peerNumber) {
		return WhoisResult{}, errors.New("comlinkbridge: invalid peer number")
	}
	f.mu.Lock()
	cl := f.client
	f.mu.Unlock()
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
func (f *FederationBridge) FederationStatus() swarm.FederationStatusSnapshot {
	if f == nil {
		return swarm.FederationStatusSnapshot{Configured: false}
	}
	f.mu.Lock()
	cl := f.client
	selfNum := f.selfNumber
	hostLabel := f.hostLabel
	dualLane := f.dualLane
	maxCalls := f.maxCalls
	f.mu.Unlock()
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
func (f *FederationBridge) ListFederationPeersForSwarm(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
	return f.ListFederationPeers(ctx, req)
}

// ListFederationPeers returns a deterministically ranked list of Comlink federation peers.
func (f *FederationBridge) ListFederationPeers(ctx context.Context, req swarm.FederationPeerQuery) ([]swarm.FederationPeerInfo, error) {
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

	f.mu.Lock()
	if f.closed {
		f.mu.Unlock()
		return []swarm.FederationPeerInfo{}, nil
	}
	seenPeers := make(map[string]struct{}, len(f.circuits)+len(f.peerProfiles)+len(f.allowedParents))
	for p := range f.circuits {
		seenPeers[p] = struct{}{}
	}
	for p := range f.peerProfiles {
		seenPeers[p] = struct{}{}
	}
	if req.IncludeOffline {
		for p := range f.allowedParents {
			seenPeers[p] = struct{}{}
		}
		for p := range f.workspacePeers {
			seenPeers[p] = struct{}{}
		}
	}

	out := make([]swarm.FederationPeerInfo, 0, len(seenPeers))
	for peerNum := range seenPeers {
		if f.selfNumber != "" && peerNum == f.selfNumber {
			continue
		}
		c := f.circuits[peerNum]
		prof := f.peerProfiles[peerNum]
		_, allowedParent := f.allowedParents[peerNum]
		isWS := f.isWorkspacePeerLocked(peerNum)

		info := swarm.FederationPeerInfo{
			PeerNumber:    peerNum,
			PeerShortID:   peerShortID(peerNum),
			AllowedParent: allowedParent,
			WorkspacePeer: isWS,
			DualLaneLocal: f.dualLane,
		}
		if c != nil {
			capInfo := cloneHostCapacity(c.capacity)
			info.PeerPubID = c.peerPubID
			info.State = string(c.state)
			info.Online = c.state == CircuitOnline
			info.ProtoVersion = c.protoVersion
			info.HelloVerified = c.helloVerified
			info.Inbound = c.inbound
			info.CallID = c.callID
			info.DualLanePeer = c.peerDualLane
			info.DualLaneActive = c.bulkCallID != "" && c.state == CircuitOnline
			info.BulkCallID = c.bulkCallID
			info.StreamCount = len(c.streams)
			info.QueuedCount = len(c.queuedOutbound)
			info.MaxLocalWorkers = capInfo.MaxLocalWorkers
			info.ActiveWorkers = capInfo.ActiveWorkers
			info.ActiveSwarms = capInfo.ActiveSwarms
			info.FreeSlots = capInfo.FreeSlots
			info.RoleHint = capInfo.RoleHint
			info.Models = capInfo.Models
			info.FamilyQuotaPct = capInfo.FamilyQuotaPct
			info.BucketQuotaPct = capInfo.BucketQuotaPct
			info.SupportsGitRefRemote = capInfo.SupportsGitRefRemote
			info.WakeP95Ms = capInfo.WakeP95Ms
			info.RTTMs = capInfo.RTTMs
			info.CapacityUpdatedAt = capInfo.UpdatedAt
		} else {
			info.State = "directory"
			if prof != nil {
				info.Online = prof.Online
			}
		}

		if prof != nil {
			info.ProfileName = prof.Profile.Name
			info.ProfileBio = prof.Profile.Bio
			info.ProfileVerified = prof.Verified
			info.ProfileSelfDescribed = prof.SelfDescribed
			info.ProfileUpdatedAt = prof.UpdatedAt
			info.ProfileTags = ParseProfileTags(prof.Profile.Bio)
		}

		// Evaluate routing eligibility & score aligned with SelectBestRemotePeer.
		eligible, reason, score := evaluatePeerEligibility(c, allowedParent, isWS, minFree, maxStale, targetFamily, targetBucket, prefRole, req.RequireGitRef, now)
		info.Eligible = eligible
		info.IneligibleReason = reason
		info.Score = score

		if req.RequireOnline && !info.Online {
			continue
		}
		if !req.IncludeOffline && !info.Online && c != nil && c.state == CircuitClosed {
			continue
		}
		if !req.IncludeOffline && c == nil && !info.Online {
			continue
		}
		if req.RequireVerifiedProfile && !info.ProfileVerified {
			continue
		}
		if req.RequireGitRef && !info.SupportsGitRefRemote {
			continue
		}
		if minFree > 0 && info.FreeSlots < minFree {
			continue
		}
		out = append(out, info)
	}
	f.mu.Unlock()

	sort.Slice(out, func(i, j int) bool {
		if out[i].Eligible != out[j].Eligible {
			return out[i].Eligible
		}
		if out[i].Online != out[j].Online {
			return out[i].Online
		}
		if out[i].Score != out[j].Score {
			return out[i].Score > out[j].Score
		}
		if out[i].ProfileVerified != out[j].ProfileVerified {
			return out[i].ProfileVerified
		}
		return out[i].PeerNumber < out[j].PeerNumber
	})
	if len(out) > limit {
		out = out[:limit]
	}
	return out, nil
}

func evaluatePeerEligibility(
	c *hostCircuit,
	allowedParent, isWorkspacePeer bool,
	minFree int,
	maxStale time.Duration,
	targetFamily, targetBucket, prefRole string,
	requireGitRef bool,
	now time.Time,
) (eligible bool, reason string, score int64) {
	if c == nil {
		return false, "no_circuit", 0
	}
	if c.state != CircuitOnline {
		return false, "circuit_" + string(c.state), 0
	}
	if c.protoVersion != ComlinkProtoV2 {
		return false, fmt.Sprintf("proto_v%d", c.protoVersion), 0
	}
	if !c.helloVerified {
		return false, "hello_unverified", 0
	}
	if c.inbound && !allowedParent {
		return false, "inbound_unallowlisted", 0
	}
	if !c.inbound && isWorkspacePeer && !allowedParent && len(c.streams) == 0 {
		return false, "workspace_only_peer", 0
	}
	capInfo := c.capacity
	reqMinFree := minFree
	if reqMinFree <= 0 {
		reqMinFree = 1
	}
	if capInfo.FreeSlots < reqMinFree {
		return false, "insufficient_free_slots", 0
	}
	if requireGitRef && !capInfo.SupportsGitRefRemote {
		return false, "missing_git_ref_remote", 0
	}
	if !capInfo.UpdatedAt.IsZero() && now.Sub(capInfo.UpdatedAt) > maxStale {
		return false, "stale_capacity", 0
	}
	if targetFamily != "" && capInfo.FamilyQuotaPct != nil {
		if pct, ok := lookupQuotaPct(capInfo.FamilyQuotaPct, targetFamily); ok && pct <= 0 {
			return false, "family_quota_exhausted", 0
		}
	}
	if targetBucket != "" && capInfo.BucketQuotaPct != nil {
		if pct, ok := lookupQuotaPct(capInfo.BucketQuotaPct, targetBucket); ok && pct <= 2 {
			return false, "bucket_quota_exhausted", 0
		}
	}

	slots := capInfo.FreeSlots
	if slots > 64 {
		slots = 64
	}
	score = int64(slots) * 6
	if targetBucket != "" && capInfo.BucketQuotaPct != nil {
		if pct, ok := lookupQuotaPct(capInfo.BucketQuotaPct, targetBucket); ok {
			score += int64(pct) * 3
		}
	}
	if targetFamily != "" && capInfo.FamilyQuotaPct != nil {
		if pct, ok := lookupQuotaPct(capInfo.FamilyQuotaPct, targetFamily); ok {
			score += int64(pct) * 2
		}
	}
	role := strings.ToLower(strings.TrimSpace(capInfo.RoleHint))
	if prefRole != "" && role == prefRole {
		score += 300
	} else if role == "edge" && prefRole != "edge" {
		score -= 200
	}
	if capInfo.SupportsGitRefRemote {
		score += 50
	}
	if capInfo.WakeP95Ms > 0 {
		pen := capInfo.WakeP95Ms / 50
		if pen > 250 {
			pen = 250
		}
		score -= pen
	}
	if capInfo.RTTMs > 0 {
		pen := capInfo.RTTMs / 2
		if pen > 200 {
			pen = 200
		}
		score -= pen
	}
	return true, "", score
}

func (f *FederationBridge) refreshKnownPeerProfiles(ctx context.Context) {
	f.mu.Lock()
	cl := f.client
	if cl == nil || f.closed {
		f.mu.Unlock()
		return
	}
	peers := make([]string, 0, len(f.circuits)+len(f.allowedParents))
	seen := make(map[string]struct{})
	for p := range f.circuits {
		if p != f.selfNumber && numberBase36Regex.MatchString(p) {
			seen[p] = struct{}{}
			peers = append(peers, p)
		}
	}
	for p := range f.allowedParents {
		if _, ok := seen[p]; !ok && p != f.selfNumber && numberBase36Regex.MatchString(p) {
			seen[p] = struct{}{}
			peers = append(peers, p)
		}
	}
	f.mu.Unlock()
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
