package identity

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/WillBeebe/nexum/v3/nex"
)

const keyVaultVersion = 1

var (
	vaultTmpSeq     atomic.Uint64
	sharedVaultAEAD sync.Map // sha256(key) [32]byte -> cipher.AEAD
)

func sharedAEADForKey(key []byte) (cipher.AEAD, error) {
	if len(key) != 32 {
		return nil, errors.New("swarm keyvault requires 32-byte AES-256 key")
	}
	keyDigest := sha256.Sum256(key)
	if v, ok := sharedVaultAEAD.Load(keyDigest); ok {
		return v.(cipher.AEAD), nil
	}
	block, err := aes.NewCipher(key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	actual, _ := sharedVaultAEAD.LoadOrStore(keyDigest, gcm)
	return actual.(cipher.AEAD), nil
}

type vaultClaimEntry struct {
	Request   nex.ClaimRequest `json:"request"`
	Signature []byte           `json:"signature"`
}

type VaultSealedRationale struct {
	Voter         string `json:"voter"`
	Salt          string `json:"salt"`
	RationaleHash string `json:"rationale_hash"`
	Plaintext     string `json:"plaintext"`
}

type vaultPayload struct {
	Version          int                                        `json:"version"`
	Identities       map[string]nex.Identity                    `json:"identities"`
	TallyKeys        map[string]nex.SealedTallyPrivateState     `json:"tally_keys,omitempty"`
	DissentOpenings  map[string]map[string]map[string][]byte    `json:"dissent_openings,omitempty"`
	Claims           map[string]vaultClaimEntry                 `json:"claims,omitempty"`
	ClaimsV3         map[string]nex.TaskClaimV3                 `json:"claims_v3,omitempty"`
	SealedRationales map[string]map[string]VaultSealedRationale `json:"sealed_rationales,omitempty"`
}

type KeyVault struct {
	mu      sync.Mutex
	path    string
	aad     []byte
	key     []byte
	gcm     cipher.AEAD
	payload vaultPayload
}

func (kv *KeyVault) ensureGCMLocked() (cipher.AEAD, error) {
	if kv.gcm != nil {
		return kv.gcm, nil
	}
	gcm, err := sharedAEADForKey(kv.key)
	if err != nil {
		return nil, err
	}
	kv.gcm = gcm
	return gcm, nil
}

func OpenKeyVault(path, swarmID string, key []byte) (*KeyVault, error) {
	if len(key) != 32 {
		return nil, errors.New("swarm keyvault requires 32-byte AES-256 key")
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o700); err != nil {
		return nil, fmt.Errorf("mkdir keyvault parent: %w", err)
	}
	kv := &KeyVault{
		path: path,
		aad:  []byte("nectere/swarm-vault/v1:" + swarmID),
		key:  append([]byte(nil), key...),
		payload: vaultPayload{
			Version: keyVaultVersion,
		},
	}
	if _, err := kv.ensureGCMLocked(); err != nil {
		return nil, err
	}

	raw, err := os.ReadFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return kv, nil
	}
	if err != nil {
		return nil, fmt.Errorf("read keyvault: %w", err)
	}
	if err := kv.decryptLocked(raw); err != nil {
		return nil, err
	}
	return kv, nil
}

func (kv *KeyVault) decryptLocked(raw []byte) error {
	gcm, err := kv.ensureGCMLocked()
	if err != nil {
		return err
	}
	if len(raw) < gcm.NonceSize()+gcm.Overhead() {
		return errors.New("corrupt swarm keyvault: truncated ciphertext")
	}
	nonce := raw[:gcm.NonceSize()]
	plain, err := gcm.Open(nil, nonce, raw[gcm.NonceSize():], kv.aad)
	if err != nil {
		return fmt.Errorf("corrupt swarm keyvault: auth failed: %w", err)
	}
	var p vaultPayload
	if err := json.Unmarshal(plain, &p); err != nil {
		return fmt.Errorf("corrupt swarm keyvault JSON: %w", err)
	}
	if p.Version != keyVaultVersion {
		return fmt.Errorf("unsupported swarm keyvault version %d", p.Version)
	}
	kv.payload = p
	return nil
}

func (kv *KeyVault) persistLocked() error {
	plain, err := json.Marshal(kv.payload)
	if err != nil {
		return err
	}
	gcm, err := kv.ensureGCMLocked()
	if err != nil {
		return err
	}
	nonce := make([]byte, gcm.NonceSize())
	if _, err := rand.Read(nonce); err != nil {
		return err
	}
	sealed := gcm.Seal(nonce, nonce, plain, kv.aad)

	tmp := fmt.Sprintf("%s.tmp.%d.%d", kv.path, os.Getpid(), vaultTmpSeq.Add(1))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, 0o600)
	if err != nil {
		return err
	}
	if _, err := f.Write(sealed); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return err
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return os.Rename(tmp, kv.path)
}

func (kv *KeyVault) EnsureIdentity(memberName string) (nex.Identity, nex.Public, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if id, ok := kv.payload.Identities[memberName]; ok {
		pub, err := id.Public()
		return CloneIdentity(id), pub, err
	}
	id, err := nex.NewIdentity()
	if err != nil {
		return nex.Identity{}, nex.Public{}, err
	}
	pub, err := id.Public()
	if err != nil {
		return nex.Identity{}, nex.Public{}, err
	}
	if kv.payload.Identities == nil {
		kv.payload.Identities = make(map[string]nex.Identity)
	}
	kv.payload.Identities[memberName] = id
	if err := kv.persistLocked(); err != nil {
		delete(kv.payload.Identities, memberName)
		return nex.Identity{}, nex.Public{}, err
	}
	return CloneIdentity(id), pub, nil
}

func (kv *KeyVault) EnsureIdentities(memberNames []string) (map[string]nex.Public, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	out := make(map[string]nex.Public, len(memberNames))
	var added []string
	for _, name := range memberNames {
		if name == "" {
			continue
		}
		if id, ok := kv.payload.Identities[name]; ok {
			pub, err := id.Public()
			if err != nil {
				return nil, err
			}
			out[name] = pub
			continue
		}
		id, err := nex.NewIdentity()
		if err != nil {
			for _, k := range added {
				delete(kv.payload.Identities, k)
			}
			return nil, err
		}
		pub, err := id.Public()
		if err != nil {
			for _, k := range added {
				delete(kv.payload.Identities, k)
			}
			return nil, err
		}
		if kv.payload.Identities == nil {
			kv.payload.Identities = make(map[string]nex.Identity, len(memberNames))
		}
		kv.payload.Identities[name] = id
		added = append(added, name)
		out[name] = pub
	}
	if len(added) > 0 {
		if err := kv.persistLocked(); err != nil {
			for _, k := range added {
				delete(kv.payload.Identities, k)
			}
			return nil, err
		}
	}
	return out, nil
}

func (kv *KeyVault) Identity(memberName string) (nex.Identity, nex.Public, bool, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	id, ok := kv.payload.Identities[memberName]
	if !ok {
		return nex.Identity{}, nex.Public{}, false, nil
	}
	pub, err := id.Public()
	return CloneIdentity(id), pub, true, err
}

func (kv *KeyVault) PublicKey(member string) (nex.Public, bool, error) {
	if kv == nil {
		return nex.Public{}, false, errors.New("nil keyvault")
	}
	kv.mu.Lock()
	id, ok := kv.payload.Identities[member]
	if !ok {
		kv.mu.Unlock()
		return nex.Public{}, false, nil
	}
	cloned := CloneIdentity(id)
	kv.mu.Unlock()
	pub, err := cloned.Public()
	return pub, true, err
}

func (kv *KeyVault) PutIdentity(memberName string, id nex.Identity) (nex.Public, error) {
	if kv == nil {
		return nex.Public{}, errors.New("nil keyvault")
	}
	if memberName == "" {
		return nex.Public{}, errors.New("memberName is required")
	}
	pub, err := id.Public()
	if err != nil {
		return nex.Public{}, err
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.payload.Identities == nil {
		kv.payload.Identities = make(map[string]nex.Identity)
	}
	prev, hadPrev := kv.payload.Identities[memberName]
	kv.payload.Identities[memberName] = CloneIdentity(id)
	if err := kv.persistLocked(); err != nil {
		if hadPrev {
			kv.payload.Identities[memberName] = prev
		} else {
			delete(kv.payload.Identities, memberName)
		}
		return nex.Public{}, err
	}
	return pub, nil
}

func (kv *KeyVault) SignDomain(member, domain string, payload any) ([]byte, error) {
	if kv == nil {
		return nil, errors.New("nil keyvault")
	}
	if domain == "" {
		return nil, errors.New("sign domain is required")
	}
	kv.mu.Lock()
	id, ok := kv.payload.Identities[member]
	if !ok {
		kv.mu.Unlock()
		return nil, fmt.Errorf("member %q identity not found in vault", member)
	}
	cloned := CloneIdentity(id)
	kv.mu.Unlock()
	return nex.Sign(cloned, domain, payload), nil
}

func (kv *KeyVault) clonedIdentity(member string) (nex.Identity, error) {
	if kv == nil {
		return nex.Identity{}, errors.New("nil keyvault")
	}
	kv.mu.Lock()
	id, ok := kv.payload.Identities[member]
	kv.mu.Unlock()
	if !ok {
		return nex.Identity{}, fmt.Errorf("member %q identity not found in vault", member)
	}
	return CloneIdentity(id), nil
}

func (kv *KeyVault) SignTaskClaimV3(member string, claim nex.TaskClaimV3) (nex.TaskClaimV3, error) {
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.TaskClaimV3{}, err
	}
	return nex.SignTaskClaimV3(id, claim)
}

func (kv *KeyVault) SignStageReport(member string, report nex.StageReport) (nex.StageReport, error) {
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.StageReport{}, err
	}
	return nex.SignStageReport(id, report)
}

func (kv *KeyVault) SignGradedReview(member string, rev nex.GradedReview) (nex.GradedReview, error) {
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.GradedReview{}, err
	}
	return nex.SignGradedReview(id, rev)
}

func (kv *KeyVault) SignTaskTerminalBindingV3(member string, binding nex.TaskTerminalBindingV3) (nex.TaskTerminalBindingV3, error) {
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.TaskTerminalBindingV3{}, err
	}
	return nex.SignTaskTerminalBindingV3(id, binding)
}

func (kv *KeyVault) SignReviewSubject(member string, subj nex.ReviewSubject) (nex.ReviewSubject, error) {
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.ReviewSubject{}, err
	}
	return nex.SignReviewSubject(id, subj)
}

func (kv *KeyVault) SignAssignmentTransition(member string, tr nex.AssignmentTransition) (nex.AssignmentTransition, error) {
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.AssignmentTransition{}, err
	}
	return nex.SignAssignmentTransition(id, tr)
}

func (kv *KeyVault) SignReviewSlotVerdict(member string, subj nex.ReviewSubject, tr nex.AssignmentTransition, verdict nex.ReviewSlotVerdict) (nex.ReviewSlotVerdict, error) {
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.ReviewSlotVerdict{}, err
	}
	return nex.SignReviewSlotVerdict(id, subj, tr, verdict)
}

func (kv *KeyVault) BuildReviewSlotSettlement(member string, session *nex.ReviewSlotSession, params nex.ReviewSlotSettlementParams) (nex.ReviewSlotSettlement, error) {
	if session == nil {
		return nex.ReviewSlotSettlement{}, errors.New("nil review slot session")
	}
	id, err := kv.clonedIdentity(member)
	if err != nil {
		return nex.ReviewSlotSettlement{}, err
	}
	return session.BuildSettlement(id, params)
}

func (kv *KeyVault) PutSealedRationale(accordID, voter, salt, rationaleHash, plaintext string) error {
	return kv.PutSealedBallotSecrets(accordID, voter, salt, rationaleHash, plaintext, nil)
}

func (kv *KeyVault) PutSealedBallotSecrets(accordID, voter, salt, rationaleHash, plaintext string, openings map[string][]byte) error {
	if kv == nil {
		return errors.New("nil keyvault")
	}
	if accordID == "" || voter == "" {
		return errors.New("accordID and voter are required for sealed rationale")
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.payload.SealedRationales == nil {
		kv.payload.SealedRationales = make(map[string]map[string]VaultSealedRationale)
	}
	byVoter := kv.payload.SealedRationales[accordID]
	createdAccordMap := false
	if byVoter == nil {
		byVoter = make(map[string]VaultSealedRationale)
		kv.payload.SealedRationales[accordID] = byVoter
		createdAccordMap = true
	}
	prev, hadPrev := byVoter[voter]
	byVoter[voter] = VaultSealedRationale{
		Voter:         voter,
		Salt:          salt,
		RationaleHash: rationaleHash,
		Plaintext:     plaintext,
	}

	var (
		createdOpenAccord bool
		createdOpenVoter  bool
		prevOpen          map[string][]byte
		hadOpen           map[string]bool
	)
	if len(openings) > 0 {
		if kv.payload.DissentOpenings == nil {
			kv.payload.DissentOpenings = make(map[string]map[string]map[string][]byte)
		}
		byOpenVoter := kv.payload.DissentOpenings[accordID]
		if byOpenVoter == nil {
			byOpenVoter = make(map[string]map[string][]byte)
			kv.payload.DissentOpenings[accordID] = byOpenVoter
			createdOpenAccord = true
		}
		voterOpen := byOpenVoter[voter]
		if voterOpen == nil {
			voterOpen = make(map[string][]byte, len(openings))
			byOpenVoter[voter] = voterOpen
			createdOpenVoter = true
		}
		prevOpen = make(map[string][]byte, len(openings))
		hadOpen = make(map[string]bool, len(openings))
		for optID, rnd := range openings {
			if existing, ok := voterOpen[optID]; ok {
				prevOpen[optID] = existing
				hadOpen[optID] = true
			}
			voterOpen[optID] = slices.Clone(rnd)
		}
	}

	if err := kv.persistLocked(); err != nil {
		if hadPrev {
			byVoter[voter] = prev
		} else {
			delete(byVoter, voter)
			if createdAccordMap && len(byVoter) == 0 {
				delete(kv.payload.SealedRationales, accordID)
			}
		}
		if len(openings) > 0 {
			if byOpenVoter := kv.payload.DissentOpenings[accordID]; byOpenVoter != nil {
				if voterOpen := byOpenVoter[voter]; voterOpen != nil {
					for optID := range openings {
						if hadOpen[optID] {
							voterOpen[optID] = prevOpen[optID]
						} else {
							delete(voterOpen, optID)
						}
					}
					if createdOpenVoter && len(voterOpen) == 0 {
						delete(byOpenVoter, voter)
					}
				}
				if createdOpenAccord && len(byOpenVoter) == 0 {
					delete(kv.payload.DissentOpenings, accordID)
				}
			}
		}
		return err
	}
	return nil
}

func (kv *KeyVault) SealedRationales(accordID string) map[string]VaultSealedRationale {
	if kv == nil || accordID == "" {
		return nil
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	byVoter := kv.payload.SealedRationales[accordID]
	if len(byVoter) == 0 {
		return nil
	}
	out := make(map[string]VaultSealedRationale, len(byVoter))
	for voter, entry := range byVoter {
		out[voter] = entry
	}
	return out
}

func (kv *KeyVault) PutTallyKey(accordID string, key *nex.SealedTallyKey) error {
	state, err := key.ExportPrivateState()
	if err != nil {
		return err
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.payload.TallyKeys == nil {
		kv.payload.TallyKeys = make(map[string]nex.SealedTallyPrivateState)
	}
	kv.payload.TallyKeys[accordID] = state
	return kv.persistLocked()
}

func (kv *KeyVault) RestoreTallyKey(accordID string) (*nex.SealedTallyKey, error) {
	kv.mu.Lock()
	state, ok := kv.payload.TallyKeys[accordID]
	kv.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("sealed tally key not found in vault for accord %q", accordID)
	}
	return nex.RestoreSealedTallyKey(state)
}

func (kv *KeyVault) PutDissentOpenings(accordID, memberName string, openings map[string][]byte) error {
	if len(openings) == 0 {
		return nil
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.payload.DissentOpenings == nil {
		kv.payload.DissentOpenings = make(map[string]map[string]map[string][]byte)
	}
	if kv.payload.DissentOpenings[accordID] == nil {
		kv.payload.DissentOpenings[accordID] = make(map[string]map[string][]byte)
	}
	if kv.payload.DissentOpenings[accordID][memberName] == nil {
		kv.payload.DissentOpenings[accordID][memberName] = make(map[string][]byte)
	}
	for optID, rnd := range openings {
		kv.payload.DissentOpenings[accordID][memberName][optID] = slices.Clone(rnd)
	}
	return kv.persistLocked()
}

func (kv *KeyVault) DissentOpening(accordID, memberName, optionID string) ([]byte, bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	byMember := kv.payload.DissentOpenings[accordID]
	if byMember == nil {
		return nil, false
	}
	byOpt := byMember[memberName]
	if byOpt == nil {
		return nil, false
	}
	rnd, ok := byOpt[optionID]
	if !ok {
		return nil, false
	}
	return slices.Clone(rnd), true
}

type VaultClaimInput struct {
	ProtocolID string
	Request    nex.ClaimRequest
	Signature  []byte
}

func (kv *KeyVault) PutClaims(entries []VaultClaimInput) error {
	if len(entries) == 0 {
		return nil
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.payload.Claims == nil {
		kv.payload.Claims = make(map[string]vaultClaimEntry, len(entries))
	}
	prev := make(map[string]*vaultClaimEntry, len(entries))
	for _, e := range entries {
		if old, existed := kv.payload.Claims[e.ProtocolID]; existed {
			cp := old
			prev[e.ProtocolID] = &cp
		} else {
			prev[e.ProtocolID] = nil
		}
		kv.payload.Claims[e.ProtocolID] = vaultClaimEntry{
			Request:   e.Request,
			Signature: slices.Clone(e.Signature),
		}
	}
	if err := kv.persistLocked(); err != nil {
		for pid, old := range prev {
			if old == nil {
				delete(kv.payload.Claims, pid)
			} else {
				kv.payload.Claims[pid] = *old
			}
		}
		return err
	}
	return nil
}

func (kv *KeyVault) PutClaim(protocolID string, req nex.ClaimRequest, sig []byte) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.payload.Claims == nil {
		kv.payload.Claims = make(map[string]vaultClaimEntry)
	}
	kv.payload.Claims[protocolID] = vaultClaimEntry{
		Request:   req,
		Signature: slices.Clone(sig),
	}
	return kv.persistLocked()
}

func (kv *KeyVault) Claim(protocolID string) (nex.ClaimRequest, []byte, bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	entry, ok := kv.payload.Claims[protocolID]
	if !ok {
		return nex.ClaimRequest{}, nil, false
	}
	return entry.Request, slices.Clone(entry.Signature), true
}

func (kv *KeyVault) PutClaimV3(protocolID string, claim nex.TaskClaimV3) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if kv.payload.ClaimsV3 == nil {
		kv.payload.ClaimsV3 = make(map[string]nex.TaskClaimV3)
	}
	cp := claim
	cp.Signature = slices.Clone(claim.Signature)
	kv.payload.ClaimsV3[protocolID] = cp
	return kv.persistLocked()
}

func (kv *KeyVault) ClaimV3(protocolID string) (nex.TaskClaimV3, bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	entry, ok := kv.payload.ClaimsV3[protocolID]
	if !ok {
		return nex.TaskClaimV3{}, false
	}
	cp := entry
	cp.Signature = slices.Clone(entry.Signature)
	return cp, true
}

func CloneIdentity(id nex.Identity) nex.Identity {
	return nex.Identity{
		Signing:    slices.Clone(id.Signing),
		Encryption: slices.Clone(id.Encryption),
	}
}

// SignSteeringDirective keeps the member's private identity inside the vault adapter.
func (kv *KeyVault) SignSteeringDirective(member string, coordinatorFallback bool, d nex.SteerDirective) (nex.SignedSteerDirective, error) {
	if kv == nil {
		return nex.SignedSteerDirective{}, fmt.Errorf("%w: signing identity missing for @%s", nex.ErrSteerUnauthorized, member)
	}
	id, _, ok, err := kv.Identity(member)
	if (err != nil || !ok) && coordinatorFallback {
		id, _, ok, err = kv.Identity("coordinator")
	}
	if err != nil || !ok {
		return nex.SignedSteerDirective{}, fmt.Errorf("%w: signing identity missing for @%s", nex.ErrSteerUnauthorized, member)
	}
	return nex.SignSteerDirective(id, d)
}
