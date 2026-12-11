package swarm

import (
	"crypto/aes"
	"crypto/cipher"
	"crypto/rand"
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

var vaultTmpSeq atomic.Uint64

type vaultClaimEntry struct {
	Request   nex.ClaimRequest `json:"request"`
	Signature []byte           `json:"signature"`
}

// VaultSealedRationale stores one voter's AES-256-GCM-vaulted salted rationale
// for a sealed_paillier Accord until terminal tally release.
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
	SealedRationales map[string]map[string]VaultSealedRationale `json:"sealed_rationales,omitempty"`
}

// KeyVault persists per-swarm Ed25519/X25519 member identities, Paillier
// SealedTallyKey private states, sealed-ballot dissent openings, and retained
// ClaimSignatures in a single AES-256-GCM authenticated local file.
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
	block, err := aes.NewCipher(kv.key)
	if err != nil {
		return nil, err
	}
	gcm, err := cipher.NewGCM(block)
	if err != nil {
		return nil, err
	}
	kv.gcm = gcm
	return gcm, nil
}

// OpenKeyVault loads an existing encrypted vault or creates an empty one.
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
			Version:          keyVaultVersion,
			Identities:       make(map[string]nex.Identity),
			TallyKeys:        make(map[string]nex.SealedTallyPrivateState),
			DissentOpenings:  make(map[string]map[string]map[string][]byte),
			Claims:           make(map[string]vaultClaimEntry),
			SealedRationales: make(map[string]map[string]VaultSealedRationale),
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
	if p.Identities == nil {
		p.Identities = make(map[string]nex.Identity)
	}
	if p.TallyKeys == nil {
		p.TallyKeys = make(map[string]nex.SealedTallyPrivateState)
	}
	if p.DissentOpenings == nil {
		p.DissentOpenings = make(map[string]map[string]map[string][]byte)
	}
	if p.Claims == nil {
		p.Claims = make(map[string]vaultClaimEntry)
	}
	if p.SealedRationales == nil {
		p.SealedRationales = make(map[string]map[string]VaultSealedRationale)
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

// EnsureIdentity returns the persistent Nexum Identity + Public record for memberName,
// generating and vaulting a fresh keypair if absent.
func (kv *KeyVault) EnsureIdentity(memberName string) (nex.Identity, nex.Public, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	if id, ok := kv.payload.Identities[memberName]; ok {
		pub, err := id.Public()
		return cloneIdentity(id), pub, err
	}
	id, err := nex.NewIdentity()
	if err != nil {
		return nex.Identity{}, nex.Public{}, err
	}
	pub, err := id.Public()
	if err != nil {
		return nex.Identity{}, nex.Public{}, err
	}
	kv.payload.Identities[memberName] = id
	if err := kv.persistLocked(); err != nil {
		delete(kv.payload.Identities, memberName)
		return nex.Identity{}, nex.Public{}, err
	}
	return cloneIdentity(id), pub, nil
}

// EnsureIdentities ensures persistent Nexum identities for all memberNames in a single
// atomic encrypted vault write + fsync (avoiding N sequential vault rewrites during batch spawns).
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

// Identity loads an existing member identity from the vault.
func (kv *KeyVault) Identity(memberName string) (nex.Identity, nex.Public, bool, error) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	id, ok := kv.payload.Identities[memberName]
	if !ok {
		return nex.Identity{}, nex.Public{}, false, nil
	}
	pub, err := id.Public()
	return cloneIdentity(id), pub, true, err
}

// PublicKey returns memberName's Ed25519/X25519 nex.Public record without exposing private key bytes.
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
	cloned := cloneIdentity(id)
	kv.mu.Unlock()
	pub, err := cloned.Public()
	return pub, true, err
}

// PutIdentity installs an explicit Nexum Identity under memberName (used strictly
// when a parent worker becomes the genuine @coordinator of its nested child swarm
// so child GoalSpec.Planners[0] == DelegationGrant.DelegatePubID == Claim.WorkerID).
// Never call PutIdentity to copy verifier keys into child vaults.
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
	prev, hadPrev := kv.payload.Identities[memberName]
	kv.payload.Identities[memberName] = cloneIdentity(id)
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

// SignDomain signs payload with member's vaulted Ed25519 identity under the
// explicit domain separator (e.g. "nectere/delegation/v1", "nectere/rollup/v1",
// or pool-vault verifier signing without copying private keys across vaults).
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
	cloned := cloneIdentity(id)
	kv.mu.Unlock()
	return nex.Sign(cloned, domain, payload), nil
}

// SignAccordCommand signs a Nexum AccordCommand with member's vaulted identity
// without exposing private key bytes to the caller (enabling pool-vault verifier signing).
func (kv *KeyVault) SignAccordCommand(member string, cmd nex.AccordCommand) ([]byte, error) {
	if kv == nil {
		return nil, errors.New("nil keyvault")
	}
	kv.mu.Lock()
	id, ok := kv.payload.Identities[member]
	if !ok {
		kv.mu.Unlock()
		return nil, fmt.Errorf("member %q identity not found in vault", member)
	}
	cloned := cloneIdentity(id)
	kv.mu.Unlock()
	return nex.SignAccordCommand(cloned, cmd)
}

// PutSealedRationale vaults a voter's salted sealed_paillier Accord rationale
// under AES-256-GCM encryption at rest (persisted strictly post-Transact).
// PutSealedRationale atomically vaults a voter's salted sealed rationale entry.
func (kv *KeyVault) PutSealedRationale(accordID, voter, salt, rationaleHash, plaintext string) error {
	return kv.PutSealedBallotSecrets(accordID, voter, salt, rationaleHash, plaintext, nil)
}

// PutSealedBallotSecrets atomically vaults both dissent randomness openings
// (when openings is non-empty) and the voter's salted sealed rationale in a
// single AES-GCM encryption and atomic vault.enc write.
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

// SealedRationales returns a defensive copy of all vaulted rationales for accordID keyed by voter.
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

// PutTallyKey exports and encrypts a SealedTallyKey under accordID.
func (kv *KeyVault) PutTallyKey(accordID string, key *nex.SealedTallyKey) error {
	state, err := key.ExportPrivateState()
	if err != nil {
		return err
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.payload.TallyKeys[accordID] = state
	return kv.persistLocked()
}

// RestoreTallyKey reconstructs the vaulted SealedTallyKey for accordID.
func (kv *KeyVault) RestoreTallyKey(accordID string) (*nex.SealedTallyKey, error) {
	kv.mu.Lock()
	state, ok := kv.payload.TallyKeys[accordID]
	kv.mu.Unlock()
	if !ok {
		return nil, fmt.Errorf("sealed tally key not found in vault for accord %q", accordID)
	}
	return nex.RestoreSealedTallyKey(state)
}

// PutDissentOpenings vaults per-option dissent randomness for a voter's sealed ballot.
func (kv *KeyVault) PutDissentOpenings(accordID, memberName string, openings map[string][]byte) error {
	if len(openings) == 0 {
		return nil
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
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

// DissentOpening retrieves a voter's vaulted dissent randomness for (accordID, memberName, optionID).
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

// VaultClaimInput pairs a protocol ID with its signed ClaimRequest for batched vault persistence.
type VaultClaimInput struct {
	ProtocolID string
	Request    nex.ClaimRequest
	Signature  []byte
}

// PutClaims retains multiple signed ClaimRequests in a single encrypted vault write.
func (kv *KeyVault) PutClaims(entries []VaultClaimInput) error {
	if len(entries) == 0 {
		return nil
	}
	kv.mu.Lock()
	defer kv.mu.Unlock()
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

// PutClaim retains the original signed ClaimRequest for ExportHandoff across restarts.
func (kv *KeyVault) PutClaim(protocolID string, req nex.ClaimRequest, sig []byte) error {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	kv.payload.Claims[protocolID] = vaultClaimEntry{
		Request:   req,
		Signature: slices.Clone(sig),
	}
	return kv.persistLocked()
}

// Claim returns the retained ClaimRequest and ClaimSignature for protocolID.
func (kv *KeyVault) Claim(protocolID string) (nex.ClaimRequest, []byte, bool) {
	kv.mu.Lock()
	defer kv.mu.Unlock()
	entry, ok := kv.payload.Claims[protocolID]
	if !ok {
		return nex.ClaimRequest{}, nil, false
	}
	return entry.Request, slices.Clone(entry.Signature), true
}

func cloneIdentity(id nex.Identity) nex.Identity {
	return nex.Identity{
		Signing:    slices.Clone(id.Signing),
		Encryption: slices.Clone(id.Encryption),
	}
}
