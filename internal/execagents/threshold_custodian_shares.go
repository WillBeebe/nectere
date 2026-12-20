package execagents

import (
	"bytes"
	"cmp"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"

	"github.com/WillBeebe/nexum/v3/nex"
)

func parseAndValidateThresholdPK(pkRaw json.RawMessage) (*thresholdPKView, error) {
	trimmed := bytes.TrimSpace(pkRaw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, errors.New("missing threshold_public_key")
	}
	handle, err := nex.ParseThresholdPublicKeyJSON(trimmed)
	if err != nil {
		// Provide explicit bit-width diagnostics when a canonically structured key fails for < 3072-bit modulus.
		var strict struct {
			N                []byte   `json:"n"`
			V                []byte   `json:"v"`
			Threshold        int      `json:"threshold"`
			Total            int      `json:"total"`
			VerificationKeys [][]byte `json:"verification_keys"`
			Commitments      [][]byte `json:"commitments"`
		}
		if decErr := nex.DecodeStrictJSON(trimmed, len(trimmed)+64, &strict); decErr == nil && len(strict.N) > 0 {
			keyBits := new(big.Int).SetBytes(strict.N).BitLen()
			if len(strict.N) < minThresholdModulusBytes || keyBits < minThresholdModulusBits {
				return nil, fmt.Errorf("weak threshold modulus: %d bits (%d bytes), require >= %d bits (>= %d bytes)", keyBits, len(strict.N), minThresholdModulusBits, minThresholdModulusBytes)
			}
		}
		return nil, fmt.Errorf("decode threshold_public_key: %w", err)
	}
	nBytes := handle.NBytes()
	keyBits := handle.Bits()
	if len(nBytes) < minThresholdModulusBytes || keyBits < minThresholdModulusBits || new(big.Int).SetBytes(nBytes).BitLen() < minThresholdModulusBits {
		return nil, fmt.Errorf("weak threshold modulus: %d bits (%d bytes), require >= %d bits (>= %d bytes)", keyBits, len(nBytes), minThresholdModulusBits, minThresholdModulusBytes)
	}
	canon, err := handle.MarshalJSON()
	if err != nil {
		return nil, fmt.Errorf("encode threshold_public_key: %w", err)
	}
	var params thresholdPKParams
	if err := json.Unmarshal(canon, &params); err != nil {
		return nil, fmt.Errorf("decode threshold_public_key parameters: %w", err)
	}
	if len(params.VerificationKeys) != handle.Total() {
		return nil, fmt.Errorf("threshold verification_keys count %d != total %d", len(params.VerificationKeys), handle.Total())
	}
	return &thresholdPKView{
		handle: handle,
		params: params,
		nLen:   len(nBytes),
		bits:   keyBits,
	}, nil
}

type thresholdPKParams struct {
	N                []byte   `json:"n"`
	V                []byte   `json:"v"`
	Threshold        int      `json:"threshold"`
	Total            int      `json:"total"`
	VerificationKeys [][]byte `json:"verification_keys"`
}

type thresholdPKView struct {
	handle *nex.ThresholdPublicKeyHandle
	params thresholdPKParams
	nLen   int
	bits   int
}

func (v *thresholdPKView) NBytes() []byte { return v.handle.NBytes() }
func (v *thresholdPKView) KeySize() int   { return v.bits }

type custodianSecretHandle struct {
	mu           sync.Mutex
	wiped        bool
	index        int
	actor        string
	pkView       *thresholdPKView
	authorities  []nex.ThresholdAuthority
	identity     nex.Identity
	shareBytes   []byte
	shareInt     *big.Int
	rawFileBytes []byte
}

func (s *custodianSecretHandle) Wipe() {
	if s == nil {
		return
	}
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.wiped {
		return
	}
	wipeCustodianBigInt(s.shareInt)
	s.shareInt = nil
	clear(s.shareBytes)
	s.shareBytes = nil
	clear(s.rawFileBytes)
	s.rawFileBytes = nil
	clear(s.identity.Signing)
	clear(s.identity.Encryption)
	s.identity = nex.Identity{}
	s.wiped = true
}

func wipeCustodianBigInt(x *big.Int) {
	if x == nil {
		return
	}
	clear(x.Bits())
	x.SetInt64(0)
}

func loadExternal0600ShareFile(
	path string,
	acc thresholdAccordJSON,
	fallbackPKRaw json.RawMessage,
	fallbackAuths []nex.ThresholdAuthority,
) (*custodianSecretHandle, error) {
	clean := filepath.Clean(strings.TrimSpace(path))
	if clean == "" || clean == "." {
		return nil, errors.New("share_file path is required")
	}
	info, err := os.Lstat(clean)
	if err != nil {
		return nil, fmt.Errorf("stat share_file %q: %w", clean, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return nil, fmt.Errorf("refusing symlink share_file %q", clean)
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("refusing non-regular share_file %q", clean)
	}
	if perm := info.Mode().Perm(); perm != 0o600 {
		return nil, fmt.Errorf("share_file %q has insecure permissions %04o (require strict 0600)", clean, perm)
	}
	if info.Size() <= 0 || info.Size() > maxThresholdShareFileBytes {
		return nil, fmt.Errorf("share_file %q size %d out of bounds (1..%d)", clean, info.Size(), maxThresholdShareFileBytes)
	}

	f, err := os.Open(clean)
	if err != nil {
		return nil, fmt.Errorf("open share_file %q: %w", clean, err)
	}
	raw, readErr := io.ReadAll(io.LimitReader(f, maxThresholdShareFileBytes+1))
	_ = f.Close()
	if readErr != nil {
		clear(raw)
		return nil, fmt.Errorf("read share_file %q: %w", clean, readErr)
	}
	if len(raw) > maxThresholdShareFileBytes {
		clear(raw)
		return nil, fmt.Errorf("share_file %q exceeds %d byte cap", clean, maxThresholdShareFileBytes)
	}

	var doc ExternalThresholdShareFile
	if err := json.Unmarshal(raw, &doc); err != nil {
		clear(raw)
		return nil, fmt.Errorf("parse share_file %q: %w", clean, err)
	}
	if doc.AccordID != "" && acc.AccordID != "" && doc.AccordID != acc.AccordID {
		clear(raw)
		return nil, fmt.Errorf("share_file accord_id %q mismatches target %q", doc.AccordID, acc.AccordID)
	}
	if doc.GateID != "" && acc.GateID != "" && doc.GateID != acc.GateID {
		clear(raw)
		return nil, fmt.Errorf("share_file gate_id %q mismatches target %q", doc.GateID, acc.GateID)
	}

	pkRaw := firstRawNonNull(doc.ThresholdPublicKey, doc.PublicKey, fallbackPKRaw)
	pkView, err := parseAndValidateThresholdPK(pkRaw)
	if err != nil {
		clear(raw)
		return nil, err
	}
	if len(bytes.TrimSpace(fallbackPKRaw)) > 0 && len(bytes.TrimSpace(firstRawNonNull(doc.ThresholdPublicKey, doc.PublicKey))) > 0 {
		accordPK, err := parseAndValidateThresholdPK(fallbackPKRaw)
		if err != nil {
			clear(raw)
			return nil, err
		}
		if !pkView.handle.Equal(accordPK.handle) {
			clear(raw)
			return nil, errors.New("share_file threshold_public_key does not match Accord public key")
		}
	}

	pk := pkView.handle
	if wantT := max(acc.ThresholdT, acc.Threshold); wantT > 0 && pk.Threshold() != wantT {
		clear(raw)
		return nil, fmt.Errorf("threshold mismatch: key t=%d, accord t=%d", pk.Threshold(), wantT)
	}
	if wantN := max(acc.ThresholdN, acc.TotalAuthorities); wantN > 0 && pk.Total() != wantN {
		clear(raw)
		return nil, fmt.Errorf("total authorities mismatch: key n=%d, accord n=%d", pk.Total(), wantN)
	}

	authorities := doc.ThresholdAuthorities
	if len(authorities) == 0 {
		authorities = doc.Authorities
	}
	if len(authorities) == 0 {
		authorities = fallbackAuths
	}
	roster, err := validateThresholdCustodianRoster(pk.Total(), authorities)
	if err != nil {
		clear(raw)
		return nil, err
	}

	idx := doc.AuthorityIndex
	if idx == 0 {
		idx = doc.Index
	}
	if idx < 1 || idx > pk.Total() {
		clear(raw)
		return nil, fmt.Errorf("invalid authority_index %d (must be 1..%d)", idx, pk.Total())
	}

	id, err := decodeCustodianIdentity(doc)
	if err != nil {
		clear(raw)
		return nil, err
	}
	pub, err := id.Public()
	if err != nil {
		clear(raw)
		clear(id.Signing)
		clear(id.Encryption)
		return nil, fmt.Errorf("invalid authority identity: %w", err)
	}
	if doc.AuthorityActor != "" && doc.AuthorityActor != pub.ID() {
		clear(raw)
		clear(id.Signing)
		clear(id.Encryption)
		return nil, fmt.Errorf("share_file authority_actor %q mismatches identity %q", doc.AuthorityActor, pub.ID())
	}
	var authEntry *nex.ThresholdAuthority
	for i := range roster {
		if roster[i].Index == idx {
			authEntry = &roster[i]
			break
		}
	}
	if authEntry == nil || authEntry.Actor != pub.ID() || !bytes.Equal(authEntry.Public.Signing, pub.Signing) {
		clear(raw)
		clear(id.Signing)
		clear(id.Encryption)
		return nil, fmt.Errorf("authority identity %q (index=%d) does not match pinned threshold roster", pub.ID(), idx)
	}

	shareStr := firstNonEmpty(doc.ShareBytes, doc.Share)
	shareBytes, err := decodeFlexibleKeyBytes(shareStr)
	if err != nil || len(shareBytes) == 0 {
		clear(raw)
		clear(id.Signing)
		clear(id.Encryption)
		return nil, fmt.Errorf("invalid share_bytes in share_file %q", clean)
	}
	shareInt := new(big.Int).SetBytes(shareBytes)
	if shareInt.Sign() <= 0 {
		wipeCustodianBigInt(shareInt)
		clear(shareBytes)
		clear(raw)
		clear(id.Signing)
		clear(id.Encryption)
		return nil, errors.New("non-positive threshold secret share")
	}

	// Verify Feldman verification key v_i == v^(Delta * s_i) mod N^2 before signing anything.
	params := pkView.params
	n := new(big.Int).SetBytes(params.N)
	n2 := new(big.Int).Mul(n, n)
	if shareInt.Cmp(n2) >= 0 {
		wipeCustodianBigInt(shareInt)
		clear(shareBytes)
		clear(raw)
		clear(id.Signing)
		clear(id.Encryption)
		return nil, errors.New("threshold share >= N^2")
	}
	v := new(big.Int).SetBytes(params.V)
	delta := custodianFactorialBig(params.Total)
	deltaS := new(big.Int).Mul(delta, shareInt)
	viWant := new(big.Int).SetBytes(params.VerificationKeys[idx-1])
	viGot := new(big.Int).Exp(v, deltaS, n2)
	wipeCustodianBigInt(deltaS)
	if viGot.Cmp(viWant) != 0 {
		wipeCustodianBigInt(shareInt)
		clear(shareBytes)
		clear(raw)
		clear(id.Signing)
		clear(id.Encryption)
		return nil, fmt.Errorf("threshold share failed Feldman verification key check for authority index %d", idx)
	}

	return &custodianSecretHandle{
		index:        idx,
		actor:        pub.ID(),
		pkView:       pkView,
		authorities:  roster,
		identity:     id,
		shareBytes:   shareBytes,
		shareInt:     shareInt,
		rawFileBytes: raw,
	}, nil
}

func validateThresholdCustodianRoster(total int, authorities []nex.ThresholdAuthority) ([]nex.ThresholdAuthority, error) {
	if len(authorities) != total || total < 2 {
		return nil, fmt.Errorf("threshold authorities count (%d) mismatches key total (%d)", len(authorities), total)
	}
	seenIdx := make(map[int]bool, len(authorities))
	seenActor := make(map[string]bool, len(authorities))
	out := make([]nex.ThresholdAuthority, len(authorities))
	for i, a := range authorities {
		if a.Index < 1 || a.Index > total || seenIdx[a.Index] {
			return nil, fmt.Errorf("invalid or duplicate authority index %d", a.Index)
		}
		if err := a.Public.Validate(); err != nil || a.Actor != a.Public.ID() {
			return nil, fmt.Errorf("invalid threshold authority public key at index %d", a.Index)
		}
		if seenActor[a.Actor] {
			return nil, fmt.Errorf("duplicate threshold authority actor %q", a.Actor)
		}
		seenIdx[a.Index] = true
		seenActor[a.Actor] = true
		out[i] = nex.ThresholdAuthority{
			Index:  a.Index,
			Actor:  a.Actor,
			Public: nex.Public{Signing: slices.Clone(a.Public.Signing), Encryption: slices.Clone(a.Public.Encryption)},
		}
	}
	slices.SortFunc(out, func(a, b nex.ThresholdAuthority) int { return cmp.Compare(a.Index, b.Index) })
	return out, nil
}

func decodeCustodianIdentity(doc ExternalThresholdShareFile) (nex.Identity, error) {
	if doc.Identity != nil && len(doc.Identity.Signing) > 0 {
		id := nex.Identity{
			Signing:    slices.Clone(doc.Identity.Signing),
			Encryption: slices.Clone(doc.Identity.Encryption),
		}
		if _, err := id.Public(); err != nil {
			clear(id.Signing)
			clear(id.Encryption)
			return nex.Identity{}, err
		}
		return id, nil
	}
	sigRaw, err := decodeFlexibleKeyBytes(doc.SigningKey)
	if err != nil {
		return nex.Identity{}, fmt.Errorf("invalid signing_key: %w", err)
	}
	if len(sigRaw) == ed25519.SeedSize {
		sigRaw = ed25519.NewKeyFromSeed(sigRaw)
	}
	if len(sigRaw) != ed25519.PrivateKeySize {
		clear(sigRaw)
		return nex.Identity{}, errors.New("signing_key must be 32-byte seed or 64-byte Ed25519 private key")
	}
	encRaw, err := decodeFlexibleKeyBytes(doc.EncryptionKey)
	if err != nil || len(encRaw) != 32 {
		clear(sigRaw)
		clear(encRaw)
		return nex.Identity{}, errors.New("encryption_key must be 32-byte X25519 private key")
	}
	id := nex.Identity{Signing: sigRaw, Encryption: encRaw}
	if _, err := id.Public(); err != nil {
		clear(id.Signing)
		clear(id.Encryption)
		return nex.Identity{}, err
	}
	return id, nil
}

func decodeFlexibleKeyBytes(raw string) ([]byte, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return nil, errors.New("empty key bytes")
	}
	if len(s)%2 == 0 {
		if b, err := hex.DecodeString(s); err == nil {
			return b, nil
		}
	}
	for _, enc := range []*base64.Encoding{base64.StdEncoding, base64.RawStdEncoding, base64.URLEncoding, base64.RawURLEncoding} {
		if b, err := enc.DecodeString(s); err == nil {
			return b, nil
		}
	}
	return nil, errors.New("expected hex or base64 bytes")
}

// WriteExternalThresholdShareFile writes an ExternalThresholdShareFile atomically with strict 0600 permissions.
func WriteExternalThresholdShareFile(path string, file ExternalThresholdShareFile) error {
	clean := filepath.Clean(strings.TrimSpace(path))
	if clean == "" || clean == "." {
		return errors.New("path is required")
	}
	raw, err := json.MarshalIndent(file, "", "  ")
	if err != nil {
		return err
	}
	defer clear(raw)
	tmp, err := os.CreateTemp(filepath.Dir(clean), ".thresh-share-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(raw); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, clean); err != nil {
		return err
	}
	cleanup = false
	return nil
}
