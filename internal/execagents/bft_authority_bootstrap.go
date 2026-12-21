package execagents

import (
	"bytes"
	"crypto/ed25519"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nexum/v3/nex"
)

func (e *BFTAuthorityEngine) ensureInitialized(
	in BFTAuthorityInput,
	swarmID string,
	meta map[string]string,
	auth activeconv.ExecAuthEnvelope,
	status *BFTAuthorityStatusResponse,
	now time.Time,
) error {
	e.mu.Lock()
	defer e.mu.Unlock()

	activeDir := ""
	if e.rt != nil {
		activeDir = e.rt.stateDir
	}
	stateDir := e.resolveStateDir(in, swarmID, auth, meta, activeDir)
	if in.RequirePersistence && stateDir == "" {
		return errors.New("state_dir required when require_persistence=true")
	}

	if e.rt == nil && stateDir != "" {
		loaded, hasDisk, err := loadBFTStateFromDisk(stateDir)
		if err != nil {
			return err
		}
		if hasDisk {
			if err := verifyInputsMatchLoaded(loaded, in, swarmID, status); err != nil {
				return err
			}
			e.rt = loaded
			return nil
		}
	}

	if e.rt != nil {
		if stateDir != "" && e.rt.stateDir != "" && filepath.Clean(stateDir) != filepath.Clean(e.rt.stateDir) {
			return fmt.Errorf("cannot switch authority state_dir from %q to %q", e.rt.stateDir, stateDir)
		}
		return verifyInputsMatchLoaded(e.rt, in, swarmID, status)
	}

	clusterID := resolveClusterID(in, swarmID, status)
	if clusterID == "" {
		return errors.New("cluster_id or swarm_id is required")
	}
	rawMode := firstNonEmpty(in.ConsensusMode)
	if rawMode == "" && status != nil {
		rawMode = status.ConsensusMode
	}
	mode, err := normalizeBFTQuorumMode(rawMode)
	if err != nil {
		return err
	}

	authSet, err := resolveBFTAuthoritySet(in, status)
	if err != nil {
		return err
	}

	idObj, privKey, authorityID, err := resolveSingleAuthorityKey(in, authSet, stateDir)
	if err != nil {
		return err
	}

	cfg := nex.AuthorityClusterConfig{
		ClusterID:   clusterID,
		Mode:        mode,
		Authorities: authSet,
		InitialView: in.InitialView,
	}
	signer, err := nex.NewAuthoritySigner(cfg, authorityID, privKey)
	if err != nil {
		return fmt.Errorf("init AuthoritySigner: %w", err)
	}
	detector, err := nex.NewEquivocationDetector(authSet)
	if err != nil {
		return fmt.Errorf("init EquivocationDetector: %w", err)
	}

	rt := &bftAuthorityRuntime{
		stateDir:       stateDir,
		persistent:     stateDir != "",
		clusterID:      clusterID,
		mode:           mode,
		authorities:    authSet.Clone(),
		initialView:    in.InitialView,
		authorityID:    authorityID,
		privKey:        slices.Clone(privKey),
		signer:         signer,
		detector:       detector,
		preparedSlots:  make(map[string]nex.ConsensusVote),
		commitSlots:    make(map[string]nex.ConsensusVote),
		seenEquiv:      make(map[string]nex.EquivocationEvidence),
		emittedHazards: make(map[string]bool),
		commitsByH:     make(map[uint64][]nex.EpochCommit),
		state: BFTPersistentSafeNodeState{
			Version:          bftStateSchemaVersion,
			ClusterID:        clusterID,
			Mode:             mode,
			AuthorityID:      authorityID,
			Authorities:      authSet.Clone(),
			InitialView:      in.InitialView,
			HighestVotedView: signer.HighestView(),
			CommittedHeight:  0,
			HeadCommitHash:   nex.GenesisEpochPrevCommitHash,
		},
	}

	if rt.persistent {
		if err := initBFTPersistenceDir(stateDir, idObj, authorityID, privKey); err != nil {
			return err
		}
		if err := rt.persistRecordLocked(bftWALRecord{
			Op:           "init",
			ClusterID:    clusterID,
			Mode:         mode,
			AuthorityID:  authorityID,
			Authorities:  &authSet,
			InitialView:  in.InitialView,
			TimestampUTC: now.UTC().Format(time.RFC3339Nano),
		}, now); err != nil {
			return err
		}
	}

	e.rt = rt
	return nil
}

func verifyInputsMatchLoaded(rt *bftAuthorityRuntime, in BFTAuthorityInput, swarmID string, status *BFTAuthorityStatusResponse) error {
	if cid := strings.TrimSpace(in.ClusterID); cid != "" && cid != rt.clusterID {
		return fmt.Errorf("cluster_id mismatch %q != persisted %q", cid, rt.clusterID)
	}
	if status != nil && strings.TrimSpace(status.ClusterID) != "" && status.ClusterID != rt.clusterID {
		return fmt.Errorf("sidecar cluster_id mismatch %q != persisted %q", status.ClusterID, rt.clusterID)
	}
	if rawMode := strings.TrimSpace(in.ConsensusMode); rawMode != "" {
		m, err := normalizeBFTQuorumMode(rawMode)
		if err != nil {
			return err
		}
		if m != rt.mode {
			return fmt.Errorf("consensus_mode mismatch %q != persisted %q", m, rt.mode)
		}
	}
	if status != nil && strings.TrimSpace(status.ConsensusMode) != "" {
		if m, err := normalizeBFTQuorumMode(status.ConsensusMode); err == nil && m != rt.mode {
			return fmt.Errorf("sidecar consensus_mode mismatch %q != persisted %q", m, rt.mode)
		}
	}
	if aid := strings.TrimSpace(in.AuthorityID); aid != "" && aid != rt.authorityID {
		return fmt.Errorf("refusing multi-authority switch: %q != bound %q", aid, rt.authorityID)
	}
	if in.Identity != nil {
		pub, err := in.Identity.Public()
		if err != nil {
			return fmt.Errorf("invalid identity: %w", err)
		}
		if pub.ID() != rt.authorityID || !bytes.Equal(in.Identity.Signing, rt.privKey) {
			return fmt.Errorf("refusing key mismatch for isolated authority %q", rt.authorityID)
		}
	}
	if rawPriv := firstNonEmpty(in.PrivateKeyHex, in.PrivateKeyBase64); rawPriv != "" {
		priv, err := parseEd25519PrivateKey(in.PrivateKeyHex, in.PrivateKeyBase64)
		if err != nil {
			return err
		}
		if !bytes.Equal(priv, rt.privKey) {
			return fmt.Errorf("refusing private key mismatch for isolated authority %q", rt.authorityID)
		}
	}
	if kf := strings.TrimSpace(in.KeyFile); kf != "" {
		_, priv, id, err := loadIdentityFile(kf, rt.authorities, rt.authorityID)
		if err != nil {
			return err
		}
		if id != rt.authorityID || !bytes.Equal(priv, rt.privKey) {
			return fmt.Errorf("refusing key_file mismatch for isolated authority %q", rt.authorityID)
		}
	}
	if suppliedSet, err := resolveOptionalAuthoritySet(in, status); err != nil {
		return err
	} else if suppliedSet != nil {
		h1, _ := rt.authorities.Hash()
		h2, _ := suppliedSet.Hash()
		if h1 != h2 {
			return fmt.Errorf("authority_set hash mismatch %s != persisted %s", h2, h1)
		}
	}
	_ = swarmID
	return nil
}

func resolveClusterID(in BFTAuthorityInput, swarmID string, status *BFTAuthorityStatusResponse) string {
	if c := strings.TrimSpace(in.ClusterID); c != "" {
		return c
	}
	if status != nil && strings.TrimSpace(status.ClusterID) != "" {
		return strings.TrimSpace(status.ClusterID)
	}
	if sw := strings.TrimSpace(swarmID); sw != "" {
		return sanitizeClusterName(sw + "-authority")
	}
	return ""
}

func sanitizeClusterName(s string) string {
	var b strings.Builder
	for _, r := range strings.TrimSpace(s) {
		if (r >= 'a' && r <= 'z') || (r >= 'A' && r <= 'Z') || (r >= '0' && r <= '9') || r == '-' || r == '_' || r == '.' {
			b.WriteRune(r)
		} else {
			b.WriteByte('-')
		}
	}
	return b.String()
}

func resolveOptionalAuthoritySet(in BFTAuthorityInput, status *BFTAuthorityStatusResponse) (*nex.AuthoritySet, error) {
	if in.AuthoritySet != nil && len(in.AuthoritySet.Members) > 0 {
		s, err := nex.NewAuthoritySet(in.AuthoritySet.Members)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	if len(in.AuthorityMembers) > 0 {
		s, err := nex.NewAuthoritySet(in.AuthorityMembers)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	if len(in.AuthorityPublics) > 0 {
		s, err := nex.NewAuthoritySetFromPublics(in.AuthorityPublics)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	if status != nil && status.Authorities != nil && len(status.Authorities.Members) > 0 {
		s, err := nex.NewAuthoritySet(status.Authorities.Members)
		if err != nil {
			return nil, err
		}
		return &s, nil
	}
	return nil, nil
}

func resolveBFTAuthoritySet(in BFTAuthorityInput, status *BFTAuthorityStatusResponse) (nex.AuthoritySet, error) {
	s, err := resolveOptionalAuthoritySet(in, status)
	if err != nil {
		return nex.AuthoritySet{}, err
	}
	if s == nil {
		return nex.AuthoritySet{}, errors.New("authority_set, authority_members, or authority_publics is required")
	}
	return *s, nil
}

func resolveSingleAuthorityKey(in BFTAuthorityInput, set nex.AuthoritySet, stateDir string) (*nex.Identity, ed25519.PrivateKey, string, error) {
	if in.Identity != nil {
		pub, err := in.Identity.Public()
		if err != nil {
			return nil, nil, "", fmt.Errorf("invalid identity: %w", err)
		}
		id := pub.ID()
		if reqID := strings.TrimSpace(in.AuthorityID); reqID != "" && reqID != id {
			return nil, nil, "", fmt.Errorf("authority_id %q does not match identity public ID %q", reqID, id)
		}
		if !set.Contains(id) {
			return nil, nil, "", fmt.Errorf("identity %q is not in authority set", id)
		}
		cp := *in.Identity
		cp.Signing = slices.Clone(in.Identity.Signing)
		cp.Encryption = slices.Clone(in.Identity.Encryption)
		return &cp, ed25519.PrivateKey(slices.Clone(cp.Signing)), id, nil
	}
	if in.PrivateKeyHex != "" || in.PrivateKeyBase64 != "" {
		priv, err := parseEd25519PrivateKey(in.PrivateKeyHex, in.PrivateKeyBase64)
		if err != nil {
			return nil, nil, "", err
		}
		id, err := matchAuthorityIDForKey(set, priv, in.AuthorityID)
		if err != nil {
			return nil, nil, "", err
		}
		return nil, priv, id, nil
	}
	if kf := strings.TrimSpace(in.KeyFile); kf != "" {
		return loadIdentityFile(kf, set, in.AuthorityID)
	}
	if stateDir != "" {
		idPath := filepath.Join(stateDir, bftIdentityFileName)
		if _, err := os.Lstat(idPath); err == nil {
			return loadIdentityFile(idPath, set, in.AuthorityID)
		}
	}
	if in.GenerateIdentity {
		idObj, err := nex.NewIdentity()
		if err != nil {
			return nil, nil, "", fmt.Errorf("generate identity: %w", err)
		}
		pub, err := idObj.Public()
		if err != nil {
			return nil, nil, "", err
		}
		id := pub.ID()
		if !set.Contains(id) {
			return nil, nil, "", fmt.Errorf("generated identity %q is not in authority set", id)
		}
		return &idObj, ed25519.PrivateKey(slices.Clone(idObj.Signing)), id, nil
	}
	return nil, nil, "", errors.New("isolated authority key required (identity, private_key_hex/base64, or key_file)")
}

func parseEd25519PrivateKey(hexStr, b64Str string) (ed25519.PrivateKey, error) {
	var raw []byte
	var err error
	if h := strings.TrimSpace(hexStr); h != "" {
		raw, err = hex.DecodeString(h)
	} else if b := strings.TrimSpace(b64Str); b != "" {
		raw, err = base64.StdEncoding.DecodeString(b)
	} else {
		return nil, errors.New("empty private key")
	}
	if err != nil {
		return nil, fmt.Errorf("decode private key: %w", err)
	}
	switch len(raw) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(raw), nil
	case ed25519.PrivateKeySize:
		priv := ed25519.PrivateKey(raw)
		want := ed25519.NewKeyFromSeed(priv[:ed25519.SeedSize])
		if !bytes.Equal(want, priv) {
			return nil, errors.New("corrupt Ed25519 private key")
		}
		return priv, nil
	default:
		return nil, fmt.Errorf("invalid Ed25519 private key length %d", len(raw))
	}
}

func matchAuthorityIDForKey(set nex.AuthoritySet, priv ed25519.PrivateKey, requestedID string) (string, error) {
	pubBytes := priv.Public().(ed25519.PublicKey)
	if reqID := strings.TrimSpace(requestedID); reqID != "" {
		m, ok := set.Lookup(reqID)
		if !ok {
			return "", fmt.Errorf("%w: %q", nex.ErrUnknownAuthority, reqID)
		}
		if !bytes.Equal(m.PubKey, pubBytes) {
			return "", fmt.Errorf("%w: private key does not match authority %q", nex.ErrInvalidSignature, reqID)
		}
		return reqID, nil
	}
	for _, m := range set.Members {
		if bytes.Equal(m.PubKey, pubBytes) {
			return m.ID, nil
		}
	}
	return "", fmt.Errorf("%w: private key does not match any authority in set", nex.ErrUnknownAuthority)
}

func loadIdentityFile(path string, set nex.AuthoritySet, requestedID string) (*nex.Identity, ed25519.PrivateKey, string, error) {
	if err := validatePrivateFile(path); err != nil {
		return nil, nil, "", err
	}
	raw, err := os.ReadFile(path)
	if err != nil {
		return nil, nil, "", fmt.Errorf("read key file: %w", err)
	}
	var rec persistedAuthorityIdentity
	if err := json.Unmarshal(raw, &rec); err == nil && (rec.Identity != nil || rec.SigningKeyHex != "") {
		if rec.Digest != "" {
			want := computeIdentityDigest(rec)
			if rec.Digest != want {
				return nil, nil, "", errors.New("corrupt key file digest")
			}
		}
		if rec.Identity != nil {
			pub, err := rec.Identity.Public()
			if err != nil {
				return nil, nil, "", fmt.Errorf("key file invalid identity: %w", err)
			}
			id := pub.ID()
			if requestedID != "" && requestedID != id {
				return nil, nil, "", fmt.Errorf("authority_id mismatch %q != %q", requestedID, id)
			}
			if !set.Contains(id) {
				return nil, nil, "", fmt.Errorf("%w: %q", nex.ErrUnknownAuthority, id)
			}
			return rec.Identity, ed25519.PrivateKey(slices.Clone(rec.Identity.Signing)), id, nil
		}
		priv, err := parseEd25519PrivateKey(rec.SigningKeyHex, "")
		if err != nil {
			return nil, nil, "", err
		}
		id, err := matchAuthorityIDForKey(set, priv, firstNonEmpty(requestedID, rec.AuthorityID))
		if err != nil {
			return nil, nil, "", err
		}
		return nil, priv, id, nil
	}
	var direct nex.Identity
	if err := json.Unmarshal(raw, &direct); err == nil && len(direct.Signing) == ed25519.PrivateKeySize {
		pub, err := direct.Public()
		if err != nil {
			return nil, nil, "", fmt.Errorf("key file invalid identity: %w", err)
		}
		id := pub.ID()
		if requestedID != "" && requestedID != id {
			return nil, nil, "", fmt.Errorf("authority_id mismatch %q != %q", requestedID, id)
		}
		if !set.Contains(id) {
			return nil, nil, "", fmt.Errorf("%w: %q", nex.ErrUnknownAuthority, id)
		}
		return &direct, ed25519.PrivateKey(slices.Clone(direct.Signing)), id, nil
	}
	return nil, nil, "", errors.New("invalid authority key file format")
}
