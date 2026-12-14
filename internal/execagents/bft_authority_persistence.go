package execagents

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"time"

	"github.com/WillBeebe/nexum/v3/nex"
)

func validatePrivateDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.IsDir() {
		return fmt.Errorf("state_dir %q must be a private directory (not a symlink)", dir)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("state_dir %q has insecure permissions %04o (require 0700)", dir, info.Mode().Perm())
	}
	return nil
}

func validatePrivateFile(path string) error {
	info, err := os.Lstat(path)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
		return fmt.Errorf("file %q must be a regular non-symlink file", path)
	}
	if info.Mode().Perm()&0o077 != 0 {
		return fmt.Errorf("file %q has insecure permissions %04o (require 0600)", path, info.Mode().Perm())
	}
	return nil
}

func initBFTPersistenceDir(dir string, idObj *nex.Identity, authorityID string, priv ed25519.PrivateKey) error {
	if _, err := os.Lstat(dir); errors.Is(err, os.ErrNotExist) {
		if mkErr := os.MkdirAll(dir, 0o700); mkErr != nil {
			return fmt.Errorf("create state_dir: %w", mkErr)
		}
		if chErr := os.Chmod(dir, 0o700); chErr != nil {
			return fmt.Errorf("chmod state_dir 0700: %w", chErr)
		}
	}
	if err := validatePrivateDir(dir); err != nil {
		return err
	}
	idPath := filepath.Join(dir, bftIdentityFileName)
	if _, err := os.Lstat(idPath); err == nil {
		return validatePrivateFile(idPath)
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	rec := persistedAuthorityIdentity{
		Version:      bftStateSchemaVersion,
		AuthorityID:  authorityID,
		PublicKeyHex: hex.EncodeToString(priv.Public().(ed25519.PublicKey)),
	}
	if idObj != nil {
		cp := *idObj
		cp.Signing = slices.Clone(idObj.Signing)
		cp.Encryption = slices.Clone(idObj.Encryption)
		rec.Identity = &cp
	} else {
		rec.SigningKeyHex = hex.EncodeToString(priv)
	}
	rec.Digest = computeIdentityDigest(rec)
	raw, err := json.MarshalIndent(rec, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic0600(idPath, append(raw, '\n'))
}

func writeFileAtomic0600(path string, data []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.OpenFile(filepath.Join(dir, fmt.Sprintf(".%s.tmp.%d", filepath.Base(path), time.Now().UnixNano())), os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0o600)
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Chmod(tmpName, 0o600); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	cleanup = false
	return syncDirPath(dir)
}

func appendWALRecord0600(path string, rec bftWALRecord) error {
	if info, err := os.Lstat(path); err == nil {
		if info.Mode()&os.ModeSymlink != 0 || !info.Mode().IsRegular() {
			return fmt.Errorf("wal %q must be a regular non-symlink file", path)
		}
		if info.Mode().Perm()&0o077 != 0 {
			return fmt.Errorf("wal %q has insecure permissions %04o", path, info.Mode().Perm())
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	raw, err := json.Marshal(rec)
	if err != nil {
		return err
	}
	raw = append(raw, '\n')
	f, err := os.OpenFile(path, os.O_WRONLY|os.O_CREATE|os.O_APPEND, 0o600)
	if err != nil {
		return err
	}
	defer f.Close()
	if _, err := f.Write(raw); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	return syncDirPath(filepath.Dir(path))
}

func syncDirPath(dir string) error {
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	defer d.Close()
	return d.Sync()
}

func loadBFTStateFromDisk(stateDir string) (*bftAuthorityRuntime, bool, error) {
	if _, err := os.Lstat(stateDir); errors.Is(err, os.ErrNotExist) {
		return nil, false, nil
	} else if err != nil {
		return nil, false, err
	}
	if err := validatePrivateDir(stateDir); err != nil {
		return nil, false, err
	}

	walPath := filepath.Join(stateDir, bftSafeNodeWALFile)
	statePath := filepath.Join(stateDir, bftSafeNodeStateFile)
	idPath := filepath.Join(stateDir, bftIdentityFileName)

	hasWAL := fileExistsRegular(walPath)
	hasState := fileExistsRegular(statePath)
	hasID := fileExistsRegular(idPath)
	if !hasWAL && !hasState && !hasID {
		return nil, false, nil
	}

	var diskState *BFTPersistentSafeNodeState
	if hasState {
		if err := validatePrivateFile(statePath); err != nil {
			return nil, false, err
		}
		raw, err := os.ReadFile(statePath)
		if err != nil {
			return nil, false, fmt.Errorf("read safenode state: %w", err)
		}
		var st BFTPersistentSafeNodeState
		if err := json.Unmarshal(raw, &st); err != nil {
			return nil, false, fmt.Errorf("corrupt safenode state: %w", err)
		}
		if st.Version != bftStateSchemaVersion || st.StateDigest == "" || st.StateDigest != computeSafeNodeStateDigest(st) {
			return nil, false, errors.New("corrupt safenode state digest or version")
		}
		diskState = &st
	}

	var walRecords []bftWALRecord
	if hasWAL {
		if err := validatePrivateFile(walPath); err != nil {
			return nil, false, err
		}
		rawWAL, err := os.ReadFile(walPath)
		if err != nil {
			return nil, false, fmt.Errorf("read safenode WAL: %w", err)
		}
		lines := bytes.Split(rawWAL, []byte{'\n'})
		for idx, line := range lines {
			trimmed := bytes.TrimSpace(line)
			if len(trimmed) == 0 {
				continue
			}
			var rec bftWALRecord
			if err := json.Unmarshal(trimmed, &rec); err != nil {
				return nil, false, fmt.Errorf("corrupt WAL record line %d: %w", idx+1, err)
			}
			if rec.Seq != uint64(len(walRecords)+1) || rec.Digest == "" || rec.Digest != computeWALRecordDigest(rec) {
				return nil, false, fmt.Errorf("tampered or out-of-order WAL record at seq %d", rec.Seq)
			}
			walRecords = append(walRecords, rec)
		}
	}

	if diskState != nil && uint64(len(walRecords)) < diskState.LastWALSeq {
		return nil, false, fmt.Errorf("WAL rollback detected: wal_seq=%d < state.last_wal_seq=%d", len(walRecords), diskState.LastWALSeq)
	}
	if len(walRecords) == 0 {
		if diskState != nil {
			return nil, false, errors.New("safenode state exists without WAL journal")
		}
		return nil, false, nil
	}
	initRec := walRecords[0]
	if initRec.Op != "init" || initRec.Authorities == nil {
		return nil, false, errors.New("WAL missing init record")
	}
	if err := validatePrivateFile(idPath); err != nil {
		return nil, false, err
	}
	_, priv, authID, err := loadIdentityFile(idPath, *initRec.Authorities, initRec.AuthorityID)
	if err != nil {
		return nil, false, fmt.Errorf("load isolated authority identity: %w", err)
	}
	if initRec.AuthorityID != "" && initRec.AuthorityID != authID {
		return nil, false, fmt.Errorf("identity mismatch: %q != %q", authID, initRec.AuthorityID)
	}

	rt, err := replayWAL(stateDir, priv, walRecords)
	if err != nil {
		return nil, false, err
	}
	if diskState != nil {
		if err := verifyStateMatchesSnapshot(rt, *diskState); err != nil {
			return nil, false, err
		}
	}
	if diskState == nil || uint64(len(walRecords)) > diskState.LastWALSeq {
		if err := rt.writeSnapshotLocked(time.Now().UTC()); err != nil {
			return nil, false, err
		}
	}
	return rt, true, nil
}

func fileExistsRegular(path string) bool {
	info, err := os.Lstat(path)
	return err == nil && (info.Mode()&os.ModeSymlink != 0 || info.Mode().IsRegular())
}

func replayWAL(stateDir string, priv ed25519.PrivateKey, recs []bftWALRecord) (*bftAuthorityRuntime, error) {
	init := recs[0]
	authSet, err := nex.NewAuthoritySet(init.Authorities.Members)
	if err != nil {
		return nil, err
	}
	cfg := nex.AuthorityClusterConfig{
		ClusterID:   init.ClusterID,
		Mode:        init.Mode,
		Authorities: authSet,
		InitialView: init.InitialView,
	}
	signer, err := nex.NewAuthoritySigner(cfg, init.AuthorityID, priv)
	if err != nil {
		return nil, fmt.Errorf("replay init signer: %w", err)
	}
	detector, err := nex.NewEquivocationDetector(authSet)
	if err != nil {
		return nil, fmt.Errorf("replay init detector: %w", err)
	}

	rt := &bftAuthorityRuntime{
		stateDir:       stateDir,
		persistent:     true,
		clusterID:      init.ClusterID,
		mode:           init.Mode,
		authorities:    authSet.Clone(),
		initialView:    init.InitialView,
		authorityID:    init.AuthorityID,
		privKey:        slices.Clone(priv),
		signer:         signer,
		detector:       detector,
		walSeq:         uint64(len(recs)),
		preparedSlots:  make(map[string]nex.ConsensusVote),
		commitSlots:    make(map[string]nex.ConsensusVote),
		seenEquiv:      make(map[string]nex.EquivocationEvidence),
		emittedHazards: make(map[string]bool),
		commitsByH:     make(map[uint64][]nex.EpochCommit),
		state: BFTPersistentSafeNodeState{
			Version:         bftStateSchemaVersion,
			ClusterID:       init.ClusterID,
			Mode:            init.Mode,
			AuthorityID:     init.AuthorityID,
			Authorities:     authSet.Clone(),
			InitialView:     init.InitialView,
			CommittedHeight: 0,
			HeadCommitHash:  nex.GenesisEpochPrevCommitHash,
		},
	}

	for _, rec := range recs[1:] {
		if err := rt.applyWALRecordReplay(rec); err != nil {
			return nil, fmt.Errorf("replay WAL seq=%d (%s): %w", rec.Seq, rec.Op, err)
		}
	}
	rt.syncSnapshotFieldsLocked()
	return rt, nil
}

func (rt *bftAuthorityRuntime) applyWALRecordReplay(rec bftWALRecord) error {
	switch rec.Op {
	case "sign_proposal":
		if rec.Proposal == nil {
			return errors.New("missing proposal")
		}
		signed, err := rt.signer.SignProposal(*rec.Proposal)
		if err != nil {
			return err
		}
		rt.state.SignedProposals = append(rt.state.SignedProposals, signed.Clone())
		rt.observeProposalDirectLocked(signed)

	case "vote_prepare":
		if rec.Proposal == nil {
			return errors.New("missing proposal")
		}
		rt.observeProposalDirectLocked(*rec.Proposal)
		v, err := rt.signer.VotePrepare(*rec.Proposal)
		if err != nil {
			return err
		}
		rt.recordPreparedVoteLocked(v)
		rt.observeVoteDirectLocked(v)

	case "vote_commit":
		if rec.PrepareQC == nil {
			return errors.New("missing prepare_qc")
		}
		rt.observeQCDirectLocked(*rec.PrepareQC)
		v, err := rt.signer.VoteCommit(*rec.PrepareQC)
		if err != nil {
			return err
		}
		rt.recordCommitVoteLocked(v)
		rt.observeVoteDirectLocked(v)

	case "view_change":
		vc, err := rt.signer.SignViewChange(rec.NewView)
		if err != nil {
			return err
		}
		rt.state.ViewChangeVotes = append(rt.state.ViewChangeVotes, vc.Clone())

	case "observe_commit":
		if rec.Commit == nil {
			return errors.New("missing epoch_commit")
		}
		rt.observeCommitDirectLocked(*rec.Commit)
		if err := rt.signer.ObserveCommit(*rec.Commit); err != nil {
			return err
		}
		rt.state.ObservedCommits = append(rt.state.ObservedCommits, rec.Commit.Clone())

	case "observe_proposal":
		if rec.Proposal != nil {
			rt.observeProposalDirectLocked(*rec.Proposal)
		}
	case "observe_vote":
		if rec.Vote != nil {
			rt.observeVoteDirectLocked(*rec.Vote)
		}
	case "observe_qc":
		if rec.QC != nil {
			rt.observeQCDirectLocked(*rec.QC)
		}
	case "equivocation":
		if rec.Evidence != nil {
			rt.recordEquivocationEvidenceLocked(*rec.Evidence)
		}
	case "hazard_emitted":
		if rec.Evidence != nil && rec.Evidence.ProofHash != "" {
			rt.emittedHazards[rec.Evidence.ProofHash] = true
		}
	default:
		return fmt.Errorf("unknown WAL op %q", rec.Op)
	}
	return nil
}

func verifyStateMatchesSnapshot(rt *bftAuthorityRuntime, snap BFTPersistentSafeNodeState) error {
	if snap.ClusterID != rt.clusterID || snap.Mode != rt.mode || snap.AuthorityID != rt.authorityID {
		return errors.New("safenode snapshot metadata mismatch against WAL")
	}
	h1, _ := rt.authorities.Hash()
	h2, _ := snap.Authorities.Hash()
	if h1 != h2 {
		return errors.New("safenode snapshot authority set mismatch against WAL")
	}
	if rt.walSeq == snap.LastWALSeq {
		if rt.signer.HighestView() != snap.HighestVotedView || rt.signer.CommittedHeight() != snap.CommittedHeight {
			return fmt.Errorf("safenode snapshot monotonic state mismatch: wal=(v=%d,h=%d) snap=(v=%d,h=%d)",
				rt.signer.HighestView(), rt.signer.CommittedHeight(), snap.HighestVotedView, snap.CommittedHeight)
		}
		lqc, hasLQC := rt.signer.LockedQC()
		if hasLQC != (snap.LockedQC != nil) {
			return errors.New("safenode snapshot locked_qc presence mismatch against WAL")
		}
		if hasLQC && snap.LockedQC != nil {
			hA, _ := lqc.Hash()
			hB, _ := snap.LockedQC.Hash()
			if hA != hB {
				return errors.New("safenode snapshot locked_qc hash mismatch against WAL")
			}
		}
	}
	return nil
}

func (rt *bftAuthorityRuntime) persistRecordLocked(rec bftWALRecord, now time.Time) error {
	rt.syncSnapshotFieldsLocked()
	if !rt.persistent {
		return nil
	}
	nextSeq := rt.walSeq + 1
	rec.Seq = nextSeq
	normalizeWALRecordUTC(&rec)
	rec.Digest = computeWALRecordDigest(rec)
	if err := appendWALRecord0600(filepath.Join(rt.stateDir, bftSafeNodeWALFile), rec); err != nil {
		return err
	}
	rt.walSeq = nextSeq
	return rt.writeSnapshotLocked(now)
}

func (rt *bftAuthorityRuntime) syncSnapshotFieldsLocked() {
	rt.state.Version = bftStateSchemaVersion
	rt.state.ClusterID = rt.clusterID
	rt.state.Mode = rt.mode
	rt.state.AuthorityID = rt.authorityID
	rt.state.Authorities = rt.authorities.Clone()
	rt.state.InitialView = rt.initialView
	rt.state.HighestVotedView = rt.signer.HighestView()
	rt.state.CommittedHeight = rt.signer.CommittedHeight()
	rt.state.HeadCommitHash = rt.headCommitHashLocked()
	if qc, ok := rt.signer.LockedQC(); ok {
		rt.state.LockedQC = &qc
	} else {
		rt.state.LockedQC = nil
	}
	rt.state.Equivocations = rt.allEquivocationsLocked()
	emitted := make([]string, 0, len(rt.emittedHazards))
	for k := range rt.emittedHazards {
		emitted = append(emitted, k)
	}
	slices.Sort(emitted)
	rt.state.EmittedHazardIDs = emitted
	rt.state.LastWALSeq = rt.walSeq
}

func (rt *bftAuthorityRuntime) headCommitHashLocked() string {
	if len(rt.state.ObservedCommits) == 0 {
		return nex.GenesisEpochPrevCommitHash
	}
	return rt.state.ObservedCommits[len(rt.state.ObservedCommits)-1].CommitHash
}

func (rt *bftAuthorityRuntime) writeSnapshotLocked(now time.Time) error {
	rt.syncSnapshotFieldsLocked()
	if now.IsZero() {
		now = time.Now().UTC()
	}
	rt.state.UpdatedAtUTC = now.UTC().Format(time.RFC3339)
	rt.state.StateDigest = computeSafeNodeStateDigest(rt.state)
	raw, err := json.MarshalIndent(rt.state, "", "  ")
	if err != nil {
		return err
	}
	return writeFileAtomic0600(filepath.Join(rt.stateDir, bftSafeNodeStateFile), append(raw, '\n'))
}

func (rt *bftAuthorityRuntime) recordPreparedVoteLocked(v nex.ConsensusVote) {
	k := fmt.Sprintf("%d:%d", v.View, v.Height)
	if _, exists := rt.preparedSlots[k]; !exists {
		rt.preparedSlots[k] = v.Clone()
		rt.state.PreparedVotes = append(rt.state.PreparedVotes, v.Clone())
	}
}

func (rt *bftAuthorityRuntime) recordCommitVoteLocked(v nex.ConsensusVote) {
	k := fmt.Sprintf("%d:%d", v.View, v.Height)
	if _, exists := rt.commitSlots[k]; !exists {
		rt.commitSlots[k] = v.Clone()
		rt.state.CommitVotes = append(rt.state.CommitVotes, v.Clone())
	}
}

func normalizeProposalUTC(p *nex.ConsensusProposal) {
	if p != nil {
		p.TimestampUTC = p.TimestampUTC.UTC()
		normalizeQCUTC(p.JustifyQC)
	}
}

func normalizeVoteUTC(v *nex.ConsensusVote) {
	if v != nil {
		v.TimestampUTC = v.TimestampUTC.UTC()
		normalizeQCUTC(v.JustifyQC)
	}
}

func normalizeQCUTC(qc *nex.QuorumCertificate) {
	for cur, depth := qc, 0; cur != nil && depth <= 66; cur, depth = cur.JustifyQC, depth+1 {
		cur.TimestampUTC = cur.TimestampUTC.UTC()
	}
}

func normalizeCommitUTC(c *nex.EpochCommit) {
	if c != nil {
		c.TimestampUTC = c.TimestampUTC.UTC()
		normalizeQCUTC(&c.PrepareQC)
	}
}

func normalizeWALRecordUTC(rec *bftWALRecord) {
	normalizeProposalUTC(rec.Proposal)
	normalizeQCUTC(rec.PrepareQC)
	normalizeVoteUTC(rec.Vote)
	normalizeQCUTC(rec.QC)
	normalizeCommitUTC(rec.Commit)
	if rec.ViewChange != nil {
		normalizeQCUTC(rec.ViewChange.LockedQC)
	}
	if rec.Evidence != nil {
		normalizeVoteUTC(rec.Evidence.VoteA)
		normalizeVoteUTC(rec.Evidence.VoteB)
		normalizeProposalUTC(rec.Evidence.ProposalA)
		normalizeProposalUTC(rec.Evidence.ProposalB)
	}
}

func normalizeStateUTC(st *BFTPersistentSafeNodeState) {
	normalizeQCUTC(st.LockedQC)
	for i := range st.PreparedVotes {
		normalizeVoteUTC(&st.PreparedVotes[i])
	}
	for i := range st.CommitVotes {
		normalizeVoteUTC(&st.CommitVotes[i])
	}
	for i := range st.ViewChangeVotes {
		normalizeQCUTC(st.ViewChangeVotes[i].LockedQC)
	}
	for i := range st.SignedProposals {
		normalizeProposalUTC(&st.SignedProposals[i])
	}
	for i := range st.ObservedCommits {
		normalizeCommitUTC(&st.ObservedCommits[i])
	}
	for i := range st.Equivocations {
		normalizeVoteUTC(st.Equivocations[i].VoteA)
		normalizeVoteUTC(st.Equivocations[i].VoteB)
		normalizeProposalUTC(st.Equivocations[i].ProposalA)
		normalizeProposalUTC(st.Equivocations[i].ProposalB)
	}
}

func domainDigestHex(domain string, v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return ""
	}
	h := sha256.New()
	h.Write([]byte(domain))
	h.Write(raw)
	return hex.EncodeToString(h.Sum(nil))
}

func computeSafeNodeStateDigest(st BFTPersistentSafeNodeState) string {
	cp := st
	cp.StateDigest = ""
	cp.LockedQC = cloneQCPtr(st.LockedQC)
	cp.PreparedVotes = slices.Clone(st.PreparedVotes)
	cp.CommitVotes = slices.Clone(st.CommitVotes)
	cp.ViewChangeVotes = slices.Clone(st.ViewChangeVotes)
	cp.SignedProposals = slices.Clone(st.SignedProposals)
	cp.ObservedCommits = slices.Clone(st.ObservedCommits)
	cp.Equivocations = slices.Clone(st.Equivocations)
	normalizeStateUTC(&cp)
	return domainDigestHex(bftStateDomain, cp)
}

func computeWALRecordDigest(rec bftWALRecord) string {
	cp := rec
	cp.Digest = ""
	normalizeWALRecordUTC(&cp)
	return domainDigestHex(bftWALDomain, cp)
}

func computeIdentityDigest(rec persistedAuthorityIdentity) string {
	cp := rec
	cp.Digest = ""
	return domainDigestHex(bftIdentityDomain, cp)
}

func cloneQCPtr(qc *nex.QuorumCertificate) *nex.QuorumCertificate {
	if qc == nil {
		return nil
	}
	c := qc.Clone()
	return &c
}
