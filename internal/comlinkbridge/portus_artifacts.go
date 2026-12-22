package comlinkbridge

import (
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"log"
	"math"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/portusfetch"
	"github.com/WillBeebe/nectere/v2/internal/telemetry"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/nexum/v3/portus"
	"golang.org/x/sys/unix"
)

const (
	// OpArtifactRangeReq requests a bounded byte range of an authorized staged
	// swarm artifact identified strictly by (swarm_id, task_name, slot, sha256).
	OpArtifactRangeReq = "artifact_range_req"
	// OpArtifactRangeResp carries the bounded range response (or wire error) for
	// a matching OpArtifactRangeReq.
	OpArtifactRangeResp = "artifact_range_resp"

	// ComlinkCapArtifactRange advertises support for resumable Portus-backed
	// OpArtifactRangeReq / OpArtifactRangeResp swarm artifact pulls.
	ComlinkCapArtifactRange = "comlink/artifact-range-v1"

	// EnvComlinkPortusThresholdBytes configures the swarm work-report payload
	// size (in bytes) above which SendWorkReport switches from the existing push
	// path to resumable Portus pull over OpArtifactRangeReq/OpArtifactRangeResp.
	// Unset, invalid, or <= 0 values (including 0) fall back to
	// DefaultPortusThresholdBytes (262144), matching NECTERE_COMLINK_GIT_REF_THRESHOLD_KB.
	EnvComlinkPortusThresholdBytes = "NECTERE_COMLINK_PORTUS_THRESHOLD_BYTES"
	// DefaultPortusThresholdBytes is the default 256 KiB Portus pull threshold.
	DefaultPortusThresholdBytes int64 = 256 << 10

	// DefaultArtifactRangeChunkBytes and MaxArtifactRangeChunkBytes reuse
	// compute.DefaultArtifactChunkBytes (24 KiB), whose base64-encoded JSON
	// response stays safely beneath FrameChunkTriggerBytes (56,000 B).
	DefaultArtifactRangeChunkBytes = compute.DefaultArtifactChunkBytes
	MaxArtifactRangeChunkBytes     = compute.DefaultArtifactChunkBytes

	workReportManifestSignDomain   = "nectere/work-report-manifest/v1"
	defaultArtifactRangeRPCTimeout = 30 * time.Second
	maxPortusAuthorizedEntries     = 256
	maxPortusStagedBytes           = 256 << 20
	maxPortusScopeTokenLen         = 256
)

var (
	// ErrArtifactRangeCircuitClosed is returned when a pending OpArtifactRangeReq
	// cannot complete because the peer circuit closed, dropped, or was replaced.
	ErrArtifactRangeCircuitClosed = errors.New("comlinkbridge: artifact range circuit closed")
	// ErrArtifactUnauthorized is returned when a peer requests an artifact range
	// that is not authorized for its (peer, swarm, task, slot, sha256) tuple.
	ErrArtifactUnauthorized = errors.New("comlinkbridge: unauthorized artifact")
)

// PortusThresholdBytesFromEnv returns the configured byte threshold above which
// swarm work-report payloads use resumable Portus pull. Payloads with
// len(content) <= threshold stay on the existing push path.
//
// Convention for 0: matching NECTERE_COMLINK_GIT_REF_THRESHOLD_KB (git_sync.go),
// unset, unparseable, or <= 0 values (including "0") return
// DefaultPortusThresholdBytes (262144 = 256 KiB).
func PortusThresholdBytesFromEnv() int64 {
	raw := strings.TrimSpace(os.Getenv(EnvComlinkPortusThresholdBytes))
	if raw == "" {
		return DefaultPortusThresholdBytes
	}
	n, err := strconv.ParseInt(raw, 10, 64)
	if err != nil || n < 1 {
		return DefaultPortusThresholdBytes
	}
	return n
}

// ArtifactRangeRequest is the wire payload for OpArtifactRangeReq.
type ArtifactRangeRequest struct {
	RequestID string `json:"request_id"`
	SwarmID   string `json:"swarm_id"`
	TaskName  string `json:"task_name"`
	Slot      string `json:"slot,omitempty"`
	SHA256    string `json:"sha256"`
	Offset    int64  `json:"offset"`
	Length    int    `json:"length"`
}

// ArtifactRangeResponse is the wire payload for OpArtifactRangeResp.
type ArtifactRangeResponse struct {
	RequestID string `json:"request_id"`
	Data      []byte `json:"data,omitempty"`
	EOF       bool   `json:"eof,omitempty"`
	TotalSize int64  `json:"total_size,omitempty"`
	Error     string `json:"error,omitempty"`
}

// StageWorkReport carries a native V3 deliverable summary, optional signed
// StageReport, and validated EvidenceManifest inside a SignedWorkReportManifest.
type StageWorkReport struct {
	Outcome     nex.WorkOutcome           `json:"outcome"`
	Stage       string                    `json:"stage"`
	ReasonHash  string                    `json:"reason_hash"`
	Evidence    []string                  `json:"evidence,omitempty"`
	Manifest    *nex.EvidenceManifest     `json:"manifest"`
	StageReport *nex.StageReport          `json:"stage_report,omitempty"`
	Attestation *nex.ExecutionAttestation `json:"attestation,omitempty"`
}

// SignedWorkReportManifest binds a native V3 StageWorkReport and its EvidenceManifest to
// its exact (swarm, member, task, generation, slot) scope via an Ed25519 Nexum
// signature from the sending daemon's authenticated identity.
type SignedWorkReportManifest struct {
	SwarmID    string          `json:"swarm_id"`
	MemberName string          `json:"member_name"`
	TaskName   string          `json:"task_name"`
	Generation uint64          `json:"generation"`
	Slot       string          `json:"slot"`
	Report     StageWorkReport `json:"report"`
	Signature  []byte          `json:"signature"`
}

type unsignedWorkReportManifest struct {
	SwarmID    string          `json:"swarm_id"`
	MemberName string          `json:"member_name"`
	TaskName   string          `json:"task_name"`
	Generation uint64          `json:"generation"`
	Slot       string          `json:"slot"`
	Report     StageWorkReport `json:"report"`
}

type portusAuthKey struct {
	peerNum  string
	swarmID  string
	taskName string
	slot     string
	sha256   string
}

type portusAuthEntry struct {
	size      int64
	createdAt time.Time
	expiresAt time.Time
}

type pendingArtifactRangeRPC struct {
	ch      chan ArtifactRangeResponse
	peerNum string
	callID  string
	cancel  context.CancelCauseFunc
}

type peerPortusState struct {
	mu             sync.Mutex
	stageDir       string
	stageOwnedTemp bool
	recvDir        string
	recvOwnedTemp  bool
	thresholdBytes int64
	recvOpts       portus.Options
	authorized     map[portusAuthKey]portusAuthEntry
	pending        map[string]pendingArtifactRangeRPC
	onRangeResp    func(req ArtifactRangeRequest, resp *ArtifactRangeResponse) // test hook
}

type portusWorkReportProvider interface {
	preparePortusWorkReport(
		peerNum, swarmID, memberName, taskName string,
		generation uint64,
		slot, summary string,
		outcome nex.WorkOutcome,
		att *nex.ExecutionAttestation,
		report *StageWorkReport,
		signed *SignedWorkReportManifest,
		content []byte,
	) (*SignedWorkReportManifest, string, bool, error)
}

var (
	portusStateMu sync.RWMutex
	portusStates  = make(map[weak.Pointer[PeerSessions]]*peerPortusState)
)

func cleanupPeerPortusState(wp weak.Pointer[PeerSessions]) {
	portusStateMu.Lock()
	delete(portusStates, wp)
	portusStateMu.Unlock()
}

func (f *PeerSessions) getOrCreatePortusState() *peerPortusState {
	wp := weak.Make(f)
	portusStateMu.RLock()
	st := portusStates[wp]
	portusStateMu.RUnlock()
	if st != nil {
		return st
	}
	portusStateMu.Lock()
	st = portusStates[wp]
	existed := st != nil
	if !existed {
		st = &peerPortusState{
			authorized: make(map[portusAuthKey]portusAuthEntry),
			pending:    make(map[string]pendingArtifactRangeRPC),
		}
		portusStates[wp] = st
	}
	portusStateMu.Unlock()
	if !existed {
		runtime.AddCleanup(f, cleanupPeerPortusState, wp)
	}
	return st
}

func (f *PeerSessions) loadPortusState() *peerPortusState {
	if f == nil {
		return nil
	}
	wp := weak.Make(f)
	portusStateMu.RLock()
	st := portusStates[wp]
	portusStateMu.RUnlock()
	return st
}

// SetPortusDirs configures explicit private staging (sender) and receive
// (receiver) directories for Portus swarm artifact transfers. Empty strings
// leave the corresponding directory unchanged.
func (f *PeerSessions) SetPortusDirs(stageDir, recvDir string) error {
	if f == nil {
		return errors.New("comlinkbridge: federation bridge unavailable")
	}
	var realStage, realRecv string
	var err error
	if strings.TrimSpace(stageDir) != "" {
		if realStage, err = portusfetch.EnsurePrivateDirNoSymlink(stageDir); err != nil {
			return err
		}
	}
	if strings.TrimSpace(recvDir) != "" {
		if realRecv, err = portusfetch.EnsurePrivateDirNoSymlink(recvDir); err != nil {
			return err
		}
	}
	st := f.getOrCreatePortusState()
	st.mu.Lock()
	if realStage != "" {
		if st.stageOwnedTemp && st.stageDir != "" && st.stageDir != realStage {
			_ = os.RemoveAll(st.stageDir)
		}
		st.stageDir = realStage
		st.stageOwnedTemp = false
	}
	if realRecv != "" {
		if st.recvOwnedTemp && st.recvDir != "" && st.recvDir != realRecv {
			_ = os.RemoveAll(st.recvDir)
		}
		st.recvDir = realRecv
		st.recvOwnedTemp = false
	}
	st.mu.Unlock()
	return nil
}

// SetPortusThresholdBytes overrides the Portus pull threshold for this session
// instance. Passing <= 0 clears the override so PortusThresholdBytesFromEnv()
// governs.
func (f *PeerSessions) SetPortusThresholdBytes(threshold int64) {
	if f == nil {
		return
	}
	st := f.getOrCreatePortusState()
	st.mu.Lock()
	if threshold <= 0 {
		st.thresholdBytes = 0
	} else {
		st.thresholdBytes = threshold
	}
	st.mu.Unlock()
}

func (f *PeerSessions) effectivePortusThresholdBytes() int64 {
	if st := f.loadPortusState(); st != nil {
		st.mu.Lock()
		override := st.thresholdBytes
		st.mu.Unlock()
		if override > 0 {
			return override
		}
	}
	return PortusThresholdBytesFromEnv()
}

func (f *PeerSessions) closePortusState() {
	st := f.loadPortusState()
	if st == nil {
		return
	}
	st.mu.Lock()
	stageDir, stageTemp := st.stageDir, st.stageOwnedTemp
	recvDir, recvTemp := st.recvDir, st.recvOwnedTemp
	st.stageDir, st.stageOwnedTemp = "", false
	st.recvDir, st.recvOwnedTemp = "", false
	clear(st.authorized)
	var targets []pendingArtifactRangeRPC
	for id, ent := range st.pending {
		targets = append(targets, ent)
		delete(st.pending, id)
	}
	st.mu.Unlock()
	for _, ent := range targets {
		if ent.cancel != nil {
			ent.cancel(ErrArtifactRangeCircuitClosed)
		}
		select {
		case ent.ch <- ArtifactRangeResponse{Error: ErrArtifactRangeCircuitClosed.Error()}:
		default:
		}
	}
	if stageTemp && stageDir != "" {
		_ = os.RemoveAll(stageDir)
	}
	if recvTemp && recvDir != "" {
		_ = os.RemoveAll(recvDir)
	}
}

// failPendingArtifactRangeRPCsLocked cancels matching pending artifact range
// waiters while the caller holds f.mu (strict lock order: f.mu -> st.mu).
func (f *PeerSessions) failPendingArtifactRangeRPCsLocked(peerNum, callID string, reason error) {
	st := f.loadPortusState()
	if st == nil {
		return
	}
	if reason == nil {
		reason = ErrArtifactRangeCircuitClosed
	}
	errText := reason.Error()
	st.mu.Lock()
	var targets []pendingArtifactRangeRPC
	for reqID, ent := range st.pending {
		if peerNum != "" && ent.peerNum != peerNum {
			continue
		}
		if callID != "" && ent.callID != callID {
			continue
		}
		targets = append(targets, ent)
		delete(st.pending, reqID)
	}
	st.mu.Unlock()
	for _, ent := range targets {
		if ent.cancel != nil {
			ent.cancel(reason)
		}
		select {
		case ent.ch <- ArtifactRangeResponse{Error: errText}:
		default:
		}
	}
}

func (f *PeerSessions) ensurePortusDir(isStage bool) (string, error) {
	// Read StatePath before acquiring st.mu to preserve lock ordering (f.mu -> st.mu).
	var defaultBase string
	if sp := strings.TrimSpace(f.StatePath()); sp != "" {
		defaultBase = filepath.Dir(sp)
	}
	st := f.getOrCreatePortusState()
	st.mu.Lock()
	var existing string
	if isStage {
		existing = st.stageDir
	} else {
		existing = st.recvDir
	}
	if existing != "" {
		st.mu.Unlock()
		return portusfetch.EnsurePrivateDirNoSymlink(existing)
	}
	var dir string
	var owned bool
	if defaultBase != "" {
		sub := "portus_recv"
		if isStage {
			sub = "portus_stage"
		}
		dir = filepath.Join(defaultBase, sub)
	} else {
		prefix := "nectere-portus-recv-"
		if isStage {
			prefix = "nectere-portus-stage-"
		}
		tmp, err := os.MkdirTemp("", prefix)
		if err != nil {
			st.mu.Unlock()
			return "", err
		}
		dir = tmp
		owned = true
	}
	realDir, err := portusfetch.EnsurePrivateDirNoSymlink(dir)
	if err != nil {
		st.mu.Unlock()
		if owned {
			_ = os.RemoveAll(dir)
		}
		return "", err
	}
	if isStage {
		st.stageDir = realDir
		st.stageOwnedTemp = owned
	} else {
		st.recvDir = realDir
		st.recvOwnedTemp = owned
	}
	st.mu.Unlock()
	return realDir, nil
}

func normalizeArtifactSlot(slot string) string {
	s := strings.TrimSpace(slot)
	if s == "" {
		return "output"
	}
	return s
}

func validatePortusScopeToken(label, s string) error {
	if s == "" || len(s) > maxPortusScopeTokenLen {
		return fmt.Errorf("comlinkbridge: invalid %s", label)
	}
	if !utf8.ValidString(s) || s == "." || s == ".." {
		return fmt.Errorf("comlinkbridge: invalid %s", label)
	}
	if strings.ContainsAny(s, `/\`+"\x00") || strings.Contains(s, "..") {
		return fmt.Errorf("comlinkbridge: invalid %s", label)
	}
	for _, r := range s {
		if unicode.IsControl(r) {
			return fmt.Errorf("comlinkbridge: invalid %s", label)
		}
	}
	return nil
}

// BuildSignedWorkReportManifest validates report.Manifest, verifies that slot
// appears in report.Manifest.Outputs, and signs the scoped envelope with id.
func BuildSignedWorkReportManifest(
	id nex.Identity,
	swarmID, memberName, taskName string,
	generation uint64,
	slot string,
	report StageWorkReport,
) (*SignedWorkReportManifest, error) {
	if len(id.Signing) == 0 {
		return nil, errors.New("comlinkbridge: daemon signing key unavailable")
	}
	normMem := normalizeMember(memberName)
	normSlot := normalizeArtifactSlot(slot)
	if err := validatePortusScopeToken("swarm_id", swarmID); err != nil {
		return nil, err
	}
	if err := validatePortusScopeToken("member_name", normMem); err != nil {
		return nil, err
	}
	if err := validatePortusScopeToken("task_name", taskName); err != nil {
		return nil, err
	}
	if err := validatePortusScopeToken("slot", normSlot); err != nil {
		return nil, err
	}
	if report.Manifest == nil {
		return nil, errors.New("comlinkbridge: work report manifest is required")
	}
	if err := report.Manifest.Validate(); err != nil {
		return nil, fmt.Errorf("comlinkbridge: invalid work report manifest: %w", err)
	}
	found := false
	for _, out := range report.Manifest.Outputs {
		if out.Name == normSlot {
			found = true
			break
		}
	}
	if !found {
		return nil, fmt.Errorf("comlinkbridge: work report manifest missing output slot %q", normSlot)
	}
	unsigned := unsignedWorkReportManifest{
		SwarmID:    swarmID,
		MemberName: normMem,
		TaskName:   taskName,
		Generation: generation,
		Slot:       normSlot,
		Report:     report,
	}
	sig := nex.Sign(id, workReportManifestSignDomain, unsigned)
	return &SignedWorkReportManifest{
		SwarmID:    unsigned.SwarmID,
		MemberName: unsigned.MemberName,
		TaskName:   unsigned.TaskName,
		Generation: unsigned.Generation,
		Slot:       unsigned.Slot,
		Report:     report,
		Signature:  sig,
	}, nil
}

// VerifySignedWorkReportArtifact verifies signed against peerPub and the
// expected (swarmID, memberName, taskName, generation, slot) scope, validates
// the embedded EvidenceManifest, and returns the pinned lowercase 64-hex
// SHA-256 digest and exact byte size for slot.
func VerifySignedWorkReportArtifact(
	signed *SignedWorkReportManifest,
	peerPub nex.Public,
	swarmID, memberName, taskName string,
	generation uint64,
	slot string,
	maxBytes int64,
) (sha256Hex string, size int64, err error) {
	if signed == nil || len(signed.Signature) == 0 {
		return "", 0, errors.New("comlinkbridge: missing signed work report manifest")
	}
	if len(peerPub.Signing) != ed25519.PublicKeySize {
		return "", 0, errors.New("comlinkbridge: missing verified peer signing key")
	}
	wantMem := normalizeMember(memberName)
	wantSlot := normalizeArtifactSlot(slot)
	if signed.SwarmID != swarmID ||
		normalizeMember(signed.MemberName) != wantMem ||
		signed.TaskName != taskName ||
		signed.Generation != generation ||
		normalizeArtifactSlot(signed.Slot) != wantSlot {
		return "", 0, errors.New("comlinkbridge: signed work report scope mismatch")
	}
	if err := validatePortusScopeToken("swarm_id", swarmID); err != nil {
		return "", 0, err
	}
	if err := validatePortusScopeToken("task_name", taskName); err != nil {
		return "", 0, err
	}
	if err := validatePortusScopeToken("slot", wantSlot); err != nil {
		return "", 0, err
	}
	unsigned := unsignedWorkReportManifest{
		SwarmID:    signed.SwarmID,
		MemberName: signed.MemberName,
		TaskName:   signed.TaskName,
		Generation: signed.Generation,
		Slot:       signed.Slot,
		Report:     signed.Report,
	}
	if err := nex.Verify(peerPub, workReportManifestSignDomain, unsigned, signed.Signature); err != nil {
		return "", 0, fmt.Errorf("comlinkbridge: verify work report manifest signature: %w", err)
	}
	if signed.Report.Manifest == nil {
		return "", 0, errors.New("comlinkbridge: signed work report has nil evidence manifest")
	}
	if err := signed.Report.Manifest.Validate(); err != nil {
		return "", 0, fmt.Errorf("comlinkbridge: invalid signed evidence manifest: %w", err)
	}
	for _, out := range signed.Report.Manifest.Outputs {
		if out.Name != wantSlot {
			continue
		}
		if !portusfetch.IsStrictLowerHex64(out.Ref.Digest) {
			return "", 0, fmt.Errorf("comlinkbridge: invalid manifest output digest %q", out.Ref.Digest)
		}
		if out.Ref.Size > math.MaxInt64 {
			return "", 0, fmt.Errorf("comlinkbridge: manifest output size overflow %d", out.Ref.Size)
		}
		sz := int64(out.Ref.Size)
		if maxBytes > 0 && sz > maxBytes {
			return "", 0, fmt.Errorf("%w: manifest output size %d exceeds limit %d", ErrTransferTooLarge, sz, maxBytes)
		}
		return out.Ref.Digest, sz, nil
	}
	return "", 0, fmt.Errorf("comlinkbridge: signed evidence manifest missing output slot %q", wantSlot)
}

func writeStagedContentAddressed(realStageDir, shaHex string, data []byte) error {
	if !portusfetch.IsStrictLowerHex64(shaHex) {
		return fmt.Errorf("comlinkbridge: invalid staged sha256 %q", shaHex)
	}
	size := int64(len(data))
	dirFD, err := unix.Open(realStageDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return err
	}
	defer unix.Close(dirFD)

	var st unix.Stat_t
	if err := unix.Fstatat(dirFD, shaHex, &st, unix.AT_SYMLINK_NOFOLLOW); err == nil {
		if st.Mode&unix.S_IFMT != unix.S_IFREG {
			return fmt.Errorf("comlinkbridge: staged artifact %s is not a regular file", shaHex)
		}
		_, vErr := portusfetch.ReadVerifiedRegularFile(realStageDir, shaHex, shaHex, size)
		return vErr
	} else if !errors.Is(err, unix.ENOENT) {
		return err
	}

	tmpName := ".stage-" + shaHex[:12] + "-" + newMsgID()
	tmpFD, err := unix.Openat(dirFD, tmpName, unix.O_CREAT|unix.O_EXCL|unix.O_WRONLY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0o600)
	if err != nil {
		return err
	}
	defer func() { _ = unix.Unlinkat(dirFD, tmpName, 0) }()

	tmpFile := os.NewFile(uintptr(tmpFD), tmpName)
	_, writeErr := tmpFile.Write(data)
	closeErr := tmpFile.Close()
	if writeErr != nil {
		return writeErr
	}
	if closeErr != nil {
		return closeErr
	}
	if err := unix.Linkat(dirFD, tmpName, dirFD, shaHex, 0); err != nil {
		if errors.Is(err, unix.EEXIST) {
			_, vErr := portusfetch.ReadVerifiedRegularFile(realStageDir, shaHex, shaHex, size)
			return vErr
		}
		return err
	}
	return nil
}

// StageAuthorizedArtifact stores data in this session's private content-addressed
// staging directory and authorizes peerNum to pull bounded ranges for the exact
// (swarmID, taskName, slot, sha256) tuple until DefaultTransferTTL expires.
func (f *PeerSessions) StageAuthorizedArtifact(peerNum, swarmID, taskName, slot string, data []byte) (string, int64, error) {
	if f == nil {
		return "", 0, errors.New("comlinkbridge: federation bridge unavailable")
	}
	peerNum = strings.TrimSpace(peerNum)
	if peerNum == "" {
		return "", 0, errors.New("comlinkbridge: peer number is required")
	}
	normSlot := normalizeArtifactSlot(slot)
	if err := validatePortusScopeToken("swarm_id", swarmID); err != nil {
		return "", 0, err
	}
	if err := validatePortusScopeToken("task_name", taskName); err != nil {
		return "", 0, err
	}
	if err := validatePortusScopeToken("slot", normSlot); err != nil {
		return "", 0, err
	}
	size := int64(len(data))
	if f.maxTransferBytes > 0 && size > f.maxTransferBytes {
		return "", 0, fmt.Errorf("%w: artifact size %d exceeds limit %d", ErrTransferTooLarge, size, f.maxTransferBytes)
	}
	realStageDir, err := f.ensurePortusDir(true)
	if err != nil {
		return "", 0, err
	}
	sum := sha256.Sum256(data)
	shaHex := hex.EncodeToString(sum[:])
	if err := writeStagedContentAddressed(realStageDir, shaHex, data); err != nil {
		return "", 0, err
	}
	now := time.Now().UTC()
	st := f.getOrCreatePortusState()
	st.mu.Lock()
	st.authorized[portusAuthKey{
		peerNum:  peerNum,
		swarmID:  swarmID,
		taskName: taskName,
		slot:     normSlot,
		sha256:   shaHex,
	}] = portusAuthEntry{
		size:      size,
		createdAt: now,
		expiresAt: now.Add(DefaultTransferTTL),
	}
	unreferenced := evictPortusAuthorizedLocked(st, now, shaHex)
	stageDir := st.stageDir
	st.mu.Unlock()
	removeUnreferencedStagedFiles(stageDir, unreferenced)
	return shaHex, size, nil
}

func evictPortusAuthorizedLocked(st *peerPortusState, now time.Time, protectSHA string) []string {
	var removedSHAs []string
	for k, ent := range st.authorized {
		if now.After(ent.expiresAt) {
			delete(st.authorized, k)
			removedSHAs = append(removedSHAs, k.sha256)
		}
	}
	totalDistinctBytes := func() int64 {
		seen := make(map[string]int64, len(st.authorized))
		var sum int64
		for k, ent := range st.authorized {
			if _, ok := seen[k.sha256]; !ok {
				seen[k.sha256] = ent.size
				sum += ent.size
			}
		}
		return sum
	}
	for len(st.authorized) > maxPortusAuthorizedEntries || totalDistinctBytes() > maxPortusStagedBytes {
		var oldestKey portusAuthKey
		var oldestAt time.Time
		found := false
		for k, ent := range st.authorized {
			if k.sha256 == protectSHA && len(st.authorized) == 1 {
				continue
			}
			if !found || ent.createdAt.Before(oldestAt) {
				oldestKey = k
				oldestAt = ent.createdAt
				found = true
			}
		}
		if !found {
			break
		}
		delete(st.authorized, oldestKey)
		removedSHAs = append(removedSHAs, oldestKey.sha256)
	}
	if len(removedSHAs) == 0 {
		return nil
	}
	stillRef := make(map[string]struct{}, len(st.authorized))
	for k := range st.authorized {
		stillRef[k.sha256] = struct{}{}
	}
	var unref []string
	seenUnref := make(map[string]struct{})
	for _, sha := range removedSHAs {
		if _, active := stillRef[sha]; active {
			continue
		}
		if _, dup := seenUnref[sha]; dup {
			continue
		}
		seenUnref[sha] = struct{}{}
		unref = append(unref, sha)
	}
	return unref
}

func removeUnreferencedStagedFiles(stageDir string, shas []string) {
	if stageDir == "" || len(shas) == 0 {
		return
	}
	dirFD, err := unix.Open(stageDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return
	}
	defer unix.Close(dirFD)
	for _, sha := range shas {
		if portusfetch.IsStrictLowerHex64(sha) {
			_ = unix.Unlinkat(dirFD, sha, 0)
		}
	}
}

func (f *PeerSessions) evictExpiredPortusArtifacts() {
	st := f.loadPortusState()
	if st == nil {
		return
	}
	now := time.Now().UTC()
	st.mu.Lock()
	unref := evictPortusAuthorizedLocked(st, now, "")
	stageDir := st.stageDir
	st.mu.Unlock()
	removeUnreferencedStagedFiles(stageDir, unref)
}

func (f *PeerSessions) peerSupportsArtifactRange(peerNum string) bool {
	if f == nil || peerNum == "" {
		return false
	}
	f.mu.Lock()
	defer f.mu.Unlock()
	c := f.circuits[peerNum]
	if c == nil || c.protoVersion < ComlinkProtoV2 {
		return false
	}
	return capabilitySliceContains(c.peerCapabilities, ComlinkCapArtifactRange) ||
		capabilitySliceContains(c.capacity.Capabilities, ComlinkCapArtifactRange)
}

func (f *PeerSessions) preparePortusWorkReport(
	peerNum, swarmID, memberName, taskName string,
	generation uint64,
	slot, summary string,
	outcome nex.WorkOutcome,
	att *nex.ExecutionAttestation,
	report *StageWorkReport,
	signed *SignedWorkReportManifest,
	content []byte,
) (*SignedWorkReportManifest, string, bool, error) {
	if int64(len(content)) <= f.effectivePortusThresholdBytes() {
		return nil, "", false, nil
	}
	if !f.peerSupportsArtifactRange(peerNum) {
		return nil, "", false, nil
	}
	if len(f.daemonID.Signing) == 0 && signed == nil {
		return nil, "", false, nil
	}
	normSlot := normalizeArtifactSlot(slot)
	shaHex, size, err := f.StageAuthorizedArtifact(peerNum, swarmID, taskName, normSlot, content)
	if err != nil {
		return nil, "", false, err
	}
	if signed != nil {
		vSHA, vSize, vErr := VerifySignedWorkReportArtifact(signed, f.daemonPub, swarmID, memberName, taskName, generation, normSlot, f.maxTransferBytes)
		if vErr != nil {
			return nil, "", false, vErr
		}
		if !portusfetch.DigestEqual(vSHA, shaHex) || vSize != size {
			return nil, "", false, errors.New("comlinkbridge: signed work report does not match payload content")
		}
		return signed, shaHex, true, nil
	}
	var wr StageWorkReport
	if report != nil {
		wr = *report
	} else {
		outOutcome := outcome
		if outOutcome == "" {
			outOutcome = nex.WorkCompleted
		}
		wr = StageWorkReport{
			Outcome:    outOutcome,
			Stage:      "report",
			ReasonHash: nex.Hash(summary),
			Evidence:   []string{shaHex},
			Manifest: &nex.EvidenceManifest{
				MethodHash: nex.Hash(workReportManifestSignDomain),
				Outputs: []nex.NamedArtifact{{
					Name: normSlot,
					Ref: nex.ArtifactRef{
						Digest:    shaHex,
						Size:      uint64(size),
						MediaType: "text/markdown",
					},
				}},
			},
			Attestation: att,
		}
	}
	builtSigned, err := BuildSignedWorkReportManifest(f.daemonID, swarmID, memberName, taskName, generation, normSlot, wr)
	if err != nil {
		return nil, "", false, err
	}
	vSHA, vSize, err := VerifySignedWorkReportArtifact(builtSigned, f.daemonPub, swarmID, memberName, taskName, generation, normSlot, f.maxTransferBytes)
	if err != nil {
		return nil, "", false, err
	}
	if !portusfetch.DigestEqual(vSHA, shaHex) || vSize != size {
		return nil, "", false, errors.New("comlinkbridge: work report manifest does not match payload content")
	}
	return builtSigned, shaHex, true, nil
}

// HandleArtifactRangeReq serves a bounded byte range strictly from the sender's
// private content-addressed staging directory for an explicitly authorized
// (peer, swarm, task, slot, sha256) tuple.
func (f *PeerSessions) HandleArtifactRangeReq(ctx context.Context, peerNum, callID string, op remoteOpMessage) error {
	if f == nil || op.ArtifactRangeReq == nil {
		return errors.New("comlinkbridge: invalid artifact_range_req")
	}
	req := *op.ArtifactRangeReq
	if strings.TrimSpace(req.RequestID) == "" || len(req.RequestID) > 128 {
		return errors.New("comlinkbridge: missing artifact_range_req request_id")
	}
	if f.isComputeScopedPeer(peerNum) {
		return ErrArtifactUnauthorized
	}
	f.mu.Lock()
	client := f.client
	c := f.circuits[peerNum]
	closed := f.closed
	var protoVer int
	callValid := false
	if !closed && client != nil && c != nil && c.state == CircuitOnline && c.helloVerified && c.protoVersion >= ComlinkProtoV2 && callID != "" && f.callToPeer[callID] == peerNum {
		callValid = c.callID == callID || (c.dataLaneByCall != nil && c.dataLaneByCall[callID] != nil)
		protoVer = c.protoVersion
	}
	f.mu.Unlock()
	if !callValid {
		return ErrArtifactRangeCircuitClosed
	}

	sendResp := func(resp ArtifactRangeResponse) error {
		resp.RequestID = req.RequestID
		msg := remoteOpMessage{
			NectereOp:         OpArtifactRangeResp,
			ProtoVersion:      protoVer,
			MsgID:             newMsgID(),
			ArtifactRangeResp: &resp,
		}
		raw, err := json.Marshal(msg)
		if err != nil {
			return err
		}
		if ShouldChunkFrame(raw) {
			return fmt.Errorf("%w: %s exceeds %d bytes", ErrFrameTooLarge, OpArtifactRangeResp, FrameChunkTriggerBytes)
		}
		return client.SayFrame(ctx, callID, string(raw))
	}

	normSlot := normalizeArtifactSlot(req.Slot)
	if validatePortusScopeToken("swarm_id", req.SwarmID) != nil ||
		validatePortusScopeToken("task_name", req.TaskName) != nil ||
		validatePortusScopeToken("slot", normSlot) != nil ||
		!portusfetch.IsStrictLowerHex64(req.SHA256) {
		_ = sendResp(ArtifactRangeResponse{Error: "invalid artifact request"})
		return ErrArtifactUnauthorized
	}
	if req.Offset < 0 || req.Length < 0 || req.Length > MaxArtifactRangeChunkBytes {
		_ = sendResp(ArtifactRangeResponse{Error: "invalid artifact range"})
		return errors.New("comlinkbridge: invalid artifact range")
	}

	st := f.loadPortusState()
	if st == nil {
		_ = sendResp(ArtifactRangeResponse{Error: "unauthorized artifact"})
		return ErrArtifactUnauthorized
	}
	now := time.Now().UTC()
	st.mu.Lock()
	ent, ok := st.authorized[portusAuthKey{
		peerNum:  peerNum,
		swarmID:  req.SwarmID,
		taskName: req.TaskName,
		slot:     normSlot,
		sha256:   req.SHA256,
	}]
	stageDir := st.stageDir
	var expired bool
	if ok && now.After(ent.expiresAt) {
		delete(st.authorized, portusAuthKey{
			peerNum:  peerNum,
			swarmID:  req.SwarmID,
			taskName: req.TaskName,
			slot:     normSlot,
			sha256:   req.SHA256,
		})
		expired = true
	}
	st.mu.Unlock()
	if !ok || expired || stageDir == "" {
		_ = sendResp(ArtifactRangeResponse{Error: "unauthorized artifact"})
		return ErrArtifactUnauthorized
	}

	realStageDir, err := portusfetch.EnsurePrivateDirNoSymlink(stageDir)
	if err != nil {
		_ = sendResp(ArtifactRangeResponse{Error: "artifact read failed"})
		return err
	}
	length := req.Length
	if length == 0 {
		length = DefaultArtifactRangeChunkBytes
	}
	data, eof, totalSize, err := compute.ReadArtifactChunk(realStageDir, req.SHA256, req.Offset, length)
	if err != nil {
		_ = sendResp(ArtifactRangeResponse{Error: "artifact read failed"})
		return err
	}
	if totalSize != ent.size {
		_ = sendResp(ArtifactRangeResponse{Error: "artifact size mismatch"})
		return errors.New("comlinkbridge: staged artifact size mismatch")
	}
	resp := ArtifactRangeResponse{
		RequestID: req.RequestID,
		Data:      data,
		EOF:       eof,
		TotalSize: totalSize,
	}
	st.mu.Lock()
	hook := st.onRangeResp
	st.mu.Unlock()
	if hook != nil {
		hook(req, &resp)
	}
	return sendResp(resp)
}

// HandleArtifactRangeResp resolves an in-flight OpArtifactRangeReq waiter bound
// strictly to (peerNum, callID).
func (f *PeerSessions) HandleArtifactRangeResp(peerNum, callID string, op remoteOpMessage) error {
	if f == nil || op.ArtifactRangeResp == nil {
		return errors.New("comlinkbridge: invalid artifact_range_resp")
	}
	resp := *op.ArtifactRangeResp
	if strings.TrimSpace(resp.RequestID) == "" {
		return errors.New("comlinkbridge: missing artifact_range_resp request_id")
	}
	st := f.loadPortusState()
	if st == nil {
		return nil
	}
	st.mu.Lock()
	ent, ok := st.pending[resp.RequestID]
	if ok && (ent.peerNum != peerNum || ent.callID != callID) {
		st.mu.Unlock()
		return errors.New("comlinkbridge: artifact_range_resp peer/call mismatch")
	}
	if ok {
		delete(st.pending, resp.RequestID)
	}
	st.mu.Unlock()
	if ok {
		select {
		case ent.ch <- resp:
		default:
		}
	}
	return nil
}

// FetchArtifactRange requests a single bounded byte range of sha256Hex from
// peerNum over its authenticated primary circuit call.
func (f *PeerSessions) FetchArtifactRange(
	ctx context.Context,
	peerNum, swarmID, taskName, slot, sha256Hex string,
	offset int64,
	length int,
) ([]byte, bool, int64, error) {
	if f == nil {
		return nil, false, 0, errors.New("comlinkbridge: federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	normSlot := normalizeArtifactSlot(slot)
	if err := validatePortusScopeToken("swarm_id", swarmID); err != nil {
		return nil, false, 0, err
	}
	if err := validatePortusScopeToken("task_name", taskName); err != nil {
		return nil, false, 0, err
	}
	if err := validatePortusScopeToken("slot", normSlot); err != nil {
		return nil, false, 0, err
	}
	if !portusfetch.IsStrictLowerHex64(sha256Hex) {
		return nil, false, 0, fmt.Errorf("comlinkbridge: invalid artifact sha256 %q", sha256Hex)
	}
	if offset < 0 {
		return nil, false, 0, errors.New("comlinkbridge: negative artifact offset")
	}
	if length == 0 {
		length = DefaultArtifactRangeChunkBytes
	}
	if length < 0 || length > MaxArtifactRangeChunkBytes {
		return nil, false, 0, fmt.Errorf("comlinkbridge: artifact range length %d exceeds limit %d", length, MaxArtifactRangeChunkBytes)
	}

	reqID := newMsgID()
	sendCtx, cancelSend := context.WithCancelCause(ctx)
	defer cancelSend(nil)
	ch := make(chan ArtifactRangeResponse, 1)
	st := f.getOrCreatePortusState()

	// Lock order: f.mu -> st.mu (matching compute_ops.go).
	f.mu.Lock()
	client := f.client
	c := f.circuits[peerNum]
	if f.closed || client == nil || c == nil || c.state != CircuitOnline || !c.helloVerified || c.protoVersion < ComlinkProtoV2 || c.callID == "" {
		f.mu.Unlock()
		return nil, false, 0, ErrArtifactRangeCircuitClosed
	}
	if !capabilitySliceContains(c.peerCapabilities, ComlinkCapArtifactRange) &&
		!capabilitySliceContains(c.capacity.Capabilities, ComlinkCapArtifactRange) {
		f.mu.Unlock()
		return nil, false, 0, errors.New("comlinkbridge: peer does not advertise artifact range capability")
	}
	callID := c.callID
	protoVer := c.protoVersion
	st.mu.Lock()
	st.pending[reqID] = pendingArtifactRangeRPC{
		ch:      ch,
		peerNum: peerNum,
		callID:  callID,
		cancel:  cancelSend,
	}
	st.mu.Unlock()
	f.mu.Unlock()
	defer func() {
		st.mu.Lock()
		delete(st.pending, reqID)
		st.mu.Unlock()
	}()

	msg := remoteOpMessage{
		NectereOp:    OpArtifactRangeReq,
		ProtoVersion: protoVer,
		MsgID:        newMsgID(),
		ArtifactRangeReq: &ArtifactRangeRequest{
			RequestID: reqID,
			SwarmID:   swarmID,
			TaskName:  taskName,
			Slot:      normSlot,
			SHA256:    sha256Hex,
			Offset:    offset,
			Length:    length,
		},
	}
	raw, err := json.Marshal(msg)
	if err != nil {
		return nil, false, 0, err
	}
	if ShouldChunkFrame(raw) {
		return nil, false, 0, fmt.Errorf("%w: %s exceeds %d bytes", ErrFrameTooLarge, OpArtifactRangeReq, FrameChunkTriggerBytes)
	}
	if err := client.SayFrame(sendCtx, callID, string(raw)); err != nil {
		if cause := context.Cause(sendCtx); cause != nil && ctx.Err() == nil {
			return nil, false, 0, cause
		}
		if !isClientConnected(client) {
			return nil, false, 0, ErrArtifactRangeCircuitClosed
		}
		return nil, false, 0, err
	}
	select {
	case resp := <-ch:
		if resp.Error != "" {
			if strings.Contains(resp.Error, "unauthorized") {
				return nil, false, 0, fmt.Errorf("%w: %s", ErrArtifactUnauthorized, resp.Error)
			}
			return nil, false, 0, errors.New(resp.Error)
		}
		if resp.TotalSize < 0 || len(resp.Data) > length {
			return nil, false, 0, errors.New("comlinkbridge: invalid artifact range response")
		}
		return resp.Data, resp.EOF, resp.TotalSize, nil
	case <-sendCtx.Done():
		if cause := context.Cause(sendCtx); cause != nil && ctx.Err() == nil {
			return nil, false, 0, cause
		}
		return nil, false, 0, ctx.Err()
	case <-client.Done():
		return nil, false, 0, ErrArtifactRangeCircuitClosed
	}
}

// PullVerifiedArtifact verifies signed against peerNum's authenticated Ed25519
// public key from the live circuit, extracts the pinned (sha256, size) from its
// EvidenceManifest, and pulls the artifact resumably into destPath via
// portusfetch.Receive. Pre-existing destination files are left untouched
// (returning os.ErrExist).
func (f *PeerSessions) PullVerifiedArtifact(
	ctx context.Context,
	peerNum, swarmID, memberName, taskName string,
	generation uint64,
	slot string,
	signed *SignedWorkReportManifest,
	destPath string,
	opts portus.Options,
) (portus.Result, error) {
	if f == nil {
		return portus.Result{}, errors.New("comlinkbridge: federation bridge unavailable")
	}
	if ctx == nil {
		ctx = context.Background()
	}
	f.mu.Lock()
	c := f.circuits[peerNum]
	var peerPub nex.Public
	var hasKey bool
	if c != nil && c.helloVerified && c.peerPub != nil {
		peerPub = *c.peerPub
		peerPub.Signing = slices.Clone(c.peerPub.Signing)
		peerPub.Encryption = slices.Clone(c.peerPub.Encryption)
		hasKey = true
	}
	maxBytes := f.maxTransferBytes
	f.mu.Unlock()
	if !hasKey {
		return portus.Result{}, errors.New("comlinkbridge: peer lacks verified public key")
	}
	shaHex, totalSize, err := VerifySignedWorkReportArtifact(signed, peerPub, swarmID, memberName, taskName, generation, slot, maxBytes)
	if err != nil {
		return portus.Result{}, err
	}
	return f.pullPinnedArtifact(ctx, peerNum, swarmID, taskName, slot, shaHex, totalSize, destPath, opts)
}

func (f *PeerSessions) pullPinnedArtifact(
	ctx context.Context,
	peerNum, swarmID, taskName, slot, shaHex string,
	totalSize int64,
	destPath string,
	opts portus.Options,
) (portus.Result, error) {
	normSlot := normalizeArtifactSlot(slot)
	fetchFn := func(fCtx context.Context, offset int64, length int) ([]byte, bool, int64, error) {
		rpcCtx := fCtx
		var cancel context.CancelFunc
		if _, hasDeadline := fCtx.Deadline(); !hasDeadline {
			rpcCtx, cancel = context.WithTimeout(fCtx, defaultArtifactRangeRPCTimeout)
			defer cancel()
		}
		return f.FetchArtifactRange(rpcCtx, peerNum, swarmID, taskName, normSlot, shaHex, offset, length)
	}
	return portusfetch.Receive(ctx, fetchFn, destPath, shaHex, totalSize, DefaultArtifactRangeChunkBytes, opts)
}

func (f *PeerSessions) pullWorkReportArtifactBytes(
	ctx context.Context,
	peerNum, swarmID, taskName, slot, wantSHA string,
	wantSize int64,
) ([]byte, error) {
	recvDir, err := f.ensurePortusDir(false)
	if err != nil {
		return nil, err
	}
	var opts portus.Options
	if st := f.loadPortusState(); st != nil {
		st.mu.Lock()
		opts = st.recvOpts
		st.mu.Unlock()
	}
	destPath := filepath.Join(recvDir, wantSHA)
	result, err := f.pullPinnedArtifact(ctx, peerNum, swarmID, taskName, slot, wantSHA, wantSize, destPath, opts)
	existed := errors.Is(err, os.ErrExist) || (err == nil && result.AlreadyPublished)
	if err != nil && !existed {
		telemetry.RecordUsage("portus_report_error", 1)
		return nil, err
	}
	data, err := portusfetch.ReadVerifiedRegularFile(recvDir, wantSHA, wantSHA, wantSize)
	if err != nil {
		telemetry.RecordUsage("portus_report_error", 1)
		return nil, err
	}
	if !existed {
		// Remove freshly published staging copy once verified into memory so
		// recvDir does not grow without bound; leave pre-existing files untouched.
		removeUnreferencedStagedFiles(recvDir, []string{wantSHA})
		telemetry.RecordUsage("portus_report_ok", 1)
		if result.ResumedBytes > 0 {
			telemetry.RecordUsage("portus_resumed_ok", 1)
			telemetry.RecordUsage("portus_resumed_bytes", uint64(result.ResumedBytes))
		}
	}
	return data, nil
}

// runWorkReportInbound executes an inbound work-report handler asynchronously
// when forceAsync is true (required for Portus pulls so the caller's event-pump
// goroutine never deadlocks waiting for OpArtifactRangeResp when
// EnableAsyncInbound was not called).
func (f *PeerSessions) runWorkReportInbound(ctx context.Context, forceAsync bool, timeout time.Duration, fn func(context.Context)) bool {
	if !forceAsync {
		return f.runAsyncInbound(ctx, asyncInboundWorkReport, timeout, fn)
	}
	f.mu.lockInternal()
	hasPool := f.asyncInboundSem != nil
	if hasPool {
		f.mu.unlockInternal()
		return f.runAsyncInbound(ctx, asyncInboundWorkReport, timeout, fn)
	}
	if f.closed {
		f.mu.unlockInternal()
		return false
	}
	f.redialWG.Add(1)
	f.mu.unlockInternal()

	baseCtx := context.Background()
	if ctx != nil {
		baseCtx = context.WithoutCancel(ctx)
	}
	select {
	case inboundControlSem <- struct{}{}:
		go func() {
			defer f.redialWG.Done()
			defer func() { <-inboundControlSem }()
			runCtx, cancel := context.WithTimeout(baseCtx, timeout)
			defer cancel()
			fn(runCtx)
		}()
		return true
	default:
		f.redialWG.Done()
		log.Printf("[comlinkbridge/federation] inbound control semaphore full; rejecting async portus work_report pull")
		return false
	}
}
