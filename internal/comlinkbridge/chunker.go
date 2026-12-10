package comlinkbridge

import (
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
)

const (
	// ChunkRawBytes is 40 KiB raw -> 54,616 B base64, leaving >10 KiB headroom
	// under MaxEventTextBytes (65,536 B) for JSON envelope fields.
	ChunkRawBytes = 40960

	// FrameChunkTriggerBytes triggers chunked transfer whenever a marshaled JSON
	// frame exceeds 56,000 B (accounting for JSON string escaping expansion).
	FrameChunkTriggerBytes = 56000

	// EnvMaxTransferMB overrides the per-transfer size ceiling (in MiB).
	EnvMaxTransferMB     = "NECTERE_COMLINK_MAX_TRANSFER_MB"
	DefaultMaxTransferMB          = 32
	DefaultTransferTTL            = 5 * time.Minute
	DefaultChunkRetransmitCooldown = 10 * time.Second

	ChunkKindArtifact     = "artifact"
	ChunkKindGitBundle    = "git_bundle"
	ChunkKindProofArchive = "proof_archive"

	EnvComlinkMaxInFlightTransfers = "NECTERE_COMLINK_MAX_INFLIGHT_TRANSFERS"
	maxInFlightTransfers           = 256
)

// MaxInFlightTransfersFromEnv returns the chunk reassembler's concurrent in-flight
// transfer ceiling (NECTERE_COMLINK_MAX_INFLIGHT_TRANSFERS, default 256, clamped to [16, 4096]).
func MaxInFlightTransfersFromEnv() int {
	raw := strings.TrimSpace(os.Getenv(EnvComlinkMaxInFlightTransfers))
	if raw == "" {
		return maxInFlightTransfers
	}
	n, err := strconv.Atoi(raw)
	if err != nil {
		return maxInFlightTransfers
	}
	if n < 16 {
		return 16
	}
	if n > 4096 {
		return 4096
	}
	return n
}

var (
	transferIDRegex = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
	sha256HexRegex  = regexp.MustCompile(`^[0-9a-f]{64}$`)

	// ErrTransferTooLarge is returned when a payload or reassembled stream exceeds
	// the configured NECTERE_COMLINK_MAX_TRANSFER_MB ceiling.
	ErrTransferTooLarge = errors.New("comlinkbridge: transfer exceeds NECTERE_COMLINK_MAX_TRANSFER_MB limit")
	// ErrTransferChecksumMismatch is returned when SHA256(reassembled) != TotalSHA256.
	ErrTransferChecksumMismatch = errors.New("comlinkbridge: reassembled transfer SHA-256 mismatch")
	// ErrInvalidChunk is returned on malformed chunk metadata or base64 payload.
	ErrInvalidChunk = errors.New("comlinkbridge: invalid chunk frame")
)

// ChunkFrame carries one 40 KiB raw (<= 54,616 B base64) slice of a content-addressed transfer.
type ChunkFrame struct {
	TransferID  string `json:"transfer_id"`
	Kind        string `json:"kind"` // "artifact" | "git_bundle" | "proof_archive"
	TotalSHA256 string `json:"total_sha256"`
	Index       int    `json:"index"`
	Total       int    `json:"total"`
	DataB64     string `json:"data_b64"`
}

// ChunkAck reports receiver reassembly progress for resumable retransmission after redial.
// ReceivedUpTo is the count of contiguous chunks received starting from index 0
// (i.e. every chunk index < ReceivedUpTo has been stored).
type ChunkAck struct {
	TransferID   string `json:"transfer_id"`
	ReceivedUpTo int    `json:"received_up_to"`
	Missing      []int  `json:"missing,omitempty"`
	Complete     bool   `json:"complete,omitempty"`
	Error        string `json:"error,omitempty"`
}

// MaxTransferBytesFromEnv returns the configured transfer limit in bytes
// (default 32 MiB via NECTERE_COMLINK_MAX_TRANSFER_MB).
func MaxTransferBytesFromEnv() int64 {
	mb := DefaultMaxTransferMB
	if raw := strings.TrimSpace(os.Getenv(EnvMaxTransferMB)); raw != "" {
		if n, err := strconv.Atoi(raw); err == nil && n > 0 {
			mb = n
		}
	}
	return int64(mb) << 20
}

// ShouldChunkFrame reports whether a marshaled JSON protocol frame exceeds
// FrameChunkTriggerBytes (56,000 B) and must be sent via chunked transfer.
func ShouldChunkFrame(marshaled []byte) bool {
	return len(marshaled) > FrameChunkTriggerBytes
}

func isValidChunkKind(kind string) bool {
	switch kind {
	case ChunkKindArtifact, ChunkKindGitBundle, ChunkKindProofArchive:
		return true
	default:
		return false
	}
}

func normalizeChunkKind(kind string) string {
	switch kind {
	case ChunkKindArtifact, ChunkKindGitBundle, ChunkKindProofArchive:
		return kind
	default:
		return "other"
	}
}

func observeChunkTransferTelemetry(direction, kind string, duration time.Duration, totalBytes int64, chunkCount, retransmitCount int, resumed, ok bool) {
	if duration < 0 {
		duration = 0
	}
	if totalBytes < 0 {
		totalBytes = 0
	}
	if ok {
		telemetry.Default().Comlink.ObserveChunkTransfer(duration, totalBytes, resumed)
	}
	outcome := "ok"
	if !ok {
		outcome = "error"
	}
	resumedStr := "false"
	if resumed {
		resumedStr = "true"
	}
	dir := "other"
	switch direction {
	case "inbound", "outbound":
		dir = direction
	}
	telemetry.Default().Emit(telemetry.Event{
		Component:  "comlinkbridge",
		Action:     "chunk_transfer",
		Outcome:    outcome,
		DurationMs: duration.Milliseconds(),
		Bytes:      totalBytes,
		Extra: map[string]string{
			"direction":   dir,
			"kind":        normalizeChunkKind(kind),
			"chunks":      strconv.Itoa(chunkCount),
			"retransmits": strconv.Itoa(retransmitCount),
			"resumed":     resumedStr,
		},
	})
}

func generateRandomHex(numBytes int) string {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		// Fallback to timestamp entropy if OS CSPRNG ever fails (should not happen).
		sum := sha256.Sum256([]byte(fmt.Sprintf("%d-%d", time.Now().UnixNano(), os.Getpid())))
		return hex.EncodeToString(sum[:numBytes])
	}
	return hex.EncodeToString(b)
}

// SplitIntoChunks splits payload into 40 KiB raw (54,616 B base64) ChunkFrames
// enforcing maxBytes (defaults to MaxTransferBytesFromEnv when <= 0).
func SplitIntoChunks(transferID, kind string, payload []byte, maxBytes int64) ([]ChunkFrame, string, error) {
	if !isValidChunkKind(kind) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
		return nil, "", fmt.Errorf("%w: unsupported kind %q", ErrInvalidChunk, kind)
	}
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}
	if int64(len(payload)) > maxBytes {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferTooLarge)
		return nil, "", fmt.Errorf("%w: %d > %d", ErrTransferTooLarge, len(payload), maxBytes)
	}
	if transferID == "" {
		transferID = "xfer-" + generateRandomHex(12)
	}
	if !transferIDRegex.MatchString(transferID) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
		return nil, "", fmt.Errorf("%w: invalid transfer_id %q", ErrInvalidChunk, transferID)
	}

	sum := sha256.Sum256(payload)
	totalSHA := hex.EncodeToString(sum[:])

	if len(payload) == 0 {
		return []ChunkFrame{{
			TransferID:  transferID,
			Kind:        kind,
			TotalSHA256: totalSHA,
			Index:       0,
			Total:       1,
			DataB64:     "",
		}}, totalSHA, nil
	}

	total := (len(payload) + ChunkRawBytes - 1) / ChunkRawBytes
	frames := make([]ChunkFrame, total)
	for i := 0; i < total; i++ {
		start := i * ChunkRawBytes
		end := start + ChunkRawBytes
		if end > len(payload) {
			end = len(payload)
		}
		frames[i] = ChunkFrame{
			TransferID:  transferID,
			Kind:        kind,
			TotalSHA256: totalSHA,
			Index:       i,
			Total:       total,
			DataB64:     base64.StdEncoding.EncodeToString(payload[start:end]),
		}
	}
	return frames, totalSHA, nil
}

type activeTransfer struct {
	transferID      string
	kind            string
	totalSHA256     string
	total           int
	dirPath         string
	received        []bool
	receivedCount   int
	receivedBytes   int64
	retransmitCount int
	resumed         bool
	createdAt       time.Time
	lastActivity    time.Time
}

// ChunkReassembler performs bounded, temp-dir-backed reassembly of ChunkFrames
// with SHA-256 verification, 5-minute TTL eviction, and resumable ChunkAcks.
type ChunkReassembler struct {
	mu                sync.Mutex
	tempDir           string
	ownsTempDir       bool
	maxTransferBytes  int64
	maxAggregateBytes int64
	ttl               time.Duration
	nowFunc           func() time.Time
	active            map[string]*activeTransfer
	aggregateBytes    int64
}

// NewChunkReassembler creates a temp-dir-backed ChunkReassembler.
// If tempDir is empty, a private 0700 temp directory is created and removed on Close().
func NewChunkReassembler(tempDir string, maxTransferBytes int64, ttl time.Duration) (*ChunkReassembler, error) {
	if maxTransferBytes <= 0 {
		maxTransferBytes = MaxTransferBytesFromEnv()
	}
	if ttl <= 0 {
		ttl = DefaultTransferTTL
	}
	owns := false
	if tempDir == "" {
		d, err := os.MkdirTemp("", "nectere-comlink-chunks-*")
		if err != nil {
			return nil, fmt.Errorf("create chunker temp dir: %w", err)
		}
		_ = os.Chmod(d, 0o700)
		tempDir = d
		owns = true
	} else {
		if err := os.MkdirAll(tempDir, 0o700); err != nil {
			return nil, fmt.Errorf("mkdir chunker temp dir: %w", err)
		}
	}
	maxAgg := maxTransferBytes * 4
	if maxAgg < 128<<20 {
		maxAgg = 128 << 20
	}
	if maxTransferBytes < 1<<20 {
		// Honor tight limits in unit tests while still permitting multi-transfer concurrency.
		maxAgg = maxTransferBytes * 4
		if maxAgg < maxTransferBytes {
			maxAgg = maxTransferBytes
		}
	}
	return &ChunkReassembler{
		tempDir:           tempDir,
		ownsTempDir:       owns,
		maxTransferBytes:  maxTransferBytes,
		maxAggregateBytes: maxAgg,
		ttl:               ttl,
		nowFunc:           time.Now,
		active:            make(map[string]*activeTransfer),
	}, nil
}

// SetNowFunc overrides the clock (used by deterministic TTL eviction tests).
func (r *ChunkReassembler) SetNowFunc(fn func() time.Time) {
	r.mu.Lock()
	if fn == nil {
		r.nowFunc = time.Now
	} else {
		r.nowFunc = fn
	}
	r.mu.Unlock()
}

// Receive validates and stores a single ChunkFrame using TransferID as key.
// Multi-peer callers should prefer ReceiveScoped(peerNum, frame) to isolate transfer IDs per peer.
func (r *ChunkReassembler) Receive(frame ChunkFrame) (ChunkAck, []byte, bool, error) {
	return r.ReceiveScoped("", frame)
}

// ReceiveScoped validates and stores a single ChunkFrame keyed by scope+":"+TransferID
// (isolating sender-chosen TransferIDs across distinct remote peers).
func (r *ChunkReassembler) ReceiveScoped(scope string, frame ChunkFrame) (ChunkAck, []byte, bool, error) {
	if !transferIDRegex.MatchString(frame.TransferID) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
		return ChunkAck{}, nil, false, fmt.Errorf("%w: invalid transfer_id", ErrInvalidChunk)
	}
	if !isValidChunkKind(frame.Kind) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
		return ChunkAck{TransferID: frame.TransferID}, nil, false, fmt.Errorf("%w: invalid kind %q", ErrInvalidChunk, frame.Kind)
	}
	if !sha256HexRegex.MatchString(frame.TotalSHA256) {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
		return ChunkAck{TransferID: frame.TransferID}, nil, false, fmt.Errorf("%w: invalid total_sha256", ErrInvalidChunk)
	}
	if frame.Total < 1 || frame.Index < 0 || frame.Index >= frame.Total {
		telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
		return ChunkAck{TransferID: frame.TransferID}, nil, false, fmt.Errorf("%w: invalid index %d/%d", ErrInvalidChunk, frame.Index, frame.Total)
	}

	activeKey := frame.TransferID
	if scope != "" {
		activeKey = scope + ":" + frame.TransferID
	}

	var postUnlock func()
	defer func() {
		if postUnlock != nil {
			postUnlock()
		}
	}()

	r.mu.Lock()
	defer r.mu.Unlock()

	now := r.nowFunc()
	r.evictExpiredLocked(now)

	maxChunks := int((r.maxTransferBytes+ChunkRawBytes-1)/ChunkRawBytes) + 1
	if frame.Total > maxChunks {
		postUnlock = func() { telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferTooLarge) }
		return ChunkAck{TransferID: frame.TransferID, Error: ErrTransferTooLarge.Error()}, nil, false,
			fmt.Errorf("%w: declared %d chunks exceeds max %d", ErrTransferTooLarge, frame.Total, maxChunks)
	}

	raw, err := base64.StdEncoding.DecodeString(frame.DataB64)
	if err != nil {
		postUnlock = func() { telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk) }
		return ChunkAck{TransferID: frame.TransferID, Error: ErrInvalidChunk.Error()}, nil, false,
			fmt.Errorf("%w: decode base64: %v", ErrInvalidChunk, err)
	}
	if len(raw) > ChunkRawBytes {
		postUnlock = func() { telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk) }
		return ChunkAck{TransferID: frame.TransferID, Error: ErrInvalidChunk.Error()}, nil, false,
			fmt.Errorf("%w: chunk size %d exceeds %d", ErrInvalidChunk, len(raw), ChunkRawBytes)
	}

	st, exists := r.active[activeKey]
	if !exists {
		if len(r.active) >= MaxInFlightTransfersFromEnv() {
			r.evictOldestLocked()
		}
		if int64(len(raw)) > r.maxTransferBytes {
			postUnlock = func() { telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferTooLarge) }
			return ChunkAck{TransferID: frame.TransferID, Error: ErrTransferTooLarge.Error()}, nil, false,
				fmt.Errorf("%w: chunk %d exceeds limit %d", ErrTransferTooLarge, len(raw), r.maxTransferBytes)
		}
		// Hash scoped transfer key so on-disk subdirectory path is strictly safe hex and peer-isolated.
		idHash := sha256.Sum256([]byte(activeKey))
		dirPath := filepath.Join(r.tempDir, hex.EncodeToString(idHash[:16]))
		if err := os.MkdirAll(dirPath, 0o700); err != nil {
			return ChunkAck{TransferID: frame.TransferID}, nil, false, fmt.Errorf("mkdir transfer dir: %w", err)
		}
		st = &activeTransfer{
			transferID:   frame.TransferID,
			kind:         frame.Kind,
			totalSHA256:  frame.TotalSHA256,
			total:        frame.Total,
			dirPath:      dirPath,
			received:     make([]bool, frame.Total),
			createdAt:    now,
			lastActivity: now,
		}
		r.active[activeKey] = st
	} else {
		if st.kind != frame.Kind || st.total != frame.Total || st.totalSHA256 != frame.TotalSHA256 {
			postUnlock = func() { telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk) }
			return r.buildAckLocked(st), nil, false, fmt.Errorf("%w: metadata mismatch for transfer %q", ErrInvalidChunk, frame.TransferID)
		}
		st.lastActivity = now
	}

	if !st.received[frame.Index] {
		if st.receivedBytes+int64(len(raw)) > r.maxTransferBytes {
			kind, total, recvBytes, retx, resumed, dur := st.kind, st.total, st.receivedBytes, st.retransmitCount, st.resumed, now.Sub(st.createdAt)
			r.removeTransferLocked(activeKey)
			postUnlock = func() {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferTooLarge)
				observeChunkTransferTelemetry("inbound", kind, dur, recvBytes, total, retx, resumed, false)
			}
			return ChunkAck{TransferID: frame.TransferID, Error: ErrTransferTooLarge.Error()}, nil, false,
				fmt.Errorf("%w: transfer exceeded %d bytes", ErrTransferTooLarge, r.maxTransferBytes)
		}
		// Enforce aggregate temp-dir budget by evicting oldest unrelated transfers if needed.
		for r.aggregateBytes+int64(len(raw)) > r.maxAggregateBytes && len(r.active) > 1 {
			if !r.evictOldestExcludingLocked(activeKey) {
				break
			}
		}
		if r.aggregateBytes+int64(len(raw)) > r.maxAggregateBytes {
			kind, total, recvBytes, retx, resumed, dur := st.kind, st.total, st.receivedBytes, st.retransmitCount, st.resumed, now.Sub(st.createdAt)
			r.removeTransferLocked(activeKey)
			postUnlock = func() {
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferTooLarge)
				observeChunkTransferTelemetry("inbound", kind, dur, recvBytes, total, retx, resumed, false)
			}
			return ChunkAck{TransferID: frame.TransferID, Error: ErrTransferTooLarge.Error()}, nil, false,
				fmt.Errorf("%w: aggregate temp-dir budget exceeded", ErrTransferTooLarge)
		}

		chunkFile := filepath.Join(st.dirPath, fmt.Sprintf("chunk_%06d.bin", frame.Index))
		if err := os.WriteFile(chunkFile, raw, 0o600); err != nil {
			return r.buildAckLocked(st), nil, false, fmt.Errorf("write chunk file: %w", err)
		}
		st.received[frame.Index] = true
		st.receivedCount++
		st.receivedBytes += int64(len(raw))
		r.aggregateBytes += int64(len(raw))
	} else {
		st.retransmitCount++
	}

	if st.receivedCount < st.total {
		return r.buildAckLocked(st), nil, false, nil
	}

	// All chunks present: reassemble in order and verify SHA-256.
	kind, total, recvBytes, retx, resumed, dur := st.kind, st.total, st.receivedBytes, st.retransmitCount, st.resumed, now.Sub(st.createdAt)
	data, reErr := r.reassembleLocked(st)
	r.removeTransferLocked(activeKey)
	if reErr != nil {
		errCopy := reErr
		postUnlock = func() {
			switch {
			case errors.Is(errCopy, ErrTransferChecksumMismatch):
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferChecksum)
			case errors.Is(errCopy, ErrTransferTooLarge):
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrTransferTooLarge)
			case errors.Is(errCopy, ErrInvalidChunk):
				telemetry.Default().Comlink.ObserveSentinelError(sentinelErrInvalidChunk)
			}
			observeChunkTransferTelemetry("inbound", kind, dur, recvBytes, total, retx, resumed, false)
		}
		return ChunkAck{
			TransferID: frame.TransferID,
			Error:      reErr.Error(),
		}, nil, false, reErr
	}
	dataLen := int64(len(data))
	postUnlock = func() {
		observeChunkTransferTelemetry("inbound", kind, dur, dataLen, total, retx, resumed, true)
	}
	return ChunkAck{
		TransferID:   frame.TransferID,
		ReceivedUpTo: frame.Total,
		Complete:     true,
	}, data, true, nil
}

func (r *ChunkReassembler) reassembleLocked(st *activeTransfer) ([]byte, error) {
	out := make([]byte, 0, st.receivedBytes)
	h := sha256.New()
	var totalWritten int64
	for i := 0; i < st.total; i++ {
		chunkFile := filepath.Join(st.dirPath, fmt.Sprintf("chunk_%06d.bin", i))
		f, err := os.Open(chunkFile)
		if err != nil {
			return nil, fmt.Errorf("read chunk %d: %w", i, err)
		}
		chunkBytes, err := io.ReadAll(io.LimitReader(f, ChunkRawBytes+1))
		_ = f.Close()
		if err != nil {
			return nil, fmt.Errorf("read chunk %d body: %w", i, err)
		}
		if len(chunkBytes) > ChunkRawBytes {
			return nil, fmt.Errorf("%w: on-disk chunk %d exceeds max", ErrInvalidChunk, i)
		}
		totalWritten += int64(len(chunkBytes))
		if totalWritten > r.maxTransferBytes {
			return nil, fmt.Errorf("%w: reassembled size %d > %d", ErrTransferTooLarge, totalWritten, r.maxTransferBytes)
		}
		_, _ = h.Write(chunkBytes)
		out = append(out, chunkBytes...)
	}
	actualSHA := hex.EncodeToString(h.Sum(nil))
	if actualSHA != st.totalSHA256 {
		return nil, fmt.Errorf("%w: got %s want %s", ErrTransferChecksumMismatch, actualSHA, st.totalSHA256)
	}
	return out, nil
}

func (r *ChunkReassembler) buildAckLocked(st *activeTransfer) ChunkAck {
	receivedUpTo := 0
	for receivedUpTo < st.total && st.received[receivedUpTo] {
		receivedUpTo++
	}
	var missing []int
	for i := receivedUpTo; i < st.total; i++ {
		if !st.received[i] {
			missing = append(missing, i)
		}
	}
	return ChunkAck{
		TransferID:   st.transferID,
		ReceivedUpTo: receivedUpTo,
		Missing:      missing,
		Complete:     len(missing) == 0 && st.receivedCount == st.total,
	}
}

// BuildAck synthesizes a resumable ChunkAck for an unscoped in-flight transfer.
func (r *ChunkReassembler) BuildAck(transferID string) (ChunkAck, bool) {
	return r.BuildAckScoped("", transferID)
}

// BuildAckScoped synthesizes a resumable ChunkAck for a peer-scoped in-flight transfer.
func (r *ChunkReassembler) BuildAckScoped(scope, transferID string) (ChunkAck, bool) {
	key := transferID
	if scope != "" {
		key = scope + ":" + transferID
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	r.evictExpiredLocked(r.nowFunc())
	st, ok := r.active[key]
	if !ok {
		return ChunkAck{}, false
	}
	st.resumed = true
	return r.buildAckLocked(st), true
}

// MarkScopeResumed marks all in-flight transfers for scope (e.g. a peer whose
// circuit dropped/redialed) as resumed so completion telemetry sets resumed=true.
func (r *ChunkReassembler) MarkScopeResumed(scope string) {
	if r == nil {
		return
	}
	prefix := ""
	if scope != "" {
		prefix = scope + ":"
	}
	r.mu.Lock()
	for key, st := range r.active {
		if prefix == "" || strings.HasPrefix(key, prefix) {
			st.resumed = true
		}
	}
	r.mu.Unlock()
}

// MarkAllResumed marks all in-flight inbound transfers as resumed (e.g. after handset reconnect).
func (r *ChunkReassembler) MarkAllResumed() {
	r.MarkScopeResumed("")
}

// PendingTransferIDs returns the IDs of all currently in-flight incomplete transfers.
func (r *ChunkReassembler) PendingTransferIDs() []string {
	r.mu.Lock()
	defer r.mu.Unlock()
	r.evictExpiredLocked(r.nowFunc())
	out := make([]string, 0, len(r.active))
	for id := range r.active {
		out = append(out, id)
	}
	return out
}

// EvictExpired removes all incomplete transfers idle longer than TTL and deletes their temp dirs.
func (r *ChunkReassembler) EvictExpired() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.evictExpiredLocked(r.nowFunc())
}

func (r *ChunkReassembler) evictExpiredLocked(now time.Time) int {
	evicted := 0
	for id, st := range r.active {
		if now.Sub(st.lastActivity) > r.ttl {
			r.removeTransferLocked(id)
			evicted++
		}
	}
	return evicted
}

func (r *ChunkReassembler) evictOldestLocked() bool {
	return r.evictOldestExcludingLocked("")
}

func (r *ChunkReassembler) evictOldestExcludingLocked(excludeID string) bool {
	var oldestID string
	var oldestTime time.Time
	for id, st := range r.active {
		if id == excludeID {
			continue
		}
		if oldestID == "" || st.lastActivity.Before(oldestTime) {
			oldestID = id
			oldestTime = st.lastActivity
		}
	}
	if oldestID == "" {
		return false
	}
	r.removeTransferLocked(oldestID)
	return true
}

func (r *ChunkReassembler) removeTransferLocked(id string) {
	st, ok := r.active[id]
	if !ok {
		return
	}
	r.aggregateBytes -= st.receivedBytes
	if r.aggregateBytes < 0 {
		r.aggregateBytes = 0
	}
	delete(r.active, id)
	if st.dirPath != "" {
		_ = os.RemoveAll(st.dirPath)
	}
}

// ActiveCount returns the number of incomplete in-flight transfers.
func (r *ChunkReassembler) ActiveCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.active)
}

// Close removes all in-flight temp directories (and the root temp dir if owned).
func (r *ChunkReassembler) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	for id := range r.active {
		r.removeTransferLocked(id)
	}
	owns := r.ownsTempDir
	dir := r.tempDir
	r.mu.Unlock()
	if owns && dir != "" {
		_ = os.RemoveAll(dir)
	}
}

// outboundTransfer retains chunks briefly so sender can retransmit missing indices
// on artifact_ack (resumable retransmission after circuit redial).
type outboundTransfer struct {
	peerNumber         string
	swarmID            string
	memberName         string
	taskName           string
	kind               string
	totalBytes         int64
	frames             []ChunkFrame
	createdAt          time.Time
	sendDone           bool
	lastSent           []time.Time
	lastRetx           []time.Time
	retransmitCount    int
	resumed            bool
	resumedAfterRedial bool
}

type outboundTransferSummary struct {
	kind            string
	totalBytes      int64
	chunkCount      int
	retransmitCount int
	resumed         bool
	duration        time.Duration
}

type outboundTransferCache struct {
	mu                 sync.Mutex
	ttl                time.Duration
	retransmitCooldown time.Duration
	nowFunc            func() time.Time
	maxHeld            int
	items              map[string]*outboundTransfer
}

func newOutboundTransferCache(ttl time.Duration) *outboundTransferCache {
	if ttl <= 0 {
		ttl = DefaultTransferTTL
	}
	return &outboundTransferCache{
		ttl:                ttl,
		retransmitCooldown: DefaultChunkRetransmitCooldown,
		nowFunc:            time.Now,
		maxHeld:            64,
		items:              make(map[string]*outboundTransfer),
	}
}

func (c *outboundTransferCache) now() time.Time {
	if c != nil && c.nowFunc != nil {
		return c.nowFunc()
	}
	return time.Now()
}

func (c *outboundTransferCache) Put(transferID string, item *outboundTransfer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	for id, it := range c.items {
		if now.Sub(it.createdAt) > c.ttl {
			delete(c.items, id)
		}
	}
	if len(c.items) >= c.maxHeld {
		var oldestID string
		var oldestTime time.Time
		for id, it := range c.items {
			if oldestID == "" || it.createdAt.Before(oldestTime) {
				oldestID = id
				oldestTime = it.createdAt
			}
		}
		if oldestID != "" {
			delete(c.items, oldestID)
		}
	}
	item.createdAt = now
	if len(item.frames) > 0 && len(item.lastSent) != len(item.frames) {
		item.lastSent = make([]time.Time, len(item.frames))
	}
	c.items[transferID] = item
}

// MarkSendDone marks initial chunk streaming complete and stamps any unstamped
// chunk send timestamps so trailing-suffix progress ACKs cannot trigger premature
// O(2^N) retransmission storms while chunks are still in flight.
func (c *outboundTransferCache) MarkSendDone(transferID string) {
	if c == nil || transferID == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	it, exists := c.items[transferID]
	if !exists {
		return
	}
	now := c.now()
	it.sendDone = true
	if len(it.lastSent) != len(it.frames) {
		it.lastSent = make([]time.Time, len(it.frames))
	}
	for i := range it.lastSent {
		if it.lastSent[i].IsZero() {
			it.lastSent[i] = now
		}
	}
}

// MarkPeerSendDone marks all in-flight outbound transfers for peerNumber as sendDone
// after a queued outbound flush completes.
func (c *outboundTransferCache) MarkPeerSendDone(peerNumber string) {
	if c == nil || peerNumber == "" {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	for _, it := range c.items {
		if it.peerNumber != peerNumber || it.sendDone {
			continue
		}
		it.sendDone = true
		if len(it.lastSent) != len(it.frames) {
			it.lastSent = make([]time.Time, len(it.frames))
		}
		for i := range it.lastSent {
			if it.lastSent[i].IsZero() {
				it.lastSent[i] = now
			}
		}
	}
}

func (c *outboundTransferCache) Get(transferID string) (*outboundTransfer, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, ok := c.items[transferID]
	if !ok {
		return nil, false
	}
	if c.now().Sub(it.createdAt) > c.ttl {
		delete(c.items, transferID)
		return nil, false
	}
	return it, true
}

// TakeRetransmitFrames atomically validates transfer ownership and collects missing
// chunk frames while preventing O(2^N) retransmission storms from per-chunk progress ACKs:
//   - Deduplicates repeated indices in ack.Missing.
//   - Suppresses unreceived trailing-suffix chunks (idx > highestReceived) until initial
//     send completes AND per-chunk retransmitCooldown has elapsed (unless resumedAfterRedial).
//   - Retransmits genuine interior gaps (idx < highestReceived) immediately once sendDone
//     is true, and rate-limits repeat retransmissions of any chunk to once per cooldown.
func (c *outboundTransferCache) TakeRetransmitFrames(transferID, peerNumber string, receivedUpTo int, missing []int) (frames []ChunkFrame, swarmID, memberName, taskName string, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, exists := c.items[transferID]
	if !exists || it.peerNumber != peerNumber {
		return nil, "", "", "", false
	}
	now := c.now()
	if now.Sub(it.createdAt) > c.ttl {
		delete(c.items, transferID)
		return nil, "", "", "", false
	}
	total := len(it.frames)
	if total == 0 || len(missing) == 0 {
		return nil, it.swarmID, it.memberName, it.taskName, true
	}
	cooldown := c.retransmitCooldown
	if cooldown <= 0 {
		cooldown = DefaultChunkRetransmitCooldown
	}
	missingSet := make(map[int]struct{}, len(missing))
	uniqueMissing := make([]int, 0, len(missing))
	for _, idx := range missing {
		if idx < 0 || idx >= total {
			continue
		}
		if _, dup := missingSet[idx]; dup {
			continue
		}
		missingSet[idx] = struct{}{}
		uniqueMissing = append(uniqueMissing, idx)
	}
	if len(uniqueMissing) == 0 {
		return nil, it.swarmID, it.memberName, it.taskName, true
	}
	highestReceived := -1
	for i := total - 1; i >= 0; i-- {
		if _, isMissing := missingSet[i]; !isMissing {
			highestReceived = i
			break
		}
	}
	if ru := receivedUpTo - 1; ru > highestReceived {
		if ru >= total {
			ru = total - 1
		}
		highestReceived = ru
	}
	if len(it.lastRetx) != total {
		it.lastRetx = make([]time.Time, total)
	}
	if len(it.lastSent) != total {
		it.lastSent = make([]time.Time, total)
	}
	allowRedialBypass := it.resumedAfterRedial
	for _, idx := range uniqueMissing {
		if !allowRedialBypass {
			if !it.sendDone {
				continue
			}
			if !it.lastRetx[idx].IsZero() && now.Sub(it.lastRetx[idx]) < cooldown {
				continue
			}
			if idx > highestReceived {
				sentAt := it.lastSent[idx]
				if sentAt.IsZero() {
					sentAt = it.createdAt
				}
				if now.Sub(sentAt) < cooldown {
					continue
				}
			}
		}
		it.lastRetx[idx] = now
		it.lastSent[idx] = now
		frames = append(frames, it.frames[idx])
	}
	if len(frames) > 0 {
		it.retransmitCount += len(frames)
		it.resumed = true
		it.resumedAfterRedial = false
	}
	return frames, it.swarmID, it.memberName, it.taskName, true
}

// Complete atomically removes a transfer owned by peerNumber (or any peer when
// peerNumber == "") and returns its telemetry summary.
func (c *outboundTransferCache) Complete(transferID, peerNumber string) (outboundTransferSummary, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, ok := c.items[transferID]
	if !ok {
		return outboundTransferSummary{}, false
	}
	if peerNumber != "" && it.peerNumber != peerNumber {
		return outboundTransferSummary{}, false
	}
	delete(c.items, transferID)
	kind := it.kind
	if kind == "" && len(it.frames) > 0 {
		kind = it.frames[0].Kind
	}
	return outboundTransferSummary{
		kind:            kind,
		totalBytes:      it.totalBytes,
		chunkCount:      len(it.frames),
		retransmitCount: it.retransmitCount,
		resumed:         it.resumed,
		duration:        c.now().Sub(it.createdAt),
	}, true
}

// MarkPeerResumed marks all in-flight outbound transfers for peerNumber as resumed.
func (c *outboundTransferCache) MarkPeerResumed(peerNumber string) {
	if c == nil || peerNumber == "" {
		return
	}
	c.mu.Lock()
	for _, it := range c.items {
		if it.peerNumber == peerNumber {
			it.resumed = true
			it.resumedAfterRedial = true
		}
	}
	c.mu.Unlock()
}

// MarkAllResumed marks all in-flight outbound transfers as resumed.
func (c *outboundTransferCache) MarkAllResumed() {
	if c == nil {
		return
	}
	c.mu.Lock()
	for _, it := range c.items {
		it.resumed = true
		it.resumedAfterRedial = true
	}
	c.mu.Unlock()
}

func (c *outboundTransferCache) Delete(transferID string) {
	c.mu.Lock()
	delete(c.items, transferID)
	c.mu.Unlock()
}
