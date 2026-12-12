package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/internal/telemetry"
)

const (
	ChunkRawBytes                  = 40960
	FrameChunkTriggerBytes         = 56000
	EnvMaxTransferMB               = "NECTERE_COMLINK_MAX_TRANSFER_MB"
	DefaultMaxTransferMB           = 32
	DefaultTransferTTL             = 5 * time.Minute
	DefaultStaleChunkDirMaxAge     = 24 * time.Hour
	DefaultChunkRetransmitCooldown = 10 * time.Second
	chunkTempDirPrefix             = "nectere-comlink-chunks-"

	DefaultChunkSendConcurrency    = 16
	EnvComlinkChunkSendConcurrency = "NECTERE_COMLINK_CHUNK_SEND_CONCURRENCY"
	ChunkInRAMThresholdBytes       = 4 << 20

	// Per-peer outbound transfer concurrency cap prevents 64-worker bursts from
	// overflowing the receiver's 128 MiB ChunkReassembler aggregate budget (LRU thrashing
	// livelock) or pinning >700 MiB of concurrent outbound frames on the sender.
	EnvComlinkMaxConcurrentTransfersPerPeer = "NECTERE_COMLINK_MAX_CONCURRENT_TRANSFERS_PER_PEER"
	DefaultMaxConcurrentTransfersPerPeer    = 4
	defaultOutboundTransferAckPaceTimeout   = 5 * time.Second

	ChunkKindArtifact     = "artifact"
	ChunkKindGitBundle    = "git_bundle"
	ChunkKindProofArchive = "proof_archive"

	EnvComlinkMaxInFlightTransfers = "NECTERE_COMLINK_MAX_INFLIGHT_TRANSFERS"
	maxInFlightTransfers           = 256

	// DefaultOutboundCacheMaxBytes hard-caps retained outbound retransmit payloads at 64 MiB.
	DefaultOutboundCacheMaxBytes int64 = 64 << 20

	chunkDecodeBufSize = ChunkRawBytes + 4 // >= base64.StdEncoding.DecodedLen(54616) == 40962
	chunkEncodeBufSize = 54624             // >= base64.StdEncoding.EncodedLen(40960) == 54616
)

// chunkDecodeBuf holds pooled per-call base64 decode scratch buffers.
// Never returned to callers; all bytes are copied into st.slab or written to st.file before release.
type chunkDecodeBuf struct {
	dst [chunkDecodeBufSize]byte
	src [chunkEncodeBufSize]byte
}

var (
	chunkDecodeBufPool = sync.Pool{
		New: func() any { return new(chunkDecodeBuf) },
	}
	// chunkPoolPoisonOnRelease overwrites pooled buffers with 0xDE/0xAD on release when enabled in tests
	// to detect any accidental aliasing of pooled memory by callers.
	chunkPoolPoisonOnRelease atomic.Bool
	chunkPoisonDst           = func() [chunkDecodeBufSize]byte {
		var b [chunkDecodeBufSize]byte
		for i := range b {
			b[i] = 0xDE
		}
		return b
	}()
	chunkPoisonSrc = func() [chunkEncodeBufSize]byte {
		var b [chunkEncodeBufSize]byte
		for i := range b {
			b[i] = 0xAD
		}
		return b
	}()
)

func acquireChunkDecodeBuf() *chunkDecodeBuf {
	return chunkDecodeBufPool.Get().(*chunkDecodeBuf)
}

func releaseChunkDecodeBuf(buf *chunkDecodeBuf) {
	if buf == nil {
		return
	}
	if chunkPoolPoisonOnRelease.Load() {
		copy(buf.dst[:], chunkPoisonDst[:])
		copy(buf.src[:], chunkPoisonSrc[:])
	}
	chunkDecodeBufPool.Put(buf)
}

func ChunkSendConcurrencyFromEnv() int {
	return min(max(envIntOrDefault(EnvComlinkChunkSendConcurrency, DefaultChunkSendConcurrency), 1), 64)
}

func MaxConcurrentTransfersPerPeerFromEnv() int {
	return min(max(envIntOrDefault(EnvComlinkMaxConcurrentTransfersPerPeer, DefaultMaxConcurrentTransfersPerPeer), 1), 32)
}

func envIntOrDefault(name string, def int) int {
	if n, err := strconv.Atoi(strings.TrimSpace(os.Getenv(name))); err == nil {
		return n
	}
	return def
}

func MaxInFlightTransfersFromEnv() int {
	return min(max(envIntOrDefault(EnvComlinkMaxInFlightTransfers, maxInFlightTransfers), 16), 4096)
}

var (
	transferIDRegex = regexp.MustCompile(`^[a-zA-Z0-9._-]{1,128}$`)
	sha256HexRegex  = regexp.MustCompile(`^[0-9a-f]{64}$`)

	ErrTransferTooLarge         = errors.New("comlinkbridge: transfer exceeds NECTERE_COMLINK_MAX_TRANSFER_MB limit")
	ErrTransferChecksumMismatch = errors.New("comlinkbridge: reassembled transfer SHA-256 mismatch")
	ErrInvalidChunk             = errors.New("comlinkbridge: invalid chunk frame")
)

type ChunkFrame struct {
	TransferID  string `json:"transfer_id"`
	Kind        string `json:"kind"`
	TotalSHA256 string `json:"total_sha256"`
	Index       int    `json:"index"`
	Total       int    `json:"total"`
	DataB64     string `json:"data_b64"`
}

type ChunkAck struct {
	TransferID   string `json:"transfer_id"`
	ReceivedUpTo int    `json:"received_up_to"`
	Missing      []int  `json:"missing,omitempty"`
	Complete     bool   `json:"complete,omitempty"`
	Error        string `json:"error,omitempty"`
}

func MaxTransferBytesFromEnv() int64 {
	mb := envIntOrDefault(EnvMaxTransferMB, DefaultMaxTransferMB)
	if mb <= 0 {
		mb = DefaultMaxTransferMB
	}
	return int64(mb) << 20
}

func ShouldChunkFrame(marshaled []byte) bool { return len(marshaled) > FrameChunkTriggerBytes }

func isValidChunkKind(kind string) bool {
	return kind == ChunkKindArtifact || kind == ChunkKindGitBundle || kind == ChunkKindProofArchive
}

func observeChunkTransferTelemetry(direction, kind string, duration time.Duration, totalBytes int64, chunkCount, retransmitCount int, resumed, ok bool) {
	duration, totalBytes = max(duration, 0), max(totalBytes, 0)
	outcome, dir := "error", "other"
	if ok {
		outcome = "ok"
		telemetry.Default().Comlink.ObserveChunkTransfer(duration, totalBytes, resumed)
	}
	if direction == "inbound" || direction == "outbound" {
		dir = direction
	}
	if !isValidChunkKind(kind) {
		kind = "other"
	}
	telemetry.Default().Emit(telemetry.Event{
		Component: "comlinkbridge", Action: "chunk_transfer", Outcome: outcome,
		DurationMs: duration.Milliseconds(), Bytes: totalBytes,
		Extra: map[string]string{
			"direction": dir, "kind": kind, "chunks": strconv.Itoa(chunkCount),
			"retransmits": strconv.Itoa(retransmitCount), "resumed": strconv.FormatBool(resumed),
		},
	})
}

func observeChunkSentinel(err error) {
	for _, m := range []struct {
		target error
		code   string
	}{{ErrTransferChecksumMismatch, sentinelErrTransferChecksum}, {ErrTransferTooLarge, sentinelErrTransferTooLarge}, {ErrInvalidChunk, sentinelErrInvalidChunk}} {
		if errors.Is(err, m.target) {
			telemetry.Default().Comlink.ObserveSentinelError(m.code)
			return
		}
	}
}

func generateRandomHex(numBytes int) string {
	b := make([]byte, numBytes)
	if _, err := rand.Read(b); err != nil {
		sum := sha256.Sum256([]byte(fmt.Sprintf("%d-%d", time.Now().UnixNano(), os.Getpid())))
		return hex.EncodeToString(sum[:numBytes])
	}
	return hex.EncodeToString(b)
}

func SplitIntoChunks(transferID, kind string, payload []byte, maxBytes int64) ([]ChunkFrame, string, error) {
	fail := func(sentinel error, format string, args ...any) ([]ChunkFrame, string, error) {
		err := fmt.Errorf("%w: "+format, append([]any{sentinel}, args...)...)
		observeChunkSentinel(err)
		return nil, "", err
	}
	if !isValidChunkKind(kind) {
		return fail(ErrInvalidChunk, "unsupported kind %q", kind)
	}
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}
	if int64(len(payload)) > maxBytes {
		return fail(ErrTransferTooLarge, "%d > %d", len(payload), maxBytes)
	}
	if transferID == "" {
		transferID = "xfer-" + generateRandomHex(12)
	}
	if !transferIDRegex.MatchString(transferID) {
		return fail(ErrInvalidChunk, "invalid transfer_id %q", transferID)
	}

	sum := sha256.Sum256(payload)
	totalSHA := hex.EncodeToString(sum[:])
	if len(payload) == 0 {
		return []ChunkFrame{{TransferID: transferID, Kind: kind, TotalSHA256: totalSHA, Total: 1}}, totalSHA, nil
	}
	total := (len(payload) + ChunkRawBytes - 1) / ChunkRawBytes
	frames := make([]ChunkFrame, total)
	encodeOne := func(i int) {
		start := i * ChunkRawBytes
		frames[i] = ChunkFrame{
			TransferID: transferID, Kind: kind, TotalSHA256: totalSHA,
			Index: i, Total: total, DataB64: base64.StdEncoding.EncodeToString(payload[start:min(start+ChunkRawBytes, len(payload))]),
		}
	}
	if total >= 32 {
		workers := min(runtime.GOMAXPROCS(0), 8, total)
		var next atomic.Int64
		var wg sync.WaitGroup
		for range workers {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					idx := int(next.Add(1) - 1)
					if idx >= total {
						return
					}
					encodeOne(idx)
				}
			}()
		}
		wg.Wait()
	} else {
		for i := range total {
			encodeOne(i)
		}
	}
	return frames, totalSHA, nil
}

// SendChunksPipelined dispatches chunk frames with bounded concurrency (default K=16),
// enforcing fail-fast cancellation on the first send error or context cancellation.
func SendChunksPipelined(ctx context.Context, frames []ChunkFrame, concurrency int, send func(context.Context, ChunkFrame) error) error {
	if len(frames) == 0 {
		return nil
	}
	if ctx == nil {
		ctx = context.Background()
	}
	if concurrency <= 0 {
		concurrency = ChunkSendConcurrencyFromEnv()
	}
	if concurrency == 1 || len(frames) == 1 {
		for i := range frames {
			if err := ctx.Err(); err != nil {
				return err
			}
			if err := send(ctx, frames[i]); err != nil {
				return err
			}
		}
		return nil
	}

	pctx, cancel := context.WithCancel(ctx)
	defer cancel()
	workers := min(concurrency, len(frames))
	var (
		next     atomic.Int64
		errOnce  sync.Once
		firstErr error
		wg       sync.WaitGroup
	)
	for range workers {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for {
				if pctx.Err() != nil {
					return
				}
				idx := int(next.Add(1) - 1)
				if idx >= len(frames) {
					return
				}
				if err := send(pctx, frames[idx]); err != nil {
					errOnce.Do(func() {
						firstErr = err
						cancel()
					})
					return
				}
			}
		}()
	}
	wg.Wait()
	if firstErr != nil {
		return firstErr
	}
	return ctx.Err()
}

// SendTransferPipelined splits and transmits a chunked transfer over Comlink using up to
// ChunkSendConcurrencyFromEnv() (default K=16) concurrent SayFrame RPCs while preserving
// identical framing, dual-lane routing, offline queueing, and outbound retransmit tracking.
func (f *PeerSessions) SendTransferPipelined(ctx context.Context, peerNumber, swarmID, memberName, taskName, kind string, payload []byte) (string, string, error) {
	releaseSlot, slotCircuit, slotErr := f.acquirePeerTransferSlot(ctx, peerNumber)
	if slotErr != nil {
		return "", "", slotErr
	}
	defer releaseSlot()

	frames, totalSHA, err := SplitIntoChunks("", kind, payload, f.maxTransferBytes)
	if err != nil {
		return "", "", err
	}
	transferID := frames[0].TransferID
	ackCh := make(chan struct{})
	f.outboundTransfers.Put(transferID, &outboundTransfer{
		transferID: transferID, totalSHA256: totalSHA, chunkCount: len(frames),
		peerNumber: peerNumber, swarmID: swarmID, memberName: memberName,
		taskName: taskName, kind: kind, totalBytes: int64(len(payload)),
		payload: bytes.Clone(payload), ackCh: ackCh,
	})
	f.ensureDualLaneForTransfer(ctx, peerNumber)

	f.mu.Lock()
	c := f.circuits[peerNumber]
	callID, canSendNow := "", false
	if c != nil {
		callID = f.circuitCallForOpLocked(c, OpArtifactChunk)
		canSendNow = c.answered && c.state == CircuitOnline && c.protoVersion != 0
		if slotCircuit == nil {
			slotCircuit = c
		}
	}
	f.mu.Unlock()

	if !canSendNow {
		batch := make([]queuedOutbound, 0, len(frames))
		now := time.Now().UTC()
		for i := range frames {
			fr := frames[i]
			msg := remoteOpMessage{
				NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
				SwarmID: swarmID, MemberName: memberName, TaskName: taskName, Chunk: &fr,
			}
			raw, mErr := json.Marshal(msg)
			if mErr != nil {
				return "", "", mErr
			}
			batch = append(batch, queuedOutbound{
				MsgID: msg.MsgID, Op: msg.NectereOp, SwarmID: swarmID, MemberName: memberName,
				TaskName: taskName, FrameJSON: string(raw), EnqueuedAt: now, Ephemeral: true,
			})
		}
		if err := f.enqueueOutboundChunks(peerNumber, batch); err != nil {
			f.outboundTransfers.Delete(transferID)
			observeChunkTransferTelemetry("outbound", kind, 0, int64(len(payload)), len(frames), 0, false, false)
			return "", "", err
		}
		return transferID, totalSHA, nil
	}

	err = SendChunksPipelined(ctx, frames, ChunkSendConcurrencyFromEnv(), func(wctx context.Context, fr ChunkFrame) error {
		msg := remoteOpMessage{
			NectereOp: OpArtifactChunk, ProtoVersion: ComlinkProtoV2, MsgID: newMsgID(),
			SwarmID: swarmID, MemberName: memberName, TaskName: taskName, Chunk: &fr,
		}
		raw, mErr := json.Marshal(msg)
		if mErr != nil {
			return mErr
		}
		return f.sendFrameOrQueue(wctx, peerNumber, callID, msg, raw)
	})
	if err != nil {
		return "", "", err
	}
	f.outboundTransfers.MarkSendDone(transferID)
	if slotCircuit != nil && slotCircuit.seenArtifactAck.Load() && len(frames) > 1 {
		paceTimer := time.NewTimer(defaultOutboundTransferAckPaceTimeout)
		select {
		case <-ackCh:
			paceTimer.Stop()
		case <-paceTimer.C:
		case <-ctx.Done():
			paceTimer.Stop()
		}
	}
	return transferID, totalSHA, nil
}

type activeTransfer struct {
	// Immutable after creation.
	transferID, kind, totalSHA256 string
	total                         int
	useRAM                        bool
	slabCap                       int
	createdAt                     time.Time

	// Guarded strictly by ChunkReassembler.mu (never nested with st.mu).
	lastActivity time.Time
	resumed      bool
	acctBytes    int64

	// Per-transfer mutex guarding chunk I/O, slab/file storage, and streaming SHA-256 reassembly.
	mu              sync.Mutex
	slab            []byte
	file            *os.File
	filePath        string
	hasher          hash.Hash
	hashedUpTo      int
	received        []bool
	chunkLens       []uint32
	receivedCount   int
	retransmitCount int
	receivedBytes   int64
	nonUniform      bool
	closed          bool
	completed       bool
}

func (st *activeTransfer) cleanupLocked() {
	st.closed = true
	st.slab = nil
	st.hasher = nil
	if st.file != nil {
		_ = st.file.Close()
		st.file = nil
	}
	if st.filePath != "" {
		_ = os.Remove(st.filePath)
		st.filePath = ""
	}
}

func (st *activeTransfer) cleanup() {
	if st == nil {
		return
	}
	st.mu.Lock()
	st.cleanupLocked()
	st.mu.Unlock()
}

func cleanupTransfers(list []*activeTransfer) {
	for _, st := range list {
		st.cleanup()
	}
}

func (st *activeTransfer) buildAckLocked() ChunkAck {
	receivedUpTo := 0
	for receivedUpTo < st.total && st.received[receivedUpTo] {
		receivedUpTo++
	}
	missingCount := st.total - st.receivedCount
	var missing []int
	if missingCount > 0 {
		missing = make([]int, 0, missingCount)
		for i := receivedUpTo; i < st.total; i++ {
			if !st.received[i] {
				missing = append(missing, i)
			}
		}
	}
	return ChunkAck{
		TransferID:   st.transferID,
		ReceivedUpTo: receivedUpTo,
		Missing:      missing,
		Complete:     len(missing) == 0 && st.receivedCount == st.total,
	}
}

func (st *activeTransfer) reassembleLocked(maxTransferBytes int64) ([]byte, error) {
	if st.receivedBytes > maxTransferBytes {
		return nil, fmt.Errorf("%w: reassembled size %d > %d", ErrTransferTooLarge, st.receivedBytes, maxTransferBytes)
	}
	if st.hasher == nil {
		st.hasher = sha256.New()
		st.hashedUpTo = 0
	}

	var sumBuf [sha256.Size]byte
	if st.useRAM {
		if st.receivedBytes == 0 {
			sumBuf = sha256.Sum256(nil)
			if actualSHA := hex.EncodeToString(sumBuf[:]); actualSHA != st.totalSHA256 {
				return nil, fmt.Errorf("%w: got %s want %s", ErrTransferChecksumMismatch, actualSHA, st.totalSHA256)
			}
			return []byte{}, nil
		}
		if !st.nonUniform {
			// Finish streaming any chunks not yet hashed during in-order receipt.
			if st.hashedUpTo < st.total {
				startOff := int64(st.hashedUpTo) * ChunkRawBytes
				if startOff < st.receivedBytes {
					_, _ = st.hasher.Write(st.slab[startOff:st.receivedBytes])
				}
				st.hashedUpTo = st.total
			}
			st.hasher.Sum(sumBuf[:0])
			if actualSHA := hex.EncodeToString(sumBuf[:]); actualSHA != st.totalSHA256 {
				return nil, fmt.Errorf("%w: got %s want %s", ErrTransferChecksumMismatch, actualSHA, st.totalSHA256)
			}
			// Contiguous fast path: slab ownership transfers directly to caller on cleanup.
			return st.slab[:st.receivedBytes], nil
		}
		out := make([]byte, 0, st.receivedBytes)
		for i := range st.total {
			n := int(st.chunkLens[i])
			off := i * ChunkRawBytes
			part := st.slab[off : off+n]
			if i >= st.hashedUpTo {
				_, _ = st.hasher.Write(part)
			}
			out = append(out, part...)
		}
		st.hashedUpTo = st.total
		st.hasher.Sum(sumBuf[:0])
		if actualSHA := hex.EncodeToString(sumBuf[:]); actualSHA != st.totalSHA256 {
			return nil, fmt.Errorf("%w: got %s want %s", ErrTransferChecksumMismatch, actualSHA, st.totalSHA256)
		}
		return out, nil
	}

	if st.file == nil {
		return nil, fmt.Errorf("missing temp file for transfer %q", st.transferID)
	}
	// Stream-verify any unhashed chunks directly from disk using a pooled 40 KiB buffer
	// BEFORE allocating the multi-MiB output slice so corrupt payloads incur zero heap spike.
	if st.hashedUpTo < st.total {
		scratch := acquireChunkDecodeBuf()
		defer releaseChunkDecodeBuf(scratch)
		for i := st.hashedUpTo; i < st.total; i++ {
			n := int(st.chunkLens[i])
			if n == 0 {
				continue
			}
			if m, err := st.file.ReadAt(scratch.dst[:n], int64(i)*ChunkRawBytes); (err != nil && !errors.Is(err, io.EOF)) || m != n {
				return nil, fmt.Errorf("hash chunk %d body: %w", i, err)
			}
			_, _ = st.hasher.Write(scratch.dst[:n])
		}
		st.hashedUpTo = st.total
	}
	st.hasher.Sum(sumBuf[:0])
	if actualSHA := hex.EncodeToString(sumBuf[:]); actualSHA != st.totalSHA256 {
		return nil, fmt.Errorf("%w: got %s want %s", ErrTransferChecksumMismatch, actualSHA, st.totalSHA256)
	}

	if !st.nonUniform {
		out := make([]byte, st.receivedBytes)
		if st.receivedBytes > 0 {
			if _, err := io.ReadFull(io.NewSectionReader(st.file, 0, st.receivedBytes), out); err != nil {
				return nil, fmt.Errorf("read transfer body: %w", err)
			}
		}
		return out, nil
	}
	out := make([]byte, 0, st.receivedBytes)
	scratch := acquireChunkDecodeBuf()
	defer releaseChunkDecodeBuf(scratch)
	for i := range st.total {
		n := int(st.chunkLens[i])
		if n == 0 {
			continue
		}
		if m, err := st.file.ReadAt(scratch.dst[:n], int64(i)*ChunkRawBytes); (err != nil && !errors.Is(err, io.EOF)) || m != n {
			return nil, fmt.Errorf("read chunk %d body: %w", i, err)
		}
		out = append(out, scratch.dst[:n]...)
	}
	return out, nil
}

type ChunkReassembler struct {
	mu                                  sync.Mutex
	baseDir                             string
	tempDir                             string
	ownsTempDir                         bool
	dirEnsured                          bool
	closed                              bool
	maxTransferBytes, maxAggregateBytes int64
	ttl                                 time.Duration
	nowFunc                             func() time.Time
	active                              map[string]*activeTransfer
	aggregateBytes                      int64
}

// NewChunkReassembler creates a ChunkReassembler whose temp directory is created
// lazily inside ReceiveScoped when a disk-backed transfer (> ChunkInRAMThresholdBytes)
// is received. When tempDir is empty, a private "nectere-comlink-chunks-*"
// directory is created under os.TempDir() on first disk transfer and removed on Close.
func NewChunkReassembler(tempDir string, maxTransferBytes int64, ttl time.Duration) (*ChunkReassembler, error) {
	return NewChunkReassemblerWithBase("", tempDir, maxTransferBytes, ttl)
}

// NewChunkReassemblerWithBase creates a lazy ChunkReassembler like NewChunkReassembler,
// placing auto-created "nectere-comlink-chunks-*" directories under baseDir (e.g. DataDir)
// when tempDir is empty and baseDir is non-empty.
func NewChunkReassemblerWithBase(baseDir, tempDir string, maxTransferBytes int64, ttl time.Duration) (*ChunkReassembler, error) {
	if maxTransferBytes <= 0 {
		maxTransferBytes = MaxTransferBytesFromEnv()
	}
	if ttl <= 0 {
		ttl = DefaultTransferTTL
	}
	baseDir = strings.TrimSpace(baseDir)
	if baseDir != "" {
		baseDir = filepath.Clean(baseDir)
	}
	tempDir = strings.TrimSpace(tempDir)
	owns := tempDir == ""
	if !owns {
		tempDir = filepath.Clean(tempDir)
	}
	maxAgg := maxTransferBytes * 4
	if maxTransferBytes >= 1<<20 && maxAgg < 128<<20 {
		maxAgg = 128 << 20
	}
	return &ChunkReassembler{
		baseDir: baseDir, tempDir: tempDir, ownsTempDir: owns, maxTransferBytes: maxTransferBytes,
		maxAggregateBytes: maxAgg, ttl: ttl, nowFunc: time.Now, active: make(map[string]*activeTransfer),
	}, nil
}

// TempDir returns the currently allocated chunk temp directory path (empty until
// a disk-backed transfer triggers lazy initialization when constructed with tempDir=="").
func (r *ChunkReassembler) TempDir() string {
	if r == nil {
		return ""
	}
	r.mu.Lock()
	defer r.mu.Unlock()
	return r.tempDir
}

func (r *ChunkReassembler) ensureTempDirLocked() (string, error) {
	if r.closed {
		return "", fmt.Errorf("%w: chunk reassembler closed", ErrInvalidChunk)
	}
	if r.ownsTempDir {
		if r.tempDir != "" && r.dirEnsured {
			return r.tempDir, nil
		}
		if r.baseDir != "" {
			if err := os.MkdirAll(r.baseDir, 0o700); err != nil {
				return "", fmt.Errorf("mkdir chunker base dir: %w", err)
			}
		}
		d, err := os.MkdirTemp(r.baseDir, chunkTempDirPrefix+"*")
		if err != nil {
			return "", fmt.Errorf("create chunker temp dir: %w", err)
		}
		_ = os.Chmod(d, 0o700)
		r.tempDir = d
		r.dirEnsured = true
		return d, nil
	}
	if !r.dirEnsured {
		if err := os.MkdirAll(r.tempDir, 0o700); err != nil {
			return "", fmt.Errorf("mkdir chunker temp dir: %w", err)
		}
		r.dirEnsured = true
	}
	return r.tempDir, nil
}

// SweepStaleChunkDirs removes abandoned "nectere-comlink-chunks-*" directories
// under baseDir (defaulting to os.TempDir() when empty) whose modification time
// is older than maxAge (defaulting to DefaultStaleChunkDirMaxAge when <= 0).
// Non-matching entries, symlinks, and regular files are left untouched.
func SweepStaleChunkDirs(baseDir string, maxAge time.Duration) (int, error) {
	baseDir = strings.TrimSpace(baseDir)
	if baseDir == "" {
		baseDir = os.TempDir()
	}
	if maxAge <= 0 {
		maxAge = DefaultStaleChunkDirMaxAge
	}
	entries, err := os.ReadDir(baseDir)
	if err != nil {
		if os.IsNotExist(err) {
			return 0, nil
		}
		return 0, fmt.Errorf("read chunk base dir %q: %w", baseDir, err)
	}
	cutoff := time.Now().Add(-maxAge)
	removed := 0
	var errs []error
	for _, ent := range entries {
		if !ent.IsDir() || ent.Type()&os.ModeSymlink != 0 {
			continue
		}
		name := ent.Name()
		if !strings.HasPrefix(name, chunkTempDirPrefix) {
			continue
		}
		cand := filepath.Join(baseDir, name)
		fi, sErr := os.Lstat(cand)
		if sErr != nil {
			if !os.IsNotExist(sErr) {
				errs = append(errs, sErr)
			}
			continue
		}
		if !fi.IsDir() || fi.Mode()&os.ModeSymlink != 0 || fi.ModTime().After(cutoff) {
			continue
		}
		if rmErr := os.RemoveAll(cand); rmErr != nil {
			if !os.IsNotExist(rmErr) {
				errs = append(errs, rmErr)
			}
			continue
		}
		removed++
	}
	return removed, errors.Join(errs...)
}

func (r *ChunkReassembler) SetNowFunc(fn func() time.Time) {
	r.mu.Lock()
	if fn == nil {
		fn = time.Now
	}
	r.nowFunc = fn
	r.mu.Unlock()
}

func (r *ChunkReassembler) Receive(frame ChunkFrame) (ChunkAck, []byte, bool, error) {
	return r.ReceiveScoped("", frame)
}

func scopedTransferKey(scope, transferID string) string {
	if scope == "" {
		return transferID
	}
	return scope + ":" + transferID
}

func (r *ChunkReassembler) ReceiveScoped(scope string, frame ChunkFrame) (ChunkAck, []byte, bool, error) {
	// Lock-free validation and base64 decode BEFORE touching r.mu or any transfer lock.
	var initErr error
	switch {
	case !transferIDRegex.MatchString(frame.TransferID):
		initErr = fmt.Errorf("%w: invalid transfer_id", ErrInvalidChunk)
	case !isValidChunkKind(frame.Kind) || !sha256HexRegex.MatchString(frame.TotalSHA256) || frame.Total < 1 || frame.Index < 0 || frame.Index >= frame.Total:
		initErr = fmt.Errorf("%w: invalid metadata or index %d/%d", ErrInvalidChunk, frame.Index, frame.Total)
	}
	if initErr != nil {
		observeChunkSentinel(initErr)
		return ChunkAck{TransferID: frame.TransferID}, nil, false, initErr
	}

	maxChunks := int((r.maxTransferBytes+ChunkRawBytes-1)/ChunkRawBytes) + 1
	if frame.Total > maxChunks {
		err := fmt.Errorf("%w: declared %d chunks exceeds max %d", ErrTransferTooLarge, frame.Total, maxChunks)
		observeChunkSentinel(err)
		return ChunkAck{TransferID: frame.TransferID, Error: err.Error()}, nil, false, err
	}
	var raw []byte
	if len(frame.DataB64) <= chunkEncodeBufSize {
		scratch := acquireChunkDecodeBuf()
		defer releaseChunkDecodeBuf(scratch)
		nSrc := copy(scratch.src[:], frame.DataB64)
		nDec, decErr := base64.StdEncoding.Decode(scratch.dst[:], scratch.src[:nSrc])
		if decErr != nil {
			err := fmt.Errorf("%w: decode base64: %v", ErrInvalidChunk, decErr)
			observeChunkSentinel(err)
			return ChunkAck{TransferID: frame.TransferID, Error: err.Error()}, nil, false, err
		}
		raw = scratch.dst[:nDec]
	} else {
		var decErr error
		raw, decErr = base64.StdEncoding.DecodeString(frame.DataB64)
		if decErr != nil {
			err := fmt.Errorf("%w: decode base64: %v", ErrInvalidChunk, decErr)
			observeChunkSentinel(err)
			return ChunkAck{TransferID: frame.TransferID, Error: err.Error()}, nil, false, err
		}
	}
	if len(raw) > ChunkRawBytes {
		err := fmt.Errorf("%w: chunk size %d exceeds %d", ErrInvalidChunk, len(raw), ChunkRawBytes)
		observeChunkSentinel(err)
		return ChunkAck{TransferID: frame.TransferID, Error: err.Error()}, nil, false, err
	}
	rawLen := int64(len(raw))
	if rawLen > r.maxTransferBytes {
		err := fmt.Errorf("%w: chunk %d exceeds limit %d", ErrTransferTooLarge, len(raw), r.maxTransferBytes)
		observeChunkSentinel(err)
		return ChunkAck{TransferID: frame.TransferID, Error: err.Error()}, nil, false, err
	}

	activeKey := scopedTransferKey(scope, frame.TransferID)
	refundReservation := func(st *activeTransfer, n int64) {
		if n <= 0 {
			return
		}
		r.mu.Lock()
		if cur, ok := r.active[activeKey]; ok && cur == st {
			dec := min(n, st.acctBytes)
			st.acctBytes -= dec
			r.aggregateBytes = max(r.aggregateBytes-dec, 0)
		}
		r.mu.Unlock()
	}

	for attempt := range 2 {
		r.mu.Lock()
		if r.closed {
			r.mu.Unlock()
			return ChunkAck{TransferID: frame.TransferID}, nil, false, fmt.Errorf("%w: chunk reassembler closed", ErrInvalidChunk)
		}
		now := r.nowFunc()
		evicted := r.evictExpiredLocked(now)

		var reserveBytes int64
		var frameCharge int64
		st, exists := r.active[activeKey]
		if !exists {
			if len(r.active) >= MaxInFlightTransfersFromEnv() {
				if ev := r.evictOldestExcludingLocked(""); ev != nil {
					evicted = append(evicted, ev)
				}
			}
			useRAM := int64(frame.Total)*ChunkRawBytes <= ChunkInRAMThresholdBytes
			var slabCap int64
			if useRAM {
				if frame.Total == 1 {
					slabCap = rawLen
				} else {
					slabCap = int64(frame.Total) * ChunkRawBytes
				}
				// Reserve full slab capacity upfront against r.aggregateBytes so partial
				// RAM-slab transfers cannot bypass maxAggregateBytes.
				reserveBytes = slabCap
			} else {
				reserveBytes = rawLen
				frameCharge = rawLen
			}
			st = &activeTransfer{
				transferID:   frame.TransferID,
				kind:         frame.Kind,
				totalSHA256:  frame.TotalSHA256,
				total:        frame.Total,
				useRAM:       useRAM,
				slabCap:      int(slabCap),
				createdAt:    now,
				lastActivity: now,
				received:     make([]bool, frame.Total),
				chunkLens:    make([]uint32, frame.Total),
			}
			r.active[activeKey] = st
		} else {
			if st.kind != frame.Kind || st.total != frame.Total || st.totalSHA256 != frame.TotalSHA256 {
				r.mu.Unlock()
				cleanupTransfers(evicted)
				st.mu.Lock()
				var ack ChunkAck
				if !st.closed {
					ack = st.buildAckLocked()
				} else {
					ack = ChunkAck{TransferID: frame.TransferID}
				}
				st.mu.Unlock()
				mErr := fmt.Errorf("%w: metadata mismatch for transfer %q", ErrInvalidChunk, frame.TransferID)
				observeChunkSentinel(mErr)
				return ack, nil, false, mErr
			}
			st.lastActivity = now
			if !st.useRAM {
				reserveBytes = rawLen
				frameCharge = rawLen
			}
		}

		// Reserve aggregate bytes under r.mu:
		// - RAM-slab transfers charge slabCap once on creation (refunded via removeTransferLocked).
		// - File-backed sparse transfers charge rawLen per frame (refunded via frameCharge on dup/error).
		if reserveBytes > 0 {
			for r.aggregateBytes+reserveBytes > r.maxAggregateBytes && len(r.active) > 1 {
				ev := r.evictOldestExcludingLocked(activeKey)
				if ev == nil {
					break
				}
				evicted = append(evicted, ev)
			}
			if r.aggregateBytes+reserveBytes > r.maxAggregateBytes {
				resumed := st.resumed
				r.removeTransferLocked(activeKey)
				r.mu.Unlock()
				cleanupTransfers(evicted)
				st.mu.Lock()
				kind, total, recvBytes, retx, dur := st.kind, st.total, st.receivedBytes, st.retransmitCount, now.Sub(st.createdAt)
				st.cleanupLocked()
				st.mu.Unlock()
				bErr := fmt.Errorf("%w: aggregate temp-dir budget exceeded", ErrTransferTooLarge)
				observeChunkSentinel(bErr)
				observeChunkTransferTelemetry("inbound", kind, dur, recvBytes, total, retx, resumed, false)
				return ChunkAck{TransferID: frame.TransferID, Error: bErr.Error()}, nil, false, bErr
			}
			st.acctBytes += reserveBytes
			r.aggregateBytes += reserveBytes
		}
		var transferTempDir string
		if !st.useRAM {
			var dirErr error
			transferTempDir, dirErr = r.ensureTempDirLocked()
			if dirErr != nil {
				if reserveBytes > 0 {
					dec := min(reserveBytes, st.acctBytes)
					st.acctBytes -= dec
					r.aggregateBytes = max(r.aggregateBytes-dec, 0)
				}
				if !exists {
					r.removeTransferLocked(activeKey)
				}
				r.mu.Unlock()
				cleanupTransfers(evicted)
				if !exists {
					st.cleanup()
				}
				return ChunkAck{TransferID: frame.TransferID, Error: dirErr.Error()}, nil, false, dirErr
			}
		}
		r.mu.Unlock()
		cleanupTransfers(evicted)

		// Per-transfer critical section: I/O, slab/file writes, and SHA-256 hashing run without holding r.mu.
		st.mu.Lock()
		if st.closed {
			completed := st.completed
			total := st.total
			st.mu.Unlock()
			refundReservation(st, frameCharge)
			if completed {
				return ChunkAck{TransferID: frame.TransferID, ReceivedUpTo: total, Complete: true}, nil, false, nil
			}
			if attempt == 0 {
				continue
			}
			return ChunkAck{TransferID: frame.TransferID}, nil, false, fmt.Errorf("%w: transfer evicted during receive", ErrInvalidChunk)
		}

		if st.received[frame.Index] {
			st.retransmitCount++
			ack := st.buildAckLocked()
			st.mu.Unlock()
			refundReservation(st, frameCharge)
			return ack, nil, false, nil
		}

		if st.receivedBytes+rawLen > r.maxTransferBytes {
			kind, total, recvBytes, retx, dur := st.kind, st.total, st.receivedBytes, st.retransmitCount, now.Sub(st.createdAt)
			st.cleanupLocked()
			st.mu.Unlock()
			r.mu.Lock()
			resumed := st.resumed
			if cur, ok := r.active[activeKey]; ok && cur == st {
				r.removeTransferLocked(activeKey)
			}
			r.mu.Unlock()
			tErr := fmt.Errorf("%w: transfer exceeded %d bytes", ErrTransferTooLarge, r.maxTransferBytes)
			observeChunkSentinel(tErr)
			observeChunkTransferTelemetry("inbound", kind, dur, recvBytes, total, retx, resumed, false)
			return ChunkAck{TransferID: frame.TransferID, Error: tErr.Error()}, nil, false, tErr
		}

		if st.useRAM {
			if st.slab == nil {
				slabSize := st.slabCap
				if st.total == 1 && len(raw) > slabSize {
					slabSize = len(raw)
				}
				st.slab = make([]byte, slabSize)
			}
			copy(st.slab[frame.Index*ChunkRawBytes:], raw)
		} else {
			if st.file == nil {
				f, fErr := os.CreateTemp(transferTempDir, "xfer-*.bin")
				if fErr != nil {
					ack := st.buildAckLocked()
					st.mu.Unlock()
					refundReservation(st, frameCharge)
					return ack, nil, false, fmt.Errorf("create transfer temp file: %w", fErr)
				}
				_ = f.Chmod(0o600)
				_ = f.Truncate(int64(st.total) * ChunkRawBytes)
				st.file = f
				st.filePath = f.Name()
			}
			if _, wErr := st.file.WriteAt(raw, int64(frame.Index)*ChunkRawBytes); wErr != nil {
				ack := st.buildAckLocked()
				st.mu.Unlock()
				refundReservation(st, frameCharge)
				return ack, nil, false, fmt.Errorf("write chunk at offset: %w", wErr)
			}
		}

		st.received[frame.Index] = true
		st.chunkLens[frame.Index] = uint32(len(raw))
		if frame.Index < st.total-1 && len(raw) != ChunkRawBytes {
			st.nonUniform = true
		}
		st.receivedCount++
		st.receivedBytes += rawLen
		// Stream SHA-256 incrementally while chunk bytes are hot in L1/L2 cache.
		if frame.Index == st.hashedUpTo {
			if st.hasher == nil {
				st.hasher = sha256.New()
			}
			_, _ = st.hasher.Write(raw)
			st.hashedUpTo++
			if st.useRAM {
				for st.hashedUpTo < st.total && st.received[st.hashedUpTo] {
					n := int(st.chunkLens[st.hashedUpTo])
					off := st.hashedUpTo * ChunkRawBytes
					_, _ = st.hasher.Write(st.slab[off : off+n])
					st.hashedUpTo++
				}
			}
		}

		if st.receivedCount < st.total {
			ack := st.buildAckLocked()
			st.mu.Unlock()
			return ack, nil, false, nil
		}

		kind, total, recvBytes, retx, dur := st.kind, st.total, st.receivedBytes, st.retransmitCount, now.Sub(st.createdAt)
		data, reErr := st.reassembleLocked(r.maxTransferBytes)
		st.completed = reErr == nil
		st.cleanupLocked()
		st.mu.Unlock()

		r.mu.Lock()
		resumed := st.resumed
		if cur, ok := r.active[activeKey]; ok && cur == st {
			r.removeTransferLocked(activeKey)
		}
		r.mu.Unlock()

		if reErr != nil {
			observeChunkSentinel(reErr)
			observeChunkTransferTelemetry("inbound", kind, dur, recvBytes, total, retx, resumed, false)
			return ChunkAck{TransferID: frame.TransferID, Error: reErr.Error()}, nil, false, reErr
		}
		observeChunkTransferTelemetry("inbound", kind, dur, int64(len(data)), total, retx, resumed, true)
		return ChunkAck{TransferID: frame.TransferID, ReceivedUpTo: frame.Total, Complete: true}, data, true, nil
	}
	return ChunkAck{TransferID: frame.TransferID}, nil, false, fmt.Errorf("%w: transfer receive aborted", ErrInvalidChunk)
}

func (r *ChunkReassembler) BuildAck(transferID string) (ChunkAck, bool) {
	return r.BuildAckScoped("", transferID)
}

func (r *ChunkReassembler) BuildAckScoped(scope, transferID string) (ChunkAck, bool) {
	r.mu.Lock()
	evicted := r.evictExpiredLocked(r.nowFunc())
	st, ok := r.active[scopedTransferKey(scope, transferID)]
	if ok {
		st.resumed = true
	}
	r.mu.Unlock()
	cleanupTransfers(evicted)
	if !ok {
		return ChunkAck{}, false
	}
	st.mu.Lock()
	defer st.mu.Unlock()
	if st.closed {
		return ChunkAck{}, false
	}
	return st.buildAckLocked(), true
}

func (r *ChunkReassembler) MarkScopeResumed(scope string) {
	if r == nil {
		return
	}
	prefix := scope + ":"
	if scope == "" {
		prefix = ""
	}
	r.mu.Lock()
	for key, st := range r.active {
		if prefix == "" || strings.HasPrefix(key, prefix) {
			st.resumed = true
		}
	}
	r.mu.Unlock()
}

func (r *ChunkReassembler) MarkAllResumed() { r.MarkScopeResumed("") }

func (r *ChunkReassembler) PendingTransferIDs() []string {
	r.mu.Lock()
	evicted := r.evictExpiredLocked(r.nowFunc())
	ids := slices.Collect(maps.Keys(r.active))
	r.mu.Unlock()
	cleanupTransfers(evicted)
	return ids
}

func (r *ChunkReassembler) EvictExpired() int {
	r.mu.Lock()
	evicted := r.evictExpiredLocked(r.nowFunc())
	r.mu.Unlock()
	cleanupTransfers(evicted)
	return len(evicted)
}

func (r *ChunkReassembler) evictExpiredLocked(now time.Time) []*activeTransfer {
	var evicted []*activeTransfer
	for id, st := range r.active {
		if now.Sub(st.lastActivity) > r.ttl {
			if removed := r.removeTransferLocked(id); removed != nil {
				evicted = append(evicted, removed)
			}
		}
	}
	return evicted
}

func (r *ChunkReassembler) evictOldestExcludingLocked(excludeID string) *activeTransfer {
	var oldestID string
	var oldestTime time.Time
	for id, st := range r.active {
		if id != excludeID && (oldestID == "" || st.lastActivity.Before(oldestTime)) {
			oldestID, oldestTime = id, st.lastActivity
		}
	}
	if oldestID == "" {
		return nil
	}
	return r.removeTransferLocked(oldestID)
}

func (r *ChunkReassembler) removeTransferLocked(id string) *activeTransfer {
	st, ok := r.active[id]
	if !ok {
		return nil
	}
	r.aggregateBytes = max(r.aggregateBytes-st.acctBytes, 0)
	st.acctBytes = 0
	delete(r.active, id)
	return st
}

func (r *ChunkReassembler) ActiveCount() int {
	r.mu.Lock()
	defer r.mu.Unlock()
	return len(r.active)
}

func (r *ChunkReassembler) Close() {
	if r == nil {
		return
	}
	r.mu.Lock()
	r.closed = true
	removed := make([]*activeTransfer, 0, len(r.active))
	for id := range r.active {
		if st := r.removeTransferLocked(id); st != nil {
			removed = append(removed, st)
		}
	}
	owns, ensured, dir := r.ownsTempDir, r.dirEnsured, r.tempDir
	if owns {
		r.tempDir = ""
		r.dirEnsured = false
	}
	r.mu.Unlock()
	cleanupTransfers(removed)
	if owns && ensured && dir != "" {
		_ = os.RemoveAll(dir)
	}
}

type outboundTransfer struct {
	transferID, totalSHA256                         string
	peerNumber, swarmID, memberName, taskName, kind string
	totalBytes                                      int64
	acctBytes                                       int64
	chunkCount                                      int
	payload                                         []byte       // raw payload bytes (1.0x RAM; frames built on demand on retransmit)
	frames                                          []ChunkFrame // legacy/test direct frame storage
	createdAt                                       time.Time
	sendDone, resumed, resumedAfterRedial           bool
	lastSent, lastRetx                              []time.Time
	retransmitCount                                 int
	ackCh                                           chan struct{}
	ackOnce                                         sync.Once
}

func (it *outboundTransfer) closeAck() {
	if it == nil || it.ackCh == nil {
		return
	}
	it.ackOnce.Do(func() {
		close(it.ackCh)
	})
}

func (it *outboundTransfer) numChunks() int {
	if it == nil {
		return 0
	}
	if len(it.frames) > 0 {
		return len(it.frames)
	}
	if it.chunkCount > 0 {
		return it.chunkCount
	}
	if len(it.payload) == 0 {
		return 1
	}
	return (len(it.payload) + ChunkRawBytes - 1) / ChunkRawBytes
}

func (it *outboundTransfer) frameAt(transferID string, idx int) ChunkFrame {
	if idx >= 0 && idx < len(it.frames) {
		return it.frames[idx]
	}
	tid := it.transferID
	if tid == "" {
		tid = transferID
	}
	total := it.numChunks()
	start := idx * ChunkRawBytes
	var dataB64 string
	if start >= 0 && start < len(it.payload) {
		dataB64 = base64.StdEncoding.EncodeToString(it.payload[start:min(start+ChunkRawBytes, len(it.payload))])
	}
	return ChunkFrame{
		TransferID:  tid,
		Kind:        it.kind,
		TotalSHA256: it.totalSHA256,
		Index:       idx,
		Total:       total,
		DataB64:     dataB64,
	}
}

func (it *outboundTransfer) retainedBytes() int64 {
	if it == nil {
		return 0
	}
	var n int64
	if len(it.payload) > 0 {
		n += int64(len(it.payload))
	}
	for i := range it.frames {
		n += int64(len(it.frames[i].DataB64)) + 128
	}
	if n == 0 && it.totalBytes > 0 {
		n = it.totalBytes
	}
	return n
}

type outboundTransferSummary struct {
	kind                        string
	totalBytes                  int64
	chunkCount, retransmitCount int
	resumed                     bool
	duration                    time.Duration
}

type outboundTransferCache struct {
	mu                      sync.Mutex
	ttl, retransmitCooldown time.Duration
	nowFunc                 func() time.Time
	maxHeld                 int
	maxBytes                int64
	heldBytes               int64
	items                   map[string]*outboundTransfer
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
		maxBytes:           DefaultOutboundCacheMaxBytes,
		items:              make(map[string]*outboundTransfer),
	}
}

func (c *outboundTransferCache) now() time.Time {
	if c != nil && c.nowFunc != nil {
		return c.nowFunc()
	}
	return time.Now()
}

func (c *outboundTransferCache) deleteLocked(transferID string) *outboundTransfer {
	it, ok := c.items[transferID]
	if !ok {
		return nil
	}
	delete(c.items, transferID)
	c.heldBytes = max(c.heldBytes-it.acctBytes, 0)
	it.acctBytes = 0
	it.closeAck()
	return it
}

// EvictExpired removes all expired outbound transfers and releases their backing payloads.
func (c *outboundTransferCache) EvictExpired() int {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	evicted := 0
	for id, it := range c.items {
		if now.Sub(it.createdAt) > c.ttl {
			c.deleteLocked(id)
			evicted++
		}
	}
	return evicted
}

func (c *outboundTransferCache) HeldBytes() int64 {
	if c == nil {
		return 0
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.heldBytes
}

func (it *outboundTransfer) ensureTimestamps() {
	n := it.numChunks()
	if len(it.lastSent) != n {
		it.lastSent = make([]time.Time, n)
	}
	if len(it.lastRetx) != n {
		it.lastRetx = make([]time.Time, n)
	}
}

func (c *outboundTransferCache) Put(transferID string, item *outboundTransfer) {
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	for id, it := range c.items {
		if now.Sub(it.createdAt) > c.ttl {
			c.deleteLocked(id)
		}
	}
	c.deleteLocked(transferID)

	if item.transferID == "" {
		item.transferID = transferID
	}
	if item.ackCh == nil {
		item.ackCh = make(chan struct{})
	}
	// Deduplicate identical immutable payload slices by SHA-256 across concurrent transfers
	// (e.g. unupgraded peers receiving identical git bundles) to eliminate N× RAM duplication.
	if item.totalSHA256 != "" && len(item.payload) > 0 {
		for _, existing := range c.items {
			if existing != nil && existing.totalSHA256 == item.totalSHA256 && len(existing.payload) == len(item.payload) {
				item.payload = existing.payload
				break
			}
		}
	}
	itemBytes := item.retainedBytes()
	if c.maxBytes > 0 && itemBytes > c.maxBytes {
		// Single payload exceeds entire cache byte cap; never violate hard byte cap.
		item.closeAck()
		return
	}
	for len(c.items) > 0 && (len(c.items) >= c.maxHeld || (c.maxBytes > 0 && c.heldBytes+itemBytes > c.maxBytes)) {
		var oldestID string
		var oldestTime time.Time
		for id, it := range c.items {
			if oldestID == "" || it.createdAt.Before(oldestTime) || (it.createdAt.Equal(oldestTime) && id < oldestID) {
				oldestID, oldestTime = id, it.createdAt
			}
		}
		if oldestID == "" {
			break
		}
		c.deleteLocked(oldestID)
	}
	item.createdAt = now
	item.acctBytes = itemBytes
	item.ensureTimestamps()
	c.items[transferID] = item
	c.heldBytes += itemBytes
}

func (c *outboundTransferCache) updateTransfers(transferID, peerNumber string, all, setDone, setResumed bool) {
	if c == nil || (!all && transferID == "" && peerNumber == "") {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	now := c.now()
	apply := func(it *outboundTransfer) {
		if setDone && !it.sendDone {
			it.sendDone = true
			it.ensureTimestamps()
			for i := range it.lastSent {
				if it.lastSent[i].IsZero() {
					it.lastSent[i] = now
				}
			}
		}
		if setResumed {
			it.resumed, it.resumedAfterRedial = true, true
		}
	}
	if transferID != "" {
		if it, ok := c.items[transferID]; ok {
			apply(it)
		}
		return
	}
	for _, it := range c.items {
		if all || it.peerNumber == peerNumber {
			apply(it)
		}
	}
}

func (c *outboundTransferCache) MarkSendDone(transferID string) {
	c.updateTransfers(transferID, "", false, true, false)
}
func (c *outboundTransferCache) MarkPeerSendDone(peerNumber string) {
	if peerNumber != "" {
		c.updateTransfers("", peerNumber, false, true, false)
	}
}
func (c *outboundTransferCache) MarkPeerResumed(peerNumber string) {
	if peerNumber != "" {
		c.updateTransfers("", peerNumber, false, false, true)
	}
}
func (c *outboundTransferCache) MarkAllResumed() { c.updateTransfers("", "", true, false, true) }

func (c *outboundTransferCache) Get(transferID string) (*outboundTransfer, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, ok := c.items[transferID]
	if !ok || c.now().Sub(it.createdAt) > c.ttl {
		c.deleteLocked(transferID)
		return nil, false
	}
	return it, true
}

func (c *outboundTransferCache) TakeRetransmitFrames(transferID, peerNumber string, receivedUpTo int, missing []int) (frames []ChunkFrame, swarmID, memberName, taskName string, ok bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, exists := c.items[transferID]
	now := c.now()
	if !exists || it.peerNumber != peerNumber || now.Sub(it.createdAt) > c.ttl {
		if exists && it.peerNumber == peerNumber {
			c.deleteLocked(transferID)
		}
		return nil, "", "", "", false
	}
	total := it.numChunks()
	if total == 0 || len(missing) == 0 {
		return nil, it.swarmID, it.memberName, it.taskName, true
	}
	cooldown := c.retransmitCooldown
	if cooldown <= 0 {
		cooldown = DefaultChunkRetransmitCooldown
	}
	missingSet, uniqueMissing := make(map[int]struct{}, len(missing)), make([]int, 0, len(missing))
	for _, idx := range missing {
		if idx >= 0 && idx < total {
			if _, dup := missingSet[idx]; !dup {
				missingSet[idx] = struct{}{}
				uniqueMissing = append(uniqueMissing, idx)
			}
		}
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
	highestReceived = max(highestReceived, min(receivedUpTo-1, total-1))
	it.ensureTimestamps()
	for _, idx := range uniqueMissing {
		if !it.resumedAfterRedial {
			if !it.sendDone || (!it.lastRetx[idx].IsZero() && now.Sub(it.lastRetx[idx]) < cooldown) {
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
		it.lastRetx[idx], it.lastSent[idx] = now, now
		frames = append(frames, it.frameAt(transferID, idx))
	}
	if len(frames) > 0 {
		it.retransmitCount += len(frames)
		it.resumed, it.resumedAfterRedial = true, false
	}
	return frames, it.swarmID, it.memberName, it.taskName, true
}

func (c *outboundTransferCache) Complete(transferID, peerNumber string) (outboundTransferSummary, bool) {
	c.mu.Lock()
	defer c.mu.Unlock()
	it, ok := c.items[transferID]
	if !ok || (peerNumber != "" && it.peerNumber != peerNumber) {
		return outboundTransferSummary{}, false
	}
	c.deleteLocked(transferID)
	kind := it.kind
	if kind == "" && len(it.frames) > 0 {
		kind = it.frames[0].Kind
	}
	return outboundTransferSummary{kind, it.totalBytes, it.numChunks(), it.retransmitCount, it.resumed, c.now().Sub(it.createdAt)}, true
}

func (c *outboundTransferCache) Delete(transferID string) {
	c.mu.Lock()
	c.deleteLocked(transferID)
	c.mu.Unlock()
}
