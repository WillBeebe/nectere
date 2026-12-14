package comlinkbridge

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"fmt"
	"hash"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

const (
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
