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
	"os"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/telemetry"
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
)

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
	if !bridgeAPrintableASCII(kind) {
		return false
	}
	out, err := DecideBridgeAChunkKind(DecideBridgeAChunkKindInput{Kind: kind})
	return err == nil && out == "yes"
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

// SendTransferPipelined prefers binary data-channel v2 when negotiated on peerNumber,
// falling back to 40 KiB chunked streaming with up to ChunkSendConcurrencyFromEnv()
// (default K=16) concurrent SayFrame RPCs on subprocess carriers and legacy v1 peers.
func (f *PeerSessions) SendTransferPipelined(ctx context.Context, peerNumber, swarmID, memberName, taskName, kind string, payload []byte) (string, string, error) {
	if !isValidChunkKind(kind) {
		err := fmt.Errorf("%w: unsupported kind %q", ErrInvalidChunk, kind)
		observeChunkSentinel(err)
		return "", "", err
	}
	maxBytes := f.effectiveMaxTransferBytes()
	if int64(len(payload)) > maxBytes {
		err := fmt.Errorf("%w: %d > %d", ErrTransferTooLarge, len(payload), maxBytes)
		observeChunkSentinel(err)
		return "", "", err
	}

	releaseSlot, slotCircuit, slotErr := f.acquirePeerTransferSlot(ctx, peerNumber)
	if slotErr != nil {
		return "", "", slotErr
	}
	defer releaseSlot()

	if xferID, shaHex, handled, v2Err := f.trySendTransferV2(ctx, peerNumber, swarmID, memberName, taskName, kind, payload); handled {
		return xferID, shaHex, v2Err
	}

	frames, totalSHA, err := SplitIntoChunks("", kind, payload, maxBytes)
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
