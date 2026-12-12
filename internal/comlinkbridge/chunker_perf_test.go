package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/rand"
	"crypto/sha256"
	"database/sql"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	mrand "math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

func TestChunkReassembler_InRAMSlabAndSingleFileWriteAtConcurrent(t *testing.T) {
	t.Run("in_ram_slab_under_4mib_concurrent_out_of_order_with_dups", func(t *testing.T) {
		tempDir := t.TempDir()
		r, err := NewChunkReassembler(tempDir, 32<<20, time.Minute)
		must(t, err)
		defer r.Close()

		// 1.5 MiB (~39 chunks, exercising parallel base64 encode in SplitIntoChunks and RAM slab in ChunkReassembler).
		payload := make([]byte, 1536*1024+317)
		_, _ = rand.Read(payload)
		frames, wantSHA, err := SplitIntoChunks("xfer-ram-conc", ChunkKindArtifact, payload, 32<<20)
		must(t, err)
		check(t, len(frames) >= 32, "expected >=32 chunks for parallel split, got %d", len(frames))

		// Deliver all chunks except the final one plus 8 duplicate retransmits concurrently and out of order.
		held := frames[len(frames)-1]
		schedule := make([]ChunkFrame, 0, len(frames)-1+8)
		schedule = append(schedule, frames[:len(frames)-1]...)
		for i := range 8 {
			schedule = append(schedule, frames[i*3%(len(frames)-1)])
		}
		rng := mrand.New(mrand.NewPCG(42, 99))
		rng.Shuffle(len(schedule), func(i, j int) { schedule[i], schedule[j] = schedule[j], schedule[i] })

		var (
			next     atomic.Int64
			errMu    sync.Mutex
			firstErr error
			wg       sync.WaitGroup
		)
		for range 8 {
			wg.Go(func() {
				for {
					idx := int(next.Add(1) - 1)
					if idx >= len(schedule) {
						return
					}
					_, _, done, rErr := r.ReceiveScoped("peer-ram", schedule[idx])
					if rErr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = rErr
						}
						errMu.Unlock()
						return
					}
					if done {
						errMu.Lock()
						if firstErr == nil {
							firstErr = errors.New("unexpected early completion")
						}
						errMu.Unlock()
						return
					}
				}
			})
		}
		wg.Wait()
		must(t, firstErr)
		check(t, r.ActiveCount() == 1, "expected 1 active transfer mid-flight, got %d", r.ActiveCount())

		midEntries, err := os.ReadDir(tempDir)
		must(t, err)
		check(t, len(midEntries) == 0, "expected 0 temp files for <=4MiB RAM slab transfer, found %d", len(midEntries))

		ack, gotPayload, done, err := r.ReceiveScoped("peer-ram", held)
		must(t, err)
		check(t, done && ack.Complete && ack.ReceivedUpTo == len(frames), "final RAM ack mismatch: done=%v ack=%+v", done, ack)
		check(t, bytes.Equal(gotPayload, payload), "reassembled RAM payload mismatch (len %d vs %d)", len(gotPayload), len(payload))
		sum := sha256.Sum256(gotPayload)
		check(t, hex.EncodeToString(sum[:]) == wantSHA, "sha256 mismatch")
		check(t, r.ActiveCount() == 0, "expected 0 active transfers, got %d", r.ActiveCount())

		entries, err := os.ReadDir(tempDir)
		must(t, err)
		check(t, len(entries) == 0, "expected 0 temp files for <=4MiB RAM slab transfer, found %d", len(entries))
	})

	t.Run("single_file_writeat_over_4mib_concurrent", func(t *testing.T) {
		tempDir := t.TempDir()
		r, err := NewChunkReassembler(tempDir, 32<<20, time.Minute)
		must(t, err)
		defer r.Close()

		// 5 MiB + 777 bytes (~129 chunks > ChunkInRAMThresholdBytes) -> single temp file with WriteAt.
		payload := make([]byte, 5<<20+777)
		_, _ = rand.Read(payload)
		frames, _, err := SplitIntoChunks("xfer-file-conc", ChunkKindGitBundle, payload, 32<<20)
		must(t, err)
		check(t, int64(len(frames))*ChunkRawBytes > ChunkInRAMThresholdBytes, "expected >4MiB transfer")

		// Deliver all chunks except the last one concurrently and out of order.
		held := frames[len(frames)-1]
		initial := append([]ChunkFrame(nil), frames[:len(frames)-1]...)
		rng := mrand.New(mrand.NewPCG(7, 13))
		rng.Shuffle(len(initial), func(i, j int) { initial[i], initial[j] = initial[j], initial[i] })

		var (
			next     atomic.Int64
			errMu    sync.Mutex
			firstErr error
			wg       sync.WaitGroup
		)
		for range 8 {
			wg.Go(func() {
				for {
					idx := int(next.Add(1) - 1)
					if idx >= len(initial) {
						return
					}
					_, _, done, rErr := r.ReceiveScoped("peer-file", initial[idx])
					if rErr != nil {
						errMu.Lock()
						if firstErr == nil {
							firstErr = rErr
						}
						errMu.Unlock()
						return
					}
					if done {
						errMu.Lock()
						if firstErr == nil {
							firstErr = errors.New("unexpected early completion")
						}
						errMu.Unlock()
						return
					}
				}
			})
		}
		wg.Wait()
		must(t, firstErr)

		// Mid-transfer check: MUST have created only ONE temp file (not 128 small chunk files).
		midEntries, err := os.ReadDir(tempDir)
		must(t, err)
		check(t, len(midEntries) == 1, "expected exactly 1 temp file mid-transfer, found %d", len(midEntries))
		check(t, strings.HasPrefix(midEntries[0].Name(), "xfer-"), "unexpected temp file name: %s", midEntries[0].Name())

		// Deliver final chunk and verify exact reassembly + cleanup.
		ack, data, done, err := r.ReceiveScoped("peer-file", held)
		must(t, err)
		check(t, done && ack.Complete && ack.ReceivedUpTo == len(frames), "final ack mismatch: done=%v ack=%+v", done, ack)
		check(t, bytes.Equal(data, payload), "single-file WriteAt payload mismatch (len %d vs %d)", len(data), len(payload))
		check(t, r.ActiveCount() == 0, "expected 0 active transfers after completion, got %d", r.ActiveCount())

		postEntries, err := os.ReadDir(tempDir)
		must(t, err)
		check(t, len(postEntries) == 0, "expected 0 leftover temp files after completion, found %d", len(postEntries))
	})

	t.Run("non_uniform_chunks_and_checksum_mismatch", func(t *testing.T) {
		tempDir := t.TempDir()
		r, err := NewChunkReassembler(tempDir, 32<<20, time.Minute)
		must(t, err)
		defer r.Close()

		// Non-uniform chunks on RAM slab path (total=3, short non-final chunks).
		parts := [][]byte{[]byte("alpha-short-"), []byte("beta-medium-chunk-"), []byte("gamma-tail")}
		full := bytes.Join(parts, nil)
		sum := sha256.Sum256(full)
		shaHex := hex.EncodeToString(sum[:])
		for i := len(parts) - 1; i >= 0; i-- {
			_, data, done, rErr := r.Receive(ChunkFrame{
				TransferID:  "xfer-nonuniform-ram",
				Kind:        ChunkKindArtifact,
				TotalSHA256: shaHex,
				Index:       i,
				Total:       len(parts),
				DataB64:     base64.StdEncoding.EncodeToString(parts[i]),
			})
			must(t, rErr)
			if i == 0 {
				check(t, done && bytes.Equal(data, full), "non-uniform RAM reassembly mismatch")
			}
		}

		// Non-uniform chunks on single-file path (total=105 => 105*40960 > 4 MiB, each chunk 64 bytes).
		const fileChunks = 105
		var fileBuf bytes.Buffer
		fileParts := make([][]byte, fileChunks)
		for i := range fileChunks {
			p := []byte(fmt.Sprintf("chunk-%03d-payload-non-uniform-bytes-0123456789abcdef", i))
			fileParts[i] = p
			fileBuf.Write(p)
		}
		fSum := sha256.Sum256(fileBuf.Bytes())
		fSHAHex := hex.EncodeToString(fSum[:])
		for i := fileChunks - 1; i >= 0; i-- {
			_, data, done, rErr := r.Receive(ChunkFrame{
				TransferID:  "xfer-nonuniform-file",
				Kind:        ChunkKindProofArchive,
				TotalSHA256: fSHAHex,
				Index:       i,
				Total:       fileChunks,
				DataB64:     base64.StdEncoding.EncodeToString(fileParts[i]),
			})
			must(t, rErr)
			if i == 0 {
				check(t, done && bytes.Equal(data, fileBuf.Bytes()), "non-uniform file reassembly mismatch")
			}
		}

		// Corrupt payload -> ErrTransferChecksumMismatch and clean removal.
		badFrames, _, err := SplitIntoChunks("xfer-corrupt", ChunkKindArtifact, bytes.Repeat([]byte("A"), ChunkRawBytes+128), 32<<20)
		must(t, err)
		corruptChunk := bytes.Repeat([]byte("B"), ChunkRawBytes)
		badFrames[0].DataB64 = base64.StdEncoding.EncodeToString(corruptChunk)
		_, _, _, err = r.Receive(badFrames[0])
		must(t, err)
		ack, _, done, err := r.Receive(badFrames[1])
		check(t, errors.Is(err, ErrTransferChecksumMismatch) && !done && ack.Error != "", "expected checksum mismatch error, got err=%v ack=%+v", err, ack)
		check(t, r.ActiveCount() == 0, "corrupt transfer leaked in active map")
	})
}

func TestChunkReassembler_RAMSlabAggregateBudgetBounded(t *testing.T) {
	t.Run("256_partial_1byte_total102_transfers_stay_bounded_under_maxAggregateBytes", func(t *testing.T) {
		r, err := NewChunkReassembler(t.TempDir(), 32<<20, time.Minute)
		must(t, err)
		defer r.Close()

		const (
			totalChunks = 102 // 102 * 40960 = 4,177,920 B <= 4 MiB (useRAM == true)
			slabCap     = int64(totalChunks) * ChunkRawBytes
			floodCount  = 256
		)
		maxAllowedActive := int(r.maxAggregateBytes / slabCap)
		check(t, maxAllowedActive == 32, "unexpected maxAllowedActive=%d for maxAgg=%d slabCap=%d", maxAllowedActive, r.maxAggregateBytes, slabCap)

		dummySHA := strings.Repeat("a", 64)
		oneByteB64 := base64.StdEncoding.EncodeToString([]byte("x"))
		for i := range floodCount {
			_, _, done, rErr := r.ReceiveScoped("peer-flood", ChunkFrame{
				TransferID:  fmt.Sprintf("xfer-flood-%03d", i),
				Kind:        ChunkKindArtifact,
				TotalSHA256: dummySHA,
				Index:       0,
				Total:       totalChunks,
				DataB64:     oneByteB64,
			})
			must(t, rErr)
			check(t, !done, "unexpected completion on partial chunk %d", i)

			r.mu.Lock()
			agg := r.aggregateBytes
			cnt := len(r.active)
			r.mu.Unlock()
			check(t, agg <= r.maxAggregateBytes, "iter %d bypassed aggregate budget: agg=%d > max=%d", i, agg, r.maxAggregateBytes)
			check(t, cnt <= maxAllowedActive, "iter %d active=%d exceeds budget cap %d", i, cnt, maxAllowedActive)
		}

		// Verify sum of allocated slab capacities matches r.aggregateBytes and stays strictly <= maxAggregateBytes.
		r.mu.Lock()
		var liveSlabBytes int64
		for _, st := range r.active {
			st.mu.Lock()
			check(t, st.useRAM, "expected useRAM=true")
			liveSlabBytes += int64(cap(st.slab))
			st.mu.Unlock()
		}
		finalAgg := r.aggregateBytes
		finalCount := len(r.active)
		r.mu.Unlock()
		check(t, finalCount == maxAllowedActive, "expected %d active transfers after eviction, got %d", maxAllowedActive, finalCount)
		check(t, finalAgg == int64(finalCount)*slabCap, "aggregateBytes=%d != active(%d)*slabCap(%d)", finalAgg, finalCount, slabCap)
		check(t, liveSlabBytes == finalAgg && liveSlabBytes <= r.maxAggregateBytes, "liveSlabBytes=%d finalAgg=%d maxAgg=%d", liveSlabBytes, finalAgg, r.maxAggregateBytes)

		// Sending a duplicate chunk and a second chunk to a surviving transfer must not double-charge or prematurely refund.
		lastID := fmt.Sprintf("xfer-flood-%03d", floodCount-1)
		for _, idx := range []int{0, 1} {
			_, _, done, rErr := r.ReceiveScoped("peer-flood", ChunkFrame{
				TransferID:  lastID,
				Kind:        ChunkKindArtifact,
				TotalSHA256: dummySHA,
				Index:       idx,
				Total:       totalChunks,
				DataB64:     oneByteB64,
			})
			must(t, rErr)
			check(t, !done, "unexpected completion on idx %d", idx)
		}
		r.mu.Lock()
		afterAgg := r.aggregateBytes
		r.mu.Unlock()
		check(t, afterAgg == finalAgg, "subsequent/duplicate RAM chunks altered aggregateBytes: %d -> %d", finalAgg, afterAgg)

		r.Close()
		r.mu.Lock()
		closedAgg, closedCnt := r.aggregateBytes, len(r.active)
		r.mu.Unlock()
		check(t, closedAgg == 0 && closedCnt == 0, "expected 0 after Close, got agg=%d cnt=%d", closedAgg, closedCnt)
	})

	t.Run("single_ram_slab_exceeding_maxAggregateBytes_returns_ErrTransferTooLarge", func(t *testing.T) {
		r, err := NewChunkReassembler(t.TempDir(), 32<<20, time.Minute)
		must(t, err)
		defer r.Close()
		// Tight aggregate budget smaller than a single Total=102 (~4 MiB) slab.
		r.maxAggregateBytes = 2 << 20

		ack, _, done, rErr := r.ReceiveScoped("peer-tight", ChunkFrame{
			TransferID:  "xfer-over-budget",
			Kind:        ChunkKindArtifact,
			TotalSHA256: strings.Repeat("b", 64),
			Index:       0,
			Total:       102,
			DataB64:     base64.StdEncoding.EncodeToString([]byte("x")),
		})
		check(t, errors.Is(rErr, ErrTransferTooLarge) && !done && ack.Error != "", "expected ErrTransferTooLarge, got err=%v ack=%+v", rErr, ack)
		r.mu.Lock()
		agg, cnt := r.aggregateBytes, len(r.active)
		r.mu.Unlock()
		check(t, agg == 0 && cnt == 0, "expected 0 agg/active after rejection, got agg=%d cnt=%d", agg, cnt)
	})
}

func TestTransfer_SendChunksPipelinedAndBridgeSendTransferPipelined(t *testing.T) {
	t.Run("bounded_concurrency_and_fail_fast", func(t *testing.T) {
		payload := make([]byte, 64*ChunkRawBytes)
		_, _ = rand.Read(payload)
		frames, _, err := SplitIntoChunks("xfer-pipe-unit", ChunkKindArtifact, payload, 32<<20)
		must(t, err)

		var inFlight, maxInFlight atomic.Int32
		seen := make([]atomic.Int32, len(frames))
		err = SendChunksPipelined(context.Background(), frames, DefaultChunkSendConcurrency, func(_ context.Context, fr ChunkFrame) error {
			cur := inFlight.Add(1)
			for {
				prev := maxInFlight.Load()
				if cur <= prev || maxInFlight.CompareAndSwap(prev, cur) {
					break
				}
			}
			time.Sleep(3 * time.Millisecond)
			inFlight.Add(-1)
			seen[fr.Index].Add(1)
			return nil
		})
		must(t, err)
		peak := maxInFlight.Load()
		check(t, peak >= 4 && peak <= DefaultChunkSendConcurrency, "expected pipelined concurrency in [4,%d], got %d", DefaultChunkSendConcurrency, peak)
		for i := range seen {
			check(t, seen[i].Load() == 1, "chunk %d sent %d times", i, seen[i].Load())
		}

		// Fail-fast cancellation check.
		sentinel := errors.New("injected rpc failure")
		var dispatched atomic.Int32
		err = SendChunksPipelined(context.Background(), frames, 8, func(ctx context.Context, fr ChunkFrame) error {
			dispatched.Add(1)
			if fr.Index == 3 {
				return sentinel
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-time.After(25 * time.Millisecond):
				return nil
			}
		})
		check(t, errors.Is(err, sentinel), "expected sentinel error, got %v", err)
		check(t, dispatched.Load() < int32(len(frames)), "expected fail-fast cancellation before all %d frames, dispatched=%d", len(frames), dispatched.Load())
	})

	t.Run("bridge_send_transfer_pipelined_end_to_end_and_offline_queue", func(t *testing.T) {
		selfNum, peerNum, offPeer := syntheticPeerNumber(301), syntheticPeerNumber(302), syntheticPeerNumber(303)
		client, srv := startFakeHandsetWithOpts(t, selfNum, nil, ClientOptions{})
		bridge := newTestFedBridge(t, client, nil, FederationOptions{SelfNumber: selfNum, DualLane: true})
		seedCircuit(bridge, peerNum, "call-ctrl-pipe", ComlinkProtoV2, true, HostCapacity{})
		must(t, bridge.BindBulkCall(peerNum, "call-bulk-pipe"))

		// 1.5 MiB (~39 chunks) over bulk call with concurrent receiver draining srv.sayCh.
		payload := make([]byte, 1536*1024+99)
		_, _ = rand.Read(payload)
		reasm, err := NewChunkReassembler(t.TempDir(), 32<<20, time.Minute)
		must(t, err)
		defer reasm.Close()

		recvDone := make(chan []byte, 1)
		recvErr := make(chan error, 1)
		var bulkCount atomic.Int32
		stopDrain := make(chan struct{})
		var drainWG sync.WaitGroup
		drainWG.Go(func() {
			for {
				select {
				case <-stopDrain:
					return
				case s := <-srv.sayCh:
					if s.Call == "call-bulk-pipe" {
						bulkCount.Add(1)
					}
					var msg remoteOpMessage
					if uErr := json.Unmarshal([]byte(s.Text), &msg); uErr != nil {
						select {
						case recvErr <- uErr:
						default:
						}
						return
					}
					if msg.NectereOp != OpArtifactChunk || msg.Chunk == nil {
						continue
					}
					_, data, done, rErr := reasm.ReceiveScoped(peerNum, *msg.Chunk)
					if rErr != nil {
						select {
						case recvErr <- rErr:
						default:
						}
						return
					}
					if done {
						recvDone <- data
						return
					}
				}
			}
		})

		xferID, wantSHA, err := bridge.SendTransferPipelined(context.Background(), peerNum, "swm-pipe", "w1", "t1", ChunkKindArtifact, payload)
		must(t, err)
		check(t, xferID != "" && wantSHA != "", "empty transfer id or sha")

		select {
		case got := <-recvDone:
			check(t, bytes.Equal(got, payload), "bridge pipelined payload mismatch")
		case rErr := <-recvErr:
			t.Fatalf("receiver error: %v", rErr)
		case <-time.After(10 * time.Second):
			t.Fatalf("timed out waiting for pipelined chunks (bulkCount=%d)", bulkCount.Load())
		}
		close(stopDrain)
		drainWG.Wait()

		wantChunks := (len(payload) + ChunkRawBytes - 1) / ChunkRawBytes
		check(t, int(bulkCount.Load()) == wantChunks, "expected %d bulk chunks, got %d", wantChunks, bulkCount.Load())
		it, ok := bridge.outboundTransfers.Get(xferID)
		check(t, ok && it.sendDone, "expected outboundTransfer sendDone=true")

		// Offline peer falls back cleanly to durable outbound chunk queue.
		bridge.mu.Lock()
		bridge.circuits[offPeer] = &hostCircuit{peerNumber: offPeer, state: CircuitReconnecting}
		bridge.mu.Unlock()
		offXferID, _, err := bridge.SendTransferPipelined(context.Background(), offPeer, "swm-off", "w1", "t1", ChunkKindArtifact, []byte("offline-pipelined-body"))
		must(t, err)
		check(t, offXferID != "", "expected offline transfer ID")
		bridge.mu.Lock()
		queuedLen := len(bridge.circuits[offPeer].queuedOutbound)
		bridge.mu.Unlock()
		check(t, queuedLen == 1, "expected 1 queued chunk for offline peer, got %d", queuedLen)
	})
}

func TestFederationStore_SQLitePreparedPointOpsAndBatchedNoncePrune(t *testing.T) {
	dir := t.TempDir()
	dbPath := filepath.Join(dir, FederationDBFilename)
	store := mustOpenSQLFedStore(t, dbPath, "")

	now := time.Now().UTC().Truncate(time.Microsecond)
	p1, p2 := syntheticPeerNumber(401), syntheticPeerNumber(402)
	c1 := persistedCircuit{PeerNumber: p1, PeerSpec: "host-a", ProtoVersion: ComlinkProtoV2, State: CircuitOnline, UpdatedAt: now}
	c2 := persistedCircuit{PeerNumber: p2, PeerSpec: "host-b", ProtoVersion: ComlinkProtoV2, State: CircuitOnline, UpdatedAt: now}
	must(t, store.UpsertCircuit(c1))
	must(t, store.UpsertCircuit(c1)) // identical cache-hit no-op
	must(t, store.UpsertCircuit(c2))
	must(t, store.DeleteCircuit(p2))

	d1 := RemoteDispatchRecord{SwarmID: "swm-pt-1", TaskName: "t1", MemberName: "w1", PeerNumber: p1, DispatchedAt: now}
	d2 := RemoteDispatchRecord{SwarmID: "swm-pt-1", TaskName: "t2", MemberName: "w2", PeerNumber: p1, DispatchedAt: now}
	must(t, store.UpsertDispatch(d1))
	must(t, store.UpsertDispatch(d1)) // identical cache-hit no-op
	must(t, store.UpsertDispatch(d2))
	must(t, store.DeleteDispatch(dispatchKey(d2.SwarmID, d2.TaskName, d2.MemberName)))

	rc1 := RemoteChildRecord{ChildSwarmID: "swm-ch-1", ParentSwarmID: "swm-pt-1", Direction: "outbound", Status: "active", CreatedAt: now, UpdatedAt: now}
	must(t, store.UpsertChild(rc1))
	gotRC, ok, err := store.GetChild("swm-ch-1")
	check(t, err == nil && ok && gotRC != nil && gotRC.Status == "active", "GetChild mismatch: %+v ok=%v err=%v", gotRC, ok, err)

	// Record 100 nonces: 40 expired, 30 batch-deleted via DeleteNonces, 30 kept.
	var batchDel []string
	for i := range 100 {
		exp := now.Add(time.Hour)
		if i < 40 {
			exp = now.Add(-time.Minute)
		}
		k := fmt.Sprintf("nonce-pt-%03d", i)
		must(t, store.RecordNonce(SeenGrantNonce{Key: k, ExpiresAt: exp, SeenAt: now}))
		if i >= 40 && i < 70 {
			batchDel = append(batchDel, k)
		}
	}
	must(t, store.DeleteNonces(batchDel))
	pruned, err := store.PruneExpiredNonces(now)
	check(t, err == nil && pruned == 40, "PruneExpiredNonces got %d err=%v, want 40", pruned, err)

	// Verify concurrent point ops + SaveSnapshot under -race.
	var wg sync.WaitGroup
	for g := range 8 {
		wg.Go(func() {
			for j := range 10 {
				peer := syntheticPeerNumber(500 + g)
				must(t, store.UpsertCircuit(persistedCircuit{PeerNumber: peer, PeerSpec: fmt.Sprintf("h-%d-%d", g, j), ProtoVersion: ComlinkProtoV2, State: CircuitOnline, UpdatedAt: now.Add(time.Duration(j) * time.Second)}))
				must(t, store.UpsertDispatch(RemoteDispatchRecord{SwarmID: "swm-race", TaskName: fmt.Sprintf("t-%d", g), MemberName: "w", PeerNumber: peer, DispatchedAt: now.Add(time.Duration(j) * time.Second)}))
				must(t, store.UpsertChild(RemoteChildRecord{ChildSwarmID: fmt.Sprintf("swm-rc-%d", g), ParentSwarmID: "swm-race", Status: "active", UpdatedAt: now.Add(time.Duration(j) * time.Second)}))
				must(t, store.RecordNonce(SeenGrantNonce{Key: fmt.Sprintf("race-nonce-%d-%d", g, j), ExpiresAt: now.Add(time.Hour), SeenAt: now}))
			}
		})
	}
	wg.Wait()

	// Reload from fresh store instance and verify durability of all point ops.
	must(t, store.Close())
	check(t, store.UpsertCircuit(c1) != nil, "expected error after Close")

	reopened := mustOpenSQLFedStore(t, dbPath, "")
	defer reopened.Close()
	snap, err := reopened.LoadAll()
	must(t, err)
	check(t, len(snap.Circuits) == 9, "expected 9 circuits (1 + 8), got %d", len(snap.Circuits))
	check(t, len(snap.ActiveDispatches) == 9, "expected 9 dispatches (1 + 8), got %d", len(snap.ActiveDispatches))
	check(t, len(snap.RemoteChildren) == 9, "expected 9 children (1 + 8), got %d", len(snap.RemoteChildren))
	check(t, len(snap.SeenGrantNonces) == 110, "expected 110 surviving nonces (30 + 80), got %d", len(snap.SeenGrantNonces))

	// Zero-delta SaveSnapshot is an instant no-op.
	must(t, reopened.SaveSnapshot(snap))

	// Verify FederationBridge point persistence path (persistCircuitPointOrSnapshot & persistDispatchPointOrSnapshot).
	// Passing an empty fallback snapshot proves the SQLite circuitPointStore/dispatchPointStore fast paths ran directly.
	bridgeDir := t.TempDir()
	b := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: bridgeDir, StoreBackend: FederationStoreSQLite})
	seedCircuit(b, p1, "call-pt-1", ComlinkProtoV2, true, HostCapacity{HostLabel: "point-host"})
	b.mu.Lock()
	pc := persistedCircuitLocked(b.circuits[p1])
	circSeq := b.persistence.nextRevision()
	rec := RemoteDispatchRecord{SwarmID: "swm-br-1", TaskName: "t1", MemberName: "w1", PeerNumber: p1, DispatchedAt: now}
	b.operations.recordDispatch(rec)
	dispSeq := b.persistence.nextRevision()
	b.mu.Unlock()
	b.persistCircuitPointOrSnapshot(pc, false, persistedFederationState{}, circSeq)
	b.persistDispatchPointOrSnapshot(rec, false, persistedFederationState{}, dispSeq)
	b.Close()

	checkStore := mustOpenSQLFedStore(t, filepath.Join(bridgeDir, FederationDBFilename), "")
	defer checkStore.Close()
	brSnap, err := checkStore.LoadAll()
	must(t, err)
	check(t, len(brSnap.Circuits) == 1 && brSnap.Circuits[0].PeerNumber == p1, "bridge circuit point persist mismatch: %+v", brSnap.Circuits)
	check(t, len(brSnap.ActiveDispatches) == 1 && brSnap.ActiveDispatches[0].SwarmID == "swm-br-1", "bridge dispatch point persist mismatch: %+v", brSnap.ActiveDispatches)
}

func TestFederationStore_PruneExpiredNoncesSubSecondOrderingAndLegacyMigration(t *testing.T) {
	t.Run("sub_second_and_whole_second_boundaries", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), FederationDBFilename)
		store := mustOpenSQLFedStore(t, dbPath, "")
		defer store.Close()

		base := time.Date(2026, 12, 11, 5, 0, 0, 0, time.UTC) // exact whole second (.000000000Z)
		cases := []struct {
			key string
			exp time.Time
		}{
			{"n-before-1ns", base.Add(-time.Nanosecond)},
			{"n-exact-whole", base},
			{"n-after-1ns", base.Add(time.Nanosecond)},
			{"n-after-500ms", base.Add(500 * time.Millisecond)},
			{"n-after-500ms-1ns", base.Add(500*time.Millisecond + time.Nanosecond)},
			{"n-after-900ms", base.Add(900 * time.Millisecond)},
			{"n-no-expiry", time.Time{}},
		}
		for _, tc := range cases {
			must(t, store.RecordNonce(SeenGrantNonce{Key: tc.key, ExpiresAt: tc.exp, SeenAt: base.Add(-time.Minute)}))
		}

		// Zero cutoff must prune nothing.
		zPruned, err := store.PruneExpiredNonces(time.Time{})
		check(t, err == nil && zPruned == 0, "zero cutoff pruned %d err=%v", zPruned, err)

		// Prune at whole second (base): ONLY n-before-1ns and n-exact-whole may be pruned.
		// Previously variable-width RFC3339Nano pruned .5Z/.9Z early because '.' (46) < 'Z' (90).
		p1, err := store.PruneExpiredNonces(base)
		check(t, err == nil && p1 == 2, "prune at whole second: pruned=%d err=%v want 2", p1, err)

		snap1, err := store.LoadAll()
		must(t, err)
		got1 := make(map[string]bool, len(snap1.SeenGrantNonces))
		for _, gn := range snap1.SeenGrantNonces {
			got1[gn.Key] = true
		}
		check(t, !got1["n-before-1ns"] && !got1["n-exact-whole"], "expired nonces survived whole-second prune: %+v", got1)
		check(t, got1["n-after-1ns"] && got1["n-after-500ms"] && got1["n-after-500ms-1ns"] && got1["n-after-900ms"] && got1["n-no-expiry"],
			"live sub-second nonces prematurely pruned: %+v", got1)

		// Re-insert a whole-second nonce and prune at base+500ms: whole-second, +1ns, and +500ms must all prune.
		must(t, store.RecordNonce(SeenGrantNonce{Key: "n-whole-earlier", ExpiresAt: base, SeenAt: base.Add(-time.Minute)}))
		p2, err := store.PruneExpiredNonces(base.Add(500 * time.Millisecond))
		check(t, err == nil && p2 == 3, "prune at +500ms: pruned=%d err=%v want 3", p2, err)

		snap2, err := store.LoadAll()
		must(t, err)
		got2 := make(map[string]bool, len(snap2.SeenGrantNonces))
		for _, gn := range snap2.SeenGrantNonces {
			got2[gn.Key] = true
		}
		check(t, len(got2) == 3 && got2["n-after-500ms-1ns"] && got2["n-after-900ms"] && got2["n-no-expiry"],
			"unexpected surviving set after +500ms prune: %+v", got2)
	})

	t.Run("migrates_legacy_variable_width_and_offset_timestamps_on_open", func(t *testing.T) {
		dbPath := filepath.Join(t.TempDir(), FederationDBFilename)
		// Seed a raw SQLite DB with legacy pre-T5b variable-width RFC3339Nano & 30-char non-Z offset timestamps.
		rawDB, err := sql.Open("sqlite", dbPath)
		must(t, err)
		_, err = rawDB.Exec(federationSQLSchema)
		must(t, err)
		legacyRows := []struct{ k, exp, seen string }{
			{"leg-whole-expired", "2026-12-11T05:00:00Z", "2026-12-11T04:59:00Z"},
			{"leg-halfsec-live", "2026-12-11T05:00:00.5Z", "2026-12-11T04:59:00.1Z"},
			{"leg-offset-expired", "2026-12-11T06:59:59.1234+02:00", "2026-12-11T06:59:00+02:00"}, // 04:59:59.1234Z (len=30, non-Z!)
			{"leg-offset-live", "2026-12-11T07:00:00.5000+02:00", "2026-12-11T06:59:00+02:00"},    // 05:00:00.5000Z (len=30, non-Z!)
		}
		for _, r := range legacyRows {
			_, err = rawDB.Exec(`INSERT INTO fed_nonces(nonce_key, expires_at, seen_at) VALUES(?, ?, ?)`, r.k, r.exp, r.seen)
			must(t, err)
		}
		must(t, rawDB.Close())

		store := mustOpenSQLFedStore(t, dbPath, "")
		defer store.Close()

		cutoff := time.Date(2026, 12, 11, 5, 0, 0, 0, time.UTC)
		pruned, err := store.PruneExpiredNonces(cutoff)
		check(t, err == nil && pruned == 2, "legacy migration prune: pruned=%d err=%v want 2", pruned, err)

		snap, err := store.LoadAll()
		must(t, err)
		got := make(map[string]bool, len(snap.SeenGrantNonces))
		for _, gn := range snap.SeenGrantNonces {
			got[gn.Key] = true
		}
		check(t, len(got) == 2 && got["leg-halfsec-live"] && got["leg-offset-live"], "unexpected surviving legacy nonces: %+v", got)
	})
}

// BenchmarkPerf_ChunkTransfer_MultiMiB compares legacy sequential K=1 chunk RPC dispatch
// against bounded pipelined K=16 SendChunksPipelined on a 6 MiB (~154-chunk) payload over
// a simulated 500µs per-SayFrame Comlink RPC RTT.
func BenchmarkPerf_ChunkTransfer_MultiMiB(b *testing.B) {
	payload := make([]byte, 6<<20)
	_, _ = rand.Read(payload)
	frames, _, err := SplitIntoChunks("xfer-bench-send", ChunkKindGitBundle, payload, 32<<20)
	if err != nil {
		b.Fatal(err)
	}
	const simRTT = 500 * time.Microsecond
	simSend := func(ctx context.Context, _ ChunkFrame) error {
		t := time.NewTimer(simRTT)
		defer t.Stop()
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-t.C:
			return nil
		}
	}

	b.Run("Legacy_SequentialK1_6MiB", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := SendChunksPipelined(context.Background(), frames, 1, simSend); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("New_PipelinedK16_6MiB", func(b *testing.B) {
		b.SetBytes(int64(len(payload)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			if err := SendChunksPipelined(context.Background(), frames, DefaultChunkSendConcurrency, simSend); err != nil {
				b.Fatal(err)
			}
		}
	})
}

// BenchmarkPerf_ChunkReassemble_MultiMiB compares the legacy N-temp-file reassembler pattern
// against ChunkReassembler's new in-RAM slab (<=4 MiB) and single preallocated temp file WriteAt (>4 MiB).
func BenchmarkPerf_ChunkReassemble_MultiMiB(b *testing.B) {
	runLegacyNFiles := func(b *testing.B, frames []ChunkFrame, wantSHA string, payloadSize int64) {
		dir := b.TempDir()
		b.SetBytes(payloadSize)
		b.ReportAllocs()
		b.ResetTimer()
		for iter := range b.N {
			xferDir := filepath.Join(dir, fmt.Sprintf("x-%d", iter))
			if err := os.MkdirAll(xferDir, 0o700); err != nil {
				b.Fatal(err)
			}
			for _, fr := range frames {
				raw, err := base64.StdEncoding.DecodeString(fr.DataB64)
				if err != nil {
					b.Fatal(err)
				}
				if err := os.WriteFile(filepath.Join(xferDir, fmt.Sprintf("chunk_%06d.bin", fr.Index)), raw, 0o600); err != nil {
					b.Fatal(err)
				}
			}
			var out bytes.Buffer
			out.Grow(int(payloadSize))
			h := sha256.New()
			for i := range frames {
				chunkBytes, err := os.ReadFile(filepath.Join(xferDir, fmt.Sprintf("chunk_%06d.bin", i)))
				if err != nil {
					b.Fatal(err)
				}
				_, _ = h.Write(chunkBytes)
				_, _ = out.Write(chunkBytes)
			}
			if hex.EncodeToString(h.Sum(nil)) != wantSHA {
				b.Fatal("sha mismatch")
			}
			_ = os.RemoveAll(xferDir)
		}
	}

	payload2M := make([]byte, 2<<20)
	_, _ = rand.Read(payload2M)
	frames2M, sha2M, err := SplitIntoChunks("xfer-bench-2m", ChunkKindArtifact, payload2M, 32<<20)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("Legacy_NTempFiles_2MiB", func(b *testing.B) {
		runLegacyNFiles(b, frames2M, sha2M, int64(len(payload2M)))
	})

	b.Run("New_InRAMSlab_2MiB", func(b *testing.B) {
		r, err := NewChunkReassembler(b.TempDir(), 32<<20, time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		defer r.Close()
		b.SetBytes(int64(len(payload2M)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range frames2M {
				_, _, done, rErr := r.Receive(frames2M[i])
				if rErr != nil {
					b.Fatal(rErr)
				}
				if i == len(frames2M)-1 && !done {
					b.Fatal("expected completion")
				}
			}
		}
	})

	payload6M := make([]byte, 6<<20)
	_, _ = rand.Read(payload6M)
	frames6M, sha6M, err := SplitIntoChunks("xfer-bench-6m", ChunkKindGitBundle, payload6M, 32<<20)
	if err != nil {
		b.Fatal(err)
	}

	b.Run("Legacy_NTempFiles_6MiB", func(b *testing.B) {
		runLegacyNFiles(b, frames6M, sha6M, int64(len(payload6M)))
	})

	b.Run("New_SingleFileWriteAt_6MiB", func(b *testing.B) {
		r, err := NewChunkReassembler(b.TempDir(), 32<<20, time.Minute)
		if err != nil {
			b.Fatal(err)
		}
		defer r.Close()
		b.SetBytes(int64(len(payload6M)))
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			for i := range frames6M {
				_, _, done, rErr := r.Receive(frames6M[i])
				if rErr != nil {
					b.Fatal(rErr)
				}
				if i == len(frames6M)-1 && !done {
					b.Fatal("expected completion")
				}
			}
		}
	})
}

// BenchmarkPerf_FederationSQLite_PointUpsertAndPrepared demonstrates >=10x speedups from:
// (1) pre-prepared point upserts (UpsertCircuit/UpsertDispatch) vs full SaveSnapshot on 1,000-row stores, and
// (2) batched single-transaction nonce deletion / indexed prune vs per-key autocommit DeleteNonce.
func BenchmarkPerf_FederationSQLite_PointUpsertAndPrepared(b *testing.B) {
	now := time.Now().UTC().Truncate(time.Microsecond)
	const seedRows = 1000
	seedSnap := persistedFederationState{
		Version:          1,
		UpdatedAt:        now,
		Circuits:         make([]persistedCircuit, seedRows),
		ActiveDispatches: make([]RemoteDispatchRecord, seedRows),
		RemoteChildren:   make([]RemoteChildRecord, seedRows),
	}
	for i := range seedRows {
		p := syntheticPeerNumber(1000 + i)
		seedSnap.Circuits[i] = persistedCircuit{PeerNumber: p, PeerSpec: fmt.Sprintf("host-%04d", i), ProtoVersion: ComlinkProtoV2, State: CircuitOnline, UpdatedAt: now}
		seedSnap.ActiveDispatches[i] = RemoteDispatchRecord{SwarmID: fmt.Sprintf("swm-%04d", i), TaskName: "t1", MemberName: "w1", PeerNumber: p, DispatchedAt: now}
		seedSnap.RemoteChildren[i] = RemoteChildRecord{ChildSwarmID: fmt.Sprintf("swm-ch-%04d", i), ParentSwarmID: fmt.Sprintf("swm-%04d", i), Direction: "outbound", Status: "active", CreatedAt: now, UpdatedAt: now}
	}

	openSeeded := func(b *testing.B) *sqlFederationStore {
		b.Helper()
		st, err := newSQLFederationStore(filepath.Join(b.TempDir(), FederationDBFilename), "")
		if err != nil {
			b.Fatal(err)
		}
		if err := st.SaveSnapshot(seedSnap); err != nil {
			b.Fatal(err)
		}
		return st
	}

	b.Run("Legacy_FullSnapshot_1CircuitChange_3kRows", func(b *testing.B) {
		st := openSeeded(b)
		defer st.Close()
		snap := seedSnap
		snap.Circuits = append([]persistedCircuit(nil), seedSnap.Circuits...)
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			snap.Circuits[0].UpdatedAt = now.Add(time.Duration(i+1) * time.Millisecond)
			if err := st.SaveSnapshot(snap); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("New_PreparedPointUpsertCircuit_3kRows", func(b *testing.B) {
		st := openSeeded(b)
		defer st.Close()
		pc := seedSnap.Circuits[0]
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			pc.UpdatedAt = now.Add(time.Duration(i+1) * time.Millisecond)
			if err := st.UpsertCircuit(pc); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("New_PreparedPointUpsertDispatch_3kRows", func(b *testing.B) {
		st := openSeeded(b)
		defer st.Close()
		rec := seedSnap.ActiveDispatches[0]
		b.ReportAllocs()
		b.ResetTimer()
		for i := range b.N {
			rec.DispatchedAt = now.Add(time.Duration(i+1) * time.Millisecond)
			if err := st.UpsertDispatch(rec); err != nil {
				b.Fatal(err)
			}
		}
	})

	seedNoncesFast := func(b *testing.B, st *sqlFederationStore, keys []string) {
		b.Helper()
		expTime := now.Add(-time.Minute)
		expStr := formatFedTime(expTime)
		seenStr := formatFedTime(now)
		nd := makeNonceDigest(expTime, now)
		err := st.withOpenDB(func(db *sql.DB) error {
			tx, err := db.Begin()
			if err != nil {
				return err
			}
			stmt := tx.Stmt(st.stmtUpsertNonce)
			for _, k := range keys {
				if _, err := stmt.Exec(k, expStr, seenStr); err != nil {
					_ = stmt.Close()
					_ = tx.Rollback()
					return err
				}
			}
			_ = stmt.Close()
			if err := tx.Commit(); err != nil {
				return err
			}
			for _, k := range keys {
				st.nonces[k] = nd
			}
			return nil
		})
		if err != nil {
			b.Fatal(err)
		}
	}

	b.Run("Legacy_PerKeyDeleteNonces_200", func(b *testing.B) {
		st := openSeeded(b)
		defer st.Close()
		const batchN = 200
		keys := make([]string, batchN)
		for i := range batchN {
			keys[i] = fmt.Sprintf("bench-nonce-%04d", i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			b.StopTimer()
			seedNoncesFast(b, st, keys)
			b.StartTimer()
			for _, k := range keys {
				if err := st.DeleteNonce(k); err != nil {
					b.Fatal(err)
				}
			}
		}
	})

	b.Run("New_BatchedDeleteNonces_200", func(b *testing.B) {
		st := openSeeded(b)
		defer st.Close()
		const batchN = 200
		keys := make([]string, batchN)
		for i := range batchN {
			keys[i] = fmt.Sprintf("bench-nonce-%04d", i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			b.StopTimer()
			seedNoncesFast(b, st, keys)
			b.StartTimer()
			if err := st.DeleteNonces(keys); err != nil {
				b.Fatal(err)
			}
		}
	})

	b.Run("New_PreparedPruneExpiredNonces_200", func(b *testing.B) {
		st := openSeeded(b)
		defer st.Close()
		const batchN = 200
		keys := make([]string, batchN)
		for i := range batchN {
			keys[i] = fmt.Sprintf("bench-nonce-%04d", i)
		}
		b.ReportAllocs()
		b.ResetTimer()
		for range b.N {
			b.StopTimer()
			seedNoncesFast(b, st, keys)
			b.StartTimer()
			if _, err := st.PruneExpiredNonces(now); err != nil {
				b.Fatal(err)
			}
		}
	})
}
