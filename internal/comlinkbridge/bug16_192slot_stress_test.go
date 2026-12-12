package comlinkbridge

import (
	"bufio"
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"fmt"
	"io"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"
)

// startStreamingSinkHandset creates a lightweight pipe-backed Comlink MCP client
// that dispatches every "say" frame to onSay without retaining a history slice
// (so 192-slot multi-hundred-MiB memory measurements observe only real
// FederationBridge + ChunkReassembler allocations).
func startStreamingSinkHandset(tb testing.TB, onSay func(callID, text string)) *Client {
	tb.Helper()
	c2sR, c2sW := io.Pipe()
	s2cR, s2cW := io.Pipe()
	var writeMu sync.Mutex
	writeJSON := func(v any) {
		raw, _ := json.Marshal(v)
		writeMu.Lock()
		_, _ = s2cW.Write(append(raw, '\n'))
		writeMu.Unlock()
	}
	go func() {
		defer s2cW.Close()
		sc := bufio.NewScanner(c2sR)
		sc.Buffer(make([]byte, 64*1024), 4*1024*1024)
		for sc.Scan() {
			var req struct {
				ID     *int64 `json:"id"`
				Method string `json:"method"`
				Params struct {
					Name      string         `json:"name"`
					Arguments map[string]any `json:"arguments"`
				} `json:"params"`
			}
			if json.Unmarshal(sc.Bytes(), &req) != nil || req.ID == nil {
				continue
			}
			switch req.Method {
			case "initialize":
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"protocolVersion": "2025-06-18",
						"capabilities": map[string]any{
							"experimental": map[string]any{
								EventCapability:    map[string]int{"version": EventVersion},
								OutcomesCapability: map[string]int{"version": OutcomesVersion},
							},
						},
					},
				})
			case "tools/call":
				cid, _ := req.Params.Arguments["call"].(string)
				if req.Params.Name == "say" && onSay != nil {
					txt, _ := req.Params.Arguments["text"].(string)
					onSay(cid, txt)
				}
				writeJSON(map[string]any{
					"jsonrpc": "2.0",
					"id":      *req.ID,
					"result": map[string]any{
						"structuredContent": DeliveryEnvelope{Outcome: OutcomeSwitchAccepted, Call: cid, Seq: 1},
						"isError":           false,
					},
				})
			}
		}
	}()
	cl, err := ConnectPipes(context.Background(), s2cR, c2sW, ClientOptions{})
	if err != nil {
		tb.Fatalf("ConnectPipes: %v", err)
	}
	tb.Cleanup(func() {
		cl.Close()
		_ = c2sR.Close()
	})
	return cl
}

// TestBug16_192ConcurrentUnupgradedTransfersZeroThrashAndBoundedHeap reproduces the
// exact Wave B 192-slot (64x3) failure mode where 64 concurrent 2.58 MiB git_bundle
// transfers per worker previously:
//  1. Interleaved 64 x 2.58 MiB = 165 MiB > 128 MiB inside each receiver's ChunkReassembler,
//     causing a 100% LRU-thrashing livelock (0/192 completions), and
//  2. Allocated ~778 MiB live heap / >14 GB churn on the sender via unbounded concurrent
//     SendTransfer loops + upfront SplitIntoChunks base64 materialization + bytes.Clone.
//
// With per-peer bounded concurrency (default 4) + closed-loop ACK pacing + streaming
// chunk-by-chunk encoding + SHA-256 payload deduplication, all 192/192 transfers must
// complete cleanly with <=4 concurrent transfers per peer and bounded sender heap.
func TestBug16_192ConcurrentUnupgradedTransfersZeroThrashAndBoundedHeap(t *testing.T) {
	t.Setenv("NECTERE_COMLINK_DUAL_LANE", "false")
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()

	// Enable pool poison-on-release to prove streaming chunk encoding has zero buffer aliasing.
	chunkPoolPoisonOnRelease.Store(true)
	defer chunkPoolPoisonOnRelease.Store(false)

	const (
		numPeers        = 3
		workersPerPeer  = 64
		totalTransfers  = numPeers * workersPerPeer
		bundleSizeBytes = 63 * ChunkRawBytes // ~2.58 MiB: 64 * 2.58 MiB = 165 MiB > 128 MiB cap
	)

	payload := make([]byte, bundleSizeBytes)
	_, err := rand.Read(payload)
	must(t, err)

	selfNum := testPeerNum("b16par00", "a")
	type sayFrame struct {
		callID string
		text   string
	}
	peers := make([]string, numPeers)
	callToPeer := make(map[string]string, numPeers)
	reasms := make(map[string]*ChunkReassembler, numPeers)
	peerChs := make(map[string]chan sayFrame, numPeers)
	maxActivePerPeer := make(map[string]*atomic.Int32, numPeers)
	completedPerPeer := make(map[string]*atomic.Int32, numPeers)

	for p := range numPeers {
		peerNum := testPeerNum(fmt.Sprintf("b16w%02d00", p), fmt.Sprintf("%x", p+1))
		callID := strings.Repeat(fmt.Sprintf("%x", p+1), 64)
		peers[p] = peerNum
		callToPeer[callID] = peerNum
		r, rErr := NewChunkReassembler(t.TempDir(), 32<<20, time.Minute)
		must(t, rErr)
		defer r.Close()
		reasms[peerNum] = r
		peerChs[peerNum] = make(chan sayFrame, 256)
		maxActivePerPeer[peerNum] = &atomic.Int32{}
		completedPerPeer[peerNum] = &atomic.Int32{}
	}

	var (
		fed            *FederationBridge
		totalCompleted atomic.Int32
		recvErrCount   atomic.Int32
	)
	cl := startStreamingSinkHandset(t, func(callID, text string) {
		if pn := callToPeer[callID]; pn != "" {
			peerChs[pn] <- sayFrame{callID: callID, text: text}
		}
	})
	fed = newTestFedBridge(t, cl, nil, FederationOptions{SelfNumber: selfNum, DataDir: t.TempDir()})
	defer fed.Close()
	for p := range numPeers {
		callID := strings.Repeat(fmt.Sprintf("%x", p+1), 64)
		seedCircuit(fed, peers[p], callID, ComlinkProtoV2, true, HostCapacity{HostLabel: fmt.Sprintf("worker-%d", p)})
		// Disable DualLane dialing in this single-pipe stress harness so all chunks route cleanly over callID.
		fed.mu.Lock()
		fed.circuits[peers[p]].peerDualLane = false
		fed.mu.Unlock()
	}

	// Spin up 3 independent simulated remote worker receivers (one per Cloudtop).
	var recvWG sync.WaitGroup
	for _, peerNum := range peers {
		pn := peerNum
		ch := peerChs[pn]
		r := reasms[pn]
		recvWG.Add(1)
		go func() {
			defer recvWG.Done()
			for sf := range ch {
				var msg remoteOpMessage
				if json.Unmarshal([]byte(sf.text), &msg) != nil || msg.NectereOp != OpArtifactChunk || msg.Chunk == nil {
					continue
				}
				ack, data, complete, rErr := r.ReceiveScoped(selfNum, *msg.Chunk)
				curActive := int32(r.ActiveCount())
				maxPtr := maxActivePerPeer[pn]
				for {
					prev := maxPtr.Load()
					if curActive <= prev || maxPtr.CompareAndSwap(prev, curActive) {
						break
					}
				}
				if rErr != nil {
					recvErrCount.Add(1)
				}
				if complete {
					if !bytes.Equal(data, payload) {
						recvErrCount.Add(1)
					}
					completedPerPeer[pn].Add(1)
					totalCompleted.Add(1)
				}
				if complete || rErr != nil {
					fed.handleArtifactAck(ctx, pn, sf.callID, remoteOpMessage{
						NectereOp:    OpArtifactAck,
						ProtoVersion: ComlinkProtoV2,
						MsgID:        newMsgID(),
						SwarmID:      msg.SwarmID,
						MemberName:   msg.MemberName,
						TaskName:     msg.TaskName,
						Ack:          &ack,
					})
				}
			}
		}()
	}

	runtime.GC()
	var mBefore runtime.MemStats
	runtime.ReadMemStats(&mBefore)

	var peakHeap atomic.Uint64
	stopSample := make(chan struct{})
	sampleDone := make(chan struct{})
	go func() {
		defer close(sampleDone)
		tk := time.NewTicker(10 * time.Millisecond)
		defer tk.Stop()
		var ms runtime.MemStats
		for {
			select {
			case <-stopSample:
				return
			case <-tk.C:
				runtime.ReadMemStats(&ms)
				for {
					prev := peakHeap.Load()
					if ms.HeapAlloc <= prev || peakHeap.CompareAndSwap(prev, ms.HeapAlloc) {
						break
					}
				}
			}
		}
	}()

	// Launch all 192 (64 x 3) concurrent sends simultaneously!
	startGate := make(chan struct{})
	errCh := make(chan error, totalTransfers)
	var wg sync.WaitGroup
	for p := range numPeers {
		peerNum := peers[p]
		for w := range workersPerPeer {
			wg.Add(1)
			go func(pn string, idx int) {
				defer wg.Done()
				<-startGate
				_, _, sErr := fed.sendTransfer(
					ctx, pn, "swm-waveb-192", fmt.Sprintf("w-%d", idx), fmt.Sprintf("t-%d", idx),
					ChunkKindGitBundle, payload, false,
				)
				if sErr != nil {
					errCh <- sErr
				}
			}(peerNum, w)
		}
	}
	close(startGate)
	wg.Wait()
	close(errCh)

	// Drain all 3 receiver queues cleanly.
	for _, ch := range peerChs {
		close(ch)
	}
	recvWG.Wait()
	close(stopSample)
	<-sampleDone

	for sErr := range errCh {
		t.Fatalf("sendTransfer failed under 192-slot burst: %v", sErr)
	}
	check(t, recvErrCount.Load() == 0, "receiver encountered %d chunk/checksum errors", recvErrCount.Load())
	check(t, totalCompleted.Load() == totalTransfers, "expected %d/%d completed transfers (zero LRU thrash), got %d", totalTransfers, totalTransfers, totalCompleted.Load())

	for _, peerNum := range peers {
		gotComp := completedPerPeer[peerNum].Load()
		gotMaxAct := maxActivePerPeer[peerNum].Load()
		check(t, gotComp == workersPerPeer, "peer %.12s completed=%d want %d", peerNum, gotComp, workersPerPeer)
		check(t, gotMaxAct <= int32(DefaultMaxConcurrentTransfersPerPeer*2), "peer %.12s peak active transfers=%d exceeded bounded window", peerNum, gotMaxAct)
	}

	// Verify outbound transfer cache drained to 0 bytes after all ACKs completed.
	check(t, fed.outboundTransfers.HeldBytes() == 0, "expected 0 held outbound bytes after ACKs, got %d", fed.outboundTransfers.HeldBytes())

	runtime.GC()
	var mAfter runtime.MemStats
	runtime.ReadMemStats(&mAfter)
	var peakDeltaMiB float64
	if peakHeap.Load() > mBefore.HeapAlloc {
		peakDeltaMiB = float64(peakHeap.Load()-mBefore.HeapAlloc) / (1024 * 1024)
	}
	postGCDeltaMiB := float64(0)
	if mAfter.HeapAlloc > mBefore.HeapAlloc {
		postGCDeltaMiB = float64(mAfter.HeapAlloc-mBefore.HeapAlloc) / (1024 * 1024)
	}
	t.Logf("Bug #16 192-slot (64x3 x 2.58 MiB) verified: completed=%d/%d peakActivePerPeer=[%d,%d,%d] peakHeapDelta=%.2f MiB postGCDelta=%.2f MiB heldOutbound=%d B",
		totalCompleted.Load(), totalTransfers,
		maxActivePerPeer[peers[0]].Load(), maxActivePerPeer[peers[1]].Load(), maxActivePerPeer[peers[2]].Load(),
		peakDeltaMiB, postGCDeltaMiB, fed.outboundTransfers.HeldBytes())
	// Note: test hosts sender + all 3 receiver 128 MiB ChunkReassemblers in one process!
	// Peak active RAM slabs across 3 receivers = 3 * 4 * 2.58 MiB = 31 MiB; allow headroom under -race.
	check(t, peakDeltaMiB < 180, "peak heap delta %.2f MiB too high under 192-slot burst", peakDeltaMiB)
	check(t, postGCDeltaMiB < 16, "post-GC heap delta %.2f MiB indicates post-burst retention", postGCDeltaMiB)
}

// TestBug16_EvictStaleTransfersSweepsOutboundAndBundleCaches verifies that background
// evictStaleTransfers sweeps expired outboundTransfers, bundleCache, and syncedCommits
// so post-spike idle heap returns to baseline instead of staying permanently pinned at ~86 MiB.
func TestBug16_EvictStaleTransfersSweepsOutboundAndBundleCaches(t *testing.T) {
	fed := newTestFedBridge(t, nil, nil, FederationOptions{DataDir: t.TempDir()})
	defer fed.Close()

	now := time.Now()
	fed.outboundTransfers.nowFunc = func() time.Time { return now }
	fed.outboundTransfers.ttl = time.Minute

	payload := bytes.Repeat([]byte("Z"), 2<<20)
	ackCh := make(chan struct{})
	fed.outboundTransfers.Put("xfer-stale-1", &outboundTransfer{
		transferID: "xfer-stale-1", totalSHA256: strings.Repeat("a", 64),
		chunkCount: 52, peerNumber: "peer-1", kind: ChunkKindGitBundle,
		totalBytes: int64(len(payload)), payload: payload, ackCh: ackCh,
	})
	check(t, fed.outboundTransfers.HeldBytes() == int64(len(payload)), "expected 2 MiB held, got %d", fed.outboundTransfers.HeldBytes())

	fed.bundleCreateMu.Lock()
	fed.bundleCache = map[bundleCreateKey]bundleCacheEntry{
		{repoFP: "fp1", commitSHA: "sha1"}: {
			prepared:  PreparedCodeSync{BundleBytes: payload},
			createdAt: now.Add(-defaultBundleCacheTTL - time.Second),
		},
	}
	fed.bundleCreateMu.Unlock()

	fed.syncCommitMu.Lock()
	fed.syncedCommits = map[syncedCommitKey]syncedCommitEntry{
		{peerNum: "peer-1", repoFP: "fp1", commitSHA: "sha1"}: {
			mode:     CodeSyncModeGitBundle,
			syncedAt: now.Add(-defaultSyncedCommitTTL - time.Second),
		},
	}
	fed.syncCommitMu.Unlock()

	// Advance clock past outbound transfer TTL and invoke evictStaleTransfers.
	now = now.Add(2 * time.Minute)
	fed.evictStaleTransfers()

	check(t, fed.outboundTransfers.HeldBytes() == 0, "expected 0 held outbound bytes after sweep, got %d", fed.outboundTransfers.HeldBytes())
	select {
	case <-ackCh:
	default:
		t.Fatal("expected expired outboundTransfer ackCh to be closed on eviction")
	}

	fed.bundleCreateMu.Lock()
	bLen := len(fed.bundleCache)
	fed.bundleCreateMu.Unlock()
	check(t, bLen == 0, "expected expired bundleCache entry evicted, got %d", bLen)

	fed.syncCommitMu.Lock()
	sLen := len(fed.syncedCommits)
	fed.syncCommitMu.Unlock()
	check(t, sLen == 0, "expected expired syncedCommits entry evicted, got %d", sLen)
}

func BenchmarkBug16_SendTransfer_2_6MiB(b *testing.B) {
	b.Setenv("NECTERE_COMLINK_DUAL_LANE", "false")
	ctx := context.Background()
	payload := bytes.Repeat([]byte("nexum-comlink-bundle-bytes-0123456789abcdef"), 63*ChunkRawBytes/43)
	selfNum := testPeerNum("benchpar", "a")
	peerNum := testPeerNum("benchwrk", "b")
	callID := strings.Repeat("b", 64)

	cl := startStreamingSinkHandset(b, nil)
	fed := NewFederationBridgeWithOptions(cl, nil, FederationOptions{SelfNumber: selfNum, DataDir: b.TempDir()})
	b.Cleanup(fed.Close)
	seedCircuit(fed, peerNum, callID, ComlinkProtoV2, true, HostCapacity{HostLabel: "bench-worker"})
	fed.mu.Lock()
	fed.circuits[peerNum].peerDualLane = false
	fed.mu.Unlock()

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		xferID, _, err := fed.sendTransfer(ctx, peerNum, "swm-bench", "w1", "t1", ChunkKindGitBundle, payload, false)
		if err != nil {
			b.Fatalf("sendTransfer: %v", err)
		}
		fed.outboundTransfers.Delete(xferID)
	}
}
