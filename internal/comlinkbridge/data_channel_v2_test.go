//go:build !google3

package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/WillBeebe/comlink/handset"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
	"github.com/WillBeebe/nexum/v3/circuit"
)

type countingCarrier struct {
	Carrier
	disableDCV2 atomic.Bool
	chunkFrames atomic.Int64
	sendDataCnt atomic.Int64
}

func (c *countingCarrier) SupportsBinaryDataChannel() bool {
	if c.disableDCV2.Load() {
		return false
	}
	return c.Carrier.SupportsBinaryDataChannel()
}

func (c *countingCarrier) SayFrame(ctx context.Context, call, text string) error {
	if op, ok := extractNectereOp(text); ok && op == OpArtifactChunk {
		c.chunkFrames.Add(1)
	}
	return c.Carrier.SayFrame(ctx, call, text)
}

func (c *countingCarrier) SendData(ctx context.Context, call string, payload []byte) error {
	c.sendDataCnt.Add(1)
	return c.Carrier.SendData(ctx, call, payload)
}

type receivedTransferRecord struct {
	peerNum    string
	transferID string
	kind       string
	sha256Hex  string
	data       []byte
}

func setupLocalInProcBridgePair(
	t *testing.T,
	ctx context.Context,
	peerADisableV2, peerBDisableV2 bool,
) (
	numA, numB string,
	carA, carB *countingCarrier,
	brA, brB *FederationBridge,
	recvA, recvB <-chan receivedTransferRecord,
	chunkDirA, chunkDirB string,
) {
	t.Helper()

	sockDir, err := os.MkdirTemp("/tmp", "nx-dc2-")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = os.RemoveAll(sockDir) })
	if err := os.Chmod(sockDir, 0o700); err != nil {
		t.Fatal(err)
	}

	mother, err := circuit.NewIdentity()
	if err != nil {
		t.Fatal(err)
	}
	rootPub, err := mother.Public()
	if err != nil {
		t.Fatal(err)
	}
	roots := map[string]string{"mother00": base64.StdEncoding.EncodeToString(rootPub.Signing)}
	numA = "mother00" + strings.Repeat("a", 120)
	numB = "mother00" + strings.Repeat("b", 120)
	endpoint := "invalid://no-network"

	base := t.TempDir()
	prepCfg := func(label, selfNum, peerNum string) Config {
		dir := filepath.Join(base, label)
		if err := os.MkdirAll(dir, 0o700); err != nil {
			t.Fatal(err)
		}
		id, err := circuit.NewIdentity()
		if err != nil {
			t.Fatal(err)
		}
		pub, err := id.Public()
		if err != nil {
			t.Fatal(err)
		}
		cred, err := circuit.Mint(mother, selfNum, pub)
		if err != nil {
			t.Fatal(err)
		}
		writeJSON := func(p string, v any) {
			raw, err := json.Marshal(v)
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, raw, 0o600); err != nil {
				t.Fatal(err)
			}
		}
		writeJSON(filepath.Join(dir, "roots.json"), roots)
		writeJSON(filepath.Join(dir, "handset.json"), handset.Config{
			Audience:   endpoint,
			Identity:   id,
			Credential: cred,
			Roots:      roots,
		})
		localPath := filepath.Join(dir, "local.json")
		writeJSON(localPath, handset.LocalConfig{Dir: sockDir, Peers: []string{peerNum}, Only: true})
		return Config{
			InProcess:           true,
			AgreementUnixHeight: true,
			StateDir:            dir,
			LocalConfig:         localPath,
			Endpoint:            endpoint,
			MaxCalls:            8,
			MaxTransferMB:       8,
		}
	}

	rawA, err := ConnectInProcess(ctx, prepCfg("a", numA, numB), ClientOptions{})
	if err != nil {
		t.Fatalf("ConnectInProcess A: %v", err)
	}
	carA = &countingCarrier{Carrier: rawA}
	carA.disableDCV2.Store(peerADisableV2)

	rawB, err := ConnectInProcess(ctx, prepCfg("b", numB, numA), ClientOptions{})
	if err != nil {
		rawA.Close()
		t.Fatalf("ConnectInProcess B: %v", err)
	}
	carB = &countingCarrier{Carrier: rawB}
	carB.disableDCV2.Store(peerBDisableV2)

	if _, _, err := carA.Register(ctx, 8); err != nil {
		rawA.Close()
		rawB.Close()
		t.Fatalf("Register A: %v", err)
	}
	if _, _, err := carB.Register(ctx, 8); err != nil {
		rawA.Close()
		rawB.Close()
		t.Fatalf("Register B: %v", err)
	}

	chA := make(chan receivedTransferRecord, 32)
	chB := make(chan receivedTransferRecord, 32)
	chunkDirA = filepath.Join(base, "chunks-a")
	chunkDirB = filepath.Join(base, "chunks-b")

	brA = NewFederationBridgeWithOptions(carA, nil, FederationOptions{
		SelfNumber:        numA,
		AllowedParentsRaw: numB,
		AllowedWorkersRaw: numB,
		DualLane:          true,
		DataLaneCount:     2,
		MaxTransferBytes:  8 << 20,
		ChunkTempDir:      chunkDirA,
		Hooks: FederationHooks{
			OnTransferComplete: func(_ context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte) {
				chA <- receivedTransferRecord{
					peerNum:    peerNumber,
					transferID: transferID,
					kind:       kind,
					sha256Hex:  sha256Hex,
					data:       bytes.Clone(data),
				}
			},
		},
	})
	brB = NewFederationBridgeWithOptions(carB, nil, FederationOptions{
		SelfNumber:        numB,
		AllowedParentsRaw: numA,
		AllowedWorkersRaw: numA,
		DualLane:          true,
		DataLaneCount:     2,
		MaxTransferBytes:  8 << 20,
		ChunkTempDir:      chunkDirB,
		Hooks: FederationHooks{
			OnTransferComplete: func(_ context.Context, peerNumber, transferID, kind, sha256Hex string, data []byte) {
				chB <- receivedTransferRecord{
					peerNum:    peerNumber,
					transferID: transferID,
					kind:       kind,
					sha256Hex:  sha256Hex,
					data:       bytes.Clone(data),
				}
			},
		},
	})

	brA.StartBackground(ctx)
	brB.StartBackground(ctx)

	var pumpWG sync.WaitGroup
	pump := func(c Carrier, fed *FederationBridge) {
		pumpWG.Add(1)
		go func() {
			defer pumpWG.Done()
			for {
				ev, ok := c.NextEvent(ctx)
				if !ok {
					return
				}
				_ = fed.HandleEvent(ctx, ev)
			}
		}()
	}
	pump(carA, brA)
	pump(carB, brB)

	t.Cleanup(func() {
		carA.Close()
		carB.Close()
		pumpWG.Wait()
		brA.Close()
		brB.Close()
	})

	return numA, numB, carA, carB, brA, brB, chA, chB, chunkDirA, chunkDirB
}

func makeTestPayload(n int, seed byte) ([]byte, string) {
	buf := make([]byte, n)
	for i := range buf {
		buf[i] = seed + byte((i*31+i>>7)&0xff)
	}
	sum := sha256.Sum256(buf)
	return buf, hex.EncodeToString(sum[:])
}

func TestDataChannelV2_CapabilityConstantMatchesHandset(t *testing.T) {
	if ComlinkCapDataChannelV2 != handset.CapabilityDataChannelV2 {
		t.Fatalf("ComlinkCapDataChannelV2 = %q, want %q", ComlinkCapDataChannelV2, handset.CapabilityDataChannelV2)
	}
	if slices.Contains(DefaultFederationCapabilities(), ComlinkCapDataChannelV2) {
		t.Fatalf("DefaultFederationCapabilities must omit %q so subprocess carriers stay opted out", ComlinkCapDataChannelV2)
	}
}

func TestDataChannelV2_PeerToPeerTransfersAndZeroChunkFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	numA, numB, carA, carB, brA, brB, recvA, recvB, chunkDirA, chunkDirB := setupLocalInProcBridgePair(t, ctx, false, false)

	if _, err := brA.RegisterRemoteMember(ctx, "swm-dc2", &swarm.MemberRecord{
		Name:        "worker-b",
		Role:        swarm.RoleWorker,
		ComlinkPeer: numB,
	}); err != nil {
		t.Fatalf("RegisterRemoteMember: %v", err)
	}

	waitCondition(t, 10*time.Second, "mutual data-channel-v2 online", func() bool {
		ia, okA := brA.CircuitInfo(numB)
		ib, okB := brB.CircuitInfo(numA)
		return okA && okB &&
			ia.State == CircuitOnline && ia.HelloVerified && ia.ProtoVersion == ComlinkProtoV2 && ia.DataChannelV2 &&
			ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2 && ib.DataChannelV2 &&
			carA.BinaryDataChannelEnabled(ia.CallID) && carB.BinaryDataChannelEnabled(ib.CallID)
	})

	infoA, _ := brA.CircuitInfo(numB)
	infoB, _ := brB.CircuitInfo(numA)
	if !infoA.HasCapability(ComlinkCapDataChannelV2) || !infoB.HasCapability(ComlinkCapDataChannelV2) {
		t.Fatalf("expected peer CircuitInfo capabilities to include %s (A=%v B=%v)",
			ComlinkCapDataChannelV2, infoA.Capabilities, infoB.Capabilities)
	}
	if infoA.BulkCallID != "" || infoB.BulkCallID != "" {
		t.Fatalf("expected no secondary BulkCallID on data-channel-v2 circuits (A=%q B=%q)", infoA.BulkCallID, infoB.BulkCallID)
	}
	if brA.ActiveDataLaneCount(numB) != 0 || brB.ActiveDataLaneCount(numA) != 0 {
		t.Fatalf("expected zero striped data lanes on v2 circuits (A=%d B=%d)",
			brA.ActiveDataLaneCount(numB), brB.ActiveDataLaneCount(numA))
	}
	if bulkCall, err := brA.EnsureDualLaneBulkCall(ctx, numB); err != nil || bulkCall != infoA.CallID {
		t.Fatalf("EnsureDualLaneBulkCall on v2 circuit = (%q, %v), want (%q, nil)", bulkCall, err, infoA.CallID)
	}

	type tc struct {
		name      string
		pipelined bool
		reverse   bool
		kind      string
		size      int
		seed      byte
	}
	cases := []tc{
		{name: "empty", kind: ChunkKindArtifact, size: 0, seed: 0x01},
		{name: "small", kind: ChunkKindArtifact, size: 1024, seed: 0x22},
		{name: "multi_mib_send_transfer", kind: ChunkKindGitBundle, size: 3<<20 + 137, seed: 0x41},
		{name: "multi_mib_pipelined", pipelined: true, kind: ChunkKindArtifact, size: 2<<20 + 73, seed: 0x79},
		{name: "reverse_multi_mib", reverse: true, kind: ChunkKindProofArchive, size: 2<<20 + 19, seed: 0x9b},
	}

	for _, c := range cases {
		payload, wantSHA := makeTestPayload(c.size, c.seed)
		var (
			sender   *FederationBridge
			receiver *FederationBridge
			recvCh   <-chan receivedTransferRecord
			srcNum   string
			dstNum   string
		)
		if c.reverse {
			sender, receiver, recvCh, srcNum, dstNum = brB, brA, recvA, numB, numA
		} else {
			sender, receiver, recvCh, srcNum, dstNum = brA, brB, recvB, numA, numB
		}
		var (
			xferID string
			gotSHA string
			err    error
		)
		if c.pipelined {
			xferID, gotSHA, err = sender.PeerSessions.SendTransferPipelined(ctx, dstNum, "swm-dc2", "worker-b", c.name, c.kind, payload)
		} else {
			xferID, gotSHA, err = sender.SendTransfer(ctx, dstNum, "swm-dc2", "worker-b", c.name, c.kind, payload)
		}
		if err != nil {
			t.Fatalf("%s transfer error: %v", c.name, err)
		}
		if gotSHA != wantSHA {
			t.Fatalf("%s SHA = %s, want %s", c.name, gotSHA, wantSHA)
		}

		select {
		case rec := <-recvCh:
			if rec.peerNum != srcNum || rec.transferID != xferID || rec.kind != c.kind || rec.sha256Hex != wantSHA {
				t.Fatalf("%s unexpected OnTransferComplete record: peer=%q id=%q kind=%q sha=%q",
					c.name, rec.peerNum, rec.transferID, rec.kind, rec.sha256Hex)
			}
			if !bytes.Equal(rec.data, payload) {
				t.Fatalf("%s payload mismatch (got %d bytes, want %d bytes)", c.name, len(rec.data), len(payload))
			}
		case <-time.After(15 * time.Second):
			t.Fatalf("%s timed out waiting for OnTransferComplete", c.name)
		}

		kind, poppedSHA, poppedData, ok := receiver.TakeCompletedTransfer(srcNum, xferID)
		if !ok || kind != c.kind || poppedSHA != wantSHA || !bytes.Equal(poppedData, payload) {
			t.Fatalf("%s TakeCompletedTransfer = (ok=%v kind=%q sha=%q len=%d), want len=%d",
				c.name, ok, kind, poppedSHA, len(poppedData), len(payload))
		}
	}

	if cnt := carA.chunkFrames.Load() + carB.chunkFrames.Load(); cnt != 0 {
		t.Fatalf("expected ZERO OpArtifactChunk frames on v2 circuits, got A=%d B=%d", carA.chunkFrames.Load(), carB.chunkFrames.Load())
	}
	if carA.sendDataCnt.Load() < 4 || carB.sendDataCnt.Load() < 1 {
		t.Fatalf("expected SendData counts A>=4 B>=1, got A=%d B=%d", carA.sendDataCnt.Load(), carB.sendDataCnt.Load())
	}
	if carA.DroppedDataCount() != 0 || carB.DroppedDataCount() != 0 {
		t.Fatalf("unexpected dropped data frames: A=%d B=%d", carA.DroppedDataCount(), carB.DroppedDataCount())
	}
	if matches, _ := filepath.Glob(filepath.Join(chunkDirA, "xfer-*")); len(matches) != 0 {
		t.Fatalf("unexpected chunk temp dirs on A: %v", matches)
	}
	if matches, _ := filepath.Glob(filepath.Join(chunkDirB, "xfer-*")); len(matches) != 0 {
		t.Fatalf("unexpected chunk temp dirs on B: %v", matches)
	}

	// Verify SendFrameViaDataLaneOrControl on v2 circuit stays on control call without dialing striped lanes.
	if err := brA.PeerSessions.SendRawOp(ctx, numB, remoteOpMessage{
		NectereOp:    OpTaskProgress,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        newMsgID(),
		SwarmID:      "swm-dc2",
		TaskName:     fmt.Sprintf("progress-%d", time.Now().UnixNano()),
	}); err != nil {
		t.Fatalf("SendRawOp: %v", err)
	}
	if brA.ActiveDataLaneCount(numB) != 0 {
		t.Fatalf("expected zero striped data lanes after data op on v2 circuit, got %d", brA.ActiveDataLaneCount(numB))
	}
}

func TestDataChannelV2_MixedV1PeerFallback(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 30*time.Second)
	defer cancel()

	// Peer A supports binary data-channel v2; Peer B acts as legacy/subprocess v1-only peer.
	numA, numB, carA, carB, brA, brB, recvA, recvB, _, _ := setupLocalInProcBridgePair(t, ctx, false, true)

	if _, err := brA.RegisterRemoteMember(ctx, "swm-mixed", &swarm.MemberRecord{
		Name:        "legacy-b",
		Role:        swarm.RoleWorker,
		ComlinkPeer: numB,
	}); err != nil {
		t.Fatalf("RegisterRemoteMember: %v", err)
	}

	waitCondition(t, 10*time.Second, "mixed circuit online", func() bool {
		ia, okA := brA.CircuitInfo(numB)
		ib, okB := brB.CircuitInfo(numA)
		return okA && okB &&
			ia.State == CircuitOnline && ia.HelloVerified && ia.ProtoVersion == ComlinkProtoV2 &&
			ib.State == CircuitOnline && ib.HelloVerified && ib.ProtoVersion == ComlinkProtoV2
	})

	infoA, _ := brA.CircuitInfo(numB)
	infoB, _ := brB.CircuitInfo(numA)
	if infoA.DataChannelV2 || infoB.DataChannelV2 {
		t.Fatalf("expected mixed peer negotiation NOT to enable DataChannelV2 (A=%v B=%v)", infoA.DataChannelV2, infoB.DataChannelV2)
	}
	if carA.BinaryDataChannelEnabled(infoA.CallID) || carB.BinaryDataChannelEnabled(infoB.CallID) {
		t.Fatalf("expected BinaryDataChannelEnabled == false on both sides (A=%v B=%v)",
			carA.BinaryDataChannelEnabled(infoA.CallID), carB.BinaryDataChannelEnabled(infoB.CallID))
	}
	if infoA.HasCapability(ComlinkCapDataChannelV2) {
		t.Fatalf("v1-only peer B unexpectedly advertised %s", ComlinkCapDataChannelV2)
	}

	// Peer A -> Peer B falls back automatically to OpArtifactChunk.
	fwdPayload, fwdSHA := makeTestPayload(256*1024+17, 0x55)
	fwdID, gotSHA, err := brA.SendTransfer(ctx, numB, "swm-mixed", "legacy-b", "task-fwd", ChunkKindArtifact, fwdPayload)
	if err != nil {
		t.Fatalf("mixed fwd SendTransfer: %v", err)
	}
	if gotSHA != fwdSHA {
		t.Fatalf("mixed fwd SHA = %s, want %s", gotSHA, fwdSHA)
	}
	select {
	case rec := <-recvB:
		if rec.transferID != fwdID || rec.sha256Hex != fwdSHA || !bytes.Equal(rec.data, fwdPayload) {
			t.Fatalf("mixed fwd OnTransferComplete mismatch: id=%q sha=%q len=%d", rec.transferID, rec.sha256Hex, len(rec.data))
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for mixed fwd OnTransferComplete")
	}
	if _, _, popped, ok := brB.TakeCompletedTransfer(numA, fwdID); !ok || !bytes.Equal(popped, fwdPayload) {
		t.Fatalf("mixed fwd TakeCompletedTransfer failed (ok=%v len=%d)", ok, len(popped))
	}
	if carA.chunkFrames.Load() == 0 {
		t.Fatal("expected Peer A to fall back to OpArtifactChunk frames for mixed peer B")
	}
	if carA.sendDataCnt.Load() != 0 {
		t.Fatalf("expected zero SendData calls on mixed A->B circuit, got %d", carA.sendDataCnt.Load())
	}

	// Peer B -> Peer A also falls back cleanly to OpArtifactChunk.
	revPayload, revSHA := makeTestPayload(128*1024+9, 0x33)
	revID, gotRevSHA, err := brB.SendTransfer(ctx, numA, "swm-mixed", "legacy-b", "task-rev", ChunkKindGitBundle, revPayload)
	if err != nil {
		t.Fatalf("mixed rev SendTransfer: %v", err)
	}
	if gotRevSHA != revSHA {
		t.Fatalf("mixed rev SHA = %s, want %s", gotRevSHA, revSHA)
	}
	select {
	case rec := <-recvA:
		if rec.transferID != revID || rec.sha256Hex != revSHA || !bytes.Equal(rec.data, revPayload) {
			t.Fatalf("mixed rev OnTransferComplete mismatch: id=%q sha=%q len=%d", rec.transferID, rec.sha256Hex, len(rec.data))
		}
	case <-time.After(15 * time.Second):
		t.Fatal("timed out waiting for mixed rev OnTransferComplete")
	}
	if carB.chunkFrames.Load() == 0 || carB.sendDataCnt.Load() != 0 {
		t.Fatalf("expected B->A OpArtifactChunk fallback with 0 SendData (chunks=%d sendData=%d)", carB.chunkFrames.Load(), carB.sendDataCnt.Load())
	}
	if carA.DroppedDataCount() != 0 || carB.DroppedDataCount() != 0 {
		t.Fatalf("expected zero dropped data frames in mixed mode, got A=%d B=%d", carA.DroppedDataCount(), carB.DroppedDataCount())
	}
}
