package swarm

import (
	"bytes"
	"context"
	"errors"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/latent"
	"github.com/WillBeebe/nectere/v2/internal/schema"
	"github.com/WillBeebe/nectere/v2/internal/scriptum/link"
	"github.com/WillBeebe/nexum/v3/nex"
)

func TestSwarm_LatentPolicyBlocksVerifierAndTaintsOversight(t *testing.T) {
	ctx := context.Background()
	h := newTestHarness(t, withTiming(25*time.Millisecond, 20*time.Millisecond))
	f := h.initSwarm("conv-coord-latent", "Latent Rung 2 Swarm", "Verify latent Fari gate and taint SoD", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	w1 := f.spawn("w1", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Brief = "coalition worker 1"
	})
	w2 := f.spawn("w2", RoleWorker, "pro", func(r *SpawnMemberRequest) {
		r.Brief = "coalition worker 2"
	})
	wOther := f.spawn("w-other", RoleWorker, "pro-max", func(r *SpawnMemberRequest) {
		r.Brief = "different checkpoint worker"
	})
	v1 := f.spawn("v1", RoleVerifier, "flash", func(r *SpawnMemberRequest) {
		r.Brief = "independent verifier 1"
	})

	codes, err := latent.EncodeFSQ([]float64{0.5, -0.3, 0.9, 0.1, -0.8, 0.2, 0.0, 0.4}, latent.DefaultFSQLevels)
	noErr(t, err, "EncodeFSQ")
	vqToks, err := latent.Encode(latent.Packet{
		Header: latent.Header{
			Kind:       latent.KindVQCodes,
			Flags:      latent.FlagCoalitionTaint,
			LayerIndex: 20,
		},
		Payload: codes,
	})
	noErr(t, err, "Encode vq_codes")

	// 1. Verifier and coordinator are blocked fail-closed before delivery.
	if _, err := h.mgr.Fari(ctx, f.id, w1.ConversationID, FariRequest{
		Action: "send", Peer: "v1", Kind: "say", Tokens: vqToks,
	}); !errors.Is(err, latent.ErrLatentPolicyDenied) {
		t.Fatalf("expected verifier latent send denied, got %v", err)
	}
	if _, err := h.mgr.Fari(ctx, f.id, w1.ConversationID, FariRequest{
		Action: "send", Peer: "coordinator", Kind: "say", Tokens: vqToks,
	}); !errors.Is(err, latent.ErrLatentPolicyDenied) {
		t.Fatalf("expected coordinator latent send denied, got %v", err)
	}
	// Steering ref is deferred to Rung 3 -> denied fail-closed at Rung 2.
	steerToks, err := latent.Encode(latent.Packet{
		Header:  latent.Header{Kind: latent.KindSteeringRef},
		Payload: []uint16{1, 2, 3, 4},
	})
	noErr(t, err, "Encode steering_ref")
	if _, err := h.mgr.Fari(ctx, f.id, w1.ConversationID, FariRequest{
		Action: "send", Peer: "w2", Kind: "say", Tokens: steerToks,
	}); !errors.Is(err, latent.ErrLatentPolicyDenied) {
		t.Fatalf("expected steering_ref denied at Rung 2, got %v", err)
	}
	// Malformed truncated latent packet fails closed.
	if _, err := h.mgr.Fari(ctx, f.id, w1.ConversationID, FariRequest{
		Action: "send", Peer: "w2", Kind: "say", Tokens: []uint16{latent.Magic0, latent.Magic1, 0x0101},
	}); err == nil {
		t.Fatal("expected truncated latent header to fail")
	}

	// 2. Worker -> worker same-host KV broker & taint recording.
	kvBytes := bytes.Repeat([]byte{0x5a, 0xa5}, 1024)
	if _, _, err := h.mgr.PutLatentKV(f.id, v1.ConversationID, "", 128, kvBytes); !errors.Is(err, latent.ErrLatentPolicyDenied) {
		t.Fatalf("expected verifier PutLatentKV denied, got %v", err)
	}
	meta, kvToks, err := h.mgr.PutLatentKV(f.id, w1.ConversationID, "", 128, kvBytes)
	noErr(t, err, "PutLatentKV")

	// Cross-checkpoint worker cannot read KV slice or receive kv_ref over Fari.
	if _, _, err := h.mgr.GetLatentKV(f.id, wOther.ConversationID, "", meta.DigestHex); !errors.Is(err, latent.ErrLatentPolicyDenied) {
		t.Fatalf("expected cross-checkpoint GetLatentKV denied, got %v", err)
	}
	if _, err := h.mgr.Fari(ctx, f.id, w1.ConversationID, FariRequest{
		Action: "send", Peer: "w-other", Kind: "say", Tokens: kvToks,
	}); !errors.Is(err, latent.ErrLatentPolicyDenied) {
		t.Fatalf("expected cross-checkpoint kv_ref denied, got %v", err)
	}
	if h.mgr.AreLatentTainted(f.id, "w1", "w-other") {
		t.Fatal("denied KV transfer must not taint w-other")
	}

	// Same-checkpoint worker reads KV slice -> bytes match and pair is tainted.
	gotKV, gotMeta, err := h.mgr.GetLatentKV(f.id, w2.ConversationID, "", meta.DigestHex)
	noErr(t, err, "GetLatentKV w2")
	if !bytes.Equal(gotKV, kvBytes) || gotMeta.DigestHex != meta.DigestHex {
		t.Fatalf("KV round-trip mismatch")
	}
	if !h.mgr.AreLatentTainted(f.id, "w1", "w2") {
		t.Fatal("expected w1 and w2 tainted after GetLatentKV")
	}

	// 3. When in-memory Comlink handset is available, worker -> worker Fari v1 latent send succeeds
	//    without misdecoding tokens as UTF-8 text.
	if link.Available {
		sent, err := h.mgr.Fari(ctx, f.id, w1.ConversationID, FariRequest{
			Action: "send", Peer: "w2", Kind: "say", Tokens: vqToks,
		})
		noErr(t, err, "Fari vq_codes send w1->w2")
		if len(sent.Frames) != 1 || sent.Frames[0].Text != "" {
			t.Fatalf("latent frame must keep Text empty, got %+v", sent.Frames)
		}
		if _, err := latent.Decode(sent.Frames[0].Tokens); err != nil {
			t.Fatalf("Decode delivered frame: %v", err)
		}
		if _, err := h.mgr.Fari(ctx, f.id, w1.ConversationID, FariRequest{
			Action: "send", Peer: "w2", Kind: "say", Tokens: kvToks,
		}); err != nil {
			t.Fatalf("Fari kv_ref send w1->w2: %v", err)
		}
	}

	// 4. WitnessReview blocks latent-tainted w2 (if someone assigned it as witness)
	//    and accepts clean independent verifier v1.
	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	f.task("t_latent", "Produce crystallized artifact", func(r *CreateTaskRequest) {
		r.Witnesses = []string{"v1"}
	})
	f.claim("t_latent", "w1", func(r *ClaimTaskRequest) { r.Witness = "v1" })
	f.report("w1", "t_latent", "crystallized discrete diff")

	ls.mu.RLock()
	ovErr := ls.checkLatentOversightLocked("t_latent", w2.PublicID, nex.StageRoleReviewer, w1.PublicID)
	ls.mu.RUnlock()
	if !errors.Is(ovErr, nex.ErrCausalSoDViolation) || !errors.Is(ovErr, nex.ErrForkTaintViolation) || !errors.Is(ovErr, latent.ErrLatentTaintViolation) {
		t.Fatalf("expected triple-wrapped oversight error for w2, got %v", ovErr)
	}
	// Also simulate direct WitnessReview rejection when a verifier's public ID is somehow tainted.
	ls.mu.Lock()
	noErr(t, ls.ensureLatentTaintLocked().Record(w1.PublicID, "pub-tainted-ghost", "lt-ghost", "vq_codes", "deadbeef"), "record ghost")
	ls.mu.Unlock()
	// Clean verifier v1 passes WitnessReview.
	f.review(v1.ConversationID, "t_latent", false, "verified crystallized output")

	// Snapshot includes roadmap + edges + KV stats.
	snap, err := h.mgr.LatentTaintSnapshot(f.id)
	noErr(t, err, "LatentTaintSnapshot")
	if snap.ActiveRung != 2 || len(snap.Roadmap) != 10 || len(snap.Edges) == 0 || snap.KVStats == nil || snap.KVStats.Entries != 1 {
		t.Fatalf("unexpected LatentTaintSnapshot: %+v", snap)
	}
}

func TestSwarm_WitnessReviewBlocksTaintedReviewerEndToEnd(t *testing.T) {
	h := newTestHarness(t, withTiming(25*time.Millisecond, 20*time.Millisecond))
	f := h.initSwarm("conv-coord-lat-rev", "Latent Review Gate", "Block tainted reviewer in WitnessReview", func(r *InitSwarmRequest) {
		r.PermissionPolicy = schema.PermissionPolicyYOLO
	})
	w1 := f.spawn("w1", RoleWorker, "pro", func(r *SpawnMemberRequest) { r.Brief = "worker 1" })
	vTainted := f.spawn("v-tainted", RoleVerifier, "pro", func(r *SpawnMemberRequest) { r.Brief = "verifier tainted out-of-band" })
	f.task("t1", "Work item", func(r *CreateTaskRequest) { r.Witnesses = []string{"v-tainted"} })
	f.claim("t1", "w1", func(r *ClaimTaskRequest) { r.Witness = "v-tainted" })
	f.report("w1", "t1", "done")

	// Record an out-of-band transitive taint (e.g. w1 -> mid -> v-tainted).
	ls, err := h.mgr.getLiveShallow(f.id)
	noErr(t, err, "getLiveShallow")
	ls.mu.Lock()
	noErr(t, ls.ensureLatentTaintLocked().Record(w1.PublicID, "mid-worker", "lt-a", "kv_ref", "11"), "record a")
	noErr(t, ls.ensureLatentTaintLocked().Record("mid-worker", vTainted.PublicID, "lt-b", "kv_ref", "22"), "record b")
	ls.mu.Unlock()

	_, err = h.mgr.WitnessReview(WitnessReviewRequest{
		SwarmID:      f.id,
		CallerConvID: vTainted.ConversationID,
		TaskName:     "t1",
		Assessment:   "trying to approve despite latent taint",
	})
	if !errors.Is(err, nex.ErrCausalSoDViolation) || !errors.Is(err, nex.ErrForkTaintViolation) || !errors.Is(err, latent.ErrLatentTaintViolation) {
		t.Fatalf("expected WitnessReview blocked with ErrLatentTaintViolation, got %v", err)
	}
}
