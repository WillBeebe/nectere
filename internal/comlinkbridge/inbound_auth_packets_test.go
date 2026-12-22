package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

type interceptPacketFetcher struct {
	base    PacketMeshFetcher
	onFetch func(res FetchStreamResult, err error) (FetchStreamResult, error)
}

func (f *interceptPacketFetcher) PublishStream(ctx context.Context, req PublishStreamRequest) (PublishStreamResult, error) {
	return f.base.PublishStream(ctx, req)
}

func (f *interceptPacketFetcher) FetchStream(ctx context.Context, req FetchStreamRequest) (FetchStreamResult, error) {
	res, err := f.base.FetchStream(ctx, req)
	if f.onFetch != nil {
		return f.onFetch(res, err)
	}
	return res, err
}

func (f *interceptPacketFetcher) StreamProgress(swarmID, streamID string) (StreamProgress, error) {
	return f.base.StreamProgress(swarmID, streamID)
}

func (f *interceptPacketFetcher) SubscribePackets(ctx context.Context, filter PacketSubscriptionFilter) (<-chan PacketEvent, error) {
	return f.base.SubscribePackets(ctx, filter)
}

func TestBuildRemoteAuthTags(t *testing.T) {
	childTags := BuildRemoteChildCoordinatorTags(" swm-child-1 ", " swm-parent-1 ")
	wantChild := []string{
		"nectere",
		TagRemoteChildCoordinator,
		"swarm:swm-child-1",
		"parent:swm-parent-1",
		"member:coordinator",
	}
	if !slices.Equal(childTags, wantChild) {
		t.Fatalf("BuildRemoteChildCoordinatorTags = %v, want %v", childTags, wantChild)
	}
	if slices.Contains(childTags, TagRemoteOnly) {
		t.Fatalf("child coordinator tags must never include %q: %v", TagRemoteOnly, childTags)
	}

	childNoParent := BuildRemoteChildCoordinatorTags("swm-child-2", "")
	if !slices.Contains(childNoParent, "swarm:swm-child-2") || !slices.Contains(childNoParent, "member:coordinator") {
		t.Fatalf("missing required tags in %v", childNoParent)
	}
	for _, tag := range childNoParent {
		if strings.HasPrefix(tag, "parent:") {
			t.Fatalf("unexpected empty parent tag in %v", childNoParent)
		}
	}

	workerUnattached := BuildRemoteSingleTaskTags("swm-p1", " W-Rem ", "t1", false, false)
	wantWorkerUnattached := []string{
		"nectere",
		TagRemoteWorker,
		"swarm:swm-p1",
		"member:w-rem",
		"task:t1",
		TagRemoteOnly,
	}
	if !slices.Equal(workerUnattached, wantWorkerUnattached) {
		t.Fatalf("BuildRemoteSingleTaskTags(worker, no bridge) = %v, want %v", workerUnattached, wantWorkerUnattached)
	}

	verifierUnattached := BuildRemoteSingleTaskTags("swm-p1", "V-Rem", "t1", true, false)
	if !slices.Contains(verifierUnattached, TagRemoteVerifier) || !slices.Contains(verifierUnattached, TagRemoteOnly) {
		t.Fatalf("BuildRemoteSingleTaskTags(verifier, no bridge) = %v", verifierUnattached)
	}

	workerBridged := BuildRemoteSingleTaskTags("swm-p1", "w-rem", "t1", false, true)
	if slices.Contains(workerBridged, TagRemoteOnly) {
		t.Fatalf("BuildRemoteSingleTaskTags(worker, bridged) must omit %q: %v", TagRemoteOnly, workerBridged)
	}
	if !slices.Contains(workerBridged, "swarm:swm-p1") || !slices.Contains(workerBridged, "member:w-rem") {
		t.Fatalf("BuildRemoteSingleTaskTags(worker, bridged) = %v", workerBridged)
	}
}

func initTestRemoteChildSwarm(t *testing.T, mgr *swarm.Manager, childSwarmID, coordConvID string) {
	t.Helper()
	rootID, rootPub := mustID(t)
	childCoordID, childCoordPub := mustID(t)
	grant := makeSignedGrant(
		rootID,
		"swm-parent-root",
		"goal-parent-1",
		"task-parent-1",
		childSwarmID,
		childCoordPub.ID(),
		1,
		4,
		nil,
		time.Now().UTC().Add(time.Hour),
	)
	_, err := mgr.InitRemoteChildSwarm(context.Background(), swarm.InitRemoteChildSwarmRequest{
		Grant:               grant,
		GrantChain:          []swarm.DelegationGrant{grant},
		RootAuthorityPub:    &rootPub,
		ParentTaskName:      "task-parent-1",
		GoalPurpose:         "verify child coordinator exec token binding",
		CoordinatorConvID:   coordConvID,
		CoordinatorIdentity: &childCoordID,
	})
	if err != nil {
		t.Fatalf("InitRemoteChildSwarm(%s): %v", childSwarmID, err)
	}
}

func TestEnsureChildCoordinatorExecToken_ParityAndFailClosed(t *testing.T) {
	_, mgr := newDaemonMgr(t, "child-exec-auth")
	const childID = "swm-child-cursor-1"
	const coordConv = "cursor-child-sess-1"
	initTestRemoteChildSwarm(t, mgr, childID, coordConv)

	// Missing issuer fails closed when no vault key or issuer is configured.
	if mgr.ExecAuthIssuer() == nil {
		if _, err := EnsureChildCoordinatorExecToken(mgr, childID, coordConv, time.Hour); !errors.Is(err, execauth.ErrMissingKey) {
			t.Fatalf("expected ErrMissingKey without issuer, got %v", err)
		}
	}

	iss, err := execauth.NewIssuer("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatalf("NewIssuer: %v", err)
	}
	mgr.SetExecAuthIssuer(iss)

	// Fail-closed argument validation.
	if _, err := EnsureChildCoordinatorExecToken(nil, childID, coordConv, time.Hour); err == nil {
		t.Fatal("expected error for nil swarm manager")
	}
	if _, err := EnsureChildCoordinatorExecToken(mgr, "", coordConv, time.Hour); err == nil {
		t.Fatal("expected error for empty child swarm ID")
	}
	if _, err := EnsureChildCoordinatorExecToken(mgr, "swm-does-not-exist", coordConv, time.Hour); err == nil {
		t.Fatal("expected error for unknown child swarm")
	}
	if _, err := EnsureChildCoordinatorExecToken(mgr, childID, "wrong-conv-id", time.Hour); !errors.Is(err, execauth.ErrScopeMismatch) {
		t.Fatalf("expected ErrScopeMismatch for wrong convID, got %v", err)
	}
	if _, err := EnsureChildCoordinatorExecToken(mgr, childID, coordConv, -time.Second); !errors.Is(err, execauth.ErrInvalidClaims) {
		t.Fatalf("expected ErrInvalidClaims for negative ttl, got %v", err)
	}
	if _, err := EnsureChildCoordinatorExecToken(mgr, childID, coordConv, execauth.MaxTTL+time.Second); !errors.Is(err, execauth.ErrInvalidClaims) {
		t.Fatalf("expected ErrInvalidClaims for excessive ttl, got %v", err)
	}

	// Mint for non-TransportExec remote child coordinator (Cursor/Claude/OpenCode parity).
	env1, err := EnsureChildCoordinatorExecToken(mgr, childID, coordConv, 30*time.Minute)
	if err != nil {
		t.Fatalf("EnsureChildCoordinatorExecToken: %v", err)
	}
	if !execauth.IsExecToken(env1.ExecToken) {
		t.Fatalf("expected nexexec1 token, got %q", env1.ExecToken)
	}
	if env1.SwarmID != childID || env1.MemberName != swarm.RoleCoordinator || env1.ConversationID != coordConv {
		t.Fatalf("unexpected envelope: %+v", env1)
	}
	claims, err := iss.Verify(env1.ExecToken)
	if err != nil {
		t.Fatalf("iss.Verify: %v", err)
	}
	mem, err := mgr.VerifyExecMemberBinding(claims)
	if err != nil || mem.Name != swarm.RoleCoordinator || mem.ConversationID != coordConv {
		t.Fatalf("VerifyExecMemberBinding = (%+v, %v)", mem, err)
	}

	// Idempotent reuse when called again (including with empty optional coordConvID).
	env2, err := EnsureChildCoordinatorExecToken(mgr, childID, "", 30*time.Minute)
	if err != nil {
		t.Fatalf("EnsureChildCoordinatorExecToken repeat: %v", err)
	}
	if env2.ExecToken != env1.ExecToken {
		t.Fatalf("expected idempotent token reuse, got different tokens")
	}

	// Resolver binds child coordinator token while preserving non-empty base tokens.
	resolver := NewChildCoordinatorExecTokenResolver(mgr, func(cid string) string {
		if cid == "local-worker-conv" {
			return "nexexec1.base.tok"
		}
		return ""
	})
	if got := resolver(coordConv); got != env1.ExecToken {
		t.Fatalf("resolver(coordConv) = %q, want %q", got, env1.ExecToken)
	}
	if got := resolver("local-worker-conv"); got != "nexexec1.base.tok" {
		t.Fatalf("resolver(local-worker-conv) = %q, want base token", got)
	}
	if got := resolver("unknown-conv"); got != "" {
		t.Fatalf("resolver(unknown-conv) = %q, want empty", got)
	}
	if got := resolver("  "); got != "" {
		t.Fatalf("resolver(blank) = %q, want empty", got)
	}

	// Concurrent ensure/lookup race check on a second child swarm.
	const raceChildID = "swm-child-race-1"
	const raceConv = "comlink-child:swm-child-race-1:coordinator"
	initTestRemoteChildSwarm(t, mgr, raceChildID, raceConv)
	const workers = 8
	tokens := make([]string, workers)
	errs := make([]error, workers)
	var wg sync.WaitGroup
	wg.Add(workers)
	for i := range workers {
		go func(idx int) {
			defer wg.Done()
			env, e := EnsureChildCoordinatorExecToken(mgr, raceChildID, raceConv, 0)
			tokens[idx] = env.ExecToken
			errs[idx] = e
			_, _ = LookupChildCoordinatorExecToken(mgr, raceConv)
		}(i)
	}
	wg.Wait()
	for i := range workers {
		if errs[i] != nil {
			t.Fatalf("goroutine %d error: %v", i, errs[i])
		}
		if tokens[i] != tokens[0] {
			t.Fatalf("goroutine %d token mismatch under concurrency", i)
		}
	}
	if got := resolver(raceConv); got != tokens[0] {
		t.Fatalf("resolver(raceConv) = %q, want %q", got, tokens[0])
	}

	// Finishing the child swarm revokes lookup and prevents re-minting.
	if _, err := mgr.FinishSwarm(childID, coordConv, swarm.SwarmStatusCompleted); err != nil {
		t.Fatalf("FinishSwarm: %v", err)
	}
	if got, ok := LookupChildCoordinatorExecToken(mgr, coordConv); ok || got != "" {
		t.Fatalf("expected revoked lookup after FinishSwarm, got (%q, %v)", got, ok)
	}
	if _, err := EnsureChildCoordinatorExecToken(mgr, childID, coordConv, time.Minute); err == nil {
		t.Fatal("expected EnsureChildCoordinatorExecToken to reject finished child swarm")
	}
}

func TestRemoteArtifactPacket_RoundTripAndTamperRejection(t *testing.T) {
	ctx, cancel := context.WithTimeout(context.Background(), 20*time.Second)
	defer cancel()

	if PacketKindREPLLog != PacketKindReplLog {
		t.Fatalf("PacketKindREPLLog = %q, want %q", PacketKindREPLLog, PacketKindReplLog)
	}

	const swarmID = "swm-pkt-handoff"
	pub, priv := genTestEd25519(t)
	otherPub, _ := genTestEd25519(t)

	mesh := NewInMemoryPacketMesh(4)
	t.Cleanup(func() { _ = mesh.Close() })
	seed := mustMeshNode(t, mesh, "seed", swarmID, pub, priv, nil)
	_ = mustMeshNode(t, mesh, "relay", swarmID, pub, nil, nil)
	rx := mustMeshNode(t, mesh, "rx", swarmID, pub, nil, nil)

	linkOpts := &InMemoryMeshLinkOptions{Latency: time.Millisecond}
	mesh.ConnectBidirectional("seed", "relay", linkOpts)
	mesh.ConnectBidirectional("relay", "rx", linkOpts)

	kinds := []PacketKind{PacketKindWork, PacketKindReview, PacketKindBundle, PacketKindREPLLog}
	refs := make(map[PacketKind]RemoteArtifactPacketRef, len(kinds))

	for i, kind := range kinds {
		payload := bytes.Repeat([]byte(fmt.Sprintf("kind=%s-seq=%d-", kind, i)), 180)
		ref, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
			Fetcher:      seed,
			SwarmID:      swarmID,
			TaskID:       fmt.Sprintf("task-%s", kind),
			Generation:   uint64(i + 1),
			Kind:         kind,
			MTU:          512,
			FinalSummary: "summary-" + string(kind),
			AuthorPriv:   priv,
			Payload:      payload,
		})
		if err != nil {
			t.Fatalf("PublishRemoteArtifactPacket(%s): %v", kind, err)
		}
		if ref.Kind != kind || ref.TotalPackets < 2 || ref.TotalBytes != uint64(len(payload)) {
			t.Fatalf("unexpected ref for %s: %+v", kind, ref)
		}
		wantSum := sha256.Sum256(payload)
		if ref.TotalSHA256 != hex.EncodeToString(wantSum[:]) {
			t.Fatalf("ref TotalSHA256 mismatch for %s", kind)
		}
		refs[kind] = ref

		got, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
			Fetcher:           rx,
			Ref:               ref,
			ExpectedAuthorPub: pub,
		})
		if err != nil {
			t.Fatalf("FetchVerifiedRemoteArtifactPacket(%s): %v", kind, err)
		}
		if !bytes.Equal(got.Payload, payload) || got.Ref.MerkleRoot != ref.MerkleRoot || got.Seal.Kind != kind {
			t.Fatalf("fetched artifact mismatch for %s", kind)
		}
	}

	// Empty payload edge case on PacketKindReplLog stays verifiable.
	emptyRef, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
		Fetcher:    seed,
		SwarmID:    swarmID,
		TaskID:     "task-empty-repl",
		Generation: 1,
		Kind:       PacketKindReplLog,
		AuthorPriv: priv,
		Payload:    nil,
	})
	if err != nil {
		t.Fatalf("PublishRemoteArtifactPacket(empty): %v", err)
	}
	emptyGot, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
		Fetcher:           rx,
		Ref:               emptyRef,
		ExpectedAuthorPub: pub,
	})
	if err != nil || len(emptyGot.Payload) != 0 {
		t.Fatalf("FetchVerifiedRemoteArtifactPacket(empty) = (len=%d, %v)", len(emptyGot.Payload), err)
	}

	// Disallowed packet kinds and author pub mismatch rejected fail-closed.
	for _, badKind := range []PacketKind{"", PacketKindArtifact, PacketKind("bogus")} {
		if _, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
			Fetcher:    seed,
			SwarmID:    swarmID,
			Kind:       badKind,
			AuthorPriv: priv,
			Payload:    []byte("x"),
		}); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("publish badKind=%q err=%v, want ErrInvalidPacket", badKind, err)
		}
		badRef := refs[PacketKindWork]
		badRef.Kind = badKind
		if _, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
			Fetcher:           rx,
			Ref:               badRef,
			ExpectedAuthorPub: pub,
		}); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("fetch badKind=%q err=%v, want ErrInvalidPacket", badKind, err)
		}
	}
	if _, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
		Fetcher:    seed,
		SwarmID:    swarmID,
		Kind:       PacketKindWork,
		AuthorPriv: priv,
		AuthorPub:  otherPub,
		Payload:    []byte("x"),
	}); !errors.Is(err, ErrPacketUntrusted) {
		t.Fatalf("expected ErrPacketUntrusted on AuthorPub mismatch, got %v", err)
	}

	workRef := refs[PacketKindWork]

	tamperCases := []struct {
		name    string
		modRef  func(*RemoteArtifactPacketRef)
		pub     ed25519.PublicKey
		maxByte int64
		onFetch func(FetchStreamResult) FetchStreamResult
		wantErr error
	}{
		{
			name: "payload_bitflip",
			onFetch: func(r FetchStreamResult) FetchStreamResult {
				r.Payload = slices.Clone(r.Payload)
				r.Payload[0] ^= 0xff
				return r
			},
			wantErr: ErrPacketDigest,
		},
		{
			name: "seal_signature_tamper",
			onFetch: func(r FetchStreamResult) FetchStreamResult {
				cp := r.Seal.Clone()
				cp.Signature[0] ^= 0x01
				r.Seal = &cp
				return r
			},
			wantErr: ErrPacketSeal,
		},
		{
			name: "seal_digest_tamper",
			onFetch: func(r FetchStreamResult) FetchStreamResult {
				cp := r.Seal.Clone()
				cp.FinalSummary = "tampered"
				r.Seal = &cp
				return r
			},
			wantErr: ErrPacketSeal,
		},
		{
			name: "packet_merkle_proof_tamper",
			onFetch: func(r FetchStreamResult) FetchStreamResult {
				pkts := make([]SignedPacket, len(r.Packets))
				for i := range r.Packets {
					pkts[i] = r.Packets[i].Clone()
				}
				pkts[0].MerkleProof.Siblings[0] = strings.Repeat("a", 64)
				r.Packets = pkts
				return r
			},
			wantErr: ErrPacketMerkleProof,
		},
		{
			name: "packet_payload_tamper",
			onFetch: func(r FetchStreamResult) FetchStreamResult {
				pkts := make([]SignedPacket, len(r.Packets))
				for i := range r.Packets {
					pkts[i] = r.Packets[i].Clone()
				}
				pkts[0].Payload[0] ^= 0x55
				r.Packets = pkts
				return r
			},
			wantErr: ErrPacketDigest,
		},
		{
			name: "unverified_flag",
			onFetch: func(r FetchStreamResult) FetchStreamResult {
				r.Verified = false
				return r
			},
			wantErr: ErrPacketSeal,
		},
		{
			name: "nil_seal",
			onFetch: func(r FetchStreamResult) FetchStreamResult {
				r.Seal = nil
				return r
			},
			wantErr: ErrPacketSeal,
		},
		{
			name: "wrong_merkle_root_in_ref",
			modRef: func(ref *RemoteArtifactPacketRef) {
				ref.MerkleRoot = strings.Repeat("f", 64)
			},
			wantErr: ErrPacketManifest,
		},
		{
			name: "wrong_sha256_in_ref",
			modRef: func(ref *RemoteArtifactPacketRef) {
				ref.TotalSHA256 = strings.Repeat("0", 64)
			},
			wantErr: ErrPacketDigest,
		},
		{
			name: "wrong_chain_tip_in_ref",
			modRef: func(ref *RemoteArtifactPacketRef) {
				ref.ChainTipHash = strings.Repeat("1", 64)
			},
			wantErr: ErrPacketChain,
		},
		{
			name: "cross_kind_substitution",
			modRef: func(ref *RemoteArtifactPacketRef) {
				ref.Kind = PacketKindReview
			},
			wantErr: ErrPacketSeal,
		},
		{
			name:    "wrong_author_pub",
			pub:     otherPub,
			wantErr: ErrPacketUntrusted,
		},
		{
			name:    "exceeds_max_bytes",
			maxByte: 64,
			wantErr: ErrPacketTooLarge,
		},
	}

	for _, tc := range tamperCases {
		t.Run(tc.name, func(t *testing.T) {
			ref := workRef
			if tc.modRef != nil {
				tc.modRef(&ref)
			}
			expPub := tc.pub
			if len(expPub) == 0 {
				expPub = pub
			}
			var fetcher PacketMeshFetcher = rx
			if tc.onFetch != nil {
				fetcher = &interceptPacketFetcher{
					base: rx,
					onFetch: func(res FetchStreamResult, err error) (FetchStreamResult, error) {
						if err != nil {
							return res, err
						}
						return tc.onFetch(res), nil
					},
				}
			}
			_, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
				Fetcher:           fetcher,
				Ref:               ref,
				ExpectedAuthorPub: expPub,
				MaxBytes:          tc.maxByte,
			})
			if !errors.Is(err, tc.wantErr) {
				t.Fatalf("tamper %s: got err=%v, want %v", tc.name, err, tc.wantErr)
			}
		})
	}

	// Concurrent publish/fetch race across all 4 packet kinds.
	var wg sync.WaitGroup
	errCh := make(chan error, len(kinds)*2)
	for i, kind := range kinds {
		wg.Add(1)
		go func(idx int, k PacketKind) {
			defer wg.Done()
			data := bytes.Repeat([]byte(fmt.Sprintf("race-%s-%d|", k, idx)), 140)
			ref, err := PublishRemoteArtifactPacket(ctx, PublishRemoteArtifactPacketRequest{
				Fetcher:    seed,
				SwarmID:    swarmID,
				TaskID:     fmt.Sprintf("race-%s-%d", k, idx),
				Generation: 1,
				Kind:       k,
				MTU:        512,
				AuthorPriv: priv,
				Payload:    data,
			})
			if err != nil {
				errCh <- err
				return
			}
			got, err := FetchVerifiedRemoteArtifactPacket(ctx, FetchVerifiedRemoteArtifactPacketRequest{
				Fetcher:           rx,
				Ref:               ref,
				ExpectedAuthorPub: pub,
			})
			if err != nil {
				errCh <- err
				return
			}
			if !bytes.Equal(got.Payload, data) {
				errCh <- fmt.Errorf("kind %s concurrent payload mismatch", k)
			}
		}(i, kind)
	}
	wg.Wait()
	close(errCh)
	for err := range errCh {
		t.Fatalf("concurrent packet handoff failed: %v", err)
	}
}

func TestFariRemoteTaskAuthTags(t *testing.T) {
	_, mgr := newDaemonMgr(t, "remote-fari-task-auth")
	iss, err := execauth.NewIssuer("0123456789abcdef0123456789abcdef")
	if err != nil {
		t.Fatal(err)
	}
	mgr.SetExecAuthIssuer(iss)
	h := &InboundDaemonHandler{swarms: mgr}
	op := remoteOpMessage{SwarmID: "sid", MemberName: "alex", TaskName: "build", fariDispatchID: "dispatch-1"}
	if tags, auth := h.remoteTaskTags(t.Context(), op, false, false); auth != nil || !slices.Contains(tags, TagRemoteOnly) {
		t.Fatal("legacy worker acquired a credential")
	}
	for _, review := range []bool{false, true} {
		tags, auth := h.remoteTaskTags(t.Context(), op, review, true)
		if auth == nil || slices.Contains(tags, TagRemoteOnly) || !slices.Contains(tags, "fari-task:"+auth.grant.Scope()) {
			t.Fatal("missing scoped task binding")
		}
		token := mgr.FariTaskToken(auth.grant.Scope())
		claims, err := iss.Verify(token)
		if err != nil || strings.Contains(strings.Join(tags, " "), token) {
			t.Fatal("missing token or leaked bearer in tags")
		}
		if conv, ok := mgr.FariTaskCaller(claims); !ok || conv != "" {
			t.Fatal("unexpected binding before startup")
		}
		auth.bind("actual-cascade")
		if conv, ok := mgr.FariTaskCaller(claims); !ok || conv != "actual-cascade" {
			t.Fatal("scope did not bind the actual cascade")
		}
		auth.close()
		if _, ok := mgr.FariTaskCaller(claims); ok || mgr.FariTaskToken(auth.grant.Scope()) != "" {
			t.Fatal("finished task still active")
		}
		if _, err := iss.Verify(token); err == nil {
			t.Fatal("finished task bearer not revoked")
		}
	}
}
