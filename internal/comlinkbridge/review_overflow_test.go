package comlinkbridge

import (
	"crypto/ed25519"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"testing"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/schema"
)

// makeExactUTF8Review builds a valid UTF-8 review containing 1-, 2-, 3-, and 4-byte
// runes ("A", "é", "中", "🚀") whose exact byte length equals targetBytes.
func makeExactUTF8Review(t *testing.T, targetBytes int) string {
	t.Helper()
	if targetBytes < 0 {
		t.Fatalf("negative targetBytes %d", targetBytes)
	}
	if targetBytes == 0 {
		return ""
	}
	// Pattern byte sizes: "🚀" (4) + "中" (3) + "é" (2) + "-ok " (4) = 13 bytes per cycle.
	const unit = "🚀中é-ok "
	var b strings.Builder
	b.Grow(targetBytes)
	for b.Len()+len(unit) <= targetBytes {
		b.WriteString(unit)
	}
	rem := targetBytes - b.Len()
	// Fill remainder down to exact byte count using 4/3/2/1-byte UTF-8 runes so
	// multi-byte runes land right across 3856-byte and 4096-byte boundaries.
	for rem >= 4 {
		b.WriteString("🚀")
		rem -= 4
	}
	if rem >= 3 {
		b.WriteString("中")
		rem -= 3
	}
	if rem >= 2 {
		b.WriteString("é")
		rem -= 2
	}
	if rem == 1 {
		b.WriteByte('!')
	}
	got := b.String()
	if len(got) != targetBytes {
		t.Fatalf("makeExactUTF8Review(%d) built %d bytes", targetBytes, len(got))
	}
	if !utf8.ValidString(got) {
		t.Fatalf("makeExactUTF8Review(%d) produced invalid UTF-8", targetBytes)
	}
	return got
}

func TestReviewOverflowPassthrough(t *testing.T) {
	_, priv := genTestEd25519(t)

	cases := []struct {
		name           string
		assessment     string
		maxInlineBytes int
	}{
		{"empty_default_limit", "", 0},
		{"short_ascii_default_limit", "Approved: all 4 acceptance criteria verified cleanly.", 0},
		{"exact_4096_multibyte_default_limit", makeExactUTF8Review(t, 4096), 0},
		{"exact_4096_multibyte_explicit_limit", makeExactUTF8Review(t, 4096), 4096},
		{"custom_limit_exact_2048", makeExactUTF8Review(t, 2048), 2048},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inline, pkts, seal, err := EncodeOversizedReview("rev-pass-1", "witness-a", priv, tc.assessment, tc.maxInlineBytes)
			if err != nil {
				t.Fatalf("EncodeOversizedReview: %v", err)
			}
			if inline != tc.assessment {
				t.Fatalf("inline changed on passthrough: got len=%d, want len=%d", len(inline), len(tc.assessment))
			}
			if len(pkts) != 0 {
				t.Fatalf("expected 0 overflow packets, got %d", len(pkts))
			}
			if seal.TotalPackets != 0 || seal.StreamID != "" {
				t.Fatalf("expected zero PacketStreamSeal on passthrough, got %+v", seal)
			}
		})
	}
}

func TestReviewOverflowMultiByteRoundTripAndCache(t *testing.T) {
	pub, priv := genTestEd25519(t)

	// Include 4097 B (minimal boundary), 4829 B, 5623 B, 64 KiB, 64 KiB + 1 B,
	// and a CRLF review to verify FinalSummary sanitization alongside byte-exact reassembly.
	cases := []struct {
		name           string
		streamID       string
		authorID       string
		assessment     string
		maxInlineBytes int
		wantMinPackets int
	}{
		{
			name:           "4097B_boundary_utf8",
			streamID:       "rev-stream-4097",
			authorID:       "wit-1",
			assessment:     makeExactUTF8Review(t, 4097),
			maxInlineBytes: 0,
			wantMinPackets: 2,
		},
		{
			name:           "4829B_utf8_multibyte",
			streamID:       "rev-stream-4829",
			authorID:       "wit-2",
			assessment:     makeExactUTF8Review(t, 4829),
			maxInlineBytes: 4096,
			wantMinPackets: 2,
		},
		{
			name:           "5623B_utf8_multibyte",
			streamID:       "rev-stream-5623",
			authorID:       "", // auto-derived PacketAuthorID(pub)
			assessment:     makeExactUTF8Review(t, 5623),
			maxInlineBytes: 4096,
			wantMinPackets: 2,
		},
		{
			name:           "64KiB_utf8_multibyte",
			streamID:       "rev-stream-64k",
			authorID:       "wit-64k",
			assessment:     makeExactUTF8Review(t, 64<<10),
			maxInlineBytes: 4096,
			wantMinPackets: 16,
		},
		{
			name:           "64KiB_plus_1_utf8_multibyte",
			streamID:       "rev-stream-64k-1",
			authorID:       "wit-64k1",
			assessment:     makeExactUTF8Review(t, (64<<10)+1),
			maxInlineBytes: 4096,
			wantMinPackets: 17,
		},
		{
			name:           "custom_2048_cap_on_4829B",
			streamID:       "rev-stream-custom-2k",
			authorID:       "wit-2k",
			assessment:     makeExactUTF8Review(t, 4829),
			maxInlineBytes: 2048,
			wantMinPackets: 2,
		},
		{
			name:           "crlf_newlines_roundtrip",
			streamID:       "rev-stream-crlf",
			authorID:       "wit-crlf",
			assessment:     strings.Repeat("line with CR\r\n🚀中é ", 300),
			maxInlineBytes: 4096,
			wantMinPackets: 2,
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			inline, pkts, seal, err := EncodeOversizedReview(tc.streamID, tc.authorID, priv, tc.assessment, tc.maxInlineBytes)
			if err != nil {
				t.Fatalf("EncodeOversizedReview: %v", err)
			}

			capLimit := tc.maxInlineBytes
			if capLimit <= 0 {
				capLimit = DefaultReviewInlineMaxBytes
			}
			if len(inline) > DefaultReviewInlineMaxBytes || len(inline) > capLimit {
				t.Fatalf("inlineSummary exceeded cap: len=%d cap=%d max=%d", len(inline), capLimit, DefaultReviewInlineMaxBytes)
			}
			if !utf8.ValidString(inline) {
				t.Fatalf("inlineSummary is not valid UTF-8")
			}

			wantFooter := fmt.Sprintf("\n\n[full review streamed: stream=%s root=%s packets=%d bytes=%d]",
				tc.streamID, seal.MerkleRoot, len(pkts), len(tc.assessment))
			if !strings.HasSuffix(inline, wantFooter) {
				t.Fatalf("inlineSummary footer mismatch:\ngot suffix: %q\nwant suffix: %q",
					inline[max(0, len(inline)-len(wantFooter)):], wantFooter)
			}

			if len(pkts) < tc.wantMinPackets {
				t.Fatalf("packet count = %d, want >= %d", len(pkts), tc.wantMinPackets)
			}
			if uint64(len(pkts)) != seal.TotalPackets {
				t.Fatalf("len(pkts)=%d != seal.TotalPackets=%d", len(pkts), seal.TotalPackets)
			}
			if seal.Kind != PacketKindReview {
				t.Fatalf("seal.Kind = %q, want %q", seal.Kind, PacketKindReview)
			}
			if seal.TotalBytes != uint64(len(tc.assessment)) {
				t.Fatalf("seal.TotalBytes=%d != %d", seal.TotalBytes, len(tc.assessment))
			}

			for i, pkt := range pkts {
				if pkt.Kind != PacketKindReview {
					t.Fatalf("pkt[%d].Kind = %q, want %q", i, pkt.Kind, PacketKindReview)
				}
				if len(pkt.Payload) > DefaultPacketMTU {
					t.Fatalf("pkt[%d] payload len %d exceeds %d", i, len(pkt.Payload), DefaultPacketMTU)
				}
				if pkt.MerkleProof == nil {
					t.Fatalf("pkt[%d] missing MerkleProof", i)
				}
				if err := VerifyPacket(pkt, pub); err != nil {
					t.Fatalf("VerifyPacket(%d): %v", i, err)
				}
				if err := VerifySignedPacketMerkleProof(pkt, seal.MerkleRoot, seal.TotalPackets); err != nil {
					t.Fatalf("VerifySignedPacketMerkleProof(%d): %v", i, err)
				}
			}

			// Exact in-order reassembly.
			reassembled, err := ReassembleReview(pkts, seal, pub)
			if err != nil {
				t.Fatalf("ReassembleReview: %v", err)
			}
			if reassembled != tc.assessment {
				t.Fatalf("ReassembleReview mismatch: got %d bytes, want %d bytes", len(reassembled), len(tc.assessment))
			}

			// Out-of-order reassembly via PacketCache ordering.
			shuffled := make([]SignedPacket, len(pkts))
			for i := range pkts {
				shuffled[i] = pkts[i].Clone()
			}
			rng := rand.New(rand.NewSource(42))
			rng.Shuffle(len(shuffled), func(i, j int) { shuffled[i], shuffled[j] = shuffled[j], shuffled[i] })
			fromShuffled, err := ReassembleReview(shuffled, seal, pub)
			if err != nil {
				t.Fatalf("ReassembleReview(shuffled): %v", err)
			}
			if fromShuffled != tc.assessment {
				t.Fatalf("ReassembleReview(shuffled) mismatch")
			}

			// Explicit shared PacketCache persistence + reassembly round-trip.
			cache, err := NewPacketCache(PacketCacheConfig{DisableDiskSpill: true})
			if err != nil {
				t.Fatalf("NewPacketCache: %v", err)
			}
			defer func() { _ = cache.Close() }()

			inline2, pkts2, seal2, err := EncodeOversizedReviewToCache(cache, tc.streamID+"-cached", tc.authorID, priv, tc.assessment, tc.maxInlineBytes)
			if err != nil {
				t.Fatalf("EncodeOversizedReviewToCache: %v", err)
			}
			if len(inline2) > DefaultReviewInlineMaxBytes || !utf8.ValidString(inline2) {
				t.Fatalf("cached inlineSummary violated bounds/UTF-8: len=%d", len(inline2))
			}
			fromCache, err := ReassembleReviewFromCache(cache, seal2, pub)
			if err != nil {
				t.Fatalf("ReassembleReviewFromCache: %v", err)
			}
			if fromCache != tc.assessment {
				t.Fatalf("ReassembleReviewFromCache mismatch: got %d bytes, want %d", len(fromCache), len(tc.assessment))
			}
			if len(pkts2) != len(pkts) {
				t.Fatalf("cached packet count = %d, want %d", len(pkts2), len(pkts))
			}
		})
	}
}

func TestReviewOverflowTamperAndErrorRejection(t *testing.T) {
	pub, priv := genTestEd25519(t)
	wrongPub, wrongPriv := genTestEd25519(t)

	assessment := makeExactUTF8Review(t, 5623)
	_, basePkts, baseSeal, err := EncodeOversizedReview("rev-tamper-1", "wit-auth", priv, assessment, 4096)
	if err != nil {
		t.Fatalf("EncodeOversizedReview: %v", err)
	}

	cloneStream := func() ([]SignedPacket, PacketStreamSeal) {
		out := make([]SignedPacket, len(basePkts))
		for i := range basePkts {
			out[i] = basePkts[i].Clone()
		}
		return out, baseSeal.Clone()
	}

	t.Run("wrong_author_pub", func(t *testing.T) {
		pkts, seal := cloneStream()
		if _, err := ReassembleReview(pkts, seal, wrongPub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal, got %v", err)
		}
	})

	t.Run("tamper_packet_payload", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[1].Payload[0] ^= 0xff
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketDigest) {
			t.Fatalf("expected ErrPacketDigest, got %v", err)
		}
	})

	t.Run("tamper_packet_signature", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[0].Signature[0] ^= 0xff
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSignature) {
			t.Fatalf("expected ErrPacketSignature, got %v", err)
		}
	})

	t.Run("tamper_packet_prev_hash", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[1].PrevPacketHash = strings.Repeat("a", 64)
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSignature) {
			t.Fatalf("expected ErrPacketSignature, got %v", err)
		}
	})

	t.Run("tamper_packet_kind", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[0].Kind = PacketKindWork
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal, got %v", err)
		}
	})

	t.Run("tamper_packet_stream_id", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[0].StreamID = "evil-stream"
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal, got %v", err)
		}
	})

	t.Run("strip_merkle_proof", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[0].MerkleProof = nil
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketMerkleProof) {
			t.Fatalf("expected ErrPacketMerkleProof, got %v", err)
		}
	})

	t.Run("swap_merkle_proof", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[0].MerkleProof = pkts[1].MerkleProof.Clone()
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketMerkleProof) {
			t.Fatalf("expected ErrPacketMerkleProof, got %v", err)
		}
	})

	t.Run("tamper_merkle_sibling", func(t *testing.T) {
		pkts, seal := cloneStream()
		pkts[0].MerkleProof.Siblings[0] = strings.Repeat("f", 64)
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketMerkleProof) {
			t.Fatalf("expected ErrPacketMerkleProof, got %v", err)
		}
	})

	t.Run("tamper_seal_merkle_root", func(t *testing.T) {
		pkts, seal := cloneStream()
		seal.MerkleRoot = strings.Repeat("0", 64)
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal, got %v", err)
		}
	})

	t.Run("tamper_seal_total_sha256", func(t *testing.T) {
		pkts, seal := cloneStream()
		seal.TotalSHA256 = strings.Repeat("1", 64)
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal, got %v", err)
		}
	})

	t.Run("tamper_seal_signature", func(t *testing.T) {
		pkts, seal := cloneStream()
		seal.Signature[0] ^= 0xff
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal, got %v", err)
		}
	})

	t.Run("missing_packet", func(t *testing.T) {
		pkts, seal := cloneStream()
		if _, err := ReassembleReview(pkts[:len(pkts)-1], seal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal, got %v", err)
		}
	})

	t.Run("conflicting_duplicate_seq", func(t *testing.T) {
		pkts, seal := cloneStream()
		// Sign a distinct valid packet for seq 1 with the same key, creating a conflict.
		conflictPkt, err := SignPacket(priv, SignedPacket{
			Version:        PacketWireVersion,
			StreamID:       seal.StreamID,
			Kind:           PacketKindReview,
			Seq:            1,
			Total:          seal.TotalPackets,
			PrevPacketHash: pkts[0].PacketHash(),
			Payload:        []byte("conflicting review tail"),
			TimestampUTC:   pkts[1].TimestampUTC,
			AuthorID:       seal.AuthorID,
		})
		if err != nil {
			t.Fatalf("SignPacket conflict: %v", err)
		}
		// Give it a valid-looking proof slot so check reaches cache conflict or Merkle check.
		conflictPkt.MerkleProof = pkts[1].MerkleProof.Clone()
		pkts = append(pkts, conflictPkt)
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketMerkleProof) {
			t.Fatalf("expected ErrPacketMerkleProof for forged seq conflict, got %v", err)
		}
	})

	t.Run("all_zero_and_short_author_pub", func(t *testing.T) {
		pkts, seal := cloneStream()
		if _, err := ReassembleReview(pkts, seal, make(ed25519.PublicKey, ed25519.PublicKeySize)); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal for all-zero pubkey, got %v", err)
		}
		if _, err := ReassembleReview(pkts, seal, ed25519.PublicKey([]byte{1, 2, 3})); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal for short pubkey, got %v", err)
		}
	})

	t.Run("out_of_range_seq_packet", func(t *testing.T) {
		pkts, seal := cloneStream()
		extra, err := SignPacket(priv, SignedPacket{
			Version:        PacketWireVersion,
			StreamID:       seal.StreamID,
			Kind:           PacketKindReview,
			Seq:            seal.TotalPackets,
			PrevPacketHash: seal.ChainTipHash,
			Payload:        []byte("extra"),
			TimestampUTC:   pkts[0].TimestampUTC,
			AuthorID:       seal.AuthorID,
		})
		if err != nil {
			t.Fatalf("SignPacket extra: %v", err)
		}
		pkts = append(pkts, extra)
		if _, err := ReassembleReview(pkts, seal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal for out-of-range seq, got %v", err)
		}
	})

	t.Run("forged_seal_and_packets_wrong_signer", func(t *testing.T) {
		_, forgedPkts, forgedSeal, err := EncodeOversizedReview("rev-tamper-1", "wit-auth", wrongPriv, assessment, 4096)
		if err != nil {
			t.Fatalf("EncodeOversizedReview forged: %v", err)
		}
		if _, err := ReassembleReview(forgedPkts, forgedSeal, pub); !errors.Is(err, ErrPacketSeal) {
			t.Fatalf("expected ErrPacketSeal for forged signer, got %v", err)
		}
	})

	t.Run("encoder_invalid_inputs", func(t *testing.T) {
		if _, _, _, err := EncodeOversizedReview("", "wit", priv, assessment, 4096); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("empty streamID = %v, want ErrInvalidPacket", err)
		}
		if _, _, _, err := EncodeOversizedReview("rev-bad-key", "wit", nil, assessment, 4096); !errors.Is(err, ErrPacketSignature) {
			t.Fatalf("nil signKey = %v, want ErrPacketSignature", err)
		}
		if _, _, _, err := EncodeOversizedReview("rev-tiny-cap", "wit", priv, assessment, 64); !errors.Is(err, ErrInvalidPacket) {
			t.Fatalf("tiny maxInlineBytes = %v, want ErrInvalidPacket", err)
		}
		if err := PersistReviewPackets(nil, basePkts, baseSeal, pub); !errors.Is(err, ErrPacketCacheClosed) {
			t.Fatalf("PersistReviewPackets(nil) = %v, want ErrPacketCacheClosed", err)
		}
		if _, err := ReassembleReviewFromCache(nil, baseSeal, pub); !errors.Is(err, ErrPacketCacheClosed) {
			t.Fatalf("ReassembleReviewFromCache(nil) = %v, want ErrPacketCacheClosed", err)
		}
	})
}

func TestReviewOverflowConcurrentRace(t *testing.T) {
	pub, priv := genTestEd25519(t)
	sharedCache, err := NewPacketCache(PacketCacheConfig{DisableDiskSpill: true})
	if err != nil {
		t.Fatalf("NewPacketCache: %v", err)
	}
	defer func() { _ = sharedCache.Close() }()

	sizes := []int{4829, 5623, 64 << 10}
	var wg sync.WaitGroup
	errs := make(chan error, 12)

	for g := 0; g < 12; g++ {
		wg.Add(1)
		go func(idx int) {
			defer wg.Done()
			sz := sizes[idx%len(sizes)]
			review := fmt.Sprintf("worker-%02d:", idx) + makeExactUTF8Review(t, sz-10)
			streamID := fmt.Sprintf("rev-race-%02d", idx)

			inline, pkts, seal, encErr := EncodeOversizedReviewToCache(sharedCache, streamID, fmt.Sprintf("wit-%02d", idx), priv, review, 4096)
			if encErr != nil {
				errs <- encErr
				return
			}
			if len(inline) > 4096 || !utf8.ValidString(inline) {
				errs <- fmt.Errorf("goroutine %d invalid inline len=%d", idx, len(inline))
				return
			}
			got, decErr := ReassembleReview(slices.Clone(pkts), seal, pub)
			if decErr != nil {
				errs <- decErr
				return
			}
			if got != review {
				errs <- fmt.Errorf("goroutine %d ReassembleReview mismatch", idx)
				return
			}
			gotCached, cacheErr := ReassembleReviewFromCache(sharedCache, seal, pub)
			if cacheErr != nil {
				errs <- cacheErr
				return
			}
			if gotCached != review {
				errs <- fmt.Errorf("goroutine %d ReassembleReviewFromCache mismatch", idx)
			}
		}(g)
	}
	wg.Wait()
	close(errs)
	for err := range errs {
		t.Fatal(err)
	}
}

func TestInboundReviewPromptBudgetGuard(t *testing.T) {
	op := remoteOpMessage{
		SwarmID:            "swm-test-prompt",
		MemberName:         "@w-test-ver",
		TaskName:           "p7a_task",
		Generation:         1,
		Assignee:           "w-test-worker",
		Purpose:            "Verify review overflow prompt guard",
		AcceptanceCriteria: "1. Unit tests pass\n2. Assessment stays concise",
		ArtifactDigest:     strings.Repeat("a", 64),
		ArtifactPreview:    "deliverable body",
	}

	wt := &remoteTaskWorktree{
		path:       "/tmp/wt-ro",
		baseSHA:    "0123456789abcdef0123456789abcdef01234567",
		goCacheDir: "/tmp/gocache",
	}

	for _, tc := range []struct {
		name     string
		reviewWT *remoteTaskWorktree
	}{
		{"without_worktree", nil},
		{"with_worktree", wt},
	} {
		t.Run(tc.name, func(t *testing.T) {
			prompt := buildInboundReviewPrompt(op, schema.PermissionPolicyBoundedResearch, tc.reviewWT)
			for _, want := range []string{
				"<= 3000 bytes",
				"~400 words",
				"4096-byte GradedReview cap",
				"overflow",
				"Verify review overflow prompt guard",
				"deliverable body",
			} {
				if !strings.Contains(prompt, want) {
					t.Fatalf("buildInboundReviewPrompt missing %q in:\n%s", want, prompt)
				}
			}
		})
	}
}
