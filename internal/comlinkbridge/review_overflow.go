package comlinkbridge

import (
	"crypto/ed25519"
	"fmt"
	"strings"
	"unicode/utf8"
)

const (
	// DefaultReviewInlineMaxBytes matches Nexum's 4096-byte GradedReview.Assessment cap.
	DefaultReviewInlineMaxBytes = MaxPacketSummaryBytes // 4096

	// DefaultReviewPromptBudgetBytes is the mandatory concise assessment budget
	// advertised to remote witnesses so typical reviews fit inline without overflow.
	DefaultReviewPromptBudgetBytes = 3000

	// defaultReviewFooterReserveBytes documents the ~240-byte footer reservation
	// budget when wrapping oversized reviews; exact footer byte length is also enforced.
	defaultReviewFooterReserveBytes = 240
)

// EncodeOversizedReview keeps assessments <= maxInlineBytes (default 4096) inline
// untouched. When fullAssessment exceeds maxInlineBytes, it splits the assessment into
// <= 4096-byte Ed25519-signed, hash-chained, Merkle-indexed PacketKindReview packets,
// persists/verifies the stream via PacketCache, and returns a UTF-8-safe inlineSummary
// strictly <= 4096 bytes ending with the stream reference footer.
func EncodeOversizedReview(
	streamID, authorID string,
	signKey ed25519.PrivateKey,
	fullAssessment string,
	maxInlineBytes int,
) (inlineSummary string, packets []SignedPacket, seal PacketStreamSeal, err error) {
	return EncodeOversizedReviewToCache(nil, streamID, authorID, signKey, fullAssessment, maxInlineBytes)
}

// EncodeOversizedReviewToCache behaves identically to EncodeOversizedReview while
// persisting and verifying overflow review packets in cache (creating an ephemeral
// bounded PacketCache when cache is nil).
func EncodeOversizedReviewToCache(
	cache *PacketCache,
	streamID, authorID string,
	signKey ed25519.PrivateKey,
	fullAssessment string,
	maxInlineBytes int,
) (inlineSummary string, packets []SignedPacket, seal PacketStreamSeal, err error) {
	return EncodeOversizedReviewWithArtifact(cache, streamID, authorID, signKey, fullAssessment, maxInlineBytes, "")
}

// EncodeOversizedReviewWithArtifact behaves like EncodeOversizedReviewToCache and, when
// artifactDigest is a SHA-256 hex digest, names it in the inline footer as
// `artifact=sha256:<digest>`. The packet cache is in-memory and short-lived, so the
// footer's stream reference alone cannot be resolved after a restart or cache expiry;
// the artifact digest points at a durable copy of the full assessment in the swarm's
// content-addressed ArtifactStore.
func EncodeOversizedReviewWithArtifact(
	cache *PacketCache,
	streamID, authorID string,
	signKey ed25519.PrivateKey,
	fullAssessment string,
	maxInlineBytes int,
	artifactDigest string,
) (inlineSummary string, packets []SignedPacket, seal PacketStreamSeal, err error) {
	artifactDigest = strings.ToLower(strings.TrimSpace(artifactDigest))
	if artifactDigest != "" && !isValidSHA256Hex(artifactDigest) {
		return "", nil, PacketStreamSeal{}, fmt.Errorf("%w: invalid review artifact digest %q", ErrInvalidPacket, artifactDigest)
	}
	if maxInlineBytes <= 0 {
		maxInlineBytes = DefaultReviewInlineMaxBytes
	}
	if len(fullAssessment) <= maxInlineBytes {
		return fullAssessment, nil, PacketStreamSeal{}, nil
	}
	if len(signKey) != ed25519.PrivateKeySize {
		return "", nil, PacketStreamSeal{}, fmt.Errorf("%w: expected %d-byte Ed25519 private key, got %d",
			ErrPacketSignature, ed25519.PrivateKeySize, len(signKey))
	}
	authorPub, ok := signKey.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(authorPub) != nil {
		return "", nil, PacketStreamSeal{}, fmt.Errorf("%w: invalid Ed25519 public key derived from private key", ErrPacketSignature)
	}

	manifest, packets, seal, err := PacketizePayload(signKey, PacketStreamConfig{
		StreamID: streamID,
		Kind:     PacketKindReview,
		MTU:      DefaultPacketMTU,
		AuthorID: authorID,
	}, []byte(fullAssessment))
	if err != nil {
		return "", nil, PacketStreamSeal{}, err
	}

	inlineCap := min(maxInlineBytes, DefaultReviewInlineMaxBytes)
	footer := formatReviewStreamFooter(streamID, seal.MerkleRoot, len(packets), len(fullAssessment), artifactDigest)
	if len(footer) > inlineCap {
		return "", nil, PacketStreamSeal{}, fmt.Errorf("%w: inline byte limit %d cannot fit stream footer (%d bytes)",
			ErrInvalidPacket, inlineCap, len(footer))
	}
	reserve := len(footer)
	if inlineCap > defaultReviewFooterReserveBytes && defaultReviewFooterReserveBytes > reserve {
		reserve = defaultReviewFooterReserveBytes
	}
	prefixBudget := inlineCap - reserve
	inlineSummary = truncateUTF8Valid(fullAssessment, prefixBudget) + footer

	seal.FinalSummary = sanitizeReviewSealSummary(inlineSummary)
	seal.SealedRootDigest = ""
	seal.Signature = nil
	seal, err = SignPacketStreamSeal(signKey, seal)
	if err != nil {
		return "", nil, PacketStreamSeal{}, err
	}

	if cache == nil {
		cache, err = NewPacketCache(PacketCacheConfig{})
		if err != nil {
			return "", nil, PacketStreamSeal{}, err
		}
		defer func() { _ = cache.Close() }()
	}
	if err := cache.RegisterManifest(seal.SwarmID, manifest, authorPub); err != nil {
		return "", nil, PacketStreamSeal{}, err
	}
	if err := persistVerifiedReviewPackets(cache, packets, seal, authorPub); err != nil {
		return "", nil, PacketStreamSeal{}, err
	}
	ordered, err := collectOrderedReviewPacketsFromCache(cache, seal, authorPub)
	if err != nil {
		return "", nil, PacketStreamSeal{}, err
	}
	if err := VerifyPacketStreamComplete(&manifest, ordered, seal, authorPub); err != nil {
		return "", nil, PacketStreamSeal{}, err
	}
	return inlineSummary, ordered, seal, nil
}

// PersistReviewPackets verifies packets against seal and authorPub, enforces
// PacketKindReview + <=4096 B MTU + Merkle inclusion proof invariants, and stores
// them in cache.
func PersistReviewPackets(
	cache *PacketCache,
	packets []SignedPacket,
	seal PacketStreamSeal,
	authorPub ed25519.PublicKey,
) error {
	if cache == nil {
		return ErrPacketCacheClosed
	}
	if err := verifyReviewSealHeader(seal, authorPub); err != nil {
		return err
	}
	return persistVerifiedReviewPackets(cache, packets, seal, authorPub)
}

// ReassembleReview verifies seal and packets (persisting/ordering through a bounded
// PacketCache), checks the full hash chain, Merkle root, total digest, and Ed25519
// signatures fail-closed, and returns the exact reassembled review assessment.
func ReassembleReview(packets []SignedPacket, seal PacketStreamSeal, authorPub ed25519.PublicKey) (string, error) {
	if err := verifyReviewSealHeader(seal, authorPub); err != nil {
		return "", err
	}
	if uint64(len(packets)) < seal.TotalPackets {
		return "", fmt.Errorf("%w: packet count %d < seal total_packets %d", ErrPacketSeal, len(packets), seal.TotalPackets)
	}
	cache, err := NewPacketCache(PacketCacheConfig{})
	if err != nil {
		return "", err
	}
	defer func() { _ = cache.Close() }()

	if err := persistVerifiedReviewPackets(cache, packets, seal, authorPub); err != nil {
		return "", err
	}
	return ReassembleReviewFromCache(cache, seal, authorPub)
}

// ReassembleReviewFromCache retrieves all packets for seal from cache, verifies
// stream completeness, PrevPacketHash chaining, Merkle root, total SHA-256, and
// Ed25519 seal/packet signatures, and returns the reassembled review text.
func ReassembleReviewFromCache(cache *PacketCache, seal PacketStreamSeal, authorPub ed25519.PublicKey) (string, error) {
	if cache == nil {
		return "", ErrPacketCacheClosed
	}
	if err := verifyReviewSealHeader(seal, authorPub); err != nil {
		return "", err
	}
	ordered, err := collectOrderedReviewPacketsFromCache(cache, seal, authorPub)
	if err != nil {
		return "", err
	}
	if err := VerifyPacketStreamComplete(nil, ordered, seal, authorPub); err != nil {
		return "", err
	}
	var out strings.Builder
	if seal.TotalBytes <= uint64(len(ordered))*DefaultPacketMTU {
		out.Grow(int(seal.TotalBytes))
	}
	for i := range ordered {
		out.Write(ordered[i].Payload)
	}
	return out.String(), nil
}

func verifyReviewSealHeader(seal PacketStreamSeal, authorPub ed25519.PublicKey) error {
	if err := VerifyPacketStreamSeal(seal, authorPub); err != nil {
		return err
	}
	if seal.Kind != PacketKindReview {
		return fmt.Errorf("%w: expected packet kind %q, got %q", ErrPacketSeal, PacketKindReview, seal.Kind)
	}
	return nil
}

func verifyReviewPacketHeaderAgainstSeal(pkt SignedPacket, seal PacketStreamSeal) error {
	if pkt.Kind != PacketKindReview {
		return fmt.Errorf("%w: packet seq %d kind %q != %q", ErrPacketSeal, pkt.Seq, pkt.Kind, PacketKindReview)
	}
	if pkt.StreamID != seal.StreamID || pkt.SwarmID != seal.SwarmID ||
		pkt.TaskID != seal.TaskID || pkt.Generation != seal.Generation {
		return fmt.Errorf("%w: packet seq %d stream metadata mismatch", ErrPacketSeal, pkt.Seq)
	}
	if pkt.AuthorID != seal.AuthorID {
		return fmt.Errorf("%w: packet seq %d author_id %q != seal %q", ErrPacketSignature, pkt.Seq, pkt.AuthorID, seal.AuthorID)
	}
	if pkt.Seq >= seal.TotalPackets {
		return fmt.Errorf("%w: packet seq %d >= seal total_packets %d", ErrPacketSeal, pkt.Seq, seal.TotalPackets)
	}
	if pkt.Total > 0 && pkt.Total != seal.TotalPackets {
		return fmt.Errorf("%w: packet seq %d total %d != seal total_packets %d", ErrPacketSeal, pkt.Seq, pkt.Total, seal.TotalPackets)
	}
	if len(pkt.Payload) > DefaultPacketMTU {
		return fmt.Errorf("%w: review packet seq %d payload %d bytes exceeds MTU %d", ErrPacketTooLarge, pkt.Seq, len(pkt.Payload), DefaultPacketMTU)
	}
	return nil
}

func verifyReviewPacketAgainstSeal(pkt SignedPacket, seal PacketStreamSeal, authorPub ed25519.PublicKey) error {
	if err := verifyReviewPacketHeaderAgainstSeal(pkt, seal); err != nil {
		return err
	}
	if err := VerifyPacket(pkt, authorPub); err != nil {
		return err
	}
	return VerifySignedPacketMerkleProof(pkt, seal.MerkleRoot, seal.TotalPackets)
}

func persistVerifiedReviewPackets(
	cache *PacketCache,
	packets []SignedPacket,
	seal PacketStreamSeal,
	authorPub ed25519.PublicKey,
) error {
	for i := range packets {
		if err := verifyReviewPacketAgainstSeal(packets[i], seal, authorPub); err != nil {
			return err
		}
		if _, err := cache.InsertForSwarm(seal.SwarmID, packets[i], authorPub); err != nil {
			return err
		}
	}
	return nil
}

func collectOrderedReviewPacketsFromCache(
	cache *PacketCache,
	seal PacketStreamSeal,
	authorPub ed25519.PublicKey,
) ([]SignedPacket, error) {
	missing, err := cache.MissingRangesScoped(seal.SwarmID, seal.StreamID, seal.TotalPackets)
	if err != nil {
		return nil, err
	}
	if len(missing) > 0 {
		return nil, fmt.Errorf("%w: missing %d packet range(s) starting at [%d,%d)",
			ErrPacketSeal, len(missing), missing[0].Start, missing[0].End)
	}
	ordered := make([]SignedPacket, seal.TotalPackets)
	for seq := uint64(0); seq < seal.TotalPackets; seq++ {
		pkt, ok, err := cache.Get(seal.SwarmID, seal.StreamID, seq)
		if err != nil {
			return nil, err
		}
		if !ok {
			return nil, fmt.Errorf("%w: missing packet seq %d for stream %q", ErrPacketSeal, seq, seal.StreamID)
		}
		if err := verifyReviewPacketAgainstSeal(pkt, seal, authorPub); err != nil {
			return nil, err
		}
		ordered[seq] = pkt
	}
	return ordered, nil
}

func formatReviewStreamFooter(streamID, merkleRoot string, packetCount, totalBytes int, artifactDigest string) string {
	if artifactDigest != "" {
		return fmt.Sprintf("\n\n[full review streamed: stream=%s root=%s packets=%d bytes=%d artifact=sha256:%s]",
			streamID, merkleRoot, packetCount, totalBytes, artifactDigest)
	}
	return fmt.Sprintf("\n\n[full review streamed: stream=%s root=%s packets=%d bytes=%d]",
		streamID, merkleRoot, packetCount, totalBytes)
}

func truncateUTF8Valid(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) == 0 {
		return ""
	}
	if len(s) <= maxBytes && utf8.ValidString(s) {
		return s
	}
	if utf8.ValidString(s) {
		end := 0
		for end < len(s) {
			_, size := utf8.DecodeRuneInString(s[end:])
			if size <= 0 || end+size > maxBytes {
				break
			}
			end += size
		}
		return s[:end]
	}
	var b strings.Builder
	b.Grow(min(len(s), maxBytes))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			i++
			continue
		}
		if b.Len()+size > maxBytes {
			break
		}
		b.WriteString(s[i : i+size])
		i += size
	}
	return b.String()
}

func sanitizeReviewSealSummary(s string) string {
	if validPacketUTF8NoControl(s) && len(s) <= MaxPacketSummaryBytes {
		return s
	}
	var b strings.Builder
	b.Grow(min(len(s), MaxPacketSummaryBytes))
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		if r == utf8.RuneError && size == 1 {
			i++
			continue
		}
		i += size
		if r == '\r' {
			r = '\n'
			size = 1
		}
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			continue
		}
		if b.Len()+size > MaxPacketSummaryBytes {
			break
		}
		b.WriteRune(r)
	}
	return b.String()
}
