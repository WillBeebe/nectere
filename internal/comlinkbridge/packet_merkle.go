package comlinkbridge

import (
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"fmt"
	"math/bits"
	"slices"
)

// PacketMerkleProof carries an O(log N) domain-separated Merkle inclusion proof
// verifying a SignedPacket's PacketHash against a PacketManifest or PacketStreamSeal root.
type PacketMerkleProof struct {
	Index     uint64   `json:"index"`
	LeafCount uint64   `json:"leaf_count"`
	LeafHash  string   `json:"leaf_hash,omitempty"`
	Siblings  []string `json:"siblings"`
	Root      string   `json:"root,omitempty"`
}

// Clone returns a deep detached copy of p, or nil if p is nil.
func (p *PacketMerkleProof) Clone() *PacketMerkleProof {
	if p == nil {
		return nil
	}
	cp := *p
	cp.Siblings = slices.Clone(p.Siblings)
	return &cp
}

// --- Domain-Separated Merkle Tree & O(log N) Inclusion Proofs ---

// PacketMerkleLeafHash computes SHA256("nexum/packet-merkle-leaf/v1\x00" || packetHash).
func PacketMerkleLeafHash(packetHash [32]byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte(PacketMerkleLeafDomain))
	_, _ = h.Write(packetHash[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// PacketMerkleNodeHash computes SHA256("nexum/packet-merkle-node/v1\x00" || left || right).
func PacketMerkleNodeHash(left, right [32]byte) [32]byte {
	h := sha256.New()
	_, _ = h.Write([]byte(PacketMerkleNodeDomain))
	_, _ = h.Write(left[:])
	_, _ = h.Write(right[:])
	var out [32]byte
	copy(out[:], h.Sum(nil))
	return out
}

// PacketMerkleTree stores all Merkle tree levels for O(log N) inclusion proof extraction.
type PacketMerkleTree struct {
	leafCount uint64
	levels    [][][32]byte // levels[0] = leaves, levels[last][0] = root
}

// BuildPacketMerkleTree constructs a domain-separated binary Merkle tree from hex packet hashes.
func BuildPacketMerkleTree(packetHashes []string) (*PacketMerkleTree, error) {
	if len(packetHashes) == 0 || uint64(len(packetHashes)) > MaxPacketStreamCount {
		return nil, fmt.Errorf("%w: invalid leaf count %d", ErrPacketMerkleProof, len(packetHashes))
	}
	leaves := make([][32]byte, len(packetHashes))
	for i, hexHash := range packetHashes {
		raw, err := decodeSHA256Hex(hexHash)
		if err != nil {
			return nil, fmt.Errorf("%w: leaf %d: %v", ErrPacketMerkleProof, i, err)
		}
		leaves[i] = PacketMerkleLeafHash(raw)
	}

	levels := make([][][32]byte, 0, merkleTreeDepth(uint64(len(leaves)))+1)
	cur := leaves
	levels = append(levels, cur)
	for len(cur) > 1 {
		nextLen := (len(cur) + 1) / 2
		next := make([][32]byte, nextLen)
		for i := 0; i < nextLen; i++ {
			left := cur[2*i]
			right := left
			if 2*i+1 < len(cur) {
				right = cur[2*i+1]
			}
			next[i] = PacketMerkleNodeHash(left, right)
		}
		levels = append(levels, next)
		cur = next
	}
	return &PacketMerkleTree{
		leafCount: uint64(len(packetHashes)),
		levels:    levels,
	}, nil
}

// Root returns the lowercase 64-char hex Merkle root digest.
func (t *PacketMerkleTree) Root() string {
	if t == nil || len(t.levels) == 0 || len(t.levels[len(t.levels)-1]) == 0 {
		return ""
	}
	root := t.levels[len(t.levels)-1][0]
	return hex.EncodeToString(root[:])
}

// Proof extracts an O(log N) inclusion proof for leaf index.
func (t *PacketMerkleTree) Proof(index uint64) (PacketMerkleProof, error) {
	if t == nil || len(t.levels) == 0 || index >= t.leafCount {
		return PacketMerkleProof{}, fmt.Errorf("%w: index %d out of range [0,%d)", ErrPacketMerkleProof, index, t.leafCount)
	}
	depth := len(t.levels) - 1
	siblings := make([]string, 0, depth)
	curIdx := int(index)
	for lvl := 0; lvl < depth; lvl++ {
		nodes := t.levels[lvl]
		sibIdx := curIdx ^ 1
		if sibIdx >= len(nodes) {
			sibIdx = curIdx
		}
		siblings = append(siblings, hex.EncodeToString(nodes[sibIdx][:]))
		curIdx >>= 1
	}
	leaf := t.levels[0][index]
	return PacketMerkleProof{
		Index:     index,
		LeafCount: t.leafCount,
		LeafHash:  hex.EncodeToString(leaf[:]),
		Siblings:  siblings,
		Root:      t.Root(),
	}, nil
}

// ComputePacketMerkleRoot computes the domain-separated Merkle root hex digest over packetHashes.
func ComputePacketMerkleRoot(packetHashes []string) (string, error) {
	tree, err := BuildPacketMerkleTree(packetHashes)
	if err != nil {
		return "", err
	}
	return tree.Root(), nil
}

// BuildPacketMerkleProof builds an O(log N) inclusion proof for index within packetHashes.
func BuildPacketMerkleProof(packetHashes []string, index uint64) (PacketMerkleProof, error) {
	tree, err := BuildPacketMerkleTree(packetHashes)
	if err != nil {
		return PacketMerkleProof{}, err
	}
	return tree.Proof(index)
}

func merkleTreeDepth(leafCount uint64) int {
	if leafCount <= 1 {
		return 0
	}
	return bits.Len64(leafCount - 1)
}

// VerifyPacketMerkleProof verifies an O(log N) domain-separated inclusion proof against expectedRoot.
func VerifyPacketMerkleProof(packetHash string, proof PacketMerkleProof, expectedRoot string) error {
	if proof.LeafCount == 0 || proof.LeafCount > MaxPacketStreamCount || proof.Index >= proof.LeafCount {
		return fmt.Errorf("%w: invalid proof index %d / leaf_count %d", ErrPacketMerkleProof, proof.Index, proof.LeafCount)
	}
	wantDepth := merkleTreeDepth(proof.LeafCount)
	if len(proof.Siblings) != wantDepth {
		return fmt.Errorf("%w: expected %d siblings for %d leaves, got %d", ErrPacketMerkleProof, wantDepth, proof.LeafCount, len(proof.Siblings))
	}
	pktHashBytes, err := decodeSHA256Hex(packetHash)
	if err != nil {
		return fmt.Errorf("%w: packet hash: %v", ErrPacketMerkleProof, err)
	}
	expRootBytes, err := decodeSHA256Hex(expectedRoot)
	if err != nil {
		return fmt.Errorf("%w: expected root: %v", ErrPacketMerkleProof, err)
	}
	if proof.Root != "" {
		if subtle.ConstantTimeCompare([]byte(proof.Root), []byte(expectedRoot)) != 1 {
			return fmt.Errorf("%w: proof root mismatch", ErrPacketMerkleProof)
		}
	}

	cur := PacketMerkleLeafHash(pktHashBytes)
	if proof.LeafHash != "" {
		gotLeafHex := hex.EncodeToString(cur[:])
		if subtle.ConstantTimeCompare([]byte(gotLeafHex), []byte(proof.LeafHash)) != 1 {
			return fmt.Errorf("%w: leaf hash mismatch", ErrPacketMerkleProof)
		}
	}

	idx := proof.Index
	for depthIdx, sibHex := range proof.Siblings {
		sibBytes, sErr := decodeSHA256Hex(sibHex)
		if sErr != nil {
			return fmt.Errorf("%w: sibling %d: %v", ErrPacketMerkleProof, depthIdx, sErr)
		}
		if idx&1 == 0 {
			cur = PacketMerkleNodeHash(cur, sibBytes)
		} else {
			cur = PacketMerkleNodeHash(sibBytes, cur)
		}
		idx >>= 1
	}

	if subtle.ConstantTimeCompare(cur[:], expRootBytes[:]) != 1 {
		return fmt.Errorf("%w: computed Merkle root mismatch", ErrPacketMerkleProof)
	}
	return nil
}

// VerifySignedPacketMerkleProof verifies pkt's signature, embedded MerkleProof, Index==Seq,
// and LeafCount==expectedTotal (if >0) against expectedRoot in O(log N).
func VerifySignedPacketMerkleProof(pkt SignedPacket, expectedRoot string, expectedTotal uint64) error {
	if pkt.MerkleProof == nil {
		return fmt.Errorf("%w: missing merkle_proof on packet seq %d", ErrPacketMerkleProof, pkt.Seq)
	}
	if pkt.MerkleProof.Index != pkt.Seq {
		return fmt.Errorf("%w: proof index %d != packet seq %d", ErrPacketMerkleProof, pkt.MerkleProof.Index, pkt.Seq)
	}
	if expectedTotal > 0 && pkt.MerkleProof.LeafCount != expectedTotal {
		return fmt.Errorf("%w: proof leaf_count %d != expected total %d", ErrPacketMerkleProof, pkt.MerkleProof.LeafCount, expectedTotal)
	}
	if pkt.Total > 0 && pkt.MerkleProof.LeafCount != pkt.Total {
		return fmt.Errorf("%w: proof leaf_count %d != packet total %d", ErrPacketMerkleProof, pkt.MerkleProof.LeafCount, pkt.Total)
	}
	pktHash := pkt.PacketHash()
	if pktHash == "" {
		return fmt.Errorf("%w: invalid packet hash", ErrPacketMerkleProof)
	}
	return VerifyPacketMerkleProof(pktHash, *pkt.MerkleProof, expectedRoot)
}
