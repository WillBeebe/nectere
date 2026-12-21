package comlinkbridge

import (
	"crypto/ed25519"
	"crypto/rand"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

// archivingReviewSwarms adds the optional remoteReviewOverflowArchiver capability to
// the review-capturing mock so tests can assert oversized reviews get a durable copy.
type archivingReviewSwarms struct {
	*reviewCapturingSwarms
	archMu   sync.Mutex
	archived map[string]string // digest -> full assessment
	swarmIDs []string
	failWith error
}

func (a *archivingReviewSwarms) ArchiveRemoteReviewOverflow(swarmID, fullAssessment string) (string, error) {
	a.archMu.Lock()
	defer a.archMu.Unlock()
	if a.failWith != nil {
		return "", a.failWith
	}
	sum := sha256.Sum256([]byte(fullAssessment))
	digest := hex.EncodeToString(sum[:])
	if a.archived == nil {
		a.archived = make(map[string]string)
	}
	a.archived[digest] = fullAssessment
	a.swarmIDs = append(a.swarmIDs, swarmID)
	return digest, nil
}

func extractArtifactDigestFromReviewFooter(summary string) string {
	const marker = "[full review streamed:"
	idx := strings.LastIndex(summary, marker)
	if idx < 0 {
		return ""
	}
	footer := strings.TrimSuffix(strings.TrimPrefix(summary[idx:], "["), "]")
	for _, field := range strings.Fields(footer) {
		if v, ok := strings.CutPrefix(field, "artifact=sha256:"); ok {
			return v
		}
	}
	return ""
}

// TestEncodeOversizedReviewWithArtifact_FooterNamesDurableDigest covers the encoder
// half of the oversized-review loss found by the Comlink stress wave: the inline
// footer named only an in-memory packet stream that nothing in production reads back.
func TestEncodeOversizedReviewWithArtifact_FooterNamesDurableDigest(t *testing.T) {
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatalf("GenerateKey: %v", err)
	}
	full := makeExactUTF8Text(t, 9771)
	sum := sha256.Sum256([]byte(full))
	digest := hex.EncodeToString(sum[:])

	inline, pkts, seal, err := EncodeOversizedReviewWithArtifact(nil, "rev-artifact-1", "witness-a", priv, full, DefaultReviewInlineMaxBytes, strings.ToUpper(digest))
	if err != nil {
		t.Fatalf("EncodeOversizedReviewWithArtifact: %v", err)
	}
	if len(inline) > DefaultReviewInlineMaxBytes {
		t.Fatalf("inline summary is %d bytes, want <= %d", len(inline), DefaultReviewInlineMaxBytes)
	}
	if !strings.HasSuffix(inline, " artifact=sha256:"+digest+"]") {
		t.Fatalf("inline footer does not name the artifact digest: %q", inline[max(0, len(inline)-200):])
	}
	if got := extractArtifactDigestFromReviewFooter(inline); got != digest {
		t.Fatalf("footer artifact digest = %q, want %q", got, digest)
	}
	if len(pkts) < 2 {
		t.Fatalf("got %d review packets, want at least 2", len(pkts))
	}
	got, err := ReassembleReview(pkts, seal, pub)
	if err != nil {
		t.Fatalf("ReassembleReview: %v", err)
	}
	if got != full {
		t.Fatalf("reassembled review differs: got %d bytes, want %d", len(got), len(full))
	}

	// Without a digest the footer keeps its original shape.
	plain, _, _, err := EncodeOversizedReviewToCache(nil, "rev-artifact-2", "witness-a", priv, full, DefaultReviewInlineMaxBytes)
	if err != nil {
		t.Fatalf("EncodeOversizedReviewToCache: %v", err)
	}
	if strings.Contains(plain, "artifact=") {
		t.Fatalf("footer without digest must not mention an artifact: %q", plain[max(0, len(plain)-200):])
	}

	// A malformed digest is rejected rather than written into a signed footer.
	if _, _, _, err := EncodeOversizedReviewWithArtifact(nil, "rev-artifact-3", "witness-a", priv, full, DefaultReviewInlineMaxBytes, "not-a-digest"); !errors.Is(err, ErrInvalidPacket) {
		t.Fatalf("malformed digest error = %v, want ErrInvalidPacket", err)
	}

	// A review that fits inline is returned untouched.
	short, shortPkts, _, err := EncodeOversizedReviewWithArtifact(nil, "rev-artifact-4", "witness-a", priv, "fits inline", DefaultReviewInlineMaxBytes, digest)
	if err != nil || short != "fits inline" || len(shortPkts) != 0 {
		t.Fatalf("short review = (%q, %d packets, %v), want untouched with no packets", short, len(shortPkts), err)
	}
}

// TestWitnessReviewOverflow_ArchivesFullAssessment drives an oversized witness_review
// frame through the federation bridge and asserts the stored inline review points at
// a durable archive of the complete text.
func TestWitnessReviewOverflow_ArchivesFullAssessment(t *testing.T) {
	selfNum := testPeerNum("revarc00", "a")
	peerNum := testPeerNum("revarc00", "b")
	const swarmID = "swm-review-archive"

	client, _, srv := startFakeHandset(t, selfNum, peerContacts("ver-peer", peerNum))
	mockBase := &mockFedSwarms{reviewCh: make(chan struct{}, 8)}
	swarms := &archivingReviewSwarms{reviewCapturingSwarms: newReviewCapturingSwarms(mockBase)}
	hostID, _ := mustID(t)
	fed := newTestFedBridge(t, client, swarms, FederationOptions{
		SelfNumber:     selfNum,
		DataDir:        t.TempDir(),
		DaemonIdentity: &hostID,
	})

	cID := mustRegMember(t, fed, swarmID, "ver-1", swarm.RoleVerifier, "ver-peer")
	peerID, _ := mustID(t)
	completeV2Hello(t, srv, fed, "answer", cID, peerID, peerNum, selfNum, nil)
	waitCircuitOnline(t, fed, peerNum, ComlinkProtoV2, true)

	full := makeExactUTF8Text(t, 9771)
	handleSayJSON(fed, cID, peerNum, remoteOpMessage{
		NectereOp:    OpWitnessReview,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-rev-archive-1",
		SwarmID:      swarmID,
		MemberName:   "ver-1",
		TaskName:     "task-archive",
		Generation:   1,
		Assessment:   full,
	})
	mustRecv(t, mockBase.reviewCh, 2*time.Second, "oversized witness review delivered")

	caps := swarms.snapshot()
	if len(caps) != 1 {
		t.Fatalf("captured %d reviews, want 1", len(caps))
	}
	summary := caps[0].assessment
	if len(summary) > DefaultReviewInlineMaxBytes {
		t.Fatalf("stored review is %d bytes, want <= %d", len(summary), DefaultReviewInlineMaxBytes)
	}
	digest := extractArtifactDigestFromReviewFooter(summary)
	if digest == "" {
		t.Fatalf("stored review footer has no artifact digest: %q", summary[max(0, len(summary)-240):])
	}
	swarms.archMu.Lock()
	archived, ok := swarms.archived[digest]
	archivedSwarms := append([]string(nil), swarms.swarmIDs...)
	swarms.archMu.Unlock()
	if !ok || archived != full {
		t.Fatalf("archive for digest %s holds %d bytes (found=%v), want the full %d-byte review", digest, len(archived), ok, len(full))
	}
	if len(archivedSwarms) != 1 || archivedSwarms[0] != swarmID {
		t.Fatalf("archive swarm IDs = %v, want [%s]", archivedSwarms, swarmID)
	}

	// The packet stream still reassembles; the archive is in addition to it.
	streamID, _ := extractStreamIDFromReviewFooter(t, summary)
	gotFull, found, err := fed.ReassembleCachedReview(swarmID, streamID)
	if err != nil || !found || gotFull != full {
		t.Fatalf("ReassembleCachedReview = (found=%v err=%v len=%d), want the full review", found, err, len(gotFull))
	}

	// An archive failure must not drop the review: it falls back to the stream-only footer.
	swarms.archMu.Lock()
	swarms.failWith = errors.New("artifact store unavailable")
	swarms.archMu.Unlock()
	handleSayJSON(fed, cID, peerNum, remoteOpMessage{
		NectereOp:    OpWitnessReview,
		ProtoVersion: ComlinkProtoV2,
		MsgID:        "msg-rev-archive-2",
		SwarmID:      swarmID,
		MemberName:   "ver-1",
		TaskName:     "task-archive-2",
		Generation:   1,
		Assessment:   full,
	})
	mustRecv(t, mockBase.reviewCh, 2*time.Second, "oversized witness review delivered despite archive failure")
	caps = swarms.snapshot()
	if len(caps) != 2 {
		t.Fatalf("captured %d reviews after archive failure, want 2", len(caps))
	}
	if d := extractArtifactDigestFromReviewFooter(caps[1].assessment); d != "" {
		t.Fatalf("review stored after archive failure names artifact %q, want none", d)
	}
	if !strings.Contains(caps[1].assessment, "[full review streamed:") {
		t.Fatalf("review stored after archive failure lost its stream footer")
	}
}
