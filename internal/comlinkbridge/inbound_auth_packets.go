package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"time"
	"weak"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/execauth"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	// TagRemoteOnly marks an inbound single-task Comlink cascade running without
	// an active remote RPC bridge or local swarm enrollment so host drivers skip
	// local member-scoped MCP authentication headers and tokens.
	TagRemoteOnly = "nectere-remote-only"

	// TagRemoteChildCoordinator tags an auto-booted remote child swarm coordinator.
	TagRemoteChildCoordinator = "comlink-remote-child-coordinator"

	// TagRemoteWorker tags an inbound Comlink single-task worker cascade.
	TagRemoteWorker = "comlink-remote-worker"

	// TagRemoteVerifier tags an inbound Comlink single-task verifier cascade.
	TagRemoteVerifier = "comlink-remote-verifier"

	// PacketKindREPLLog aliases PacketKindReplLog for callers using uppercase REPL casing.
	PacketKindREPLLog = PacketKindReplLog
)

// BuildRemoteChildCoordinatorTags returns canonical StartCascade tags for a
// remote Comlink child swarm coordinator. It always includes "swarm:<child>"
// and "member:coordinator" so Codex attaches signed member headers matching the
// locally initialized child swarm, adds "parent:<parent>" when provided, and
// never attaches TagRemoteOnly.
func BuildRemoteChildCoordinatorTags(childSwarmID, parentSwarmID string) []string {
	child := strings.TrimSpace(childSwarmID)
	parent := strings.TrimSpace(parentSwarmID)
	tags := []string{
		"nectere",
		TagRemoteChildCoordinator,
		"swarm:" + child,
	}
	if parent != "" {
		tags = append(tags, "parent:"+parent)
	}
	tags = append(tags, "member:"+swarm.RoleCoordinator)
	return tags
}

// BuildRemoteSingleTaskTags returns canonical StartCascade tags for an inbound
// Comlink single-task worker (isVerifier=false) or verifier (isVerifier=true).
// When hasRemoteRPCBridge is false, TagRemoteOnly ("nectere-remote-only") is
// attached so host drivers suppress local swarm/member MCP auth bindings.
func BuildRemoteSingleTaskTags(swarmID, memberName, taskName string, isVerifier, hasRemoteRPCBridge bool) []string {
	roleTag := TagRemoteWorker
	if isVerifier {
		roleTag = TagRemoteVerifier
	}
	tags := []string{
		"nectere",
		roleTag,
	}
	if s := strings.TrimSpace(swarmID); s != "" {
		tags = append(tags, "swarm:"+s)
	}
	if m := normalizeMember(memberName); m != "" {
		tags = append(tags, "member:"+m)
	}
	if t := strings.TrimSpace(taskName); t != "" {
		tags = append(tags, "task:"+t)
	}
	if !hasRemoteRPCBridge {
		tags = append(tags, TagRemoteOnly)
	}
	return tags
}

type remoteTaskAuth struct{ grant *swarm.FariTaskGrant }

func (h *InboundDaemonHandler) remoteTaskTags(ctx context.Context, op remoteOpMessage, review, fariEnabled bool) ([]string, *remoteTaskAuth) {
	// Never infer enrollment from a matching swarm ID on this machine.
	// Missing negotiation or an unavailable issuer preserves isolation.
	tags := BuildRemoteSingleTaskTags(op.SwarmID, op.MemberName, op.TaskName, review, false)
	if !fariEnabled || h == nil || h.swarms == nil {
		return tags, nil
	}
	grant, err := h.swarms.NewFariTaskGrant(ctx, op.SwarmID, normalizeMember(op.MemberName), op.fariDispatchID)
	if err != nil {
		return tags, nil
	}
	tags = BuildRemoteSingleTaskTags(op.SwarmID, op.MemberName, op.TaskName, review, true)
	return append(tags, "fari-task:"+grant.Scope()), &remoteTaskAuth{grant: grant}
}

func (a *remoteTaskAuth) bind(cascadeID string) {
	if a != nil {
		a.grant.Bind(cascadeID)
	}
}

func (a *remoteTaskAuth) close() {
	if a != nil {
		a.grant.Close()
	}
}

type execTokenByConvLookup interface {
	LookupExecTokenByConv(convID string) (string, bool)
}

type childCoordTokenKey struct {
	mgr    weak.Pointer[swarm.Manager]
	convID string
}

var childCoordExecTokens = struct {
	mu      sync.Mutex
	entries map[childCoordTokenKey]activeconv.ExecAuthEnvelope
}{
	entries: make(map[childCoordTokenKey]activeconv.ExecAuthEnvelope),
}

func getCachedChildCoordToken(swarms *swarm.Manager, convID string) (activeconv.ExecAuthEnvelope, bool) {
	key := childCoordTokenKey{mgr: weak.Make(swarms), convID: convID}
	childCoordExecTokens.mu.Lock()
	env, ok := childCoordExecTokens.entries[key]
	childCoordExecTokens.mu.Unlock()
	return env, ok
}

func deleteCachedChildCoordToken(swarms *swarm.Manager, convID string) {
	key := childCoordTokenKey{mgr: weak.Make(swarms), convID: convID}
	childCoordExecTokens.mu.Lock()
	delete(childCoordExecTokens.entries, key)
	childCoordExecTokens.mu.Unlock()
}

func storeCachedChildCoordToken(swarms *swarm.Manager, convID string, env activeconv.ExecAuthEnvelope) {
	key := childCoordTokenKey{mgr: weak.Make(swarms), convID: convID}
	now := time.Now().UTC()
	childCoordExecTokens.mu.Lock()
	for k, existing := range childCoordExecTokens.entries {
		if k.mgr.Value() == nil || (!existing.ExpiresAt.IsZero() && now.After(existing.ExpiresAt)) {
			delete(childCoordExecTokens.entries, k)
		}
	}
	childCoordExecTokens.entries[key] = env
	childCoordExecTokens.mu.Unlock()
}

func isValidChildCoordEnvelope(swarms *swarm.Manager, iss *execauth.Issuer, env activeconv.ExecAuthEnvelope, swarmID, convID string) bool {
	if swarms == nil || iss == nil {
		return false
	}
	tok := strings.TrimSpace(env.ExecToken)
	if !execauth.IsExecToken(tok) {
		return false
	}
	if err := activeconv.ValidateExecAuthEnvelope(env); err != nil {
		return false
	}
	claims, err := iss.Verify(tok)
	if err != nil {
		return false
	}
	if _, err := swarms.VerifyExecMemberBinding(claims); err != nil {
		return false
	}
	if claims.SwarmID != swarmID || claims.MemberName != swarm.RoleCoordinator {
		return false
	}
	return subtle.ConstantTimeCompare([]byte(claims.ConversationID), []byte(convID)) == 1
}

func isNonExecTransportRotateErr(err error) bool {
	if err == nil {
		return false
	}
	msg := err.Error()
	return strings.Contains(msg, "not a Style #3 executable member") ||
		strings.Contains(msg, "not an exec-auth eligible member")
}

// EnsureChildCoordinatorExecToken guarantees an active, member-bound NC-2
// execauth envelope for childSwarmID's coordinator so Cursor, Claude, and
// OpenCode drivers can authenticate MCP calls via ExecTokenResolver.
//
// If an active valid token is already cached for the coordinator's conversation
// ID it is reused idempotently. Otherwise it calls swarms.RotateExecToken first
// and, when the manager restricts rotation to TransportExec members, mints a
// verified coordinator-scoped token directly from swarms.ExecAuthIssuer and
// caches it for LookupChildCoordinatorExecToken / NewChildCoordinatorExecTokenResolver.
func EnsureChildCoordinatorExecToken(swarms *swarm.Manager, childSwarmID, coordConvID string, ttl time.Duration) (activeconv.ExecAuthEnvelope, error) {
	if swarms == nil {
		return activeconv.ExecAuthEnvelope{}, errors.New("comlinkbridge: swarm manager is required")
	}
	sid := strings.TrimSpace(childSwarmID)
	if sid == "" {
		return activeconv.ExecAuthEnvelope{}, errors.New("comlinkbridge: child swarm ID is required")
	}
	if ttl < 0 || (ttl > 0 && (ttl < time.Second || ttl > execauth.MaxTTL)) {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("%w: ttl %s must be 0 or between 1s and %s", execauth.ErrInvalidClaims, ttl, execauth.MaxTTL)
	}
	effectiveTTL := ttl
	if effectiveTTL == 0 {
		effectiveTTL = execauth.DefaultTTL
	}

	snap, ok := swarms.GetSwarmReadOnly(sid)
	if !ok || snap == nil {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("comlinkbridge: child swarm %q not found", sid)
	}
	if snap.Status != swarm.SwarmStatusActive {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("comlinkbridge: child swarm %q is not active (%s)", sid, snap.Status)
	}
	coord := snap.Members[swarm.RoleCoordinator]
	if coord == nil || coord.State == swarm.MemberStateKilled {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("comlinkbridge: coordinator is not active in child swarm %q", sid)
	}
	if coord.Transport == swarm.TransportComlink {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("comlinkbridge: refusing local exec token for remote proxy coordinator in %q", sid)
	}
	memberConv := strings.TrimSpace(coord.ConversationID)
	if memberConv == "" {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("comlinkbridge: coordinator in child swarm %q has empty conversation ID", sid)
	}
	if wantConv := strings.TrimSpace(coordConvID); wantConv != "" &&
		subtle.ConstantTimeCompare([]byte(wantConv), []byte(memberConv)) != 1 {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("%w: coordinator conversation ID mismatch for child swarm %q", execauth.ErrScopeMismatch, sid)
	}
	if strings.TrimSpace(coord.PublicID) == "" {
		return activeconv.ExecAuthEnvelope{}, fmt.Errorf("comlinkbridge: coordinator in child swarm %q has empty public ID", sid)
	}

	iss := swarms.ExecAuthIssuer()
	if iss == nil {
		return activeconv.ExecAuthEnvelope{}, execauth.ErrMissingKey
	}

	if existing, found := swarms.ExecAuthEnvelope(sid, swarm.RoleCoordinator); found &&
		isValidChildCoordEnvelope(swarms, iss, existing, sid, memberConv) {
		storeCachedChildCoordToken(swarms, memberConv, existing)
		return existing, nil
	}
	if cached, found := getCachedChildCoordToken(swarms, memberConv); found {
		if isValidChildCoordEnvelope(swarms, iss, cached, sid, memberConv) {
			return cached, nil
		}
		deleteCachedChildCoordToken(swarms, memberConv)
	}

	env, err := swarms.RotateExecToken(sid, swarm.RoleCoordinator, effectiveTTL)
	if err == nil {
		if !isValidChildCoordEnvelope(swarms, iss, env, sid, memberConv) {
			return activeconv.ExecAuthEnvelope{}, fmt.Errorf("%w: rotated coordinator exec token failed binding verification", execauth.ErrScopeMismatch)
		}
		storeCachedChildCoordToken(swarms, memberConv, env)
		return env, nil
	}
	if !isNonExecTransportRotateErr(err) {
		return activeconv.ExecAuthEnvelope{}, err
	}

	tok, claims, mintErr := iss.Mint(execauth.MintRequest{
		SwarmID:        sid,
		MemberName:     swarm.RoleCoordinator,
		Role:           coord.Role,
		PublicID:       coord.PublicID,
		ConversationID: memberConv,
		TTL:            effectiveTTL,
		Generation:     coord.ExecTokenGeneration,
	})
	if mintErr != nil {
		return activeconv.ExecAuthEnvelope{}, mintErr
	}
	wsRoot := ""
	if coord.Worktree != nil && coord.Worktree.Path != "" {
		wsRoot = coord.Worktree.Path
	} else if len(snap.WorkspaceURIs) > 0 {
		wsRoot = strings.TrimPrefix(snap.WorkspaceURIs[0], "file://")
	}
	exp := time.Unix(claims.ExpiresAt, 0).UTC()
	env = activeconv.ExecAuthEnvelope{
		Version:        activeconv.ExecAuthEnvelopeVersion,
		SidecarURL:     swarms.SidecarURL(),
		ExecToken:      tok,
		SwarmID:        sid,
		MemberName:     swarm.RoleCoordinator,
		Role:           coord.Role,
		PublicID:       coord.PublicID,
		ConversationID: memberConv,
		WorkspaceRoot:  strings.TrimSpace(wsRoot),
		ExpiresAt:      exp,
	}.Normalize()
	if vErr := activeconv.ValidateExecAuthEnvelope(env); vErr != nil {
		iss.RevokeToken(claims.TokenID, exp)
		return activeconv.ExecAuthEnvelope{}, vErr
	}
	if _, bErr := swarms.VerifyExecMemberBinding(claims); bErr != nil {
		iss.RevokeToken(claims.TokenID, exp)
		return activeconv.ExecAuthEnvelope{}, bErr
	}

	// Preserve an already-cached concurrent winner and revoke the duplicate token ID.
	key := childCoordTokenKey{mgr: weak.Make(swarms), convID: memberConv}
	var winner activeconv.ExecAuthEnvelope
	var hadWinner bool
	childCoordExecTokens.mu.Lock()
	if prev, ok := childCoordExecTokens.entries[key]; ok {
		winner = prev
		hadWinner = true
	} else {
		now := time.Now().UTC()
		for k, existing := range childCoordExecTokens.entries {
			if k.mgr.Value() == nil || (!existing.ExpiresAt.IsZero() && now.After(existing.ExpiresAt)) {
				delete(childCoordExecTokens.entries, k)
			}
		}
		childCoordExecTokens.entries[key] = env
	}
	childCoordExecTokens.mu.Unlock()

	if hadWinner {
		if isValidChildCoordEnvelope(swarms, iss, winner, sid, memberConv) {
			iss.RevokeToken(claims.TokenID, exp)
			return winner, nil
		}
		storeCachedChildCoordToken(swarms, memberConv, env)
	}
	return env, nil
}

// LookupChildCoordinatorExecToken returns the active, verified exec token bound
// to convID for swarms, checking swarms.LookupExecTokenByConv when implemented
// and falling back to tokens recorded by EnsureChildCoordinatorExecToken.
func LookupChildCoordinatorExecToken(swarms *swarm.Manager, convID string) (string, bool) {
	if swarms == nil {
		return "", false
	}
	cid := strings.TrimSpace(convID)
	if cid == "" {
		return "", false
	}
	iss := swarms.ExecAuthIssuer()
	if iss == nil {
		return "", false
	}
	if lookup, ok := any(swarms).(execTokenByConvLookup); ok {
		if tok, found := lookup.LookupExecTokenByConv(cid); found {
			tok = strings.TrimSpace(tok)
			if claims, err := iss.Verify(tok); err == nil {
				if _, bErr := swarms.VerifyExecMemberBinding(claims); bErr == nil &&
					subtle.ConstantTimeCompare([]byte(claims.ConversationID), []byte(cid)) == 1 {
					return tok, true
				}
			}
		}
	}
	cached, found := getCachedChildCoordToken(swarms, cid)
	if !found {
		return "", false
	}
	if latest, ok := swarms.ExecAuthEnvelope(cached.SwarmID, swarm.RoleCoordinator); ok &&
		strings.TrimSpace(latest.ConversationID) == cid &&
		isValidChildCoordEnvelope(swarms, iss, latest, cached.SwarmID, cid) {
		if latest.ExecToken != cached.ExecToken {
			storeCachedChildCoordToken(swarms, cid, latest)
		}
		return latest.ExecToken, true
	}
	if isValidChildCoordEnvelope(swarms, iss, cached, cached.SwarmID, cid) {
		return cached.ExecToken, true
	}
	deleteCachedChildCoordToken(swarms, cid)
	return "", false
}

// NewChildCoordinatorExecTokenResolver returns a harness.Config.ExecTokenResolver
// closure suitable for Cursor, Claude, and OpenCode drivers. It prefers a
// non-empty token from base (when provided) and otherwise resolves the verified
// child coordinator token via LookupChildCoordinatorExecToken.
func NewChildCoordinatorExecTokenResolver(swarms *swarm.Manager, base func(convID string) string) func(convID string) string {
	return func(convID string) string {
		cid := strings.TrimSpace(convID)
		if cid == "" {
			return ""
		}
		if base != nil {
			if tok := strings.TrimSpace(base(cid)); tok != "" {
				return tok
			}
		}
		tok, _ := LookupChildCoordinatorExecToken(swarms, cid)
		return tok
	}
}

// IsRemoteArtifactPacketKind reports whether kind is permitted for verified
// remote Comlink artifact handoff (work, review, bundle, or repl_log).
func IsRemoteArtifactPacketKind(kind PacketKind) bool {
	res, err := DecideRemoteArtifactPacketKind(DecideRemoteArtifactPacketKindInput{
		Kind: fariExactASCII(string(kind)),
	})
	return err == nil && res == "yes"
}

// RemoteArtifactPacketRef describes a published, Ed25519-signed, Merkle-sealed
// packet stream for fail-closed handoff across Comlink peers.
type RemoteArtifactPacketRef struct {
	SwarmID      string     `json:"swarm_id,omitempty"`
	TaskID       string     `json:"task_id,omitempty"`
	Generation   uint64     `json:"generation,omitempty"`
	Kind         PacketKind `json:"kind"`
	StreamID     string     `json:"stream_id"`
	MerkleRoot   string     `json:"merkle_root"`
	TotalSHA256  string     `json:"total_sha256"`
	TotalBytes   uint64     `json:"total_bytes"`
	TotalPackets uint64     `json:"total_packets"`
	ChainTipHash string     `json:"chain_tip_hash"`
	SealDigest   string     `json:"seal_digest"`
	AuthorID     string     `json:"author_id"`
	AuthorPubHex string     `json:"author_pub_hex"`
	FinalSummary string     `json:"final_summary,omitempty"`
}

// PublishRemoteArtifactPacketRequest configures PublishRemoteArtifactPacket.
type PublishRemoteArtifactPacketRequest struct {
	Fetcher           PacketMeshFetcher
	SwarmID           string
	TaskID            string
	Generation        uint64
	Kind              PacketKind
	StreamID          string
	MTU               int
	FinalSummary      string
	AuthorID          string
	AuthorPriv        ed25519.PrivateKey
	AuthorPub         ed25519.PublicKey
	Payload           []byte
	MaxBytes          int64
	Peers             []string
	LocalOnly         bool
	ReplicationFactor int
}

// FetchVerifiedRemoteArtifactPacketRequest configures FetchVerifiedRemoteArtifactPacket.
type FetchVerifiedRemoteArtifactPacketRequest struct {
	Fetcher           PacketMeshFetcher
	Ref               RemoteArtifactPacketRef
	ExpectedAuthorPub ed25519.PublicKey
	MaxBytes          int64
}

// VerifiedRemoteArtifactPacket contains the authenticated payload bytes and
// verified stream seal returned by FetchVerifiedRemoteArtifactPacket.
type VerifiedRemoteArtifactPacket struct {
	Ref     RemoteArtifactPacketRef `json:"ref"`
	Payload []byte                  `json:"payload"`
	Seal    PacketStreamSeal        `json:"seal"`
}

func deriveRemoteArtifactStreamID(kind PacketKind, swarmID, taskID string, generation uint64, payloadSHA256 string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%s\x00%d\x00%s", kind, swarmID, taskID, generation, payloadSHA256)
	sum := h.Sum(nil)
	return fmt.Sprintf("pkt-%s-%s-%s-g%d-%s",
		sanitizePacketMeshStreamPart(string(kind), "art", 8),
		sanitizePacketMeshStreamPart(swarmID, "swarm", 12),
		sanitizePacketMeshStreamPart(taskID, "task", 16),
		generation,
		hex.EncodeToString(sum[:8]),
	)
}

// PublishRemoteArtifactPacket signs, packetizes, publishes, and seal-verifies a
// PacketKindWork, PacketKindReview, PacketKindBundle, or PacketKindReplLog
// payload over PacketMeshFetcher, returning its commitment descriptor.
func PublishRemoteArtifactPacket(ctx context.Context, req PublishRemoteArtifactPacketRequest) (RemoteArtifactPacketRef, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return RemoteArtifactPacketRef{}, err
	}
	if req.Fetcher == nil {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: PacketMeshFetcher is required", ErrInvalidPacket)
	}
	if !IsRemoteArtifactPacketKind(req.Kind) {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: unsupported remote artifact packet kind %q", ErrInvalidPacket, req.Kind)
	}
	swarmID := strings.TrimSpace(req.SwarmID)
	taskID := strings.TrimSpace(req.TaskID)
	if !validPacketToken(swarmID, true) || !validPacketToken(taskID, true) {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: invalid swarm_id or task_id", ErrInvalidPacket)
	}
	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}
	if int64(len(req.Payload)) > maxBytes {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: payload %d bytes exceeds limit %d", ErrPacketTooLarge, len(req.Payload), maxBytes)
	}
	if len(req.AuthorPriv) != ed25519.PrivateKeySize {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: valid Ed25519 author private key is required", ErrPacketSignature)
	}
	pub, ok := req.AuthorPriv.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(pub) != nil {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: derive author public key", ErrPacketSignature)
	}
	if len(req.AuthorPub) > 0 && !bytes.Equal(req.AuthorPub, pub) {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: AuthorPub does not match AuthorPriv", ErrPacketUntrusted)
	}

	sum := sha256.Sum256(req.Payload)
	payloadSHA := hex.EncodeToString(sum[:])

	authorID := strings.TrimSpace(req.AuthorID)
	if authorID == "" {
		authorID = PacketAuthorID(pub)
	}
	streamID := strings.TrimSpace(req.StreamID)
	if streamID == "" {
		streamID = deriveRemoteArtifactStreamID(req.Kind, swarmID, taskID, req.Generation, payloadSHA)
	}
	if !validPacketToken(streamID, false) {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: invalid stream_id %q", ErrInvalidPacket, streamID)
	}

	pubRes, err := req.Fetcher.PublishStream(ctx, PublishStreamRequest{
		StreamID:          streamID,
		SwarmID:           swarmID,
		TaskID:            taskID,
		Generation:        req.Generation,
		Kind:              req.Kind,
		MTU:               req.MTU,
		FinalSummary:      req.FinalSummary,
		AuthorID:          authorID,
		AuthorPriv:        req.AuthorPriv,
		Payload:           req.Payload,
		Peers:             req.Peers,
		LocalOnly:         req.LocalOnly,
		ReplicationFactor: req.ReplicationFactor,
	})
	if err != nil {
		return RemoteArtifactPacketRef{}, err
	}

	seal := pubRes.Seal.Clone()
	if err := VerifyPacketStreamSeal(seal, pub); err != nil {
		return RemoteArtifactPacketRef{}, err
	}
	if seal.Kind != req.Kind || seal.StreamID != streamID || seal.SwarmID != swarmID ||
		seal.TaskID != taskID || seal.Generation != req.Generation {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: published seal metadata mismatch", ErrPacketSeal)
	}
	if seal.AuthorID != authorID {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: published seal author_id %q != %q", ErrPacketSignature, seal.AuthorID, authorID)
	}
	if seal.TotalBytes != uint64(len(req.Payload)) {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: published seal total_bytes %d != %d", ErrPacketDigest, seal.TotalBytes, len(req.Payload))
	}
	if pubRes.TotalPackets > 0 && pubRes.TotalPackets != seal.TotalPackets {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: published total_packets %d != seal %d", ErrPacketSeal, pubRes.TotalPackets, seal.TotalPackets)
	}
	if subtle.ConstantTimeCompare([]byte(strings.ToLower(seal.TotalSHA256)), []byte(payloadSHA)) != 1 {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: published seal sha256 %s != payload sha256 %s", ErrPacketDigest, seal.TotalSHA256, payloadSHA)
	}
	merkleRoot := strings.ToLower(seal.MerkleRoot)
	if !isValidSHA256Hex(merkleRoot) {
		return RemoteArtifactPacketRef{}, fmt.Errorf("%w: published seal invalid merkle_root %q", ErrPacketMerkleProof, seal.MerkleRoot)
	}

	return RemoteArtifactPacketRef{
		SwarmID:      seal.SwarmID,
		TaskID:       seal.TaskID,
		Generation:   seal.Generation,
		Kind:         seal.Kind,
		StreamID:     seal.StreamID,
		MerkleRoot:   merkleRoot,
		TotalSHA256:  payloadSHA,
		TotalBytes:   seal.TotalBytes,
		TotalPackets: seal.TotalPackets,
		ChainTipHash: strings.ToLower(seal.ChainTipHash),
		SealDigest:   strings.ToLower(seal.SealedRootDigest),
		AuthorID:     seal.AuthorID,
		AuthorPubHex: hex.EncodeToString(pub),
		FinalSummary: seal.FinalSummary,
	}, nil
}

// FetchVerifiedRemoteArtifactPacket fetches a remote artifact packet stream via
// PacketMeshFetcher and fails closed unless the Ed25519 seal signature, stream
// metadata, Merkle root (and full packet chain / inclusion proofs when packets
// are returned), byte ceiling, and exact payload SHA-256 all match req.Ref.
func FetchVerifiedRemoteArtifactPacket(ctx context.Context, req FetchVerifiedRemoteArtifactPacketRequest) (VerifiedRemoteArtifactPacket, error) {
	if ctx == nil {
		ctx = context.Background()
	}
	if err := ctx.Err(); err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	if req.Fetcher == nil {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: PacketMeshFetcher is required", ErrInvalidPacket)
	}
	ref := req.Ref
	if !IsRemoteArtifactPacketKind(ref.Kind) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: unsupported remote artifact packet kind %q", ErrInvalidPacket, ref.Kind)
	}
	streamID := strings.TrimSpace(ref.StreamID)
	swarmID := strings.TrimSpace(ref.SwarmID)
	taskID := strings.TrimSpace(ref.TaskID)
	if !validPacketToken(streamID, false) || !validPacketToken(swarmID, true) || !validPacketToken(taskID, true) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: invalid stream_id, swarm_id, or task_id", ErrInvalidPacket)
	}
	expectedRoot := strings.ToLower(strings.TrimSpace(ref.MerkleRoot))
	if !isValidSHA256Hex(expectedRoot) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: valid merkle_root is required", ErrPacketMerkleProof)
	}
	expectedSHA := strings.ToLower(strings.TrimSpace(ref.TotalSHA256))
	if !isValidSHA256Hex(expectedSHA) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: valid total_sha256 is required", ErrPacketDigest)
	}
	expectedTip := strings.ToLower(strings.TrimSpace(ref.ChainTipHash))
	if expectedTip != "" && !isValidSHA256Hex(expectedTip) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: invalid chain_tip_hash %q", ErrPacketChain, ref.ChainTipHash)
	}
	expectedSealDigest := strings.ToLower(strings.TrimSpace(ref.SealDigest))
	if expectedSealDigest != "" && !isValidSHA256Hex(expectedSealDigest) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: invalid seal_digest %q", ErrPacketSeal, ref.SealDigest)
	}
	expectedPub, err := resolvePacketAuthorPubKey(ref.AuthorPubHex, req.ExpectedAuthorPub)
	if err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	maxBytes := req.MaxBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}
	if ref.TotalBytes > uint64(maxBytes) {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: expected payload %d bytes exceeds limit %d", ErrPacketTooLarge, ref.TotalBytes, maxBytes)
	}

	res, err := req.Fetcher.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           swarmID,
		StreamID:          streamID,
		ExpectedAuthorPub: expectedPub,
		ExpectedRoot:      expectedRoot,
		ExpectedTotal:     ref.TotalPackets,
		WaitForSeal:       true,
	})
	if err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	if !res.Verified || res.Seal == nil {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: fetched packet stream %q is not cryptographically verified", ErrPacketSeal, streamID)
	}
	seal := res.Seal.Clone()
	if err := VerifyPacketStreamSeal(seal, expectedPub); err != nil {
		return VerifiedRemoteArtifactPacket{}, err
	}
	if seal.Kind != ref.Kind {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: expected packet kind %q, got %q", ErrPacketSeal, ref.Kind, seal.Kind)
	}
	if seal.StreamID != streamID || seal.SwarmID != swarmID || seal.TaskID != taskID || seal.Generation != ref.Generation {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: fetched seal metadata mismatch for stream %q", ErrPacketSeal, streamID)
	}
	if wantAuthor := strings.TrimSpace(ref.AuthorID); wantAuthor != "" && seal.AuthorID != wantAuthor {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: seal author_id %q != expected %q", ErrPacketSignature, seal.AuthorID, wantAuthor)
	}
	if ref.TotalPackets > 0 && seal.TotalPackets != ref.TotalPackets {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: total_packets %d != expected %d", ErrPacketSeal, seal.TotalPackets, ref.TotalPackets)
	}
	if subtle.ConstantTimeCompare([]byte(strings.ToLower(seal.MerkleRoot)), []byte(expectedRoot)) != 1 {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: seal merkle_root %s != expected %s", ErrPacketMerkleProof, seal.MerkleRoot, expectedRoot)
	}
	if expectedTip != "" && subtle.ConstantTimeCompare([]byte(strings.ToLower(seal.ChainTipHash)), []byte(expectedTip)) != 1 {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: seal chain_tip_hash %s != expected %s", ErrPacketChain, seal.ChainTipHash, expectedTip)
	}
	if expectedSealDigest != "" && subtle.ConstantTimeCompare([]byte(strings.ToLower(seal.SealedRootDigest)), []byte(expectedSealDigest)) != 1 {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: seal_digest %s != expected %s", ErrPacketSeal, seal.SealedRootDigest, expectedSealDigest)
	}
	if seal.TotalBytes != ref.TotalBytes {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: seal total_bytes %d != expected %d", ErrPacketDigest, seal.TotalBytes, ref.TotalBytes)
	}
	if seal.TotalBytes > uint64(maxBytes) || int64(len(res.Payload)) > maxBytes {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: payload %d bytes exceeds limit %d", ErrPacketTooLarge, len(res.Payload), maxBytes)
	}
	if uint64(len(res.Payload)) != seal.TotalBytes {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: payload length %d != seal total_bytes %d", ErrPacketDigest, len(res.Payload), seal.TotalBytes)
	}
	if subtle.ConstantTimeCompare([]byte(strings.ToLower(seal.TotalSHA256)), []byte(expectedSHA)) != 1 {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: seal total_sha256 %s != expected %s", ErrPacketDigest, seal.TotalSHA256, expectedSHA)
	}
	if res.TotalSHA256 != "" && subtle.ConstantTimeCompare([]byte(strings.ToLower(res.TotalSHA256)), []byte(expectedSHA)) != 1 {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: result total_sha256 %s != expected %s", ErrPacketDigest, res.TotalSHA256, expectedSHA)
	}
	if len(res.Packets) > 0 {
		if err := VerifyPacketStreamComplete(res.Manifest, res.Packets, seal, expectedPub); err != nil {
			return VerifiedRemoteArtifactPacket{}, err
		}
		for i := range res.Packets {
			if res.Packets[i].MerkleProof != nil {
				if err := VerifySignedPacketMerkleProof(res.Packets[i], seal.MerkleRoot, seal.TotalPackets); err != nil {
					return VerifiedRemoteArtifactPacket{}, err
				}
			}
		}
	} else if res.Manifest != nil {
		if err := verifyManifestMatchesSeal(*res.Manifest, seal, expectedPub); err != nil {
			return VerifiedRemoteArtifactPacket{}, err
		}
	}

	payload := slices.Clone(res.Payload)
	sum := sha256.Sum256(payload)
	actualSHA := hex.EncodeToString(sum[:])
	if subtle.ConstantTimeCompare([]byte(actualSHA), []byte(expectedSHA)) != 1 {
		return VerifiedRemoteArtifactPacket{}, fmt.Errorf("%w: payload sha256 %s != expected %s", ErrPacketDigest, actualSHA, expectedSHA)
	}

	return VerifiedRemoteArtifactPacket{
		Ref: RemoteArtifactPacketRef{
			SwarmID:      seal.SwarmID,
			TaskID:       seal.TaskID,
			Generation:   seal.Generation,
			Kind:         seal.Kind,
			StreamID:     seal.StreamID,
			MerkleRoot:   strings.ToLower(seal.MerkleRoot),
			TotalSHA256:  actualSHA,
			TotalBytes:   seal.TotalBytes,
			TotalPackets: seal.TotalPackets,
			ChainTipHash: strings.ToLower(seal.ChainTipHash),
			SealDigest:   strings.ToLower(seal.SealedRootDigest),
			AuthorID:     seal.AuthorID,
			AuthorPubHex: hex.EncodeToString(expectedPub),
			FinalSummary: seal.FinalSummary,
		},
		Payload: payload,
		Seal:    seal,
	}, nil
}

func verifyManifestMatchesSeal(manifest PacketManifest, seal PacketStreamSeal, expectedAuthorPub ed25519.PublicKey) error {
	if err := VerifyPacketManifest(manifest, expectedAuthorPub); err != nil {
		return err
	}
	if manifest.StreamID != seal.StreamID || manifest.SwarmID != seal.SwarmID ||
		manifest.TaskID != seal.TaskID || manifest.Generation != seal.Generation ||
		manifest.Kind != seal.Kind {
		return fmt.Errorf("%w: manifest/seal metadata mismatch", ErrPacketManifest)
	}
	if manifest.TotalPackets > 0 && manifest.TotalPackets != seal.TotalPackets {
		return fmt.Errorf("%w: manifest total_packets %d != seal %d", ErrPacketManifest, manifest.TotalPackets, seal.TotalPackets)
	}
	if manifest.TotalBytes > 0 && manifest.TotalBytes != seal.TotalBytes {
		return fmt.Errorf("%w: manifest total_bytes %d != seal %d", ErrPacketManifest, manifest.TotalBytes, seal.TotalBytes)
	}
	if manifest.TotalSHA256 != "" && subtle.ConstantTimeCompare([]byte(strings.ToLower(manifest.TotalSHA256)), []byte(strings.ToLower(seal.TotalSHA256))) != 1 {
		return fmt.Errorf("%w: manifest total_sha256 mismatch", ErrPacketManifest)
	}
	if manifest.MerkleRoot != "" && subtle.ConstantTimeCompare([]byte(strings.ToLower(manifest.MerkleRoot)), []byte(strings.ToLower(seal.MerkleRoot))) != 1 {
		return fmt.Errorf("%w: manifest merkle_root mismatch", ErrPacketManifest)
	}
	return nil
}
