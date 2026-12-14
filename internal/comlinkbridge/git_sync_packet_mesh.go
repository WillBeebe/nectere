package comlinkbridge

import (
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"time"
)

func derivePacketMeshBundleStreamID(swarmID, taskName string, generation int, direction, commitSHA, bundleSHA256 string) string {
	h := sha256.New()
	_, _ = fmt.Fprintf(h, "%s\x00%s\x00%d\x00%s\x00%s\x00%s", swarmID, taskName, generation, direction, commitSHA, bundleSHA256)
	sum := h.Sum(nil)
	return fmt.Sprintf("csbundle-%s-%s-g%d-%s",
		sanitizePacketMeshStreamPart(swarmID, "swarm", 12),
		sanitizePacketMeshStreamPart(taskName, "task", 16),
		generation,
		hex.EncodeToString(sum[:8]),
	)
}

func sanitizePacketMeshStreamPart(s, fallback string, maxLen int) string {
	var b strings.Builder
	for i := 0; i < len(s) && b.Len() < maxLen; i++ {
		ch := s[i]
		if (ch >= 'a' && ch <= 'z') || (ch >= 'A' && ch <= 'Z') || (ch >= '0' && ch <= '9') || ch == '.' || ch == '_' || ch == '-' {
			b.WriteByte(ch)
		} else {
			b.WriteByte('-')
		}
	}
	out := strings.Trim(b.String(), "-")
	if out == "" {
		return fallback
	}
	return out
}

func resolvePacketAuthorPubKey(specHex string, override ed25519.PublicKey) (ed25519.PublicKey, error) {
	if len(override) > 0 {
		if err := validateEd25519PublicKey(override); err != nil {
			return nil, fmt.Errorf("%w: invalid expected author public key: %v", ErrPacketUntrusted, err)
		}
	}
	trimmedHex := strings.ToLower(strings.TrimSpace(specHex))
	var specPub ed25519.PublicKey
	if trimmedHex != "" {
		raw, err := hex.DecodeString(trimmedHex)
		if err != nil {
			return nil, fmt.Errorf("%w: malformed packet_author_pub_hex: %v", ErrPacketUntrusted, err)
		}
		if err := validateEd25519PublicKey(ed25519.PublicKey(raw)); err != nil {
			return nil, fmt.Errorf("%w: invalid packet_author_pub_hex: %v", ErrPacketUntrusted, err)
		}
		specPub = ed25519.PublicKey(raw)
	}
	if len(override) > 0 && len(specPub) > 0 && !bytes.Equal(override, specPub) {
		return nil, fmt.Errorf("%w: expected author public key does not match CodeSyncSpec packet_author_pub_hex", ErrPacketUntrusted)
	}
	if len(override) > 0 {
		return append(ed25519.PublicKey(nil), override...), nil
	}
	if len(specPub) > 0 {
		return specPub, nil
	}
	return nil, fmt.Errorf("%w: packet_author_pub_hex or ExpectedAuthorPub is required", ErrPacketUntrusted)
}

func resolveExpectedBundleSHA256(specHex, overrideHex string) (string, error) {
	specNorm := strings.ToLower(strings.TrimSpace(specHex))
	overrideNorm := strings.ToLower(strings.TrimSpace(overrideHex))
	if specNorm != "" && !isValidSHA256Hex(specNorm) {
		return "", fmt.Errorf("%w: invalid bundle_sha256 %q", ErrInvalidGitSpec, specHex)
	}
	if overrideNorm != "" && !isValidSHA256Hex(overrideNorm) {
		return "", fmt.Errorf("%w: invalid expected bundle_sha256 %q", ErrInvalidGitSpec, overrideHex)
	}
	if specNorm != "" && overrideNorm != "" && specNorm != overrideNorm {
		return "", fmt.Errorf("%w: expected bundle sha256 %s != spec %s", ErrTransferChecksumMismatch, overrideNorm, specNorm)
	}
	if overrideNorm != "" {
		return overrideNorm, nil
	}
	if specNorm != "" {
		return specNorm, nil
	}
	return "", fmt.Errorf("%w: bundle_sha256 is required for packet_mesh code sync", ErrInvalidGitSpec)
}

func verifyPreFetchedPacketMeshBundle(spec CodeSyncSpec, bundleBytes []byte, overrideBundleSHA string, overrideAuthorPub ed25519.PublicKey, maxBytes int64) ([]byte, error) {
	if len(bundleBytes) == 0 {
		return nil, fmt.Errorf("%w: empty packet_mesh git bundle payload", ErrInvalidGitSpec)
	}
	if int64(len(bundleBytes)) > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, len(bundleBytes), maxBytes)
	}
	if root := strings.ToLower(strings.TrimSpace(spec.PacketMerkleRoot)); root != "" && !isValidSHA256Hex(root) {
		return nil, fmt.Errorf("%w: invalid packet_merkle_root %q", ErrInvalidGitSpec, spec.PacketMerkleRoot)
	}
	if strings.TrimSpace(spec.PacketAuthorPubHex) != "" || len(overrideAuthorPub) > 0 {
		if _, err := resolvePacketAuthorPubKey(spec.PacketAuthorPubHex, overrideAuthorPub); err != nil {
			return nil, err
		}
	}
	expectedSHA, err := resolveExpectedBundleSHA256(spec.BundleSHA256, overrideBundleSHA)
	if err != nil {
		return nil, err
	}
	sum := sha256.Sum256(bundleBytes)
	actualSHA := hex.EncodeToString(sum[:])
	if actualSHA != expectedSHA {
		return nil, fmt.Errorf("%w: bundle sha256 %s != expected %s", ErrTransferChecksumMismatch, actualSHA, expectedSHA)
	}
	return bundleBytes, nil
}

// PublishBundleToPacketMesh publishes a prepared CodeSync git bundle over a
// PacketMeshFetcher as PacketKindBundle and stamps PacketStreamID,
// PacketMerkleRoot, PacketTotalPackets, PacketAuthorPubHex, and BundleSHA256
// onto the returned CodeSyncSpec.
func PublishBundleToPacketMesh(ctx context.Context, req PublishBundleToPacketMeshRequest) (CodeSyncSpec, error) {
	if req.Prepared == nil {
		return CodeSyncSpec{}, fmt.Errorf("%w: prepared code sync is required", ErrInvalidGitSpec)
	}
	spec := req.Prepared.Spec
	if err := ValidateGitSHA(spec.CommitSHA); err != nil {
		return CodeSyncSpec{}, err
	}
	if spec.BaseSHA != "" {
		if err := ValidateGitSHA(spec.BaseSHA); err != nil {
			return CodeSyncSpec{}, err
		}
	}
	spec.Mode = CodeSyncModePacketMesh
	spec.TransferID = ""

	if len(req.Prepared.BundleBytes) == 0 {
		return spec, nil
	}
	if req.Fetcher == nil {
		return CodeSyncSpec{}, fmt.Errorf("%w: PacketMeshFetcher is required", ErrInvalidGitSpec)
	}
	if len(req.AuthorPriv) != ed25519.PrivateKeySize {
		return CodeSyncSpec{}, fmt.Errorf("%w: valid Ed25519 author private key is required", ErrInvalidGitSpec)
	}
	pub, ok := req.AuthorPriv.Public().(ed25519.PublicKey)
	if !ok || validateEd25519PublicKey(pub) != nil {
		return CodeSyncSpec{}, fmt.Errorf("%w: derive author public key", ErrInvalidGitSpec)
	}
	if len(req.AuthorPub) > 0 && !bytes.Equal(req.AuthorPub, pub) {
		return CodeSyncSpec{}, fmt.Errorf("%w: AuthorPub does not match AuthorPriv", ErrPacketUntrusted)
	}

	bundleSum := sha256.Sum256(req.Prepared.BundleBytes)
	bundleHex := hex.EncodeToString(bundleSum[:])
	if specHex := strings.ToLower(strings.TrimSpace(spec.BundleSHA256)); specHex != "" {
		if !isValidSHA256Hex(specHex) {
			return CodeSyncSpec{}, fmt.Errorf("%w: invalid bundle_sha256 %q", ErrInvalidGitSpec, spec.BundleSHA256)
		}
		if specHex != bundleHex {
			return CodeSyncSpec{}, fmt.Errorf("%w: bundle sha256 %s != prepared %s", ErrTransferChecksumMismatch, bundleHex, specHex)
		}
	}
	spec.BundleSHA256 = bundleHex

	authorID := strings.TrimSpace(req.AuthorID)
	if authorID == "" {
		authorID = PacketAuthorID(pub)
	}
	streamID := strings.TrimSpace(req.StreamID)
	if streamID == "" {
		direction := strings.TrimSpace(req.Direction)
		if direction == "" {
			direction = CodeSyncDirectionIn
		}
		streamID = derivePacketMeshBundleStreamID(req.SwarmID, req.TaskName, req.Generation, direction, spec.CommitSHA, bundleHex)
	}
	if !validPacketToken(streamID, false) {
		return CodeSyncSpec{}, fmt.Errorf("%w: invalid packet_stream_id %q", ErrInvalidGitSpec, streamID)
	}

	var gen uint64
	if req.Generation > 0 {
		gen = uint64(req.Generation)
	}
	pubRes, err := req.Fetcher.PublishStream(ctx, PublishStreamRequest{
		StreamID:          streamID,
		SwarmID:           req.SwarmID,
		TaskID:            req.TaskName,
		Generation:        gen,
		Kind:              PacketKindBundle,
		MTU:               req.MTU,
		AuthorID:          authorID,
		AuthorPriv:        req.AuthorPriv,
		Payload:           req.Prepared.BundleBytes,
		Peers:             req.Peers,
		LocalOnly:         req.LocalOnly,
		ReplicationFactor: req.ReplicationFactor,
	})
	if err != nil {
		return CodeSyncSpec{}, err
	}
	if !isValidSHA256Hex(strings.ToLower(pubRes.Seal.MerkleRoot)) {
		return CodeSyncSpec{}, fmt.Errorf("%w: publish returned invalid merkle root %q", ErrPacketMerkleProof, pubRes.Seal.MerkleRoot)
	}
	if !strings.EqualFold(pubRes.Seal.TotalSHA256, bundleHex) {
		return CodeSyncSpec{}, fmt.Errorf("%w: published seal sha256 %s != bundle sha256 %s", ErrTransferChecksumMismatch, pubRes.Seal.TotalSHA256, bundleHex)
	}

	spec.PacketStreamID = pubRes.StreamID
	spec.PacketMerkleRoot = strings.ToLower(pubRes.Seal.MerkleRoot)
	spec.PacketTotalPackets = pubRes.TotalPackets
	spec.PacketAuthorPubHex = hex.EncodeToString(pub)
	return spec, nil
}

// FetchBundleFromPacketMesh fetches a PacketKindBundle stream over
// PacketMeshFetcher and verifies exact MerkleRoot, PacketTotalPackets,
// Ed25519 author signature, and BundleSHA256 in memory before returning bytes.
func FetchBundleFromPacketMesh(ctx context.Context, req FetchBundleFromPacketMeshRequest) ([]byte, error) {
	if req.Fetcher == nil {
		return nil, fmt.Errorf("%w: PacketMeshFetcher is required", ErrInvalidGitSpec)
	}
	if mode := strings.TrimSpace(req.Spec.Mode); mode != CodeSyncModePacketMesh {
		return nil, fmt.Errorf("%w: expected mode %q, got %q", ErrInvalidGitSpec, CodeSyncModePacketMesh, mode)
	}
	streamID := strings.TrimSpace(req.Spec.PacketStreamID)
	if streamID == "" || !validPacketToken(streamID, false) {
		return nil, fmt.Errorf("%w: valid packet_stream_id is required", ErrInvalidGitSpec)
	}
	expectedRoot := strings.ToLower(strings.TrimSpace(req.Spec.PacketMerkleRoot))
	if !isValidSHA256Hex(expectedRoot) {
		return nil, fmt.Errorf("%w: valid packet_merkle_root is required", ErrPacketMerkleProof)
	}
	expectedBundleSHA, err := resolveExpectedBundleSHA256(req.Spec.BundleSHA256, req.ExpectedBundleSHA256)
	if err != nil {
		return nil, err
	}
	expectedPub, err := resolvePacketAuthorPubKey(req.Spec.PacketAuthorPubHex, req.ExpectedAuthorPub)
	if err != nil {
		return nil, err
	}
	maxBytes := req.MaxBundleBytes
	if maxBytes <= 0 {
		maxBytes = MaxTransferBytesFromEnv()
	}

	res, err := req.Fetcher.FetchStream(ctx, FetchStreamRequest{
		SwarmID:           req.SwarmID,
		StreamID:          streamID,
		ExpectedAuthorPub: expectedPub,
		ExpectedRoot:      expectedRoot,
		ExpectedTotal:     req.Spec.PacketTotalPackets,
		WaitForSeal:       true,
	})
	if err != nil {
		return nil, err
	}
	if !res.Verified || res.Seal == nil {
		return nil, fmt.Errorf("%w: fetched packet_mesh stream %q is not cryptographically verified", ErrPacketSeal, streamID)
	}
	if res.Seal.Kind != PacketKindBundle {
		return nil, fmt.Errorf("%w: expected packet kind %q, got %q", ErrInvalidGitSpec, PacketKindBundle, res.Seal.Kind)
	}
	if req.Spec.PacketTotalPackets > 0 && res.Seal.TotalPackets != req.Spec.PacketTotalPackets {
		return nil, fmt.Errorf("%w: total_packets %d != expected %d", ErrInvalidGitSpec, res.Seal.TotalPackets, req.Spec.PacketTotalPackets)
	}
	if !strings.EqualFold(res.Seal.MerkleRoot, expectedRoot) {
		return nil, fmt.Errorf("%w: seal merkle_root %s != expected %s", ErrPacketMerkleProof, res.Seal.MerkleRoot, expectedRoot)
	}
	if len(res.Payload) == 0 {
		return nil, fmt.Errorf("%w: empty bundle payload for stream %q", ErrInvalidGitSpec, streamID)
	}
	if int64(len(res.Payload)) > maxBytes {
		return nil, fmt.Errorf("%w: %d > %d", ErrBundleTooLarge, len(res.Payload), maxBytes)
	}
	if !strings.EqualFold(res.Seal.TotalSHA256, expectedBundleSHA) {
		return nil, fmt.Errorf("%w: seal sha256 %s != expected %s", ErrTransferChecksumMismatch, res.Seal.TotalSHA256, expectedBundleSHA)
	}
	sum := sha256.Sum256(res.Payload)
	actualSHA := hex.EncodeToString(sum[:])
	if actualSHA != expectedBundleSHA {
		return nil, fmt.Errorf("%w: fetched bundle sha256 %s != expected %s", ErrTransferChecksumMismatch, actualSHA, expectedBundleSHA)
	}
	return res.Payload, nil
}

// CleanupGitRef deletes a disjoint Nectere ref locally and (if remoteName is set) on the staging remote.
func CleanupGitRef(ctx context.Context, repoDir, remoteName, refName string) error {
	if err := ValidateGitRefName(refName); err != nil {
		return err
	}
	unlock, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return err
	}
	defer unlock()

	_, _ = runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", refName)
	remoteName = strings.TrimSpace(remoteName)
	if remoteName != "" {
		if err := ValidateConfiguredGitRemote(ctx, repoDir, remoteName); err != nil {
			return err
		}
		if _, err := runHardenedGit(ctx, repoDir, "push", "--", remoteName, ":"+refName); err != nil {
			return fmt.Errorf("delete remote ref %s: %w", refName, err)
		}
	}
	return nil
}

func gitRefSwarmID(refName string) string {
	parts := strings.Split(refName, "/")
	if len(parts) < 3 || parts[0] != "refs" || parts[1] != "nectere" {
		return ""
	}
	if parts[2] == "tmp" {
		return ""
	}
	if parts[2] == "in" {
		if len(parts) < 4 {
			return ""
		}
		return parts[3]
	}
	return parts[2]
}

func swarmIDTimestamp(swarmID string) (time.Time, bool) {
	m := swarmIDTimestampRe.FindStringSubmatch(swarmID)
	if len(m) != 2 {
		return time.Time{}, false
	}
	ts, err := time.Parse("20060102-150405", m[1])
	if err != nil {
		return time.Time{}, false
	}
	return ts.UTC(), true
}

// SweepOrphanGitRefs prunes stale refs/nectere/* refs older than ttl relative to now
// (local refs and optionally matching or remote-only expired disjoint refs).
func SweepOrphanGitRefs(ctx context.Context, repoDir, remoteName string, ttl time.Duration, now time.Time) ([]string, error) {
	return SweepOrphanGitRefsWithActive(ctx, repoDir, remoteName, ttl, now, nil)
}

// SweepOrphanGitRefsWithActive prunes stale refs/nectere/* refs older than ttl relative to now
// while preserving any ref whose swarm ID is present in activeSwarmIDs. When remoteName is set,
// it also removes expired remote-only disjoint refs whose swarm ID encodes a UTC timestamp.
func SweepOrphanGitRefsWithActive(ctx context.Context, repoDir, remoteName string, ttl time.Duration, now time.Time, activeSwarmIDs map[string]bool) ([]string, error) {
	if ttl <= 0 {
		ttl = 24 * time.Hour
	}
	if now.IsZero() {
		now = time.Now()
	}
	unlock, err := lockGitCommonDir(ctx, repoDir)
	if err != nil {
		return nil, err
	}
	defer unlock()

	remoteName = strings.TrimSpace(remoteName)
	if remoteName != "" {
		if err := ValidateConfiguredGitRemote(ctx, repoDir, remoteName); err != nil {
			return nil, err
		}
	}

	out, err := runHardenedGit(ctx, repoDir, "for-each-ref", "--format=%(refname) %(committerdate:unix)", "--", "refs/nectere/")
	if err != nil {
		return nil, err
	}
	cutoff := now.Add(-ttl).Unix()
	var deleted []string
	localDeleted := make(map[string]bool)
	localCandidates := make(map[string]bool)
	for _, line := range strings.Split(out, "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) != 2 {
			continue
		}
		refName := fields[0]
		ts, err := strconv.ParseInt(fields[1], 10, 64)
		if err != nil || ts > cutoff {
			continue
		}
		if !strings.HasPrefix(refName, "refs/nectere/") {
			continue
		}
		if sid := gitRefSwarmID(refName); sid != "" && activeSwarmIDs[sid] {
			continue
		}
		if _, err := runHardenedGit(ctx, repoDir, "update-ref", "-d", "--", refName); err == nil {
			deleted = append(deleted, refName)
			localDeleted[refName] = true
		}
		if remoteName != "" && ValidateGitRefName(refName) == nil {
			localCandidates[refName] = true
		}
	}
	if remoteName != "" {
		var remoteDeleteSpecs []string
		if lsOut, lsErr := runHardenedGit(ctx, repoDir, "ls-remote", "--", remoteName, "refs/nectere/*"); lsErr == nil {
			for _, line := range strings.Split(lsOut, "\n") {
				fields := strings.Fields(strings.TrimSpace(line))
				if len(fields) != 2 {
					continue
				}
				refName := fields[1]
				if ValidateGitRefName(refName) != nil {
					continue
				}
				if localCandidates[refName] {
					remoteDeleteSpecs = append(remoteDeleteSpecs, ":"+refName)
					continue
				}
				sid := gitRefSwarmID(refName)
				if sid == "" || activeSwarmIDs[sid] {
					continue
				}
				ts, ok := swarmIDTimestamp(sid)
				if !ok || ts.Unix() > cutoff {
					continue
				}
				remoteDeleteSpecs = append(remoteDeleteSpecs, ":"+refName)
			}
		}
		const batchSize = 40
		for i := 0; i < len(remoteDeleteSpecs); i += batchSize {
			end := min(i+batchSize, len(remoteDeleteSpecs))
			args := append([]string{"push", "--", remoteName}, remoteDeleteSpecs[i:end]...)
			if _, pushErr := runHardenedGit(ctx, repoDir, args...); pushErr == nil {
				for _, spec := range remoteDeleteSpecs[i:end] {
					refName := strings.TrimPrefix(spec, ":")
					if !localDeleted[refName] {
						deleted = append(deleted, "remote:"+refName)
					}
				}
			}
		}
	}
	return deleted, nil
}

func sanitizeSyncScopedPattern(raw string) (string, error) {
	s := strings.TrimSpace(raw)
	if s == "" {
		return "", errors.New("empty path pattern")
	}
	if strings.ContainsRune(s, '\x00') {
		return "", fmt.Errorf("invalid path pattern %q: contains NUL byte", raw)
	}
	low := strings.ToLower(s)
	if strings.HasPrefix(low, "file://") {
		return "", fmt.Errorf("invalid path pattern %q: URI/absolute paths are forbidden", raw)
	}
	if strings.HasPrefix(s, "/") || strings.HasPrefix(s, `\`) {
		return "", fmt.Errorf("invalid path pattern %q: absolute paths are forbidden", raw)
	}
	if len(s) >= 2 && ((s[0] >= 'a' && s[0] <= 'z') || (s[0] >= 'A' && s[0] <= 'Z')) && s[1] == ':' {
		return "", fmt.Errorf("invalid path pattern %q: drive-qualified absolute paths are forbidden", raw)
	}
	slash := strings.ReplaceAll(s, `\`, "/")
	rawSegs := strings.Split(slash, "/")
	nonEmptySegs := make([]string, 0, len(rawSegs))
	for _, seg := range rawSegs {
		if seg == ".." {
			return "", fmt.Errorf("invalid path pattern %q: parent directory traversal ('..') is forbidden", raw)
		}
		if seg == "" || seg == "." {
			continue
		}
		nonEmptySegs = append(nonEmptySegs, seg)
	}
	if len(nonEmptySegs) == 0 {
		return ".", nil
	}
	for len(nonEmptySegs) > 0 && (nonEmptySegs[len(nonEmptySegs)-1] == "**" || nonEmptySegs[len(nonEmptySegs)-1] == "*") {
		nonEmptySegs = nonEmptySegs[:len(nonEmptySegs)-1]
	}
	if len(nonEmptySegs) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: wildcard matches entire repository (pass explicit \".\")", raw)
	}
	literal := make([]string, 0, len(nonEmptySegs))
	for _, seg := range nonEmptySegs {
		if strings.ContainsAny(seg, "*?[{") {
			break
		}
		literal = append(literal, seg)
	}
	if len(literal) == 0 {
		return "", fmt.Errorf("invalid path pattern %q: leading wildcard matches entire repository (pass literal prefix or \".\")", raw)
	}
	return strings.Join(literal, "/"), nil
}

func sanitizeSyncScopedPaths(paths []string) ([]string, error) {
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		canon, err := sanitizeSyncScopedPattern(raw)
		if err != nil {
			return nil, err
		}
		if _, ok := seen[canon]; !ok {
			seen[canon] = struct{}{}
			out = append(out, canon)
		}
	}
	if len(out) == 0 {
		return nil, errors.New("scoped_paths must contain at least one valid path")
	}
	sort.Strings(out)
	return out, nil
}

func syncPathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	if a == "." || b == "." || a == b {
		return true
	}
	return strings.HasPrefix(a, b+"/") || strings.HasPrefix(b, a+"/")
}

func filterDirtyByScopedPaths(dirtyPaths, scopedPaths []string) []string {
	if len(dirtyPaths) == 0 || len(scopedPaths) == 0 {
		return nil
	}
	seen := make(map[string]struct{})
	var matched []string
	for _, dp := range dirtyPaths {
		if dp == "" {
			continue
		}
		for _, sp := range scopedPaths {
			if syncPathsOverlap(dp, sp) {
				if _, ok := seen[dp]; !ok {
					seen[dp] = struct{}{}
					matched = append(matched, dp)
				}
				break
			}
		}
	}
	sort.Strings(matched)
	return matched
}

func sanitizeSyncExcludePaths(paths []string) ([]string, error) {
	if len(paths) == 0 {
		return nil, nil
	}
	seen := make(map[string]struct{}, len(paths))
	out := make([]string, 0, len(paths))
	for _, raw := range paths {
		if strings.TrimSpace(raw) == "" {
			continue
		}
		canon, err := sanitizeSyncScopedPattern(raw)
		if err != nil {
			return nil, err
		}
		if canon == "." {
			return nil, errors.New("exclude_paths cannot exclude entire repository (\".\")")
		}
		if _, ok := seen[canon]; !ok {
			seen[canon] = struct{}{}
			out = append(out, canon)
		}
	}
	sort.Strings(out)
	return out, nil
}

func filterOutExcludedSyncPaths(paths, excludePrefixes []string) []string {
	if len(paths) == 0 || len(excludePrefixes) == 0 {
		return paths
	}
	out := make([]string, 0, len(paths))
	for _, p := range paths {
		excluded := false
		for _, ex := range excludePrefixes {
			if p == ex || strings.HasPrefix(p, ex+"/") {
				excluded = true
				break
			}
		}
		if !excluded {
			out = append(out, p)
		}
	}
	return out
}

func snapshotScopeForFilteredDirty(cleanScoped, matchedDirty, cleanExcluded []string) []string {
	if len(cleanExcluded) == 0 {
		return cleanScoped
	}
	for _, p := range matchedDirty {
		if strings.ContainsAny(p, "*?[{") {
			// Fall back to cleanScoped only if any glob-containing dirty path could be broadened.
			return cleanScoped
		}
	}
	return matchedDirty
}

// PrepareWorkspaceSnapshotRequest configures a fail-closed, non-mutating workspace
// snapshot across either ScopedPaths or the full workspace (when ScopedPaths is empty),
// never mutating parent HEAD or .git/index.
type PrepareWorkspaceSnapshotRequest struct {
	Mode                     string // "none" | "git_bundle" (default) | "git_ref"
	RepoDir                  string
	SwarmID                  string
	TaskName                 string
	Generation               int
	Direction                string // "in" (default) | "out"
	PeerTips                 []string
	ScopedPaths              []string // empty defaults to "." (whole workspace, subject to ExcludePaths)
	ExcludePaths             []string // repo-relative path prefixes excluded from dirty checks and snapshots
	ExcludeDefaultArtifacts  bool     // when true, appends DefaultArtifactExcludePaths (bin/, dist/, sidecars/)
	AutoCheckpoint           bool     // opt-in for dirty ScopedPaths snapshot
	AutoCheckpointWorkspace  bool     // opt-in for dirty full-workspace snapshot when ScopedPaths is empty
	CheckpointMessage        string
	MaxBundleBytes           int64
	LocalGitRemote           string
	PeerSupportsGitRefRemote bool
	DisableGitRefFallback    bool
}

// PrepareWorkspaceSnapshot packages uncommitted and committed repository state
// without touching RepoDir's HEAD, .git/index, or working tree. Fails closed with
// ErrDirtyWorktree when dirty non-excluded files exist without checkpoint opt-in.
func PrepareWorkspaceSnapshot(ctx context.Context, req PrepareWorkspaceSnapshotRequest) (*PreparedCodeSync, error) {
	exclude := append([]string(nil), req.ExcludePaths...)
	if req.ExcludeDefaultArtifacts {
		exclude = append(exclude, DefaultArtifactExcludePaths...)
	}
	autoCP := req.AutoCheckpointWorkspace
	if len(req.ScopedPaths) > 0 {
		autoCP = req.AutoCheckpoint || req.AutoCheckpointWorkspace
	}
	return PrepareCodeSync(ctx, PrepareCodeSyncRequest{
		Mode:                     req.Mode,
		RepoDir:                  req.RepoDir,
		SwarmID:                  req.SwarmID,
		TaskName:                 req.TaskName,
		Generation:               req.Generation,
		Direction:                req.Direction,
		PeerTips:                 req.PeerTips,
		ScopedPaths:              req.ScopedPaths,
		ExcludePaths:             exclude,
		AutoCheckpoint:           autoCP,
		NonMutatingCheckpoint:    true,
		CheckpointMessage:        req.CheckpointMessage,
		MaxBundleBytes:           req.MaxBundleBytes,
		LocalGitRemote:           req.LocalGitRemote,
		PeerSupportsGitRefRemote: req.PeerSupportsGitRefRemote,
		DisableGitRefFallback:    req.DisableGitRefFallback,
	})
}
