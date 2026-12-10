package swarm

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"

	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	minDigestPrefixLen = 12

	// StreamingReportMediaType is the canonical MIME media type for sealed Nexum v3
	// StreamingWorkReport payloads stored in ArtifactStore.
	StreamingReportMediaType = "application/vnd.nexum.streaming-report+json"
)

var artifactTmpSeq atomic.Uint64

// ArtifactStore stores content-addressed task outputs and verifies SHA-256
// commitments on every read via nex.ArtifactRef.Verify.
type ArtifactStore struct {
	dir string
}

// OpenArtifactStore initializes a private (0700) content-addressed artifact store.
func OpenArtifactStore(dir string) (*ArtifactStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir artifact store: %w", err)
	}
	return &ArtifactStore{dir: dir}, nil
}

// Put atomically writes content under its SHA-256 hex digest and returns its ArtifactRef.
func (s *ArtifactStore) Put(content []byte, mediaType string) (nex.ArtifactRef, error) {
	if strings.TrimSpace(mediaType) == "" {
		mediaType = "text/markdown"
	}
	sum := sha256.Sum256(content)
	digest := hex.EncodeToString(sum[:])
	ref := nex.ArtifactRef{
		Digest:    digest,
		Size:      uint64(len(content)),
		MediaType: mediaType,
	}
	if err := ref.Validate(); err != nil {
		return nex.ArtifactRef{}, fmt.Errorf("invalid artifact ref: %w", err)
	}
	target := filepath.Join(s.dir, digest)
	if _, err := os.Stat(target); err == nil {
		return ref, nil
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), artifactTmpSeq.Add(1))
	if err := os.WriteFile(tmp, content, 0o600); err != nil {
		_ = os.Remove(tmp)
		return nex.ArtifactRef{}, err
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return nex.ArtifactRef{}, err
	}
	return ref, nil
}

// GetVerified reads artifact bytes and verifies exact length and SHA-256 digest via ref.Verify.
func (s *ArtifactStore) GetVerified(ref nex.ArtifactRef) ([]byte, error) {
	if err := ref.Validate(); err != nil {
		return nil, fmt.Errorf("invalid artifact ref: %w", err)
	}
	raw, err := os.ReadFile(filepath.Join(s.dir, ref.Digest))
	if err != nil {
		return nil, err
	}
	if err := ref.Verify(bytes.NewReader(raw)); err != nil {
		return nil, fmt.Errorf("artifact %s failed digest verification: %w", ref.Digest, err)
	}
	return raw, nil
}

// ResolveDigest normalizes an exact 64-char SHA-256 hex digest or resolves a unique
// 12..63-char hex prefix (stripping optional "sha256:" prefix) to its full 64-char digest.
func (s *ArtifactStore) ResolveDigest(digestOrPrefix string) (string, error) {
	norm := strings.ToLower(strings.TrimSpace(digestOrPrefix))
	norm = strings.TrimPrefix(norm, "sha256:")
	if isHex64(norm) {
		return norm, nil
	}
	if !isHexPrefix(norm, minDigestPrefixLen) {
		return "", fmt.Errorf("invalid sha256 digest or prefix %q (need full 64-char hex or >=%d-char hex prefix)", digestOrPrefix, minDigestPrefixLen)
	}
	entries, err := os.ReadDir(s.dir)
	if err != nil {
		return "", err
	}
	var matches []string
	for _, e := range entries {
		if e.IsDir() {
			continue
		}
		name := e.Name()
		if isHex64(name) && strings.HasPrefix(name, norm) {
			matches = append(matches, name)
		}
	}
	switch len(matches) {
	case 0:
		return "", fmt.Errorf("artifact digest prefix %q: %w", norm, os.ErrNotExist)
	case 1:
		return matches[0], nil
	default:
		return "", fmt.Errorf("ambiguous artifact digest prefix %q matched %d artifacts (provide a longer prefix)", norm, len(matches))
	}
}

// GetByDigestResolved resolves an exact digest or unique 12+ char hex prefix,
// reads the bytes, self-verifies the full SHA-256 digest, and returns (fullDigest, raw, nil).
func (s *ArtifactStore) GetByDigestResolved(digestOrPrefix string) (string, []byte, error) {
	full, err := s.ResolveDigest(digestOrPrefix)
	if err != nil {
		return "", nil, err
	}
	raw, err := os.ReadFile(filepath.Join(s.dir, full))
	if err != nil {
		return "", nil, err
	}
	sum := sha256.Sum256(raw)
	if hex.EncodeToString(sum[:]) != full {
		return "", nil, fmt.Errorf("artifact %s corrupted on disk", full)
	}
	return full, raw, nil
}

// GetByDigest reads and self-verifies an artifact by its 64-char hex SHA-256 digest
// or a unique 12+ char hex prefix.
func (s *ArtifactStore) GetByDigest(digest string) ([]byte, error) {
	_, raw, err := s.GetByDigestResolved(digest)
	return raw, err
}

// PutStreamingReport strictly verifies report offline via nex.VerifyStreamingWorkReportStrict
// (requiring a sealed report with a valid Ed25519 SealSignature from workerPub) and persists
// its canonical JSON payload in the content-addressed ArtifactStore.
func (s *ArtifactStore) PutStreamingReport(workerPub nex.Public, report *nex.StreamingWorkReport) (nex.ArtifactRef, error) {
	if s == nil {
		return nex.ArtifactRef{}, errors.New("nil ArtifactStore")
	}
	if report == nil {
		return nex.ArtifactRef{}, nex.ErrStreamingReport
	}
	if err := nex.VerifyStreamingWorkReportStrict(workerPub, report); err != nil {
		return nex.ArtifactRef{}, fmt.Errorf("strict verify streaming work report: %w", err)
	}
	raw, err := json.Marshal(report)
	if err != nil {
		return nex.ArtifactRef{}, fmt.Errorf("marshal streaming work report: %w", err)
	}
	return s.Put(raw, StreamingReportMediaType)
}

// GetStreamingReport reads a sealed StreamingWorkReport by ArtifactRef, verifies its SHA-256
// content digest, and enforces strict offline verification via nex.VerifyStreamingWorkReportStrict.
func (s *ArtifactStore) GetStreamingReport(ref nex.ArtifactRef, workerPub nex.Public) (*nex.StreamingWorkReport, error) {
	if s == nil {
		return nil, errors.New("nil ArtifactStore")
	}
	raw, err := s.GetVerified(ref)
	if err != nil {
		return nil, err
	}
	return decodeAndVerifyStreamingReport(raw, workerPub, true)
}

// GetStreamingReportByDigest resolves a full or >=12-char hex digest prefix, verifies its
// SHA-256 content digest, and enforces strict offline verification via nex.VerifyStreamingWorkReportStrict.
func (s *ArtifactStore) GetStreamingReportByDigest(digestOrPrefix string, workerPub nex.Public) (string, *nex.StreamingWorkReport, error) {
	if s == nil {
		return "", nil, errors.New("nil ArtifactStore")
	}
	full, raw, err := s.GetByDigestResolved(digestOrPrefix)
	if err != nil {
		return "", nil, err
	}
	rep, err := decodeAndVerifyStreamingReport(raw, workerPub, true)
	if err != nil {
		return "", nil, err
	}
	return full, rep, nil
}

// GetStreamingReportUnsealed reads a StreamingWorkReport by digest/prefix and verifies
// incremental or unsigned-seal integrity via nex.VerifyStreamingWorkReport.
func (s *ArtifactStore) GetStreamingReportUnsealed(digestOrPrefix string, workerPub nex.Public) (string, *nex.StreamingWorkReport, error) {
	if s == nil {
		return "", nil, errors.New("nil ArtifactStore")
	}
	full, raw, err := s.GetByDigestResolved(digestOrPrefix)
	if err != nil {
		return "", nil, err
	}
	rep, err := decodeAndVerifyStreamingReport(raw, workerPub, false)
	if err != nil {
		return "", nil, err
	}
	return full, rep, nil
}

func decodeAndVerifyStreamingReport(raw []byte, workerPub nex.Public, strict bool) (*nex.StreamingWorkReport, error) {
	var rep nex.StreamingWorkReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		return nil, fmt.Errorf("%w: unmarshal streaming report: %v", nex.ErrStreamingReport, err)
	}
	if strict {
		if err := nex.VerifyStreamingWorkReportStrict(workerPub, &rep); err != nil {
			return nil, err
		}
		return &rep, nil
	}
	if err := nex.VerifyStreamingWorkReport(workerPub, &rep); err != nil {
		return nil, err
	}
	return &rep, nil
}

func writeArtifactSidecarAtomic(target string, content []byte) error {
	dir := filepath.Dir(target)
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return err
	}
	tmp := fmt.Sprintf("%s.tmp.%d.%d", target, os.Getpid(), artifactTmpSeq.Add(1))
	if err := os.WriteFile(tmp, content, 0o600); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return err
	}
	return nil
}

func isHex64(s string) bool {
	if len(s) != 64 {
		return false
	}
	return isLowerHex(s)
}

func isHexPrefix(s string, minLen int) bool {
	if len(s) < minLen || len(s) > 64 {
		return false
	}
	return isLowerHex(s)
}

func isLowerHex(s string) bool {
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return len(s) > 0
}
