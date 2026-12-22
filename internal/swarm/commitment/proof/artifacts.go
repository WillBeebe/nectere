package proof

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/swarm/state/flatfile"
	"github.com/WillBeebe/nexum/v3/nex"
)

const (
	minDigestPrefixLen       = 12
	StreamingReportMediaType = "application/vnd.nexum.streaming-report+json"
)

type ArtifactStore struct {
	dir        string
	mu         sync.RWMutex
	loaded     bool
	digests    []string // sorted ascending 64-char lowercase hex digests
	dirModTime time.Time
}

func OpenArtifactStore(dir string) (*ArtifactStore, error) {
	if err := os.MkdirAll(dir, 0o700); err != nil {
		return nil, fmt.Errorf("mkdir artifact store: %w", err)
	}
	return &ArtifactStore{dir: dir}, nil
}

func (s *ArtifactStore) Put(content []byte, mediaType string) (nex.ArtifactRef, error) {
	sum := sha256.Sum256(content)
	digest := hex.EncodeToString(sum[:])
	ref := nex.ArtifactRef{Digest: digest, Size: uint64(len(content)), MediaType: nonEmpty(mediaType, "text/markdown")}
	if err := ref.Validate(); err != nil {
		return nex.ArtifactRef{}, fmt.Errorf("invalid artifact ref: %w", err)
	}
	target := filepath.Join(s.dir, digest)
	if _, err := os.Stat(target); err == nil {
		return ref, nil
	}
	if err := WriteFileAtomic(target, content, false); err != nil {
		return nex.ArtifactRef{}, err
	}
	s.mu.Lock()
	if s.loaded {
		if i, found := slices.BinarySearch(s.digests, digest); !found {
			s.digests = slices.Insert(s.digests, i, digest)
		}
	}
	s.mu.Unlock()
	return ref, nil
}

func (s *ArtifactStore) GetVerified(ref nex.ArtifactRef) ([]byte, error) {
	if err := ref.Validate(); err != nil {
		return nil, fmt.Errorf("invalid artifact ref: %w", err)
	}
	f, err := os.Open(filepath.Join(s.dir, ref.Digest))
	if err != nil {
		return nil, err
	}
	defer f.Close()
	// A corrupted on-disk artifact must not defeat the caller's size limit.
	// ArtifactRef.Validate also ensures Size+1 fits in an int64.
	raw, err := io.ReadAll(io.LimitReader(f, int64(ref.Size)+1))
	if err != nil {
		return nil, err
	}
	if err := ref.Verify(bytes.NewReader(raw)); err != nil {
		return nil, fmt.Errorf("artifact %s failed digest verification: %w", ref.Digest, err)
	}
	return raw, nil
}

func (s *ArtifactStore) ResolveDigest(digestOrPrefix string) (string, error) {
	norm := strings.TrimPrefix(strings.ToLower(strings.TrimSpace(digestOrPrefix)), "sha256:")
	if IsHex64(norm) {
		return norm, nil
	}
	if !IsLowerHexRange(norm, minDigestPrefixLen, 64) {
		return "", fmt.Errorf("invalid sha256 digest or prefix %q (need full 64-char hex or >=%d-char hex prefix)", digestOrPrefix, minDigestPrefixLen)
	}
	matches, err := s.findDigestMatches(norm, false)
	if err == nil && len(matches) == 0 {
		matches, err = s.findDigestMatches(norm, true)
	}
	if err != nil {
		return "", err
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

func (s *ArtifactStore) findDigestMatches(prefix string, forceStat bool) ([]string, error) {
	var info os.FileInfo
	var err error
	if forceStat {
		if info, err = os.Stat(s.dir); err != nil {
			return nil, err
		}
	}
	s.mu.Lock()
	if !s.loaded || (forceStat && !info.ModTime().Equal(s.dirModTime)) {
		if info == nil {
			info, _ = os.Stat(s.dir)
		}
		entries, rErr := os.ReadDir(s.dir)
		if rErr != nil {
			s.mu.Unlock()
			return nil, rErr
		}
		digests := make([]string, 0, len(entries))
		for _, e := range entries {
			if !e.IsDir() && IsHex64(e.Name()) {
				digests = append(digests, e.Name())
			}
		}
		slices.Sort(digests)
		s.digests, s.loaded = digests, true
		if info != nil {
			s.dirModTime = info.ModTime()
		}
	}
	var matches []string
	i, _ := slices.BinarySearch(s.digests, prefix)
	for ; i < len(s.digests) && strings.HasPrefix(s.digests[i], prefix); i++ {
		matches = append(matches, s.digests[i])
	}
	s.mu.Unlock()
	return matches, nil
}

func (s *ArtifactStore) GetByDigestResolved(digestOrPrefix string) (string, []byte, error) {
	full, err := s.ResolveDigest(digestOrPrefix)
	if err != nil {
		return "", nil, err
	}
	raw, err := os.ReadFile(filepath.Join(s.dir, full))
	if err != nil {
		return "", nil, err
	}
	if sum := sha256.Sum256(raw); hex.EncodeToString(sum[:]) != full {
		return "", nil, fmt.Errorf("artifact %s corrupted on disk", full)
	}
	return full, raw, nil
}

func (s *ArtifactStore) GetByDigest(digest string) ([]byte, error) {
	_, raw, err := s.GetByDigestResolved(digest)
	return raw, err
}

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

func (s *ArtifactStore) GetStreamingReport(ref nex.ArtifactRef, workerPub nex.Public) (*nex.StreamingWorkReport, error) {
	if s == nil {
		return nil, errors.New("nil ArtifactStore")
	}
	raw, err := s.GetVerified(ref)
	if err != nil {
		return nil, err
	}
	return DecodeAndVerifyStreamingReport(raw, workerPub, true)
}

func (s *ArtifactStore) getStreamingReportByDigest(digestOrPrefix string, workerPub nex.Public, strict bool) (string, *nex.StreamingWorkReport, error) {
	if s == nil {
		return "", nil, errors.New("nil ArtifactStore")
	}
	full, raw, err := s.GetByDigestResolved(digestOrPrefix)
	if err != nil {
		return "", nil, err
	}
	rep, err := DecodeAndVerifyStreamingReport(raw, workerPub, strict)
	return full, rep, err
}

func (s *ArtifactStore) GetStreamingReportByDigest(digestOrPrefix string, workerPub nex.Public) (string, *nex.StreamingWorkReport, error) {
	return s.getStreamingReportByDigest(digestOrPrefix, workerPub, true)
}

func (s *ArtifactStore) GetStreamingReportUnsealed(digestOrPrefix string, workerPub nex.Public) (string, *nex.StreamingWorkReport, error) {
	return s.getStreamingReportByDigest(digestOrPrefix, workerPub, false)
}

func DecodeAndVerifyStreamingReport(raw []byte, workerPub nex.Public, strict bool) (*nex.StreamingWorkReport, error) {
	var rep nex.StreamingWorkReport
	if err := json.Unmarshal(raw, &rep); err != nil {
		return nil, fmt.Errorf("%w: unmarshal streaming report: %v", nex.ErrStreamingReport, err)
	}
	verify := nex.VerifyStreamingWorkReport
	if strict {
		verify = nex.VerifyStreamingWorkReportStrict
	}
	if err := verify(workerPub, &rep); err != nil {
		return nil, err
	}
	return &rep, nil
}

func WriteFileAtomic(target string, content []byte, ensureDir bool) error {
	return flatfile.WriteFileAtomic(target, content, ensureDir)
}

func WriteArtifactSidecarAtomic(target string, content []byte) error {
	return WriteFileAtomic(target, content, true)
}

func IsHex64(s string) bool { return IsLowerHexRange(s, 64, 64) }

func IsLowerHexRange(s string, minLen, maxLen int) bool {
	if len(s) < minLen || len(s) > maxLen || len(s) == 0 {
		return false
	}
	for i := 0; i < len(s); i++ {
		if c := s[i]; !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}
func nonEmpty(s, fallback string) string {
	if strings.TrimSpace(s) == "" {
		return fallback
	}
	return s
}
func (s *ArtifactStore) Directory() string { return s.dir }
