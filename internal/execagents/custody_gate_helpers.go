package execagents

import (
	"bytes"
	"crypto/ed25519"
	"crypto/sha256"
	"crypto/subtle"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nexum/v3/nex"
)

// --- Validation, Key Loading, Git Ref Safety & Utility Helpers ---

func validateCustodyGateStatusRequest(req CustodyGateStatusRequest) error {
	if !validCustodyGateToken(req.RequestID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status request_id", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.SourcePeer, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status source_peer", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.SwarmID, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status swarm_id", ErrCustodyGateInvalidRequest)
	}
	if !nex.ValidCustodyNamespace(req.Namespace) {
		return fmt.Errorf("%w: unsupported custody namespace %q", ErrCustodyGateInvalidRequest, req.Namespace)
	}
	if !validCustodyGateToken(req.IdempotencyKey, MaxCustodyGateIDBytes, false) {
		return fmt.Errorf("%w: invalid status idempotency_key", ErrCustodyGateInvalidRequest)
	}
	if !validCustodyGateToken(req.EffectID, MaxCustodyGateIDBytes, true) {
		return fmt.Errorf("%w: invalid status effect_id", ErrCustodyGateInvalidRequest)
	}
	if req.TimestampUTC != "" {
		if _, err := parseCustodyTimestampUTC(req.TimestampUTC); err != nil {
			return fmt.Errorf("%w: %v", ErrCustodyGateInvalidRequest, err)
		}
	}
	return nil
}

func resolveCustodyOwnerPub(cfg CustodyGateConfig) (ed25519.PublicKey, error) {
	if len(cfg.OwnerPublicKeyBytes) > 0 {
		if err := validateCustodyEd25519Pub(cfg.OwnerPublicKeyBytes); err != nil {
			return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
		}
		if trimmed := strings.TrimSpace(cfg.OwnerPublicKey); trimmed != "" {
			parsed, err := release.ParsePublicKey(trimmed)
			if err != nil {
				return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
			}
			if subtle.ConstantTimeCompare(parsed, cfg.OwnerPublicKeyBytes) != 1 {
				return nil, fmt.Errorf("%w: owner_public_key conflicts with owner_public_key_bytes", ErrCustodyGateConfig)
			}
		}
		return bytes.Clone(cfg.OwnerPublicKeyBytes), nil
	}
	trimmed := strings.TrimSpace(cfg.OwnerPublicKey)
	if trimmed == "" {
		if cfg.Policy.RequireActionCard || cfg.Policy.Namespace == nex.CustodyNamespaceRelease {
			return nil, fmt.Errorf("%w: owner_public_key is required when require_action_card is enabled", ErrCustodyGateConfig)
		}
		return nil, nil
	}
	pub, err := release.ParsePublicKey(trimmed)
	if err != nil {
		return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
	}
	if err := validateCustodyEd25519Pub(pub); err != nil {
		return nil, fmt.Errorf("%w: owner_public_key: %v", ErrCustodyGateConfig, err)
	}
	return pub, nil
}

func parsePinnedBrokerKeys(raw map[string]string) (map[string]ed25519.PublicKey, error) {
	if len(raw) == 0 {
		return nil, fmt.Errorf("%w: pinned_broker_keys must contain at least one broker key", ErrCustodyGateConfig)
	}
	out := make(map[string]ed25519.PublicKey, len(raw))
	for id, keySpec := range raw {
		if !validCustodyGateToken(id, MaxCustodyGateIDBytes, false) {
			return nil, fmt.Errorf("%w: invalid pinned broker id %q", ErrCustodyGateConfig, id)
		}
		pub, err := release.ParsePublicKey(keySpec)
		if err != nil {
			return nil, fmt.Errorf("%w: pinned broker %q key: %v", ErrCustodyGateConfig, id, err)
		}
		if err := validateCustodyEd25519Pub(pub); err != nil {
			return nil, fmt.Errorf("%w: pinned broker %q key: %v", ErrCustodyGateConfig, id, err)
		}
		out[id] = pub
	}
	return out, nil
}

func validateGitPushRemote(remote string) error {
	if remote == "" || len(remote) > 1024 || strings.TrimSpace(remote) != remote || !utf8.ValidString(remote) {
		return fmt.Errorf("invalid push remote %q", remote)
	}
	if strings.HasPrefix(remote, "-") {
		return fmt.Errorf("push remote %q must not start with '-'", remote)
	}
	if strings.HasPrefix(remote, "+") {
		return fmt.Errorf("push remote %q must not start with '+'", remote)
	}
	if strings.Contains(remote, "..") {
		return fmt.Errorf("push remote %q must not contain '..'", remote)
	}
	lower := strings.ToLower(remote)
	if strings.HasPrefix(lower, "ext::") || strings.HasPrefix(lower, "fd::") {
		return fmt.Errorf("push remote %q uses forbidden git helper scheme", remote)
	}
	for _, r := range remote {
		if r <= 0x1f || r == 0x7f || unicode.IsSpace(r) {
			return fmt.Errorf("push remote %q contains disallowed control or whitespace character", remote)
		}
	}
	return nil
}

func normalizeAndValidateGitPushBranch(branch string) (string, error) {
	if branch == "" || len(branch) > 256 || strings.TrimSpace(branch) != branch || !utf8.ValidString(branch) {
		return "", fmt.Errorf("invalid push branch %q", branch)
	}
	if strings.HasPrefix(branch, "-") {
		return "", fmt.Errorf("push branch %q must not start with '-'", branch)
	}
	if strings.HasPrefix(branch, "+") || strings.ContainsRune(branch, '+') {
		return "", fmt.Errorf("push branch %q must not contain force prefix '+'", branch)
	}
	if strings.Contains(branch, "..") {
		return "", fmt.Errorf("push branch %q must not contain '..'", branch)
	}
	if strings.HasPrefix(branch, "/") || strings.HasSuffix(branch, "/") || strings.Contains(branch, "//") {
		return "", fmt.Errorf("push branch %q has invalid slash structure", branch)
	}
	if strings.HasSuffix(branch, ".") || strings.HasSuffix(branch, ".lock") || strings.Contains(branch, "@{") {
		return "", fmt.Errorf("push branch %q violates git ref format rules", branch)
	}
	for _, r := range branch {
		if r <= 0x1f || r == 0x7f || unicode.IsSpace(r) {
			return "", fmt.Errorf("push branch %q contains disallowed control or whitespace character", branch)
		}
		switch r {
		case '~', '^', ':', '?', '*', '[', '\\':
			return "", fmt.Errorf("push branch %q contains forbidden git ref character %q", branch, r)
		}
	}
	if strings.HasPrefix(branch, "refs/") {
		if !strings.HasPrefix(branch, "refs/heads/") && !strings.HasPrefix(branch, "refs/tags/") {
			return "", fmt.Errorf("push branch %q must target refs/heads/* or refs/tags/*", branch)
		}
		rest := strings.TrimPrefix(strings.TrimPrefix(branch, "refs/heads/"), "refs/tags/")
		if rest == "" || strings.HasPrefix(rest, "-") || strings.HasPrefix(rest, "+") {
			return "", fmt.Errorf("push branch %q has invalid target ref name", branch)
		}
		return branch, nil
	}
	return "refs/heads/" + branch, nil
}

func validateGitBundleSourceRef(ref string) error {
	if ref == "HEAD" {
		return nil
	}
	_, err := normalizeAndValidateGitPushBranch(ref)
	return err
}

func validatePathClean(raw, label string) (string, error) {
	if strings.TrimSpace(raw) == "" || strings.IndexByte(raw, 0) >= 0 {
		return "", fmt.Errorf("%s is required", label)
	}
	clean := filepath.Clean(strings.TrimSpace(raw))
	if clean == "" || clean == "." {
		return "", fmt.Errorf("invalid %s %q", label, raw)
	}
	return clean, nil
}

func validateCustodyFilePath(raw, label string) error {
	if _, err := validatePathClean(raw, label); err != nil {
		return fmt.Errorf("%w: %v", ErrCustodyGateConfig, err)
	}
	return nil
}

func checkNoSymlinkAndPerm(path string, forbiddenPermMask os.FileMode, label string) (string, error) {
	clean, err := validatePathClean(path, label)
	if err != nil {
		return "", err
	}
	info, err := os.Lstat(clean)
	if errors.Is(err, os.ErrNotExist) {
		return clean, nil
	}
	if err != nil {
		return "", fmt.Errorf("stat %s %s: %v", label, clean, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("refusing symlink %s %s", label, clean)
	}
	if !info.Mode().IsRegular() {
		return "", fmt.Errorf("refusing non-regular %s %s", label, clean)
	}
	if perm := info.Mode().Perm(); perm&forbiddenPermMask != 0 {
		return "", fmt.Errorf("%s %s has insecure permissions %04o (mask %04o)", label, clean, perm, forbiddenPermMask)
	}
	return clean, nil
}

func readStrictRegularFile(path string, forbiddenPermMask os.FileMode, maxBytes int64, label string) (string, []byte, error) {
	clean, err := validatePathClean(path, label)
	if err != nil {
		return "", nil, err
	}
	linfo, err := os.Lstat(clean)
	if err != nil {
		return "", nil, fmt.Errorf("stat %s %s: %v", label, clean, err)
	}
	if linfo.Mode()&os.ModeSymlink != 0 {
		return "", nil, fmt.Errorf("refusing symlink %s %s", label, clean)
	}
	if !linfo.Mode().IsRegular() {
		return "", nil, fmt.Errorf("refusing non-regular %s %s", label, clean)
	}
	if perm := linfo.Mode().Perm(); perm&forbiddenPermMask != 0 {
		return "", nil, fmt.Errorf("%s %s has insecure permissions %04o (disallowed bits %04o)", label, clean, perm, forbiddenPermMask)
	}
	if linfo.Size() <= 0 || linfo.Size() > maxBytes {
		return "", nil, fmt.Errorf("%s %s size %d out of bounds (1..%d)", label, clean, linfo.Size(), maxBytes)
	}

	f, err := os.Open(clean)
	if err != nil {
		return "", nil, fmt.Errorf("open %s %s: %v", label, clean, err)
	}
	defer f.Close()

	finfo, err := f.Stat()
	if err != nil {
		return "", nil, fmt.Errorf("fstat %s %s: %v", label, clean, err)
	}
	if !os.SameFile(linfo, finfo) || !finfo.Mode().IsRegular() || finfo.Mode().Perm()&forbiddenPermMask != 0 {
		return "", nil, fmt.Errorf("%s %s changed or has insecure mode during read", label, clean)
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxBytes+1))
	if err != nil {
		return "", nil, fmt.Errorf("read %s %s: %v", label, clean, err)
	}
	if int64(len(raw)) > maxBytes {
		return "", nil, fmt.Errorf("%s %s exceeds %d byte cap", label, clean, maxBytes)
	}
	return clean, raw, nil
}

func loadStrictPrivateKeyFile(path, label string) (ed25519.PrivateKey, error) {
	clean, raw, err := readStrictRegularFile(path, 0o077, MaxCustodyGateKeyFileBytes, label)
	if err != nil {
		return nil, fmt.Errorf("%w: %w", ErrCustodyGateConfig, err)
	}
	defer clear(raw)

	switch len(raw) {
	case ed25519.SeedSize:
		return ed25519.NewKeyFromSeed(raw), nil
	case ed25519.PrivateKeySize:
		return bytes.Clone(raw), nil
	}
	priv, err := release.ParsePrivateKey(string(raw))
	if err != nil {
		return nil, fmt.Errorf("%w: parse %s %s: %v", ErrCustodyGateConfig, label, clean, err)
	}
	return priv, nil
}

func canonicalizeCustodyOutputMap(out map[string]any) (map[string]any, error) {
	if len(out) == 0 {
		return nil, nil
	}
	raw, err := marshalCustodyJSONBounded(out, MaxCustodyGateOutputBytes, "custody_output")
	if err != nil {
		return nil, err
	}
	var norm map[string]any
	if err := json.Unmarshal(raw, &norm); err != nil {
		return nil, err
	}
	return norm, nil
}

func custodyStringParam(params map[string]any, key string) string {
	if len(params) == 0 {
		return ""
	}
	if v, ok := params[key].(string); ok {
		return strings.TrimSpace(v)
	}
	return ""
}

func marshalCustodyJSONBounded(v any, maxBytes int, prefix string) ([]byte, error) {
	raw, err := json.Marshal(v)
	if err != nil {
		return nil, err
	}
	if len(raw) > maxBytes {
		return nil, fmt.Errorf("%s: payload %d bytes exceeds %d byte cap", prefix, len(raw), maxBytes)
	}
	return raw, nil
}

func validateCustodyEd25519Pub(pub ed25519.PublicKey) error {
	if len(pub) != ed25519.PublicKeySize {
		return fmt.Errorf("expected %d-byte Ed25519 public key, got %d", ed25519.PublicKeySize, len(pub))
	}
	var acc byte
	for _, b := range pub {
		acc |= b
	}
	if acc == 0 {
		return errors.New("all-zero Ed25519 public key")
	}
	return nil
}

func parseCustodyTimestampUTC(ts string) (time.Time, error) {
	if !strings.HasSuffix(ts, "Z") {
		return time.Time{}, errors.New("timestamp_utc must be UTC ending in Z")
	}
	parsed, err := time.Parse(time.RFC3339Nano, ts)
	if err != nil {
		return time.Time{}, fmt.Errorf("invalid timestamp_utc: %v", err)
	}
	if parsed.UTC().Format(time.RFC3339Nano) != ts {
		return time.Time{}, errors.New("non-canonical timestamp_utc")
	}
	return parsed.UTC(), nil
}

func isValidCustodySHA256Hex(s string) bool {
	if len(s) != 64 {
		return false
	}
	for i := 0; i < 64; i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

func sha256HexBytes(data []byte) string {
	sum := sha256.Sum256(data)
	return hex.EncodeToString(sum[:])
}

func validCustodyGateToken(s string, maxLen int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > maxLen || strings.TrimSpace(s) != s || !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if r <= 0x1f || r == 0x7f || r == ' ' || r == '\t' {
			return false
		}
	}
	return true
}

func validCustodyGateTextToken(s string, maxLen int, allowEmpty bool) bool {
	if s == "" {
		return allowEmpty
	}
	if len(s) > maxLen || strings.TrimSpace(s) != s || !validCustodyUTF8NoControl(s) {
		return false
	}
	return true
}

func validCustodyUTF8NoControl(s string) bool {
	if !utf8.ValidString(s) {
		return false
	}
	for _, r := range s {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return false
		}
	}
	return true
}

type custodyActionCharMode uint8

const (
	custodyCharToken custodyActionCharMode = iota
	custodyCharText
)

func validCustodyActionRunes(s string, maxRunes int, allowEmpty bool, mode custodyActionCharMode) bool {
	if s == "" {
		return allowEmpty
	}
	if !utf8.ValidString(s) || utf8.RuneCountInString(s) > maxRunes {
		return false
	}
	for _, r := range s {
		if mode == custodyCharText && (r == '\n' || r == '\t') {
			continue
		}
		if unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || (mode == custodyCharToken && unicode.IsSpace(r)) {
			return false
		}
	}
	return true
}

func truncateCustodyGateError(msg string) string {
	msg = strings.TrimSpace(msg)
	if msg == "" {
		return ""
	}
	msg = strings.Map(func(r rune) rune {
		if (r < 0x20 && r != '\n' && r != '\t') || r == 0x7f {
			return ' '
		}
		return r
	}, msg)
	return truncateUTF8Custody(msg, MaxCustodyGateErrorBytes)
}

func sanitizeAuditString(s string, maxBytes int) string {
	s = strings.TrimSpace(s)
	if s == "" {
		return ""
	}
	s = strings.Map(func(r rune) rune {
		if r < 0x20 || r == 0x7f {
			return ' '
		}
		return r
	}, s)
	return truncateUTF8Custody(s, maxBytes)
}

func truncateUTF8Custody(s string, maxBytes int) string {
	if maxBytes <= 0 || len(s) <= maxBytes {
		return s
	}
	n := maxBytes
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
