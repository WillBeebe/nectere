package overlay

import (
	"crypto/ed25519"
	"crypto/sha256"
	_ "embed"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"sync/atomic"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/cogitamus/critic"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/rework"
	"github.com/WillBeebe/nectere/v2/internal/cogitamus/startermemoria"
)

//go:embed overlay.fari
var embeddedPolicyFari []byte

var (
	policySHA256Hex = func() string {
		sum := sha256.Sum256(embeddedPolicyFari)
		return hex.EncodeToString(sum[:])
	}()

	activeCatalog atomic.Pointer[Catalog]
	clockFuncPtr  atomic.Pointer[func() int64]
	activeF32Anchor atomic.Pointer[TrustAnchor]
)

// CurrentNowUnix returns the current Unix timestamp used by overlay expiry
// checks, honoring SetClock overrides in tests.
func CurrentNowUnix() int64 {
	return currentNowUnix()
}

func currentNowUnix() int64 {
	if p := clockFuncPtr.Load(); p != nil && *p != nil {
		return (*p)()
	}
	return time.Now().Unix()
}

// SetClock overrides the package clock used by Active() and default NowUnix
// resolution, returning a restore function that reinstates the previous clock.
func SetClock(fn func() int64) func() {
	var next *func() int64
	if fn != nil {
		f := fn
		next = &f
	}
	prev := clockFuncPtr.Swap(next)
	return func() {
		clockFuncPtr.Store(prev)
	}
}

func effectiveNowUnix(c *Catalog) int64 {
	if p := clockFuncPtr.Load(); p != nil && *p != nil {
		return (*p)()
	}
	wall := time.Now().Unix()
	if c != nil && c.hasExplicitClock {
		elapsed := wall - c.wallLoadUnix
		if elapsed < 0 {
			elapsed = 0
		}
		return c.explicitLoadUnix + elapsed
	}
	return wall
}

// PolicySHA256 returns the lowercase hex SHA-256 digest of the compiled
// overlay.fari policy source.
func PolicySHA256() string {
	return policySHA256Hex
}

// BuiltinCatalog returns an isolated Catalog backed strictly by the compiled-in
// public Cogito baselines.
func BuiltinCatalog() (*Catalog, error) {
	starter, err := startermemoria.LoadEmbeddedStarterBundle()
	if err != nil {
		return nil, fmt.Errorf("overlay: load embedded starter bundle: %w", err)
	}
	cat := &Catalog{
		starterMemoria: starter,
		starterTrust:   startermemoria.TrustAnchor{},
		reworkV2:       rework.DefaultModelV2(),
		evidenceCritic: critic.DefaultPanelWeights(),
		status: Status{
			Source:            SourceEmbeddedPinned,
			BundleVersion:     starter.BundleVersion,
			BundleSHA256:      starter.BundleSHA256,
			PayloadSHA256:     starter.BundleSHA256,
			PolicySHA256:      policySHA256Hex,
			UsingOverlay:      false,
			Signed:            false,
			Verified:          true,
			HasStarterMemoria: true,
			HasReworkV2:       true,
			HasEvidenceCritic: true,
		},
	}
	return cat, nil
}

// CatalogFromBundle validates b against anchor (and embedded fallbacks for any
// omitted Cogito section) and returns an immutable Catalog ready for Active().
func CatalogFromBundle(b *Bundle, anchor TrustAnchor, historyEntries int) (*Catalog, error) {
	return catalogFromBundle(b, anchor, historyEntries, anchor.NowUnix > 0 && clockFuncPtr.Load() == nil)
}

func catalogFromBundle(b *Bundle, anchor TrustAnchor, historyEntries int, explicitClock bool) (*Catalog, error) {
	if b == nil {
		return nil, fmt.Errorf("%w: nil bundle", ErrInvalidBundle)
	}
	if _, err := verifyParsedBundle(b, anchor, false); err != nil {
		return nil, err
	}
	base, err := BuiltinCatalog()
	if err != nil {
		return nil, err
	}

	starter := base.starterMemoria
	var starterTrust startermemoria.TrustAnchor
	if b.StarterMemoria != nil {
		cloned, err := cloneStarterBundle(b.StarterMemoria)
		if err != nil {
			return nil, fmt.Errorf("%w: clone starter_memoria: %v", ErrInvalidBundle, err)
		}
		starter = cloned
		starterTrust = buildStarterTrustAnchor(b.StarterMemoria, anchor)
	}

	rw := base.reworkV2
	if b.ReworkV2 != nil {
		rw = rework.CloneModelV2(*b.ReworkV2)
	}

	crit := base.evidenceCritic
	if b.EvidenceCritic != nil {
		crit = *b.EvidenceCritic
	}

	bundleSHA, err := b.CanonicalBundleSHA256()
	if err != nil {
		return nil, err
	}
	nowUnix := anchor.NowUnix
	if nowUnix <= 0 {
		nowUnix = currentNowUnix()
	}
	effectiveExp := effectiveExpiry(b, anchor)

	return &Catalog{
		starterMemoria:   starter,
		starterTrust:     starterTrust,
		reworkV2:         rw,
		evidenceCritic:   crit,
		explicitLoadUnix: nowUnix,
		wallLoadUnix:     time.Now().Unix(),
		hasExplicitClock: explicitClock,
		status: Status{
			Source:            b.Source,
			BundleVersion:     b.BundleVersion,
			KeyID:             b.KeyID,
			BundleSHA256:      bundleSHA,
			PayloadSHA256:     b.PayloadSHA256,
			PolicySHA256:      policySHA256Hex,
			LoadedAtUnix:      nowUnix,
			ExpiresAtUnix:     effectiveExp,
			HistoryEntries:    historyEntries,
			UsingOverlay:      true,
			Signed:            b.SignatureEd25519 != "",
			Verified:          true,
			HasStarterMemoria: b.StarterMemoria != nil,
			HasReworkV2:       b.ReworkV2 != nil,
			HasEvidenceCritic: b.EvidenceCritic != nil,
		},
	}, nil
}

func effectiveExpiry(b *Bundle, anchor TrustAnchor) int64 {
	var minExp int64
	consider := func(exp int64) {
		if exp > 0 && (minExp == 0 || exp < minExp) {
			minExp = exp
		}
	}
	if b != nil {
		consider(b.ExpiresAtUnix)
		if b.StarterMemoria != nil {
			consider(b.StarterMemoria.ExpiresAtUnix)
		}
		if anchor.MaxAge > 0 && b.CreatedAtUnix > 0 {
			consider(b.CreatedAtUnix + int64(anchor.MaxAge.Seconds()))
		}
	}
	return minExp
}

func buildStarterTrustAnchor(sb *startermemoria.StarterBundle, anchor TrustAnchor) startermemoria.TrustAnchor {
	var pins []string
	if sb.BundleSHA256 != "" {
		pins = append(pins, sb.BundleSHA256)
	}
	if fullSHA, err := sb.CanonicalBundleSHA256(); err == nil && fullSHA != "" {
		pins = append(pins, fullSHA)
	}
	out := startermemoria.TrustAnchor{
		PinnedDigests: pins,
	}
	if len(anchor.TrustedPublicKeys) > 0 {
		out.TrustedPublicKeys = make([]ed25519.PublicKey, 0, len(anchor.TrustedPublicKeys))
		for _, pk := range anchor.TrustedPublicKeys {
			cp := make(ed25519.PublicKey, len(pk))
			copy(cp, pk)
			out.TrustedPublicKeys = append(out.TrustedPublicKeys, cp)
		}
	}
	if len(anchor.TrustedKeys) > 0 {
		out.TrustedKeys = make(map[string]ed25519.PublicKey, len(anchor.TrustedKeys))
		for k, pk := range anchor.TrustedKeys {
			cp := make(ed25519.PublicKey, len(pk))
			copy(cp, pk)
			out.TrustedKeys[k] = cp
		}
	}
	return out
}

// Active returns the process-wide active Catalog lock-free, initializing it
// lazily from embedded public baselines on first access and failing closed to
// embedded baselines immediately once an active overlay passes ExpiresAtUnix.
func Active() *Catalog {
	for {
		c := activeCatalog.Load()
		if c == nil {
			builtin := initBuiltinCatalogOrMinimal()
			if activeCatalog.CompareAndSwap(nil, builtin) {
				return builtin
			}
			continue
		}
		if c.status.UsingOverlay && c.status.ExpiresAtUnix > 0 && effectiveNowUnix(c) >= c.status.ExpiresAtUnix {
			_, _ = evalGate(false, true, false, true, true, true, false, true, true)
			expiredCat := buildFallbackCatalog("expired", c.status.HistoryEntries, true)
			if activeCatalog.CompareAndSwap(c, expiredCat) {
				return expiredCat
			}
			continue
		}
		return c
	}
}

func initBuiltinCatalogOrMinimal() *Catalog {
	builtin, err := BuiltinCatalog()
	if err == nil {
		return builtin
	}
	return &Catalog{
		reworkV2:       rework.DefaultModelV2(),
		evidenceCritic: critic.DefaultPanelWeights(),
		status: Status{
			Source:            SourceEmbeddedPinned,
			PolicySHA256:      policySHA256Hex,
			FallbackReason:    "embedded_init_error",
			LastErrorRedacted: redactReason("embedded_init_error"),
		},
	}
}

// SetActive atomically swaps the process-wide active Catalog. Passing nil, an
// invalid catalog, or an already-expired overlay fails closed to BuiltinCatalog().
func SetActive(cat *Catalog) {
	if cat == nil || !catalogValid(cat) {
		if cat == nil {
			activeF32Anchor.Store(nil)
		}
		if builtin, err := BuiltinCatalog(); err == nil {
			activeCatalog.Store(builtin)
			return
		}
	}
	if cat != nil && cat.status.UsingOverlay && cat.status.ExpiresAtUnix > 0 && effectiveNowUnix(cat) >= cat.status.ExpiresAtUnix {
		_, _ = evalGate(false, true, false, true, true, true, false, true, true)
		activeCatalog.Store(buildFallbackCatalog("expired", cat.status.HistoryEntries, true))
		return
	}
	activeCatalog.Store(cat)
}

func catalogValid(cat *Catalog) bool {
	if cat == nil {
		return false
	}
	if err := rework.ValidateModelV2(cat.reworkV2); err != nil {
		return false
	}
	if err := critic.ValidatePanelWeights(cat.evidenceCritic); err != nil {
		return false
	}
	if cat.starterMemoria != nil {
		if err := cat.starterMemoria.ValidateSchema(); err != nil {
			return false
		}
		if !cat.starterMemoria.VerifyDigest() {
			return false
		}
	}
	return true
}

// StarterMemoria returns an isolated copy of the active starter memoria bundle.
func (c *Catalog) StarterMemoria() *startermemoria.StarterBundle {
	if c != nil && c.starterMemoria != nil {
		if cloned, err := cloneStarterBundle(c.starterMemoria); err == nil && cloned != nil {
			return cloned
		}
	}
	if b, err := startermemoria.LoadEmbeddedStarterBundle(); err == nil {
		return b
	}
	return nil
}

// StarterTrustAnchor returns an isolated TrustAnchor trusting c's verified
// StarterMemoria bundle when invoked through startermemoria.BlendPosterior.
func (c *Catalog) StarterTrustAnchor() startermemoria.TrustAnchor {
	if c == nil {
		return startermemoria.TrustAnchor{}
	}
	out := startermemoria.TrustAnchor{}
	if len(c.starterTrust.PinnedDigests) > 0 {
		out.PinnedDigests = append([]string(nil), c.starterTrust.PinnedDigests...)
	}
	if len(c.starterTrust.TrustedPublicKeys) > 0 {
		out.TrustedPublicKeys = make([]ed25519.PublicKey, 0, len(c.starterTrust.TrustedPublicKeys))
		for _, pk := range c.starterTrust.TrustedPublicKeys {
			cp := make(ed25519.PublicKey, len(pk))
			copy(cp, pk)
			out.TrustedPublicKeys = append(out.TrustedPublicKeys, cp)
		}
	}
	if len(c.starterTrust.TrustedKeys) > 0 {
		out.TrustedKeys = make(map[string]ed25519.PublicKey, len(c.starterTrust.TrustedKeys))
		for k, pk := range c.starterTrust.TrustedKeys {
			cp := make(ed25519.PublicKey, len(pk))
			copy(cp, pk)
			out.TrustedKeys[k] = cp
		}
	}
	return out
}

// ReworkV2 returns a defensive value copy of the active Rework Predictor v2
// model weights.
func (c *Catalog) ReworkV2() rework.ModelV2 {
	if c == nil {
		return rework.DefaultModelV2()
	}
	return rework.CloneModelV2(c.reworkV2)
}

// EvidenceCritic returns a defensive value copy of the active Evidence Critic
// panel weights.
func (c *Catalog) EvidenceCritic() critic.PanelWeights {
	if c == nil {
		return critic.DefaultPanelWeights()
	}
	return c.evidenceCritic
}

// Status returns redacted provenance telemetry containing zero file paths or
// secret keys.
func (c *Catalog) Status() Status {
	if c == nil {
		return Status{
			Source:       SourceEmbeddedPinned,
			PolicySHA256: policySHA256Hex,
		}
	}
	return c.status
}

// Reload loads and verifies path (or DefaultPath() when empty), failing closed
// onto embedded public baselines on any symlink, missing file, malformed JSON,
// trailing bytes, digest mismatch, untrusted provenance, expiry, env mismatch,
// or invalid weight payload, and atomically updates Active().
//
// Missing files ("not_found") and explicit "builtin" configuration return the
// embedded catalog with nil error; all security/corruption failures set Active()
// to the embedded fallback catalog and also return a typed non-path error.
func Reload(path string, opts ...VerifyOption) (*Catalog, error) {
	historyMu.Lock()
	defer historyMu.Unlock()

	anchor, explicitNow := resolveTrustAnchor(opts...)
	setActiveF32Anchor(anchor)
	if anchor.ForceBuiltin || IsForcedBuiltin() {
		_, _ = evalGate(true, false, false, false, false, false, false, false, false)
		reloadRegisteredF32Models(TrustAnchor{ForceBuiltin: true})
		return installFallback("forced_builtin", 0, nil)
	}
	resolvedPath := path
	if resolvedPath == "" {
		resolvedPath = DefaultPath()
	}
	if resolvedPath == "" {
		_, _ = evalGate(true, false, false, false, false, false, false, false, false)
		reloadRegisteredF32Models(TrustAnchor{ForceBuiltin: true})
		return installFallback("forced_builtin", 0, nil)
	}

	info, statErr := os.Lstat(resolvedPath)
	if statErr != nil {
		historyCount := countVerifiedHistoryLocked(resolvedPath)
		if errors.Is(statErr, os.ErrNotExist) {
			_, _ = evalGate(false, false, false, false, false, false, false, false, false)
			reloadRegisteredF32Models(anchor)
			return installFallback("not_found", historyCount, nil)
		}
		_, _ = evalGate(false, true, false, false, false, false, false, false, false)
		reloadRegisteredF32Models(anchor)
		return installFallback("unreadable_file", historyCount, fmt.Errorf("%w: stat failed", ErrInvalidBundle))
	}
	if info.Mode()&os.ModeSymlink != 0 {
		_, err := evalGate(false, true, true, false, false, false, false, false, false)
		reloadRegisteredF32Models(anchor)
		return installFallback("symlink_rejected", 0, err)
	}
	historyCount := countVerifiedHistoryLocked(resolvedPath)
	if !info.Mode().IsRegular() || info.Size() <= 0 || info.Size() > MaxBundleBytes {
		_, err := evalGate(false, true, false, false, false, false, false, false, false)
		reloadRegisteredF32Models(anchor)
		return installFallback("schema_mismatch", historyCount, err)
	}

	raw, readErr := os.ReadFile(resolvedPath)
	if readErr != nil {
		_, _ = evalGate(false, true, false, false, false, false, false, false, false)
		reloadRegisteredF32Models(anchor)
		return installFallback("unreadable_file", historyCount, fmt.Errorf("%w: read failed", ErrInvalidBundle))
	}

	b, parseErr := ParseStrict(raw)
	if parseErr != nil {
		_, _ = evalGate(false, true, false, false, false, false, false, false, false)
		reloadRegisteredF32Models(anchor)
		return installFallback("schema_mismatch", historyCount, parseErr)
	}

	basis, gateErr := verifyParsedBundle(b, anchor, false)
	if gateErr != nil {
		reloadRegisteredF32Models(anchor)
		return installFallback(basis, historyCount, gateErr)
	}

	cat, err := catalogFromBundle(b, anchor, historyCount, explicitNow && clockFuncPtr.Load() == nil)
	if err != nil {
		reloadRegisteredF32Models(anchor)
		return installFallback("invalid_weights", historyCount, err)
	}
	SetActive(cat)
	reloadRegisteredF32Models(anchor)
	return cat, nil
}

// LoadOrFallback reloads path and guarantees a non-nil Catalog, silently falling
// back to embedded baselines on any verification or IO issue.
func LoadOrFallback(path string, opts ...VerifyOption) *Catalog {
	cat, _ := Reload(path, opts...)
	if cat != nil {
		return cat
	}
	return Active()
}

func buildFallbackCatalog(basis string, historyCount int, withError bool) *Catalog {
	cat := initBuiltinCatalogOrMinimal()
	cat.status.FallbackReason = basis
	cat.status.HistoryEntries = historyCount
	if withError {
		cat.status.LastErrorRedacted = redactReason(basis)
	}
	return cat
}

func installFallback(basis string, historyCount int, cause error) (*Catalog, error) {
	cat, err := BuiltinCatalog()
	if err != nil {
		return Active(), err
	}
	cat.status.FallbackReason = basis
	cat.status.HistoryEntries = historyCount
	if cause != nil {
		cat.status.LastErrorRedacted = redactReason(basis)
	}
	SetActive(cat)
	return cat, cause
}

func countVerifiedHistoryLocked(overlayPath string) int {
	if overlayPath == "" {
		return 0
	}
	entries, err := verifyHistoryLocked(overlayPath)
	if err != nil {
		return 0
	}
	return len(entries)
}

func redactReason(basis string) string {
	switch basis {
	case "", "admitted":
		return ""
	case "forced_builtin",
		"not_found",
		"symlink_rejected",
		"schema_mismatch",
		"digest_mismatch",
		"untrusted_provenance",
		"expired",
		"env_mismatch",
		"invalid_weights",
		"unreadable_file",
		"embedded_init_error",
		"fallback_fail_closed":
		return "overlay fallback: " + basis
	default:
		return "overlay fallback: " + filepath.Base(basis)
	}
}
