package supervisor

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"time"
)

const (
	versionsDirName = "versions"
	stagingDirName  = "staging"
	currentLinkName = "current"
	lkgLinkName     = "lkg"
	stateFileName   = "state.json"
)

var (
	// ErrInvalidVersion indicates a release version string is empty or unsafe for path composition.
	ErrInvalidVersion = errors.New("supervisor: invalid release version")
	// ErrVersionQuarantined indicates the requested version is quarantined in bad_versions.
	ErrVersionQuarantined = errors.New("supervisor: release version quarantined in bad_versions")
	// ErrVersionNotFound indicates the target version directory does not exist under releasesDir/versions.
	ErrVersionNotFound = errors.New("supervisor: release version not found")
	// ErrVersionExists indicates the version directory already exists under releasesDir/versions.
	ErrVersionExists = errors.New("supervisor: release version already exists")
	// ErrNoLKG indicates no distinct last-known-good version is available for rollback.
	ErrNoLKG = errors.New("supervisor: no last-known-good version available")

	swapLinkSeq atomic.Uint64
)

// ProbationInfo tracks an in-flight probation window persisted in state.json.
type ProbationInfo struct {
	Version         string    `json:"version"`
	PreviousVersion string    `json:"previous_version,omitempty"`
	StartedAt       time.Time `json:"started_at"`
	StableAt        time.Time `json:"stable_at"`
}

// BadVersionInfo records why a release version was quarantined.
type BadVersionInfo struct {
	Version       string    `json:"version"`
	Reason        string    `json:"reason,omitempty"`
	QuarantinedAt time.Time `json:"quarantined_at"`
}

// ReleaseState mirrors <releasesDir>/state.json.
type ReleaseState struct {
	Current       string                    `json:"current,omitempty"`
	LKG           string                    `json:"lkg,omitempty"`
	Probation     *ProbationInfo            `json:"probation,omitempty"`
	BadVersions   map[string]BadVersionInfo `json:"bad_versions,omitempty"`
	RollbackCount int                       `json:"rollback_count"`
	UpdatedAt     time.Time                 `json:"updated_at"`
}

func (s ReleaseState) clone() ReleaseState {
	out := s
	if s.Probation != nil {
		cp := *s.Probation
		out.Probation = &cp
	}
	if s.BadVersions != nil {
		out.BadVersions = maps.Clone(s.BadVersions)
	}
	return out
}

// RollbackConfig configures a RollbackManager.
type RollbackConfig struct {
	ReleasesDir string
	// DataDir is optional; when set, RollbackManager enforces zero symlinks in DataDir
	// (excluding ReleasesDir when ReleasesDir resides beneath DataDir).
	DataDir string
	Now     func() time.Time
}

// RollbackManager manages staged releases, atomic current/lkg symlink swaps,
// probation state persistence, bad_versions quarantine, and automatic LKG rollback.
type RollbackManager struct {
	releasesDir string
	dataDir     string
	now         func() time.Time

	mu    sync.Mutex
	state ReleaseState
}

// NewRollbackManager initializes or loads <releasesDir> ({versions, staging, current, lkg, state.json}).
func NewRollbackManager(cfg RollbackConfig) (*RollbackManager, error) {
	relDir := strings.TrimSpace(cfg.ReleasesDir)
	if relDir == "" {
		return nil, errors.New("supervisor: ReleasesDir is required")
	}
	absRel, err := filepath.Abs(filepath.Clean(relDir))
	if err != nil {
		return nil, fmt.Errorf("supervisor: resolve ReleasesDir %q: %w", relDir, err)
	}
	dataDir := strings.TrimSpace(cfg.DataDir)
	if dataDir != "" {
		absData, derr := filepath.Abs(filepath.Clean(dataDir))
		if derr != nil {
			return nil, fmt.Errorf("supervisor: resolve DataDir %q: %w", dataDir, derr)
		}
		dataDir = absData
		if err := VerifyNoDataDirSymlinks(dataDir, absRel); err != nil {
			return nil, err
		}
	}
	nowFn := cfg.Now
	if nowFn == nil {
		nowFn = time.Now
	}

	if err := ensureNonSymlinkDir(absRel); err != nil {
		return nil, err
	}
	for _, sub := range []string{versionsDirName, stagingDirName} {
		if err := ensureNonSymlinkDir(filepath.Join(absRel, sub)); err != nil {
			return nil, err
		}
	}

	rm := &RollbackManager{
		releasesDir: absRel,
		dataDir:     dataDir,
		now:         nowFn,
	}
	if err := rm.loadOrInitState(); err != nil {
		return nil, err
	}
	if err := rm.VerifyHygiene(); err != nil {
		return nil, err
	}
	return rm, nil
}

func (m *RollbackManager) ReleasesDir() string { return m.releasesDir }
func (m *RollbackManager) VersionsDir() string { return filepath.Join(m.releasesDir, versionsDirName) }
func (m *RollbackManager) StagingDir() string  { return filepath.Join(m.releasesDir, stagingDirName) }
func (m *RollbackManager) CurrentLink() string { return filepath.Join(m.releasesDir, currentLinkName) }
func (m *RollbackManager) LKGLink() string     { return filepath.Join(m.releasesDir, lkgLinkName) }
func (m *RollbackManager) StatePath() string   { return filepath.Join(m.releasesDir, stateFileName) }

// State returns a snapshot of the persisted release state.
func (m *RollbackManager) State() ReleaseState {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.state.clone()
}

// IsBadVersion reports whether ver is quarantined in bad_versions.
func (m *RollbackManager) IsBadVersion(ver string) bool {
	m.mu.Lock()
	defer m.mu.Unlock()
	_, bad := m.state.BadVersions[ver]
	return bad
}

// PendingProbation returns the active probation record, if any.
func (m *RollbackManager) PendingProbation() (*ProbationInfo, bool) {
	m.mu.Lock()
	defer m.mu.Unlock()
	if m.state.Probation == nil {
		return nil, false
	}
	cp := *m.state.Probation
	return &cp, true
}

// ValidateVersion verifies ver is a safe single path component.
func ValidateVersion(ver string) error {
	if ver == "" || ver == "." || ver == ".." || strings.ContainsAny(ver, "/\\\x00") || strings.HasPrefix(ver, ".") {
		return fmt.Errorf("%w: %q", ErrInvalidVersion, ver)
	}
	return nil
}

// StageVersion creates an isolated temporary directory under <releasesDir>/staging/<ver>.tmp-<pid>,
// runs populate(stageDir), and atomically publishes it into <releasesDir>/versions/<ver>.
func (m *RollbackManager) StageVersion(ver string, populate func(stageDir string) error) (string, error) {
	if err := ValidateVersion(ver); err != nil {
		return "", err
	}
	if populate == nil {
		return "", errors.New("supervisor: StageVersion requires populate callback")
	}

	m.mu.Lock()
	_, bad := m.state.BadVersions[ver]
	m.mu.Unlock()
	if bad {
		return "", fmt.Errorf("%w: %s", ErrVersionQuarantined, ver)
	}

	destDir := filepath.Join(m.VersionsDir(), ver)
	if _, err := os.Lstat(destDir); err == nil {
		return "", fmt.Errorf("%w: %s", ErrVersionExists, ver)
	} else if !errors.Is(err, os.ErrNotExist) {
		return "", fmt.Errorf("supervisor: stat version dir %q: %w", destDir, err)
	}

	stageBase := filepath.Join(m.StagingDir(), fmt.Sprintf("%s.tmp-%d", ver, os.Getpid()))
	stageDir := stageBase
	for attempt := 0; attempt < 8; attempt++ {
		if attempt > 0 {
			stageDir = fmt.Sprintf("%s-%d", stageBase, swapLinkSeq.Add(1))
		}
		if err := os.Mkdir(stageDir, 0o755); err == nil {
			break
		} else if !errors.Is(err, os.ErrExist) {
			return "", fmt.Errorf("supervisor: create staging dir %q: %w", stageDir, err)
		}
		if attempt == 7 {
			return "", fmt.Errorf("supervisor: failed to allocate unique staging dir for %q", ver)
		}
	}
	promoted := false
	defer func() {
		if !promoted {
			_ = os.RemoveAll(stageDir)
		}
	}()

	if err := populate(stageDir); err != nil {
		return "", err
	}
	// Ensure staging tree itself introduces no symlinks into versions/.
	if err := rejectAnySymlinks(stageDir); err != nil {
		return "", err
	}

	m.mu.Lock()
	defer m.mu.Unlock()
	if _, bad := m.state.BadVersions[ver]; bad {
		return "", fmt.Errorf("%w: %s", ErrVersionQuarantined, ver)
	}
	if _, err := os.Lstat(destDir); err == nil {
		return "", fmt.Errorf("%w: %s", ErrVersionExists, ver)
	}
	if err := os.Rename(stageDir, destDir); err != nil {
		return "", fmt.Errorf("supervisor: publish version %q: %w", ver, err)
	}
	promoted = true
	syncDir(m.VersionsDir())
	return destDir, nil
}

// Activate atomically swaps <releasesDir>/current -> versions/<ver> and starts
// a probation window in state.json. If the prior current version was already stable
// (not in probation), lkg is atomically updated to that prior current version first.
func (m *RollbackManager) Activate(ver string, minStable time.Duration) error {
	if err := ValidateVersion(ver); err != nil {
		return err
	}
	if minStable <= 0 {
		minStable = DefaultMinStableWindow
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if badInfo, bad := m.state.BadVersions[ver]; bad {
		return fmt.Errorf("%w: %s (%s)", ErrVersionQuarantined, ver, badInfo.Reason)
	}
	verDir := filepath.Join(m.VersionsDir(), ver)
	if err := requireRealDir(verDir); err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("%w: %s", ErrVersionNotFound, ver)
		}
		return err
	}

	// Only a previously promoted/stable Current becomes LKG; never overwrite LKG
	// with an unverified probation version.
	if m.state.Current != "" && m.state.Current != ver && m.state.Probation == nil {
		prevDir := filepath.Join(m.VersionsDir(), m.state.Current)
		if requireRealDir(prevDir) == nil {
			if err := atomicSwapSymlink(m.LKGLink(), filepath.Join(versionsDirName, m.state.Current)); err != nil {
				return err
			}
			m.state.LKG = m.state.Current
		}
	}

	if err := atomicSwapSymlink(m.CurrentLink(), filepath.Join(versionsDirName, ver)); err != nil {
		return err
	}
	now := m.now().UTC()
	m.state.Current = ver
	m.state.Probation = &ProbationInfo{
		Version:         ver,
		PreviousVersion: m.state.LKG,
		StartedAt:       now,
		StableAt:        now.Add(minStable),
	}
	m.state.UpdatedAt = now
	if err := m.persistStateLocked(); err != nil {
		return err
	}
	return m.verifyHygieneLocked()
}

// PromoteCurrent marks ver as stable after passing HealthGate probation and
// atomically promotes <releasesDir>/lkg -> versions/<ver>.
func (m *RollbackManager) PromoteCurrent(ver string) error {
	if err := ValidateVersion(ver); err != nil {
		return err
	}

	m.mu.Lock()
	defer m.mu.Unlock()

	if badInfo, bad := m.state.BadVersions[ver]; bad {
		return fmt.Errorf("%w: %s (%s)", ErrVersionQuarantined, ver, badInfo.Reason)
	}
	if m.state.Current != ver {
		return fmt.Errorf("supervisor: cannot promote %q while current is %q", ver, m.state.Current)
	}
	verDir := filepath.Join(m.VersionsDir(), ver)
	if err := requireRealDir(verDir); err != nil {
		return err
	}

	if err := atomicSwapSymlink(m.LKGLink(), filepath.Join(versionsDirName, ver)); err != nil {
		return err
	}
	m.state.LKG = ver
	m.state.Probation = nil
	m.state.UpdatedAt = m.now().UTC()
	if err := m.persistStateLocked(); err != nil {
		return err
	}
	return m.verifyHygieneLocked()
}

// Rollback quarantines the failing current version in bad_versions, increments
// rollback_count, and atomically swaps <releasesDir>/current back to lkg.
// Returns ErrNoLKG if no distinct valid LKG exists (still quarantining the failed
// non-LKG candidate if one was active).
func (m *RollbackManager) Rollback(reason string) (string, error) {
	m.mu.Lock()
	defer m.mu.Unlock()

	now := m.now().UTC()
	badVer := m.state.Current
	lkgVer := m.state.LKG

	// Refuse to quarantine LKG itself if no distinct candidate is active.
	if badVer == "" || badVer == lkgVer {
		if lkgVer == "" {
			return "", ErrNoLKG
		}
		return "", fmt.Errorf("%w: current version %q is already LKG", ErrNoLKG, lkgVer)
	}

	if m.state.BadVersions == nil {
		m.state.BadVersions = make(map[string]BadVersionInfo)
	}
	m.state.BadVersions[badVer] = BadVersionInfo{
		Version:       badVer,
		Reason:        strings.TrimSpace(reason),
		QuarantinedAt: now,
	}
	m.state.RollbackCount++
	m.state.Probation = nil
	m.state.UpdatedAt = now

	if lkgVer == "" || requireRealDir(filepath.Join(m.VersionsDir(), lkgVer)) != nil {
		m.state.Current = ""
		_ = removeSymlinkIfExists(m.CurrentLink())
		if err := m.persistStateLocked(); err != nil {
			return "", err
		}
		return "", ErrNoLKG
	}

	if err := atomicSwapSymlink(m.CurrentLink(), filepath.Join(versionsDirName, lkgVer)); err != nil {
		return "", err
	}
	m.state.Current = lkgVer
	if err := m.persistStateLocked(); err != nil {
		return "", err
	}
	if err := m.verifyHygieneLocked(); err != nil {
		return lkgVer, err
	}
	return lkgVer, nil
}

// ClearBadVersion removes ver from bad_versions quarantine.
func (m *RollbackManager) ClearBadVersion(ver string) error {
	if err := ValidateVersion(ver); err != nil {
		return err
	}
	m.mu.Lock()
	defer m.mu.Unlock()
	if _, ok := m.state.BadVersions[ver]; !ok {
		return nil
	}
	delete(m.state.BadVersions, ver)
	m.state.UpdatedAt = m.now().UTC()
	return m.persistStateLocked()
}

// EvaluateAndCommitProbation runs gate.Evaluate against the active candidate ver
// and automatically either promotes ver to LKG or rolls back to the previous LKG.
func (m *RollbackManager) EvaluateAndCommitProbation(
	ctx context.Context,
	ver string,
	gate *HealthGate,
	childExit <-chan error,
) (ProbationResult, string, error) {
	if gate == nil {
		gate = NewHealthGate(HealthGateConfig{})
	}
	res := gate.Evaluate(ctx, childExit)
	if res.Passed {
		if err := m.PromoteCurrent(ver); err != nil {
			return res, "", err
		}
		return res, ver, nil
	}
	reason := res.Reason
	if reason == "" && res.Err != nil {
		reason = res.Err.Error()
	}
	rolledTo, rerr := m.Rollback(reason)
	return res, rolledTo, rerr
}

// CurrentVersion reads the version currently targeted by <releasesDir>/current.
func (m *RollbackManager) CurrentVersion() (string, error) {
	return readVersionSymlink(m.CurrentLink())
}

// LKGVersion reads the version currently targeted by <releasesDir>/lkg.
func (m *RollbackManager) LKGVersion() (string, error) {
	return readVersionSymlink(m.LKGLink())
}

// ResolveBinary returns the executable path at <releasesDir>/current/<relPath>,
// falling back to <releasesDir>/lkg/<relPath>, and finally to fallback if neither
// staged release is valid and non-quarantined.
func (m *RollbackManager) ResolveBinary(relPath, fallback string) (string, error) {
	relPath = strings.TrimSpace(relPath)
	if relPath == "" {
		return "", errors.New("supervisor: relative binary path is required")
	}
	cleanRel := filepath.Clean(relPath)
	if filepath.IsAbs(cleanRel) || strings.HasPrefix(cleanRel, "..") {
		return "", fmt.Errorf("supervisor: invalid relative binary path %q", relPath)
	}

	m.mu.Lock()
	badMap := maps.Clone(m.state.BadVersions)
	m.mu.Unlock()

	for _, linkPath := range []string{m.CurrentLink(), m.LKGLink()} {
		ver, err := readVersionSymlink(linkPath)
		if err != nil || ver == "" {
			continue
		}
		if _, quarantined := badMap[ver]; quarantined {
			continue
		}
		cand := filepath.Join(m.VersionsDir(), ver, cleanRel)
		if isRegularExecutable(cand) {
			return cand, nil
		}
	}

	if fb := strings.TrimSpace(fallback); fb != "" {
		cleanFB := filepath.Clean(fb)
		if isRegularExecutable(cleanFB) {
			return cleanFB, nil
		}
		return "", fmt.Errorf("supervisor: no staged release binary for %q and fallback %q is not executable", relPath, fb)
	}
	return "", fmt.Errorf("supervisor: no staged release binary found for %q", relPath)
}

// VerifyHygiene ensures zero symlinks exist in dataDir (outside releasesDir)
// and that releasesDir contains symlinks ONLY for current and lkg.
func (m *RollbackManager) VerifyHygiene() error {
	m.mu.Lock()
	defer m.mu.Unlock()
	return m.verifyHygieneLocked()
}

func (m *RollbackManager) verifyHygieneLocked() error {
	if m.dataDir != "" {
		if err := VerifyNoDataDirSymlinks(m.dataDir, m.releasesDir); err != nil {
			return err
		}
	}
	// Ensure state.json, versions/, and staging/ are not symlinks.
	for _, p := range []string{m.releasesDir, m.VersionsDir(), m.StagingDir(), m.StatePath()} {
		info, err := os.Lstat(p)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) {
				continue
			}
			return fmt.Errorf("supervisor: lstat %q: %w", p, err)
		}
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("supervisor: forbidden symlink at %q", p)
		}
	}
	return nil
}

func (m *RollbackManager) loadOrInitState() error {
	m.mu.Lock()
	defer m.mu.Unlock()

	statePath := m.StatePath()
	info, err := os.Lstat(statePath)
	if err != nil {
		if !errors.Is(err, os.ErrNotExist) {
			return fmt.Errorf("supervisor: lstat %q: %w", statePath, err)
		}
		// Initialize state from existing current/lkg symlinks if present.
		curVer, _ := readVersionSymlink(m.CurrentLink())
		lkgVer, _ := readVersionSymlink(m.LKGLink())
		m.state = ReleaseState{
			Current:     curVer,
			LKG:         lkgVer,
			BadVersions: make(map[string]BadVersionInfo),
			UpdatedAt:   m.now().UTC(),
		}
		return m.persistStateLocked()
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("supervisor: state file %q must not be a symlink", statePath)
	}
	raw, err := readRegularNoFollow(statePath)
	if err != nil {
		return fmt.Errorf("supervisor: read %q: %w", statePath, err)
	}
	var st ReleaseState
	if err := json.Unmarshal(raw, &st); err != nil {
		return fmt.Errorf("supervisor: parse %q: %w", statePath, err)
	}
	if st.BadVersions == nil {
		st.BadVersions = make(map[string]BadVersionInfo)
	}
	m.state = st
	return nil
}

func (m *RollbackManager) persistStateLocked() error {
	if err := ensureNonSymlinkDir(m.releasesDir); err != nil {
		return err
	}
	raw, err := json.MarshalIndent(m.state, "", "  ")
	if err != nil {
		return fmt.Errorf("supervisor: marshal release state: %w", err)
	}
	raw = append(raw, '\n')
	return writeFileAtomicNoSymlink(m.StatePath(), raw, 0o600)
}

func atomicSwapSymlink(linkPath, target string) error {
	if info, err := os.Lstat(linkPath); err == nil {
		if info.IsDir() && info.Mode()&os.ModeSymlink == 0 {
			return fmt.Errorf("supervisor: cannot swap symlink over directory %q", linkPath)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return fmt.Errorf("supervisor: lstat %q: %w", linkPath, err)
	}

	dir := filepath.Dir(linkPath)
	base := filepath.Base(linkPath)
	var rnd [4]byte
	_, _ = rand.Read(rnd[:])
	tmp := filepath.Join(dir, fmt.Sprintf(".%s.tmp.%d.%d.%s", base, os.Getpid(), swapLinkSeq.Add(1), hex.EncodeToString(rnd[:])))
	_ = os.Remove(tmp)

	if err := os.Symlink(target, tmp); err != nil {
		return fmt.Errorf("supervisor: create temp symlink %q -> %q: %w", tmp, target, err)
	}
	if err := os.Rename(tmp, linkPath); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("supervisor: atomic symlink rename %q -> %q: %w", tmp, linkPath, err)
	}
	syncDir(dir)
	return nil
}

func removeSymlinkIfExists(linkPath string) error {
	info, err := os.Lstat(linkPath)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil
		}
		return err
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return fmt.Errorf("supervisor: %q is not a symlink", linkPath)
	}
	if err := os.Remove(linkPath); err != nil && !errors.Is(err, os.ErrNotExist) {
		return err
	}
	syncDir(filepath.Dir(linkPath))
	return nil
}

func readVersionSymlink(linkPath string) (string, error) {
	info, err := os.Lstat(linkPath)
	if err != nil {
		return "", err
	}
	if info.Mode()&os.ModeSymlink == 0 {
		return "", fmt.Errorf("supervisor: %q is not a symlink", linkPath)
	}
	target, err := os.Readlink(linkPath)
	if err != nil {
		return "", err
	}
	clean := filepath.ToSlash(filepath.Clean(target))
	prefix := versionsDirName + "/"
	var ver string
	if strings.HasPrefix(clean, prefix) {
		ver = strings.TrimPrefix(clean, prefix)
	} else {
		ver = filepath.Base(clean)
	}
	if err := ValidateVersion(ver); err != nil {
		return "", err
	}
	return ver, nil
}

func ensureNonSymlinkDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			if mkErr := os.MkdirAll(dir, 0o755); mkErr != nil {
				return fmt.Errorf("supervisor: mkdir %q: %w", dir, mkErr)
			}
			return nil
		}
		return fmt.Errorf("supervisor: lstat %q: %w", dir, err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("supervisor: directory %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("supervisor: %q exists and is not a directory", dir)
	}
	return nil
}

func requireRealDir(dir string) error {
	info, err := os.Lstat(dir)
	if err != nil {
		return err
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return fmt.Errorf("supervisor: version dir %q must not be a symlink", dir)
	}
	if !info.IsDir() {
		return fmt.Errorf("supervisor: %q is not a directory", dir)
	}
	return nil
}

func rejectAnySymlinks(root string) error {
	return filepath.WalkDir(root, func(p string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("supervisor: forbidden symlink inside staged release %q", p)
		}
		return nil
	})
}

func readRegularNoFollow(path string) ([]byte, error) {
	f, err := os.OpenFile(path, os.O_RDONLY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("supervisor: %q is not a regular file", path)
	}
	return io.ReadAll(f)
}

func writeFileAtomicNoSymlink(target string, data []byte, perm os.FileMode) error {
	if info, err := os.Lstat(target); err == nil {
		if info.Mode()&os.ModeSymlink != 0 {
			return fmt.Errorf("supervisor: refused to overwrite symlink %q", target)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	dir := filepath.Dir(target)
	tmp := filepath.Join(dir, fmt.Sprintf(".%s.tmp.%d.%d", filepath.Base(target), os.Getpid(), swapLinkSeq.Add(1)))
	f, err := os.OpenFile(tmp, os.O_CREATE|os.O_EXCL|os.O_WRONLY, perm)
	if err != nil {
		return fmt.Errorf("supervisor: create temp %q: %w", tmp, err)
	}
	if _, err := f.Write(data); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("supervisor: write temp %q: %w", tmp, err)
	}
	if err := f.Sync(); err != nil {
		_ = f.Close()
		_ = os.Remove(tmp)
		return fmt.Errorf("supervisor: sync temp %q: %w", tmp, err)
	}
	if err := f.Close(); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("supervisor: close temp %q: %w", tmp, err)
	}
	if err := os.Rename(tmp, target); err != nil {
		_ = os.Remove(tmp)
		return fmt.Errorf("supervisor: rename %q -> %q: %w", tmp, target, err)
	}
	syncDir(dir)
	return nil
}

func syncDir(dir string) {
	if d, err := os.Open(dir); err == nil {
		_ = d.Sync()
		_ = d.Close()
	}
}

func isRegularExecutable(p string) bool {
	info, err := os.Stat(p)
	if err != nil || !info.Mode().IsRegular() {
		return false
	}
	return info.Mode()&0o111 != 0
}
