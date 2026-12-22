package compute

import (
	"cmp"
	"context"
	"crypto/ed25519"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"golang.org/x/sys/unix"
)

const maxWorkspaceDepth = 64

// AuthorityOptions configures a multi-profile, multi-slot compute Authority.
type AuthorityOptions struct {
	Profiles        []Profile
	MaxConcurrent   int
	WorkspaceRoot   string
	RunnerFactory   func(leaseworker.Spec) (Runner, error)
	EvidenceBuilder func(Job, string, *nex.Identity) ([]byte, error)
	OnSettle        func(context.Context, Decision)
}

// NewMultiProfileAuthority constructs an Authority supporting multiple named
// profiles, concurrent execution slots, isolated per-job workspaces under
// opts.WorkspaceRoot, custom EvidenceBuilder hooks, and post-settlement callbacks.
func NewMultiProfileAuthority(ctx context.Context, s Store, key ed25519.PublicKey, opts AuthorityOptions, builder *nex.Identity, now func() time.Time) (*Authority, error) {
	if now == nil {
		now = time.Now
	}
	if s == nil || len(key) != ed25519.PublicKeySize || builder == nil || opts.RunnerFactory == nil {
		return nil, errors.New("invalid authority configuration")
	}
	if _, err := builder.Public(); err != nil {
		return nil, err
	}
	if opts.MaxConcurrent < 0 {
		return nil, errors.New("max concurrent slots must be non-negative")
	}
	maxConcurrent := opts.MaxConcurrent
	if maxConcurrent == 0 {
		maxConcurrent = 1
	}
	if maxConcurrent > 1 && opts.WorkspaceRoot == "" {
		return nil, errors.New("workspace root is required when max concurrent slots exceed 1")
	}
	if len(opts.Profiles) == 0 {
		return nil, errors.New("at least one profile is required")
	}

	var realRoot string
	if opts.WorkspaceRoot != "" {
		var err error
		realRoot, err = validateWorkspaceRoot(opts.WorkspaceRoot)
		if err != nil {
			return nil, err
		}
	}

	profiles := make([]Profile, 0, len(opts.Profiles))
	byName := make(map[string]Profile, len(opts.Profiles))
	for _, raw := range opts.Profiles {
		p := cloneProfile(raw)
		if err := validateProfileConfig(p, realRoot); err != nil {
			return nil, err
		}
		if _, dup := byName[p.Name]; dup {
			return nil, fmt.Errorf("duplicate profile name %q", p.Name)
		}
		byName[p.Name] = p
		profiles = append(profiles, p)
	}

	a := &Authority{
		store:           s,
		public:          bytesClone(key),
		profile:         profiles[0],
		profiles:        profiles,
		profileByName:   byName,
		maxConcurrent:   maxConcurrent,
		workspaceRoot:   realRoot,
		runnerFactory:   opts.RunnerFactory,
		evidenceBuilder: opts.EvidenceBuilder,
		onSettle:        opts.OnSettle,
		builder:         builder,
		now:             now,
		workers:         make(map[string]context.CancelFunc),
		inFlight:        make(map[string]chan struct{}),
		jobs:            make(map[string]activeJob),
		settled:         make(map[string]bool),
	}
	if err := a.Reconcile(ctx); err != nil {
		return nil, fmt.Errorf("reconciling compute units: %w", err)
	}
	if err := a.cleanupOrphanWorkspaces(ctx); err != nil {
		return nil, fmt.Errorf("cleaning orphan workspaces: %w", err)
	}
	if err := s.Ready(ctx); err != nil {
		return nil, err
	}
	return a, nil
}

// Profiles returns a defensive copy of all profiles configured on the authority.
func (a *Authority) Profiles() []Profile {
	a.mu.Lock()
	defer a.mu.Unlock()
	out := make([]Profile, len(a.profiles))
	for i, p := range a.profiles {
		out[i] = cloneProfile(p)
	}
	return out
}

// ResolveProfile returns the operator profile matching name (and non-empty digest).
func (a *Authority) ResolveProfile(name, digest string) (Profile, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	p, err := a.resolveProfileLocked(name, digest)
	if err != nil {
		return Profile{}, err
	}
	return cloneProfile(p), nil
}

func (a *Authority) resolveProfileLocked(name, digest string) (Profile, error) {
	p, ok := a.profileByName[name]
	if !ok {
		return Profile{}, fmt.Errorf("unknown profile %q", name)
	}
	if digest != "" && p.Spec.Digest(p.Spec.Workspace) != digest {
		return Profile{}, fmt.Errorf("profile %q digest mismatch", name)
	}
	return p, nil
}

// Quote returns current capacity together with configured profiles and slot availability.
func (a *Authority) Quote(ctx context.Context) (Quote, error) {
	q, err := a.store.Quote(ctx)
	if err != nil {
		return Quote{}, err
	}
	active, err := a.store.Active(ctx)
	if err != nil {
		return Quote{}, err
	}

	a.mu.Lock()
	profiles := make([]ProfileQuote, len(a.profiles))
	for i, p := range a.profiles {
		profiles[i] = ProfileQuote{
			Name:           p.Name,
			Isolation:      p.Isolation,
			CPUMilli:       int64(p.Spec.CPUPercent) * 10,
			MemoryMiB:      p.Spec.MemoryBytes >> 20,
			TimeoutSeconds: p.Spec.TimeoutSeconds,
			MaxCharge:      p.MaxCharge,
			Outputs:        append([]string(nil), p.Outputs...),
		}
	}
	totalSlots := a.maxConcurrent
	a.mu.Unlock()

	freeSlots := max(0, totalSlots-len(active))
	if q.FreeCPU <= 0 || q.FreeMemory <= 0 {
		freeSlots = 0
	}
	q.Profiles = profiles
	q.TotalSlots = totalSlots
	q.FreeSlots = freeSlots
	return q, nil
}

func validateProfileConfig(p Profile, realWorkspaceRoot string) error {
	if p.Name == "" || p.Name != strings.TrimSpace(p.Name) || strings.IndexByte(p.Name, 0) >= 0 {
		return fmt.Errorf("invalid profile name %q", p.Name)
	}
	if p.Isolation != Cooperative && p.Isolation != Isolated {
		return fmt.Errorf("profile %q has unsupported isolation %q", p.Name, p.Isolation)
	}
	if p.MaxCharge < 0 {
		return fmt.Errorf("profile %q max_charge must be non-negative", p.Name)
	}
	if err := p.Spec.Validate(); err != nil {
		return fmt.Errorf("profile %q spec invalid: %w", p.Name, err)
	}
	if err := validateScopedProfile(p.Spec, p.Isolation, p.Outputs); err != nil {
		return fmt.Errorf("profile %q: %w", p.Name, err)
	}
	info, err := os.Stat(p.Spec.Workspace)
	if err != nil {
		return fmt.Errorf("profile %q workspace stat: %w", p.Name, err)
	}
	if !info.IsDir() {
		return fmt.Errorf("profile %q workspace %q is not a directory", p.Name, p.Spec.Workspace)
	}
	if realWorkspaceRoot != "" {
		realWS, err := filepath.EvalSymlinks(p.Spec.Workspace)
		if err != nil {
			return fmt.Errorf("profile %q workspace canonicalize: %w", p.Name, err)
		}
		if pathWithin(realWorkspaceRoot, realWS) || pathWithin(realWS, realWorkspaceRoot) {
			return fmt.Errorf("profile %q workspace %q and workspace root %q must be disjoint", p.Name, realWS, realWorkspaceRoot)
		}
	}
	return nil
}

func validateWorkspaceRoot(root string) (string, error) {
	if strings.IndexByte(root, 0) >= 0 {
		return "", errors.New("workspace root contains NUL")
	}
	absRoot, err := filepath.Abs(root)
	if err != nil {
		return "", fmt.Errorf("resolve workspace root: %w", err)
	}
	absRoot = filepath.Clean(absRoot)
	if absRoot == "/" {
		return "", errors.New("workspace root cannot be /")
	}
	if err := os.MkdirAll(absRoot, 0700); err != nil {
		return "", fmt.Errorf("create workspace root: %w", err)
	}
	info, err := os.Lstat(absRoot)
	if err != nil {
		return "", fmt.Errorf("stat workspace root: %w", err)
	}
	if info.Mode()&os.ModeSymlink != 0 {
		return "", fmt.Errorf("workspace root %q must not be a symlink", absRoot)
	}
	if !info.IsDir() {
		return "", fmt.Errorf("workspace root %q is not a directory", absRoot)
	}
	if err := os.Chmod(absRoot, 0700); err != nil {
		return "", fmt.Errorf("chmod workspace root: %w", err)
	}
	realRoot, err := filepath.EvalSymlinks(absRoot)
	if err != nil {
		return "", fmt.Errorf("canonicalize workspace root: %w", err)
	}
	return realRoot, nil
}

func cloneProfile(p Profile) Profile {
	out := p
	out.Outputs = append([]string(nil), p.Outputs...)
	out.Spec = p.Spec.Clone()
	return out
}

func bytesClone(b []byte) []byte {
	return append([]byte(nil), b...)
}

type accelKey struct {
	Model      string
	Count      int64
	MinVRAMMiB int64
}

func acceleratorsMatch(spec []leaseworker.AcceleratorSpec, req []fabrica.AcceleratorRequirement) bool {
	if len(spec) != len(req) {
		return false
	}
	if len(spec) == 0 {
		return true
	}
	want := make([]accelKey, len(spec))
	for i, s := range spec {
		if s.Count <= 0 || s.MinVRAMMiB < 0 || s.Model != strings.TrimSpace(s.Model) || strings.IndexByte(s.Model, 0) >= 0 {
			return false
		}
		want[i] = accelKey{Model: s.Model, Count: s.Count, MinVRAMMiB: s.MinVRAMMiB}
	}
	got := make([]accelKey, len(req))
	for i, r := range req {
		if r.Count <= 0 || r.MinVRAMMiB < 0 || r.Model != strings.TrimSpace(r.Model) || strings.IndexByte(r.Model, 0) >= 0 {
			return false
		}
		got[i] = accelKey{Model: r.Model, Count: r.Count, MinVRAMMiB: r.MinVRAMMiB}
	}
	sortAccels(want)
	sortAccels(got)
	for i := range want {
		if want[i] != got[i] {
			return false
		}
	}
	return true
}

func sortAccels(items []accelKey) {
	slices.SortFunc(items, func(a, b accelKey) int {
		if c := cmp.Compare(a.Model, b.Model); c != 0 {
			return c
		}
		if c := cmp.Compare(a.Count, b.Count); c != 0 {
			return c
		}
		return cmp.Compare(a.MinVRAMMiB, b.MinVRAMMiB)
	})
}

func (a *Authority) jobWorkspacePath(unit string) (string, error) {
	if err := leaseworker.ValidateUnit(unit); err != nil {
		return "", err
	}
	return filepath.Join(a.workspaceRoot, unit), nil
}

func (a *Authority) cleanupOrphanWorkspaces(ctx context.Context) error {
	if a.workspaceRoot == "" {
		return nil
	}
	active, err := a.store.Active(ctx)
	if err != nil {
		return err
	}
	keep := make(map[string]bool, len(active))
	for _, d := range active {
		if d.Unit != "" {
			keep[d.Unit] = true
		}
	}
	entries, err := os.ReadDir(a.workspaceRoot)
	if err != nil {
		return err
	}
	for _, entry := range entries {
		name := entry.Name()
		if keep[name] {
			continue
		}
		if err := os.RemoveAll(filepath.Join(a.workspaceRoot, name)); err != nil {
			return err
		}
	}
	return nil
}

// seedJobWorkspace creates a private 0700 per-job workspace under a canonical
// WorkspaceRoot, copies srcRoot using O_NOFOLLOW without following symlinks,
// and ensures all profile WriteDirs exist as 0700 directories.
func seedJobWorkspace(spec leaseworker.Spec, dstDir string) error {
	srcRoot, writeDirs := spec.Workspace, spec.WriteDirs
	sel, err := selectTemplate(spec)
	if err != nil {
		return err
	}
	realSrc, err := filepath.EvalSymlinks(srcRoot)
	if err != nil {
		return fmt.Errorf("canonicalize template workspace: %w", err)
	}
	if sel != nil && srcRoot != realSrc {
		return errors.New("scoped job requires canonical template workspace")
	}
	srcFD, err := unix.Open(realSrc, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open template workspace: %w", err)
	}
	defer unix.Close(srcFD)

	parentDir := filepath.Dir(dstDir)
	baseName := filepath.Base(dstDir)
	if baseName == "" || baseName == "." || baseName == ".." || strings.ContainsRune(baseName, '/') || strings.ContainsRune(baseName, 0) {
		return fmt.Errorf("invalid job workspace name %q", baseName)
	}
	parentFD, err := unix.Open(parentDir, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open workspace root: %w", err)
	}
	defer unix.Close(parentFD)

	if err := os.RemoveAll(dstDir); err != nil {
		return fmt.Errorf("clear stale job workspace: %w", err)
	}
	if err := unix.Mkdirat(parentFD, baseName, 0700); err != nil {
		return fmt.Errorf("create job workspace: %w", err)
	}
	success := false
	defer func() {
		if !success {
			_ = os.RemoveAll(dstDir)
		}
	}()

	dstFD, err := unix.Openat(parentFD, baseName, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open job workspace: %w", err)
	}
	defer unix.Close(dstFD)
	if err := unix.Fchmod(dstFD, 0700); err != nil {
		return fmt.Errorf("chmod job workspace: %w", err)
	}

	if err := copyDirNoFollow(srcFD, dstFD, ".", 0, sel); err != nil {
		return err
	}
	for _, wd := range writeDirs {
		if err := ensureWriteDirNoFollow(dstFD, wd); err != nil {
			return err
		}
	}
	success = true
	return nil
}

func copyDirNoFollow(srcFD, dstFD int, relPath string, depth int, sel *templateSelection) error {
	if depth > maxWorkspaceDepth {
		return fmt.Errorf("template workspace depth exceeds %d at %q", maxWorkspaceDepth, relPath)
	}
	var names []string
	if sel != nil && sel.children != nil {
		names = slices.Sorted(maps.Keys(sel.children))
	} else {
		var err error
		names, err = readDirNames(srcFD, relPath)
		if err != nil {
			return fmt.Errorf("read template dir %q: %w", relPath, err)
		}
		slices.Sort(names)
	}

	for _, name := range names {
		if name == "" || name == "." || name == ".." || strings.ContainsRune(name, '/') || strings.ContainsRune(name, 0) {
			return fmt.Errorf("invalid workspace entry name %q", name)
		}
		entryPath := name
		if relPath != "." {
			entryPath = filepath.Join(relPath, name)
		}
		var st unix.Stat_t
		if err := unix.Fstatat(srcFD, name, &st, unix.AT_SYMLINK_NOFOLLOW); err != nil {
			return fmt.Errorf("stat template entry %q: %w", entryPath, err)
		}
		switch st.Mode & unix.S_IFMT {
		case unix.S_IFLNK:
			return fmt.Errorf("symlink %q not permitted in profile workspace", entryPath)
		case unix.S_IFDIR:
			if err := copySubdirNoFollow(srcFD, dstFD, name, entryPath, depth+1, sel.entry(name)); err != nil {
				return err
			}
		case unix.S_IFREG:
			if err := copyRegularFileNoFollow(srcFD, dstFD, name, entryPath, uint32(st.Mode)&0700, sel.entry(name)); err != nil {
				return err
			}
		default:
			return fmt.Errorf("unsupported non-regular entry %q in profile workspace", entryPath)
		}
	}
	return nil
}

func readDirNames(dirFD int, relPath string) ([]string, error) {
	dupFD, err := unix.Dup(dirFD)
	if err != nil {
		return nil, err
	}
	f := os.NewFile(uintptr(dupFD), relPath)
	defer f.Close()
	if _, err := unix.Seek(dupFD, 0, io.SeekStart); err != nil {
		return nil, err
	}
	return f.Readdirnames(-1)
}

func copySubdirNoFollow(srcParentFD, dstParentFD int, name, entryPath string, depth int, sel *templateSelection) error {
	childSrcFD, err := sel.open(srcParentFD, name, true)
	if err != nil {
		return fmt.Errorf("open template subdir %q: %w", entryPath, err)
	}
	defer unix.Close(childSrcFD)

	if err := unix.Mkdirat(dstParentFD, name, 0700); err != nil {
		return fmt.Errorf("mkdir job subdir %q: %w", entryPath, err)
	}
	childDstFD, err := unix.Openat(dstParentFD, name, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
	if err != nil {
		return fmt.Errorf("open job subdir %q: %w", entryPath, err)
	}
	defer unix.Close(childDstFD)
	if err := unix.Fchmod(childDstFD, 0700); err != nil {
		return fmt.Errorf("chmod job subdir %q: %w", entryPath, err)
	}
	return copyDirNoFollow(childSrcFD, childDstFD, entryPath, depth, sel)
}

func copyRegularFileNoFollow(srcParentFD, dstParentFD int, name, entryPath string, mode uint32, sel *templateSelection) error {
	inFD, err := sel.open(srcParentFD, name, false)
	if err != nil {
		return fmt.Errorf("open template file %q: %w", entryPath, err)
	}
	inFile := os.NewFile(uintptr(inFD), entryPath)
	defer inFile.Close()

	var st unix.Stat_t
	if err := unix.Fstat(inFD, &st); err != nil {
		return fmt.Errorf("fstat template file %q: %w", entryPath, err)
	}
	if sel != nil && st.Nlink != 1 {
		return fmt.Errorf("template file %q has multiple links", entryPath)
	}
	if st.Mode&unix.S_IFMT != unix.S_IFREG {
		return fmt.Errorf("template file %q is not regular", entryPath)
	}

	outFD, err := unix.Openat(dstParentFD, name, unix.O_WRONLY|unix.O_CREAT|unix.O_EXCL|unix.O_NOFOLLOW|unix.O_CLOEXEC, mode)
	if err != nil {
		return fmt.Errorf("create job file %q: %w", entryPath, err)
	}
	outFile := os.NewFile(uintptr(outFD), entryPath)
	defer outFile.Close()

	if err := unix.Fchmod(outFD, mode); err != nil {
		return fmt.Errorf("chmod job file %q: %w", entryPath, err)
	}
	if _, err := io.Copy(outFile, inFile); err != nil {
		return fmt.Errorf("copy template file %q: %w", entryPath, err)
	}
	return outFile.Close()
}

func ensureWriteDirNoFollow(rootFD int, relDir string) error {
	slash := filepath.ToSlash(filepath.Clean(relDir))
	if !filepath.IsLocal(relDir) || slash == "." || strings.ContainsRune(slash, 0) {
		return fmt.Errorf("invalid write_dir %q", relDir)
	}
	parts := strings.Split(slash, "/")
	curFD := rootFD
	closeCur := false
	defer func() {
		if closeCur {
			_ = unix.Close(curFD)
		}
	}()
	for _, part := range parts {
		if part == "" || part == "." || part == ".." {
			return fmt.Errorf("invalid write_dir component in %q", relDir)
		}
		var st unix.Stat_t
		err := unix.Fstatat(curFD, part, &st, unix.AT_SYMLINK_NOFOLLOW)
		switch {
		case errors.Is(err, unix.ENOENT):
			if err := unix.Mkdirat(curFD, part, 0700); err != nil {
				return fmt.Errorf("create write_dir %q: %w", relDir, err)
			}
		case err != nil:
			return fmt.Errorf("stat write_dir %q: %w", relDir, err)
		case st.Mode&unix.S_IFMT != unix.S_IFDIR:
			return fmt.Errorf("write_dir %q collides with non-directory entry", relDir)
		}
		nextFD, err := unix.Openat(curFD, part, unix.O_RDONLY|unix.O_DIRECTORY|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if err != nil {
			return fmt.Errorf("open write_dir %q: %w", relDir, err)
		}
		if err := unix.Fchmod(nextFD, 0700); err != nil {
			_ = unix.Close(nextFD)
			return fmt.Errorf("chmod write_dir %q: %w", relDir, err)
		}
		if closeCur {
			_ = unix.Close(curFD)
		}
		curFD = nextFD
		closeCur = true
	}
	return nil
}
