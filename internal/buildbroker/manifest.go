package buildbroker

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"os"
	"os/exec"
	"runtime"
	"slices"
	"sort"
	"strings"
	"sync"
	"time"
)

// RunClass defines the reproducibility and sharing class for a brokered RunRequest.
// Unclassified requests (empty string) fail-closed to no automatic reuse.
type RunClass string

const (
	// RunClassUnclassified is the zero value; it fails closed to no automatic reuse.
	RunClassUnclassified RunClass = ""

	// RunClassPurePinned identifies a pure, pinned, authorized run eligible for
	// cache reuse and single-flight coalescing within the same scope when its
	// InputManifest is complete and immutable.
	RunClassPurePinned RunClass = "pure_pinned"

	// RunClassFreshIndependent identifies a required independent or repeated run.
	// It skips cached receipts and uses an isolated flight key so it never
	// coalesces into another caller's execution.
	RunClassFreshIndependent RunClass = "fresh_independent"

	// RunClassMutableBounded identifies a run over mutable or nondeterministic inputs.
	// It performs no automatic reuse unless explicit bounded observation policy
	// (AllowBoundedReuse + BoundedValidity > 0) is supplied and unexpired.
	RunClassMutableBounded RunClass = "mutable_bounded"

	// RunClassExternalEffect identifies an external-effecting or one-use operation.
	// It never caches as pure computation and never coalesces.
	RunClassExternalEffect RunClass = "external_effect"
)

// InputManifestSchemaVersion identifies the canonical InputManifest schema.
const InputManifestSchemaVersion = "nexum/input-manifest/v1"

// InputRootDigest records the identity, digest, and readability of a workspace
// root, sibling/local module root, go.work file, or generated/embedded input.
type InputRootDigest struct {
	Kind     string `json:"kind"`
	Path     string `json:"path"`
	SHA256   string `json:"sha256,omitempty"`
	Present  bool   `json:"present"`
	Readable bool   `json:"readable"`
	Mutable  bool   `json:"mutable,omitempty"`
	Error    string `json:"error,omitempty"`
}

// ExecutionModeFlags captures normalized command/env test & build mode flags
// that govern semantic equivalence (e.g., -race, -short, -tags, partial suites).
type ExecutionModeFlags struct {
	Race           bool     `json:"race,omitempty"`
	Short          bool     `json:"short,omitempty"`
	MSan           bool     `json:"msan,omitempty"`
	ASan           bool     `json:"asan,omitempty"`
	Cover          bool     `json:"cover,omitempty"`
	Verbose        bool     `json:"verbose,omitempty"`
	Tags           []string `json:"tags,omitempty"`
	RunFilter      string   `json:"run_filter,omitempty"`
	SkipFilter     string   `json:"skip_filter,omitempty"`
	BenchFilter    string   `json:"bench_filter,omitempty"`
	Count          string   `json:"count,omitempty"`
	ModMode        string   `json:"mod_mode,omitempty"`
	PackageTargets []string `json:"package_targets,omitempty"`
	PartialSuite   bool     `json:"partial_suite,omitempty"`
}

// InputManifest is the complete, content-addressed input closure bound into an
// Ed25519-signed ExecutionReceipt.
type InputManifest struct {
	SchemaVersion       string             `json:"schema_version"`
	Scope               string             `json:"scope,omitempty"`
	ScopeKey            string             `json:"scope_key,omitempty"`
	RunClass            RunClass           `json:"run_class,omitempty"`
	WorkspaceTreeSHA256 string             `json:"workspace_tree_sha256"`
	BaseCommitSHA       string             `json:"base_commit_sha,omitempty"`
	PkgClosureHash      string             `json:"pkg_closure_hash,omitempty"`
	SiblingModuleRoots  []InputRootDigest  `json:"sibling_module_roots,omitempty"`
	GeneratedInputs     []InputRootDigest  `json:"generated_inputs,omitempty"`
	EmbeddedInputs      []InputRootDigest  `json:"embedded_inputs,omitempty"`
	GoToolchainVersion  string             `json:"go_toolchain_version,omitempty"`
	CommandArgv         []string           `json:"command_argv"`
	EnvSubset           map[string]string  `json:"env_subset,omitempty"`
	ModeFlags           ExecutionModeFlags `json:"mode_flags"`
	Complete            bool               `json:"complete"`
	Mutable             bool               `json:"mutable,omitempty"`
	IncompleteReason    string             `json:"incomplete_reason,omitempty"`
}

func parseRunClass(raw RunClass) (RunClass, error) {
	norm := strings.ToLower(strings.TrimSpace(string(raw)))
	switch norm {
	case "", "unclassified":
		return RunClassUnclassified, nil
	case string(RunClassPurePinned):
		return RunClassPurePinned, nil
	case string(RunClassFreshIndependent):
		return RunClassFreshIndependent, nil
	case string(RunClassMutableBounded):
		return RunClassMutableBounded, nil
	case string(RunClassExternalEffect):
		return RunClassExternalEffect, nil
	default:
		return "", fmt.Errorf("%w: %q", ErrInvalidRunClass, raw)
	}
}

func normalizeScopeKey(scope, wsKey string) (cleanScope string, scopeKey string) {
	cleanScope = strings.TrimSpace(scope)
	if cleanScope != "" {
		return cleanScope, "explicit:" + cleanScope
	}
	return "", "implicit:" + strings.TrimSpace(wsKey)
}

// Clone returns a deep copy of m.
func (m *InputManifest) Clone() *InputManifest {
	if m == nil {
		return nil
	}
	out := *m
	if m.SiblingModuleRoots != nil {
		out.SiblingModuleRoots = append([]InputRootDigest(nil), m.SiblingModuleRoots...)
	}
	if m.GeneratedInputs != nil {
		out.GeneratedInputs = append([]InputRootDigest(nil), m.GeneratedInputs...)
	}
	if m.EmbeddedInputs != nil {
		out.EmbeddedInputs = append([]InputRootDigest(nil), m.EmbeddedInputs...)
	}
	if m.CommandArgv != nil {
		out.CommandArgv = append([]string(nil), m.CommandArgv...)
	}
	if m.EnvSubset != nil {
		out.EnvSubset = make(map[string]string, len(m.EnvSubset))
		for k, v := range m.EnvSubset {
			out.EnvSubset[k] = v
		}
	}
	if m.ModeFlags.Tags != nil {
		out.ModeFlags.Tags = append([]string(nil), m.ModeFlags.Tags...)
	}
	if m.ModeFlags.PackageTargets != nil {
		out.ModeFlags.PackageTargets = append([]string(nil), m.ModeFlags.PackageTargets...)
	}
	return &out
}

// Reusable reports whether m represents a complete, immutable, readable input
// closure eligible for safe sharing / caching.
func (m *InputManifest) Reusable() bool {
	if m == nil || !m.Complete || m.Mutable || m.IncompleteReason != "" {
		return false
	}
	for _, list := range [][]InputRootDigest{m.SiblingModuleRoots, m.GeneratedInputs, m.EmbeddedInputs} {
		for _, item := range list {
			if !item.Present || !item.Readable || item.Mutable || item.SHA256 == "" {
				return false
			}
		}
	}
	return true
}

// Digest returns the deterministic SHA-256 hex digest over all canonical fields of m.
func (m *InputManifest) Digest() string {
	if m == nil {
		return ""
	}
	h := sha256.New()
	writeLenField(h, InputManifestSchemaVersion)
	writeLenField(h, m.SchemaVersion)
	writeLenField(h, m.Scope)
	writeLenField(h, m.ScopeKey)
	writeLenField(h, string(m.RunClass))
	writeLenField(h, m.WorkspaceTreeSHA256)
	writeLenField(h, m.BaseCommitSHA)
	writeLenField(h, m.PkgClosureHash)
	writeLenField(h, m.GoToolchainVersion)

	writeRootList := func(items []InputRootDigest) {
		sorted := append([]InputRootDigest(nil), items...)
		sort.Slice(sorted, func(i, j int) bool {
			if sorted[i].Kind != sorted[j].Kind {
				return sorted[i].Kind < sorted[j].Kind
			}
			if sorted[i].Path != sorted[j].Path {
				return sorted[i].Path < sorted[j].Path
			}
			return sorted[i].SHA256 < sorted[j].SHA256
		})
		writeUint32(h, uint32(len(sorted)))
		for _, it := range sorted {
			writeLenField(h, it.Kind)
			writeLenField(h, it.Path)
			writeLenField(h, it.SHA256)
			writeBool(h, it.Present)
			writeBool(h, it.Readable)
			writeBool(h, it.Mutable)
			writeLenField(h, it.Error)
		}
	}
	writeRootList(m.SiblingModuleRoots)
	writeRootList(m.GeneratedInputs)
	writeRootList(m.EmbeddedInputs)

	writeUint32(h, uint32(len(m.CommandArgv)))
	for _, arg := range m.CommandArgv {
		writeLenField(h, arg)
	}

	envKeys := make([]string, 0, len(m.EnvSubset))
	for k := range m.EnvSubset {
		envKeys = append(envKeys, k)
	}
	sort.Strings(envKeys)
	writeUint32(h, uint32(len(envKeys)))
	for _, k := range envKeys {
		writeLenField(h, k)
		writeLenField(h, m.EnvSubset[k])
	}

	writeBool(h, m.ModeFlags.Race)
	writeBool(h, m.ModeFlags.Short)
	writeBool(h, m.ModeFlags.MSan)
	writeBool(h, m.ModeFlags.ASan)
	writeBool(h, m.ModeFlags.Cover)
	writeBool(h, m.ModeFlags.Verbose)
	tags := append([]string(nil), m.ModeFlags.Tags...)
	sort.Strings(tags)
	writeUint32(h, uint32(len(tags)))
	for _, tag := range tags {
		writeLenField(h, tag)
	}
	writeLenField(h, m.ModeFlags.RunFilter)
	writeLenField(h, m.ModeFlags.SkipFilter)
	writeLenField(h, m.ModeFlags.BenchFilter)
	writeLenField(h, m.ModeFlags.Count)
	writeLenField(h, m.ModeFlags.ModMode)
	writeUint32(h, uint32(len(m.ModeFlags.PackageTargets)))
	for _, tgt := range m.ModeFlags.PackageTargets {
		writeLenField(h, tgt)
	}
	writeBool(h, m.ModeFlags.PartialSuite)

	writeBool(h, m.Complete)
	writeBool(h, m.Mutable)
	writeLenField(h, m.IncompleteReason)

	return hex.EncodeToString(h.Sum(nil))
}

func writeBool(h interface{ Write([]byte) (int, error) }, v bool) {
	if v {
		_, _ = h.Write([]byte{1})
	} else {
		_, _ = h.Write([]byte{0})
	}
}

// ComputeScopedManifestKey computes the scope-isolated storage/reuse key for an InputManifest.
func ComputeScopedManifestKey(m *InputManifest) string {
	if m == nil {
		return ""
	}
	h := sha256.New()
	writeLenField(h, "nexum/buildbroker-manifest-key/v1")
	writeLenField(h, m.ScopeKey)
	writeLenField(h, m.Scope)
	writeLenField(h, string(m.RunClass))
	writeLenField(h, m.Digest())
	return hex.EncodeToString(h.Sum(nil))
}

// ExtractExecutionModeFlags extracts semantic test/build mode flags from both
// canonical argv and GOFLAGS.
func ExtractExecutionModeFlags(canonicalArgv []string, envSubset map[string]string) ExecutionModeFlags {
	var flags ExecutionModeFlags
	var tagSet []string

	applyBoolFlag := func(cur bool, rawVal string, hasVal bool) bool {
		if !hasVal {
			return true
		}
		switch strings.ToLower(strings.TrimSpace(rawVal)) {
		case "", "1", "true", "yes":
			return true
		case "0", "false", "no":
			return false
		default:
			return cur
		}
	}

	addTags := func(raw string) {
		for _, part := range strings.FieldsFunc(raw, func(r rune) bool {
			return r == ',' || r == ' ' || r == '\t'
		}) {
			p := strings.TrimSpace(part)
			if p != "" && !slices.Contains(tagSet, p) {
				tagSet = append(tagSet, p)
			}
		}
	}

	if goflags := envSubset["GOFLAGS"]; strings.TrimSpace(goflags) != "" {
		if toks, err := splitQuotedFields(goflags); err == nil {
			parseModeTokens(toks, true, &flags, applyBoolFlag, addTags)
		}
	}

	if len(canonicalArgv) > 0 {
		exe := canonicalArgv[0]
		switch exe {
		case "go":
			subIdx, _ := findGoSubcommand(canonicalArgv)
			start := 1
			if subIdx >= 0 {
				start = subIdx + 1
			}
			var scan []string
			for i := start; i < len(canonicalArgv); i++ {
				if canonicalArgv[i] == "-args" || canonicalArgv[i] == "--" {
					break
				}
				scan = append(scan, canonicalArgv[i])
			}
			parseModeTokens(scan, true, &flags, applyBoolFlag, addTags)
		case "pytest":
			for i := 1; i < len(canonicalArgv); i++ {
				a := canonicalArgv[i]
				if a == "--" {
					break
				}
				if a == "-k" || a == "-m" {
					if i+1 < len(canonicalArgv) {
						flags.RunFilter = canonicalArgv[i+1]
						flags.PartialSuite = true
						i++
					}
					continue
				}
				if strings.HasPrefix(a, "-k=") || strings.HasPrefix(a, "-m=") {
					flags.RunFilter = a[3:]
					flags.PartialSuite = true
					continue
				}
				if !strings.HasPrefix(a, "-") {
					flags.PackageTargets = append(flags.PackageTargets, a)
				}
			}
		case "cargo":
			for i := 1; i < len(canonicalArgv); i++ {
				a := canonicalArgv[i]
				if a == "--" {
					break
				}
				if (a == "-p" || a == "--package") && i+1 < len(canonicalArgv) {
					flags.PackageTargets = append(flags.PackageTargets, canonicalArgv[i+1])
					flags.PartialSuite = true
					i++
					continue
				}
				if a == "--features" && i+1 < len(canonicalArgv) {
					addTags(canonicalArgv[i+1])
					i++
					continue
				}
			}
		}
	}

	sort.Strings(tagSet)
	flags.Tags = tagSet
	if flags.RunFilter != "" || flags.SkipFilter != "" || flags.BenchFilter != "" {
		flags.PartialSuite = true
	}
	return flags
}

var goValueFlags = map[string]bool{
	"-C": true, "-o": true, "-p": true, "-tags": true, "--tags": true,
	"-run": true, "--run": true, "-skip": true, "--skip": true,
	"-bench": true, "--bench": true, "-count": true, "--count": true,
	"-mod": true, "--mod": true, "-covermode": true, "--covermode": true,
	"-coverprofile": true, "--coverprofile": true, "-coverpkg": true, "--coverpkg": true,
	"-vet": true, "-timeout": true, "-cpu": true, "-parallel": true,
	"-ldflags": true, "--ldflags": true, "-gcflags": true, "-asmflags": true,
	"-overlay": true, "--overlay": true, "-modfile": true, "--modfile": true,
	"-benchtime": true, "-fuzz": true, "-fuzztime": true, "-outputdir": true,
}

func parseModeTokens(
	toks []string,
	collectTargets bool,
	flags *ExecutionModeFlags,
	applyBoolFlag func(bool, string, bool) bool,
	addTags func(string),
) {
	for i := 0; i < len(toks); i++ {
		tok := toks[i]
		name, val, hasEq := strings.Cut(tok, "=")
		low := strings.ToLower(name)
		switch low {
		case "-race", "--race":
			flags.Race = applyBoolFlag(flags.Race, val, hasEq)
		case "-short", "--short":
			flags.Short = applyBoolFlag(flags.Short, val, hasEq)
		case "-msan", "--msan":
			flags.MSan = applyBoolFlag(flags.MSan, val, hasEq)
		case "-asan", "--asan":
			flags.ASan = applyBoolFlag(flags.ASan, val, hasEq)
		case "-cover", "--cover":
			flags.Cover = applyBoolFlag(flags.Cover, val, hasEq)
		case "-v", "--v":
			flags.Verbose = applyBoolFlag(flags.Verbose, val, hasEq)
		case "-covermode", "--covermode", "-coverprofile", "--coverprofile", "-coverpkg", "--coverpkg":
			flags.Cover = true
			if !hasEq && i+1 < len(toks) {
				i++
			}
		case "-tags", "--tags":
			if !hasEq && i+1 < len(toks) {
				i++
				val = toks[i]
			}
			addTags(val)
		case "-run", "--run":
			if !hasEq && i+1 < len(toks) {
				i++
				val = toks[i]
			}
			flags.RunFilter = val
		case "-skip", "--skip":
			if !hasEq && i+1 < len(toks) {
				i++
				val = toks[i]
			}
			flags.SkipFilter = val
		case "-bench", "--bench":
			if !hasEq && i+1 < len(toks) {
				i++
				val = toks[i]
			}
			flags.BenchFilter = val
		case "-count", "--count":
			if !hasEq && i+1 < len(toks) {
				i++
				val = toks[i]
			}
			flags.Count = val
		case "-mod", "--mod":
			if !hasEq && i+1 < len(toks) {
				i++
				val = toks[i]
			}
			flags.ModMode = val
		default:
			if !hasEq && goValueFlags[tok] {
				if i+1 < len(toks) {
					i++
				}
				continue
			}
			if collectTargets && !strings.HasPrefix(tok, "-") {
				flags.PackageTargets = append(flags.PackageTargets, tok)
			}
		}
	}
}

type goToolchainCacheKey struct {
	binPath     string
	size        int64
	modTimeNS   int64
	goos        string
	goarch      string
	gotoolchain string
}

var (
	goToolchainMu    sync.Mutex
	goToolchainCache = make(map[goToolchainCacheKey]string)
)

func resolveGoToolchainVersion(ctx context.Context, provider GoToolchainProvider, explicit string, env []string, envSubset map[string]string, exe string) (string, bool, string) {
	if trimmed := strings.TrimSpace(explicit); trimmed != "" {
		return trimmed, true, ""
	}
	if provider != nil {
		ver, err := provider(ctx, env)
		if err != nil || strings.TrimSpace(ver) == "" {
			reason := "go toolchain unavailable"
			if err != nil {
				reason = fmt.Sprintf("go toolchain probe failed: %v", err)
			}
			return "", false, reason
		}
		return strings.TrimSpace(ver), true, ""
	}

	goBin, lookErr := exec.LookPath("go")
	if lookErr == nil && goBin != "" {
		if info, statErr := os.Stat(goBin); statErr == nil {
			key := goToolchainCacheKey{
				binPath:     goBin,
				size:        info.Size(),
				modTimeNS:   info.ModTime().UnixNano(),
				goos:        envSubset["GOOS"],
				goarch:      envSubset["GOARCH"],
				gotoolchain: envSubset["GOTOOLCHAIN"],
			}
			goToolchainMu.Lock()
			cached, ok := goToolchainCache[key]
			goToolchainMu.Unlock()
			if ok {
				return cached, true, ""
			}

			probeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			cmd := exec.CommandContext(probeCtx, goBin, "env", "GOVERSION", "GOOS", "GOARCH")
			cmd.Env = env
			out, cmdErr := cmd.Output()
			cancel()
			if cmdErr == nil {
				lines := strings.Split(strings.TrimSpace(string(out)), "\n")
				if len(lines) >= 3 && strings.TrimSpace(lines[0]) != "" {
					ver := fmt.Sprintf("%s %s/%s", strings.TrimSpace(lines[0]), strings.TrimSpace(lines[1]), strings.TrimSpace(lines[2]))
					goToolchainMu.Lock()
					goToolchainCache[key] = ver
					goToolchainMu.Unlock()
					return ver, true, ""
				}
			}
		}
	}

	if exe == "go" {
		return "", false, "go toolchain binary missing or unreadable"
	}
	return fmt.Sprintf("%s %s/%s", runtime.Version(), runtime.GOOS, runtime.GOARCH), true, ""
}

func (b *Broker) buildInputManifest(
	ctx context.Context,
	norm NormalizedCommand,
	req RunRequest,
	runClass RunClass,
	cleanScope, scopeKey string,
	baseCommitSHA, treeSHA256, pkgClosureHash string,
	treeUnreadable []string,
) (*InputManifest, error) {
	m := &InputManifest{
		SchemaVersion:       InputManifestSchemaVersion,
		Scope:               cleanScope,
		ScopeKey:            scopeKey,
		RunClass:            runClass,
		WorkspaceTreeSHA256: treeSHA256,
		BaseCommitSHA:       baseCommitSHA,
		PkgClosureHash:      pkgClosureHash,
		CommandArgv:         append([]string(nil), norm.Argv...),
		EnvSubset:           make(map[string]string, len(norm.EnvSubset)),
		ModeFlags:           ExtractExecutionModeFlags(norm.Argv, norm.EnvSubset),
		Complete:            true,
		Mutable:             req.MutableInputs,
	}
	for k, v := range norm.EnvSubset {
		m.EnvSubset[k] = v
	}
	markIncomplete := func(reason string) {
		m.Complete = false
		if m.IncompleteReason == "" {
			m.IncompleteReason = reason
		}
	}

	if req.MutableInputs {
		markIncomplete("mutable inputs declared")
	}
	if strings.TrimSpace(m.WorkspaceTreeSHA256) == "" {
		markIncomplete("missing workspace tree digest")
	}
	if len(treeUnreadable) > 0 {
		markIncomplete("unreadable workspace input: " + treeUnreadable[0])
	}

	var toolProvider GoToolchainProvider
	if b != nil {
		toolProvider = b.cfg.GoToolchainProvider
	}
	exe := ""
	if len(norm.Argv) > 0 {
		exe = norm.Argv[0]
	}
	tcVer, tcOK, tcReason := resolveGoToolchainVersion(ctx, toolProvider, req.GoToolchainVersion, norm.Env, norm.EnvSubset, exe)
	m.GoToolchainVersion = tcVer
	if !tcOK {
		markIncomplete(tcReason)
	}

	siblingRoots, sibOK, sibReason, activeModRoots := discoverAndHashSiblingModules(ctx, norm.WorkspaceDir, norm.EnvSubset["GOWORK"], req.SiblingModuleRoots)
	m.SiblingModuleRoots = siblingRoots
	if !sibOK {
		markIncomplete(sibReason)
	}

	generatedInputs, genOK, genReason, err := collectExplicitInputs(norm.WorkspaceDir, activeModRoots, "generated", req.GeneratedInputs)
	if err != nil {
		return nil, err
	}
	m.GeneratedInputs = generatedInputs
	if !genOK {
		markIncomplete(genReason)
	}

	explicitEmbedded, expEmbOK, expEmbReason, err := collectExplicitInputs(norm.WorkspaceDir, activeModRoots, "embedded", req.EmbeddedInputs)
	if err != nil {
		return nil, err
	}
	discoveredEmbedded, discEmbOK, discEmbReason := discoverAndHashGoEmbedInputs(norm.WorkspaceDir, activeModRoots)
	m.EmbeddedInputs = append(explicitEmbedded, discoveredEmbedded...)
	if !expEmbOK {
		markIncomplete(expEmbReason)
	}
	if !discEmbOK {
		markIncomplete(discEmbReason)
	}

	sortInputRootList(m.SiblingModuleRoots)
	sortInputRootList(m.GeneratedInputs)
	sortInputRootList(m.EmbeddedInputs)
	return m, nil
}

func sortInputRootList(list []InputRootDigest) {
	sort.Slice(list, func(i, j int) bool {
		if list[i].Kind != list[j].Kind {
			return list[i].Kind < list[j].Kind
		}
		return list[i].Path < list[j].Path
	})
}
