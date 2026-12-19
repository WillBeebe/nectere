package faribuild

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
)

const (
	// ManifestName is the filename suffix packages use to declare compiled Fari
	// programs (`fari.gen.json` or `<name>.fari.gen.json`).
	ManifestName = "fari.gen.json"

	// TargetGoHTML compiles a Fari 4 HTML surface package via `faric go -html`.
	TargetGoHTML = "go_html"

	// TargetGoCustody compiles a Fari 4 custody driver package via `faric go -custody`.
	TargetGoCustody = "go_custody"

	// CustodyABI is the supported ABI version for go_custody targets.
	CustodyABI = "fari.custody/1"

	// CustodyProfile is the closed Fari 4 profile for go_custody targets.
	CustodyProfile = "go-custody-v1"
)

// ErrCompilerNotFound is returned by ResolveCompiler(optional=true) when neither
// an explicit compiler path nor a PATH lookup locates faric.
var ErrCompilerNotFound = errors.New("faric compiler not found on PATH")

var errHTMLUnavailable = errors.New("installed faric lacks the go -html target")
var errCustodyUnavailable = errors.New("installed faric lacks the go -custody target")

// Manifest declares one or more Fari-to-Go library targets in a directory.
// Source and Output paths in each Target are relative to the manifest directory.
type Manifest struct {
	Package  string   `json:"package,omitempty"`
	Programs []Target `json:"programs"`
}

// Target declares a single .fari source and the Go file/function to generate.
type Target struct {
	Source  string `json:"source"`
	Kind    string `json:"target,omitempty"`
	ABI     string `json:"abi,omitempty"`
	Package string `json:"package,omitempty"`
	Func    string `json:"func,omitempty"`
	Route   string `json:"route,omitempty"`
	Output  string `json:"output"`
}

// ResolvedTarget is a validated Target with resolved filesystem paths.
type ResolvedTarget struct {
	Target
	ManifestPath string
	SourcePath   string
	OutputPath   string
	DisplaySrc   string
	DisplayOut   string
}

// Options controls library generation and Source SHA256 digest verification.
type Options struct {
	// Faric sets an explicit faric executable path, overriding FARIC and PATH.
	Faric string
	// Auto verifies committed Source SHA256 digests when faric or its
	// HTML/custody target is unavailable on PATH. Explicit compilers remain
	// strict, and go_custody never falls back to digest-only verification in Check mode.
	Auto bool
	// Check verifies outputs without modifying any files on disk.
	Check bool
	// Out receives concise per-target status lines when non-nil.
	Out io.Writer
}

// Result describes what SyncTarget / SyncManifest / SyncTree did for one target.
type Result struct {
	Target       ResolvedTarget
	Action       string // "generated", "unchanged", "verified", or "verified-digest"
	CompilerUsed bool
}

// ResolveCompiler locates the faric binary. An explicit path (via argument or
// FARIC env var) is always required to succeed and never falls back to optional.
// When optional is true and faric is not on PATH, it returns "", ErrCompilerNotFound.
func ResolveCompiler(explicit string, optional bool) (string, error) {
	if explicit != "" {
		return resolveExplicitCompiler(explicit)
	}
	if env := strings.TrimSpace(os.Getenv("FARIC")); env != "" {
		return resolveExplicitCompiler(env)
	}
	path, err := exec.LookPath("faric")
	if err == nil {
		return path, nil
	}
	if optional && errors.Is(err, exec.ErrNotFound) {
		return "", ErrCompilerNotFound
	}
	return "", err
}

func resolveExplicitCompiler(candidate string) (string, error) {
	if strings.ContainsRune(candidate, 0) {
		return "", fmt.Errorf("invalid faric path %q", candidate)
	}
	if strings.ContainsRune(candidate, filepath.Separator) {
		info, err := os.Stat(candidate)
		if err != nil {
			return "", fmt.Errorf("faric %q: %w", candidate, err)
		}
		if info.IsDir() {
			return "", fmt.Errorf("faric %q is a directory", candidate)
		}
		if info.Mode()&0111 == 0 {
			return "", fmt.Errorf("faric %q is not executable", candidate)
		}
		return filepath.Abs(candidate)
	}
	path, err := exec.LookPath(candidate)
	if err != nil {
		return "", fmt.Errorf("faric %q: %w", candidate, err)
	}
	return path, nil
}

// CheckGenerated verifies that data starts with the faric generated header,
// carries the exact SHA-256 hex digest of src, and declares package pkg.
func CheckGenerated(pkg string, src, data []byte) error {
	if !token.IsIdentifier(pkg) || pkg == "_" || pkg == "main" {
		return fmt.Errorf("invalid Go package name %q", pkg)
	}
	if len(data) == 0 {
		return errors.New("missing generated Go output")
	}
	wantSum := fmt.Sprintf("%x", sha256.Sum256(src))

	line1, rest, ok1 := cutHeaderLine(data)
	if !ok1 || !validGeneratedBanner(line1) {
		return errors.New("missing faric generated-code banner")
	}
	line2, body, ok2 := cutHeaderLine(rest)
	if !ok2 {
		return fmt.Errorf("missing Source SHA256 header (want %s)", wantSum)
	}
	gotHex, hasPrefix := strings.CutPrefix(string(line2), "// Source SHA256: ")
	if !hasPrefix || !isLowerHexSHA256(gotHex) {
		return fmt.Errorf("missing or malformed Source SHA256 header (want %s)", wantSum)
	}
	if gotHex != wantSum {
		return fmt.Errorf("stale Source SHA256 (file has %s, source is %s)", gotHex, wantSum)
	}
	trimmed := bytes.TrimSpace(body)
	pkgPrefix := []byte("package " + pkg)
	if !bytes.HasPrefix(trimmed, pkgPrefix) {
		return fmt.Errorf("expected package %s declaration after generated header", pkg)
	}
	afterPkg := trimmed[len(pkgPrefix):]
	if len(afterPkg) > 0 && afterPkg[0] != '\n' && afterPkg[0] != '\r' && afterPkg[0] != ' ' && afterPkg[0] != '\t' && afterPkg[0] != ';' {
		return fmt.Errorf("expected package %s declaration after generated header", pkg)
	}
	return nil
}

func cutHeaderLine(data []byte) ([]byte, []byte, bool) {
	idx := bytes.IndexByte(data, '\n')
	if idx < 0 {
		return nil, nil, false
	}
	line := bytes.TrimSuffix(data[:idx], []byte("\r"))
	return line, data[idx+1:], true
}

func validGeneratedBanner(line []byte) bool {
	const prefix = "// Code generated by faric from Fari source "
	const suffix = ". DO NOT EDIT."
	if !bytes.HasPrefix(line, []byte(prefix)) || !bytes.HasSuffix(line, []byte(suffix)) {
		return false
	}
	ver := line[len(prefix) : len(line)-len(suffix)]
	if len(ver) == 0 {
		return false
	}
	for _, b := range ver {
		if b < '0' || b > '9' {
			return false
		}
	}
	return true
}

func isLowerHexSHA256(s string) bool {
	if len(s) != sha256.Size*2 {
		return false
	}
	_, err := hex.DecodeString(s)
	if err != nil {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'f')) {
			return false
		}
	}
	return true
}

// LoadManifest reads, validates, and resolves a fari.gen.json manifest file.
func LoadManifest(manifestPath string) ([]ResolvedTarget, error) {
	absManifest, err := filepath.Abs(manifestPath)
	if err != nil {
		return nil, err
	}
	raw, err := os.ReadFile(absManifest)
	if err != nil {
		return nil, err
	}
	var m Manifest
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&m); err != nil {
		return nil, fmt.Errorf("%s: decode manifest: %w", manifestPath, err)
	}
	if err := dec.Decode(new(any)); !errors.Is(err, io.EOF) {
		return nil, fmt.Errorf("%s: trailing data after manifest JSON", manifestPath)
	}
	if len(m.Programs) == 0 {
		return nil, fmt.Errorf("%s: manifest declares 0 programs", manifestPath)
	}

	dir := filepath.Dir(absManifest)
	targets := make([]ResolvedTarget, 0, len(m.Programs))
	for i, prog := range m.Programs {
		rt, err := resolveTarget(manifestPath, dir, m.Package, i, prog)
		if err != nil {
			return nil, err
		}
		targets = append(targets, rt)
	}
	return targets, nil
}

func resolveTarget(manifestDisplay, manifestDir, defaultPkg string, idx int, prog Target) (ResolvedTarget, error) {
	if strings.TrimSpace(prog.Source) == "" || filepath.Ext(prog.Source) != ".fari" {
		return ResolvedTarget{}, fmt.Errorf("%s: program[%d] source %q must be a .fari path", manifestDisplay, idx, prog.Source)
	}
	if strings.TrimSpace(prog.Output) == "" || !strings.HasSuffix(prog.Output, "_gen.go") {
		return ResolvedTarget{}, fmt.Errorf("%s: program[%d] output %q must end with _gen.go", manifestDisplay, idx, prog.Output)
	}
	srcAbs := filepath.Clean(filepath.Join(manifestDir, filepath.FromSlash(prog.Source)))
	outAbs := filepath.Clean(filepath.Join(manifestDir, filepath.FromSlash(prog.Output)))

	pkg := strings.TrimSpace(prog.Package)
	if pkg == "" {
		pkg = strings.TrimSpace(defaultPkg)
	}
	if pkg == "" {
		pkg = filepath.Base(filepath.Dir(outAbs))
	}
	if !token.IsIdentifier(pkg) || pkg == "_" || pkg == "main" {
		return ResolvedTarget{}, fmt.Errorf("%s: program[%d] invalid Go package %q", manifestDisplay, idx, pkg)
	}

	switch prog.Kind {
	case "":
		if prog.ABI != "" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] abi requires go_html or go_custody", manifestDisplay, idx)
		}
	case TargetGoHTML:
		if prog.ABI == "" {
			prog.ABI = "fari.html/1"
		}
		if prog.ABI != "fari.html/1" && prog.ABI != "fari.html/2" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] unsupported HTML ABI %q", manifestDisplay, idx, prog.ABI)
		}
		if prog.Func != "" || prog.Route != "" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] go_html does not accept func or route", manifestDisplay, idx)
		}
	case TargetGoCustody:
		if prog.ABI != CustodyABI {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] unsupported custody ABI %q (want %q)", manifestDisplay, idx, prog.ABI, CustodyABI)
		}
		if prog.Func != "" || prog.Route != "" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] go_custody does not accept func or route", manifestDisplay, idx)
		}
	default:
		return ResolvedTarget{}, fmt.Errorf("%s: program[%d] unknown Fari target %q", manifestDisplay, idx, prog.Kind)
	}
	fn := strings.TrimSpace(prog.Func)
	if fn == "" && prog.Kind == "" {
		fn = "Run"
	}
	if fn != "" && (!token.IsIdentifier(fn) || !token.IsExported(fn)) {
		return ResolvedTarget{}, fmt.Errorf("%s: program[%d] Go func %q must be an exported identifier", manifestDisplay, idx, fn)
	}

	route := strings.TrimSpace(prog.Route)
	if route != "" && (!strings.HasPrefix(route, "/") || strings.ContainsAny(route, " \t\r\n")) {
		return ResolvedTarget{}, fmt.Errorf("%s: program[%d] invalid route %q", manifestDisplay, idx, route)
	}

	return ResolvedTarget{
		Target: Target{
			Kind:    prog.Kind,
			ABI:     prog.ABI,
			Source:  prog.Source,
			Package: pkg,
			Func:    fn,
			Route:   route,
			Output:  prog.Output,
		},
		ManifestPath: filepath.Clean(manifestDisplay),
		SourcePath:   srcAbs,
		OutputPath:   outAbs,
		DisplaySrc:   relativizeCwd(srcAbs),
		DisplayOut:   relativizeCwd(outAbs),
	}, nil
}

func relativizeCwd(absPath string) string {
	wd, err := os.Getwd()
	if err == nil {
		if rel, err := filepath.Rel(wd, absPath); err == nil && !strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			return filepath.ToSlash(rel)
		}
	}
	return filepath.ToSlash(absPath)
}

// Discover finds every fari.gen.json and <name>.fari.gen.json manifest under
// roots (including testdata directories), validates targets, and assigns
// root-relative display paths.
func Discover(roots ...string) ([]ResolvedTarget, error) {
	if len(roots) == 0 {
		roots = []string{"."}
	}
	seenManifests := make(map[string]bool)
	seenOutputs := make(map[string]string)
	var all []ResolvedTarget

	for _, root := range roots {
		absRoot, err := filepath.Abs(root)
		if err != nil {
			return nil, err
		}
		err = filepath.WalkDir(absRoot, func(path string, entry fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if entry.IsDir() {
				if path != absRoot {
					switch entry.Name() {
					case ".git", ".snapshot", ".gemini", "dist", "node_modules", "vendor":
						return fs.SkipDir
					}
				}
				return nil
			}
			if !isManifestFile(entry.Name()) {
				return nil
			}
			realManifest := path
			if eval, evalErr := filepath.EvalSymlinks(path); evalErr == nil {
				realManifest = eval
			}
			if seenManifests[realManifest] {
				return nil
			}
			seenManifests[realManifest] = true

			displayManifest := relativize(absRoot, path)
			targets, err := LoadManifest(path)
			if err != nil {
				return err
			}
			for _, t := range targets {
				t.ManifestPath = displayManifest
				t.DisplaySrc = relativize(absRoot, t.SourcePath)
				t.DisplayOut = relativize(absRoot, t.OutputPath)
				if prev, dup := seenOutputs[t.OutputPath]; dup {
					return fmt.Errorf("duplicate generated output %s declared in %s and %s", t.DisplayOut, prev, displayManifest)
				}
				seenOutputs[t.OutputPath] = displayManifest
				all = append(all, t)
			}
			return nil
		})
		if err != nil {
			return nil, err
		}
	}

	slices.SortFunc(all, func(a, b ResolvedTarget) int {
		if c := strings.Compare(a.ManifestPath, b.ManifestPath); c != 0 {
			return c
		}
		return strings.Compare(a.OutputPath, b.OutputPath)
	})
	return all, nil
}

func isManifestFile(name string) bool {
	if name == ManifestName {
		return true
	}
	prefix, ok := strings.CutSuffix(name, "."+ManifestName)
	return ok && prefix != ""
}

func relativize(root, target string) string {
	if rel, err := filepath.Rel(root, target); err == nil {
		return filepath.ToSlash(rel)
	}
	return filepath.ToSlash(target)
}

// Check the target as well as the source digest. The same input can have
// multiple Go representations with different host requirements.
func (t ResolvedTarget) checkGenerated(src, data []byte) error {
	if err := CheckGenerated(t.Package, src, data); err != nil {
		return err
	}
	switch t.Kind {
	case "":
		return nil
	case TargetGoHTML:
		for _, decl := range []string{
			`const FariTarget = "go_html"`,
			fmt.Sprintf("const FariABI = %q", t.ABI),
			`const FariProfile = "dashboard-v1"`,
		} {
			if !bytes.Contains(data, []byte("\n"+decl+"\n")) {
				return fmt.Errorf("missing generated HTML contract declaration %s", decl)
			}
		}
		return nil
	case TargetGoCustody:
		return t.checkCustodyGenerated(src, data)
	default:
		return fmt.Errorf("unknown Fari target %q", t.Kind)
	}
}

func (t ResolvedTarget) checkCustodyGenerated(src, data []byte) error {
	if t.ABI != CustodyABI {
		return fmt.Errorf("unsupported or stale custody ABI %q (want %q)", t.ABI, CustodyABI)
	}
	line1, _, ok := cutHeaderLine(data)
	if !ok || string(line1) != "// Code generated by faric from Fari source 4. DO NOT EDIT." {
		return errors.New("go_custody output must declare Fari source 4 banner")
	}

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, t.DisplayOut, data, 0)
	if err != nil {
		return fmt.Errorf("invalid generated go_custody Go source: %w", err)
	}
	if file.Name == nil || file.Name.Name != t.Package {
		gotPkg := ""
		if file.Name != nil {
			gotPkg = file.Name.Name
		}
		return fmt.Errorf("expected package %s declaration, got %q", t.Package, gotPkg)
	}

	type constFound struct {
		count    int
		validStr bool
		value    string
	}
	found := map[string]*constFound{
		"CustodyABI":     {},
		"CustodyProfile": {},
		"SourceSHA256":   {},
	}
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.CONST {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok {
				continue
			}
			for i, ident := range vs.Names {
				entry, tracked := found[ident.Name]
				if !tracked {
					continue
				}
				entry.count++
				if i < len(vs.Values) {
					if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
						if unquoted, err := strconv.Unquote(lit.Value); err == nil {
							entry.validStr = true
							entry.value = unquoted
						}
					}
				}
			}
		}
	}

	checkConst := func(name, want, mismatchLabel string) error {
		entry := found[name]
		if entry.count == 0 {
			return fmt.Errorf("missing generated custody contract declaration const %s = %q", name, want)
		}
		if entry.count > 1 {
			return fmt.Errorf("duplicate generated custody contract declaration const %s", name)
		}
		if !entry.validStr {
			return fmt.Errorf("generated custody contract const %s must be a string literal", name)
		}
		if entry.value != want {
			return fmt.Errorf("%s %s %q (want %q)", mismatchLabel, name, entry.value, want)
		}
		return nil
	}

	if err := checkConst("CustodyABI", t.ABI, "stale or mismatched"); err != nil {
		return err
	}
	if err := checkConst("CustodyProfile", CustodyProfile, "mismatched"); err != nil {
		return err
	}
	wantSum := fmt.Sprintf("%x", sha256.Sum256(src))
	if err := checkConst("SourceSHA256", wantSum, "stale"); err != nil {
		return err
	}
	return nil
}

func isMissingFlagError(msg, flagName string) bool {
	want := "flag provided but not defined: -" + flagName
	for _, line := range strings.Split(msg, "\n") {
		line = strings.TrimSpace(line)
		if line == want || line == "faric: "+want {
			return true
		}
	}
	return false
}

// Generate compiles t using faric go and validates the emitted Go source.
func Generate(faric string, t ResolvedTarget) ([]byte, error) {
	if faric == "" {
		return nil, ErrCompilerNotFound
	}
	if !token.IsIdentifier(t.Package) || t.Package == "_" || t.Package == "main" {
		return nil, fmt.Errorf("invalid Go package name %q", t.Package)
	}
	var args []string
	switch t.Kind {
	case "":
		args = []string{"go", "-package", t.Package, "-func", t.Func}
		if t.Route != "" {
			args = append(args, "-route", t.Route)
		}
	case TargetGoHTML:
		args = []string{"go", "-html", "-package", t.Package}
		if t.Route != "" {
			args = append(args, "-route", t.Route)
		}
	case TargetGoCustody:
		if t.ABI != CustodyABI {
			return nil, fmt.Errorf("unsupported or stale custody ABI %q (want %q)", t.ABI, CustodyABI)
		}
		if t.Func != "" || t.Route != "" {
			return nil, errors.New("go_custody does not accept func or route")
		}
		args = []string{"go", "-custody", "-package", t.Package}
	default:
		return nil, fmt.Errorf("unknown Fari target %q", t.Kind)
	}
	src, err := os.ReadFile(t.SourcePath)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", t.DisplaySrc, err)
	}
	args = append(args, t.SourcePath)

	var stdout, stderr bytes.Buffer
	cmd := exec.Command(faric, args...)
	cmd.Stdout = &stdout
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if t.Kind == TargetGoHTML && isMissingFlagError(msg, "html") {
			return nil, errHTMLUnavailable
		}
		if t.Kind == TargetGoCustody && isMissingFlagError(msg, "custody") {
			return nil, errCustodyUnavailable
		}
		if msg != "" {
			return nil, fmt.Errorf("faric %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return nil, fmt.Errorf("faric %s: %w", strings.Join(args, " "), err)
	}
	data := stdout.Bytes()
	if err := t.checkGenerated(src, data); err != nil {
		return nil, fmt.Errorf("faric output for %s invalid: %w", t.DisplaySrc, err)
	}
	return data, nil
}

// VerifyDigest checks that t.OutputPath exists and matches the current Source
// SHA256 digest and Go package of t.SourcePath.
func VerifyDigest(t ResolvedTarget) error {
	src, err := os.ReadFile(t.SourcePath)
	if err != nil {
		return fmt.Errorf("read %s: %w", t.DisplaySrc, err)
	}
	current, err := os.ReadFile(t.OutputPath)
	if os.IsNotExist(err) {
		return fmt.Errorf("%s: missing generated Go file for %s; run \"make generate-fari\" with faric installed", t.DisplayOut, t.DisplaySrc)
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", t.DisplayOut, err)
	}
	if err := t.checkGenerated(src, current); err != nil {
		return fmt.Errorf("%s for %s: %w; run \"make generate-fari\" with faric installed", t.DisplayOut, t.DisplaySrc, err)
	}
	return nil
}

// SyncTarget regenerates or digest-verifies one declared target using faric if
// already resolved, or digest verification when compilerPath is empty.
func syncTargetWithCompiler(t ResolvedTarget, compilerPath string, opts Options) (Result, error) {
	res := Result{Target: t}
	explicitCompiler := opts.Faric != "" || strings.TrimSpace(os.Getenv("FARIC")) != ""

	// Release check mode for go_custody must run a real compiler; never fall
	// back to digest-only verification when faric is missing.
	if t.Kind == TargetGoCustody && opts.Check && compilerPath == "" {
		return res, fmt.Errorf("%s: go_custody check requires faric compiler (digest-only fallback disabled in check mode): %w", t.DisplayOut, ErrCompilerNotFound)
	}

	var data []byte
	var err error
	if compilerPath != "" {
		data, err = Generate(compilerPath, t)
	}
	// Release check mode for go_custody fails closed on any compiler error,
	// including an installed faric lacking -custody or emitting a stale ABI.
	if t.Kind == TargetGoCustody && opts.Check && err != nil {
		return res, err
	}

	// A faric discovered on PATH may predate HTML or custody targets during
	// non-check auto builds. Never hide a source diagnostic or a failure from
	// an explicitly chosen compiler.
	allowUnavailableFallback := opts.Auto && !explicitCompiler &&
		(errors.Is(err, errHTMLUnavailable) || (!opts.Check && errors.Is(err, errCustodyUnavailable)))
	if compilerPath == "" || allowUnavailableFallback {
		if err := VerifyDigest(t); err != nil {
			return res, err
		}
		res.Action = "verified-digest"
		logResult(opts.Out, res)
		return res, nil
	}

	if err != nil {
		return res, err
	}
	res.CompilerUsed = true

	if opts.Check {
		current, err := os.ReadFile(t.OutputPath)
		if err != nil {
			return res, fmt.Errorf("%s: %w", t.DisplayOut, err)
		}
		if !bytes.Equal(current, data) {
			return res, fmt.Errorf("%s is out of date for %s; run \"make generate-fari\" with faric installed", t.DisplayOut, t.DisplaySrc)
		}
		res.Action = "verified"
		logResult(opts.Out, res)
		return res, nil
	}

	changed, err := PublishIfChanged(t.OutputPath, data)
	if err != nil {
		return res, fmt.Errorf("publish %s: %w", t.DisplayOut, err)
	}
	if changed {
		res.Action = "generated"
	} else {
		res.Action = "unchanged"
	}
	logResult(opts.Out, res)
	return res, nil
}

// SyncTarget runs or verifies a single ResolvedTarget according to opts.
func SyncTarget(t ResolvedTarget, opts Options) (Result, error) {
	compilerPath, err := resolveCompilerForSync(opts)
	if err != nil {
		return Result{Target: t}, err
	}
	return syncTargetWithCompiler(t, compilerPath, opts)
}

// SyncManifest loads manifestPath and synchronizes every target declared in it.
func SyncManifest(manifestPath string, opts Options) ([]Result, error) {
	targets, err := LoadManifest(manifestPath)
	if err != nil {
		return nil, err
	}
	return syncTargets(targets, opts)
}

// SyncTree discovers all fari.gen.json manifests under roots and synchronizes every target.
func SyncTree(roots []string, opts Options) ([]Result, error) {
	targets, err := Discover(roots...)
	if err != nil {
		return nil, err
	}
	if len(targets) == 0 {
		return nil, fmt.Errorf("no %s manifests found", ManifestName)
	}
	return syncTargets(targets, opts)
}

func resolveCompilerForSync(opts Options) (string, error) {
	compilerPath, err := ResolveCompiler(opts.Faric, opts.Auto)
	if err != nil {
		if opts.Auto && errors.Is(err, ErrCompilerNotFound) {
			return "", nil
		}
		return "", err
	}
	return compilerPath, nil
}

func syncTargets(targets []ResolvedTarget, opts Options) ([]Result, error) {
	compilerPath, err := resolveCompilerForSync(opts)
	if err != nil {
		return nil, err
	}
	results := make([]Result, 0, len(targets))
	var errs []error
	for _, t := range targets {
		res, terr := syncTargetWithCompiler(t, compilerPath, opts)
		results = append(results, res)
		if terr != nil {
			errs = append(errs, terr)
		}
	}
	return results, errors.Join(errs...)
}

func logResult(out io.Writer, res Result) {
	if out == nil {
		return
	}
	dest := res.Target.Package + "." + res.Target.Func
	switch res.Target.Kind {
	case TargetGoHTML:
		dest = res.Target.Package + " (go_html)"
	case TargetGoCustody:
		dest = res.Target.Package + " (go_custody)"
	}
	fmt.Fprintf(out, "faribuild: %s %s (%s -> %s)\n", res.Action, res.Target.DisplayOut, res.Target.DisplaySrc, dest)
}
