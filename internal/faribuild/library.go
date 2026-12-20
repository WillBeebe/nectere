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

// Target declares a single .fari source and the output artifact to generate.
type Target struct {
	Source        string   `json:"source"`
	Kind          string   `json:"target,omitempty"`
	ABI           string   `json:"abi,omitempty"`
	Package       string   `json:"package,omitempty"`
	Func          string   `json:"func,omitempty"`
	Route         string   `json:"route,omitempty"`
	Output        string   `json:"output"`
	Format        string   `json:"format,omitempty"`
	Global        string   `json:"global,omitempty"`
	DTS           bool     `json:"dts,omitempty"`
	DTSOutput     string   `json:"dts_output,omitempty"`
	JSDoc         bool     `json:"jsdoc,omitempty"`
	Table         bool     `json:"table,omitempty"`
	SourceMap     bool     `json:"sourcemap,omitempty"`
	Mode          string   `json:"mode,omitempty"`
	Runtime       string   `json:"runtime,omitempty"`
	CSS           []string `json:"css,omitempty"`
	Stubs         bool     `json:"stubs,omitempty"`
	Async         bool     `json:"async,omitempty"`
	OptimizeTable bool     `json:"optimize_table,omitempty"`
	RouteAdapter  string   `json:"route_adapter,omitempty"`
}

// ResolvedTarget is a validated Target with resolved filesystem paths.
type ResolvedTarget struct {
	Target
	ManifestPath  string
	SourcePath    string
	OutputPath    string
	DTSOutputPath string
	MapOutputPath string
	PYIOutputPath string
	CSSPaths      []string
	DisplaySrc    string
	DisplayOut    string
}

// Options controls library generation and Source SHA256 digest verification.
type Options struct {
	// Faric sets an explicit faric executable path, overriding FARIC and PATH.
	Faric string
	// WireDir overrides the fari/wire checkout path when BuildCompiler is true.
	WireDir string
	// BuildCompiler builds cmd/faric into a temporary directory when neither Faric,
	// FARIC, nor PATH provides a faric binary.
	BuildCompiler bool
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

func rejectNonGoOptions(manifestDisplay string, idx int, prog Target) error {
	if prog.Format != "" || prog.Global != "" || prog.DTS || prog.DTSOutput != "" ||
		prog.JSDoc || prog.Table || prog.SourceMap || prog.Mode != "" ||
		prog.Runtime != "" || len(prog.CSS) > 0 || prog.Stubs || prog.Async ||
		prog.OptimizeTable || prog.RouteAdapter != "" {
		return fmt.Errorf("%s: program[%d] option not valid for target %q", manifestDisplay, idx, prog.Kind)
	}
	return nil
}

func resolveTarget(manifestDisplay, manifestDir, defaultPkg string, idx int, prog Target) (ResolvedTarget, error) {
	srcExt := filepath.Ext(prog.Source)
	switch prog.Kind {
	case TargetJS, TargetWebEmbed, TargetPython:
		if strings.TrimSpace(prog.Source) == "" || (srcExt != ".fari" && srcExt != ".wav") {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] source %q must be a .fari or .wav path", manifestDisplay, idx, prog.Source)
		}
	default:
		if strings.TrimSpace(prog.Source) == "" || srcExt != ".fari" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] source %q must be a .fari path", manifestDisplay, idx, prog.Source)
		}
	}

	srcAbs := filepath.Clean(filepath.Join(manifestDir, filepath.FromSlash(prog.Source)))
	outAbs := filepath.Clean(filepath.Join(manifestDir, filepath.FromSlash(prog.Output)))

	switch prog.Kind {
	case TargetJS:
		if prog.ABI != "" || prog.Func != "" || prog.Route != "" || prog.Package != "" ||
			prog.Mode != "" || prog.Runtime != "" || len(prog.CSS) > 0 ||
			prog.Stubs || prog.Async || prog.OptimizeTable || prog.RouteAdapter != "" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] js target has unsupported fields", manifestDisplay, idx)
		}
		if strings.TrimSpace(prog.Output) == "" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] missing js output path", manifestDisplay, idx)
		}
		normJS, _, err := normalizeJSOptions(prog.Output, JSOptions{
			Format:    prog.Format,
			Global:    prog.Global,
			DTS:       prog.DTS || prog.DTSOutput != "",
			JSDoc:     prog.JSDoc,
			Table:     prog.Table,
			SourceMap: prog.SourceMap,
		})
		if err != nil {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] %w", manifestDisplay, idx, err)
		}
		prog.Format = normJS.Format
		prog.Global = normJS.Global
		prog.DTS = normJS.DTS
		var dtsAbs, mapAbs string
		if prog.DTS {
			dtsRel := prog.DTSOutput
			if dtsRel == "" {
				dtsRel = strings.TrimSuffix(prog.Output, filepath.Ext(prog.Output)) + ".d.ts"
			}
			if !strings.HasSuffix(dtsRel, ".d.ts") {
				return ResolvedTarget{}, fmt.Errorf("%s: program[%d] dts_output %q must end with .d.ts", manifestDisplay, idx, dtsRel)
			}
			dtsAbs = filepath.Clean(filepath.Join(manifestDir, filepath.FromSlash(dtsRel)))
			if dtsAbs == outAbs {
				return ResolvedTarget{}, fmt.Errorf("%s: program[%d] dts_output must differ from output", manifestDisplay, idx)
			}
			prog.DTSOutput = dtsRel
		}
		if prog.SourceMap {
			mapAbs = outAbs + ".map"
		}
		prog.Func = ""
		prog.Route = ""
		return ResolvedTarget{
			Target:        prog,
			ManifestPath:  filepath.Clean(manifestDisplay),
			SourcePath:    srcAbs,
			OutputPath:    outAbs,
			DTSOutputPath: dtsAbs,
			MapOutputPath: mapAbs,
			DisplaySrc:    relativizeCwd(srcAbs),
			DisplayOut:    relativizeCwd(outAbs),
		}, nil

	case TargetWebEmbed:
		if prog.ABI != "" || prog.Func != "" || prog.Route != "" ||
			prog.Format != "" || prog.Global != "" || prog.DTS || prog.DTSOutput != "" ||
			prog.JSDoc || prog.Table || prog.Stubs || prog.Async || prog.OptimizeTable || prog.RouteAdapter != "" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] web_embed target has unsupported fields", manifestDisplay, idx)
		}
		if strings.TrimSpace(prog.Output) == "" || filepath.Ext(prog.Output) != ".go" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] web_embed output %q must end with .go", manifestDisplay, idx, prog.Output)
		}
		if prog.Mode == "" {
			prog.Mode = WebModeEmbed
		}
		if prog.Mode != WebModeEmbed {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] web_embed mode must be %q", manifestDisplay, idx, WebModeEmbed)
		}
		switch prog.Runtime {
		case "", WebRuntimeJS, WebRuntimeWasm, WebRuntimeHybrid:
		default:
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] unsupported web runtime %q", manifestDisplay, idx, prog.Runtime)
		}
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
		prog.Package = pkg
		cssPaths := make([]string, 0, len(prog.CSS))
		for _, c := range prog.CSS {
			if strings.TrimSpace(c) == "" || filepath.Ext(c) != ".fari" {
				return ResolvedTarget{}, fmt.Errorf("%s: program[%d] css path %q must be a .fari file", manifestDisplay, idx, c)
			}
			cssPaths = append(cssPaths, filepath.Clean(filepath.Join(manifestDir, filepath.FromSlash(c))))
		}
		return ResolvedTarget{
			Target:       prog,
			ManifestPath: filepath.Clean(manifestDisplay),
			SourcePath:   srcAbs,
			OutputPath:   outAbs,
			CSSPaths:     cssPaths,
			DisplaySrc:   relativizeCwd(srcAbs),
			DisplayOut:   relativizeCwd(outAbs),
		}, nil

	case TargetPython:
		if prog.ABI != "" || prog.Func != "" || prog.Route != "" ||
			prog.Format != "" || prog.Global != "" || prog.DTS || prog.DTSOutput != "" ||
			prog.JSDoc || prog.Table || prog.SourceMap || prog.Mode != "" || prog.Runtime != "" || len(prog.CSS) > 0 {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] python target has unsupported fields", manifestDisplay, idx)
		}
		if strings.TrimSpace(prog.Output) == "" || filepath.Ext(prog.Output) != ".py" {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] python output %q must end with .py", manifestDisplay, idx, prog.Output)
		}
		prog.Package = strings.TrimSpace(prog.Package)
		if err := validatePythonPackage(prog.Package); err != nil {
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] %w", manifestDisplay, idx, err)
		}
		switch prog.RouteAdapter {
		case "", "wsgi", "asgi", "http":
		default:
			return ResolvedTarget{}, fmt.Errorf("%s: program[%d] unsupported route_adapter %q", manifestDisplay, idx, prog.RouteAdapter)
		}
		var pyiAbs string
		if prog.Stubs {
			pyiAbs = strings.TrimSuffix(outAbs, ".py") + ".pyi"
		}
		return ResolvedTarget{
			Target:        prog,
			ManifestPath:  filepath.Clean(manifestDisplay),
			SourcePath:    srcAbs,
			OutputPath:    outAbs,
			PYIOutputPath: pyiAbs,
			DisplaySrc:    relativizeCwd(srcAbs),
			DisplayOut:    relativizeCwd(outAbs),
		}, nil
	}

	if err := rejectNonGoOptions(manifestDisplay, idx, prog); err != nil {
		return ResolvedTarget{}, err
	}
	if strings.TrimSpace(prog.Output) == "" || !strings.HasSuffix(prog.Output, "_gen.go") {
		return ResolvedTarget{}, fmt.Errorf("%s: program[%d] output %q must end with _gen.go", manifestDisplay, idx, prog.Output)
	}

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
		if _, ok := htmlProfileForABI(prog.ABI); !ok {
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
	switch t.Kind {
	case TargetJS:
		verifySrc := src
		if filepath.Ext(t.SourcePath) == ".wav" {
			verifySrc = nil
		}
		return CheckJSGenerated(verifySrc, data, nil, nil, t.jsOptions())
	case TargetWebEmbed:
		verifySrc := src
		if filepath.Ext(t.SourcePath) == ".wav" {
			verifySrc = nil
		}
		return CheckWebEmbedGenerated(t.Package, verifySrc, data, t.webEmbedOptions())
	case TargetPython:
		verifySrc := src
		if filepath.Ext(t.SourcePath) == ".wav" {
			verifySrc = nil
		}
		return CheckPythonGenerated(verifySrc, data, nil, PythonOptions{
			Package:       t.Package,
			Async:         t.Async,
			OptimizeTable: t.OptimizeTable,
			RouteAdapter:  t.RouteAdapter,
		})
	}
	if err := CheckGenerated(t.Package, src, data); err != nil {
		return err
	}
	switch t.Kind {
	case "":
		return nil
	case TargetGoHTML:
		profile, ok := htmlProfileForABI(t.ABI)
		if !ok {
			return fmt.Errorf("unsupported HTML ABI %q", t.ABI)
		}
		for _, decl := range []string{
			`const FariTarget = "go_html"`,
			fmt.Sprintf("const FariABI = %q", t.ABI),
			fmt.Sprintf("const FariProfile = %q", profile),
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

func htmlProfileForABI(abi string) (string, bool) {
	switch abi {
	case "fari.html/1", "fari.html/2":
		return "dashboard-v1", true
	case "fari.html/3":
		return "surface-v3", true
	default:
		return "", false
	}
}

func (t ResolvedTarget) jsOptions() JSOptions {
	return JSOptions{
		Format:    t.Format,
		Global:    t.Global,
		DTS:       t.DTS,
		JSDoc:     t.JSDoc,
		Table:     t.Table,
		SourceMap: t.SourceMap,
	}
}

func (t ResolvedTarget) webEmbedOptions() WebEmbedOptions {
	return WebEmbedOptions{
		Package:   t.Package,
		Runtime:   t.Runtime,
		CSSFiles:  t.CSSPaths,
		SourceMap: t.SourceMap,
	}
}

func (t ResolvedTarget) pythonOptions() PythonOptions {
	return PythonOptions{
		Package:       t.Package,
		Stubs:         t.Stubs,
		Async:         t.Async,
		OptimizeTable: t.OptimizeTable,
		RouteAdapter:  t.RouteAdapter,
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

// Generate compiles t using faric and validates the emitted artifact.
func Generate(faric string, t ResolvedTarget) ([]byte, error) {
	switch t.Kind {
	case TargetJS:
		res, err := GenerateJS(faric, t.SourcePath, t.OutputPath, t.jsOptions())
		return res.Code, err
	case TargetWebEmbed:
		return GenerateWebEmbed(faric, t.SourcePath, t.webEmbedOptions())
	case TargetPython:
		res, err := GeneratePython(faric, t.SourcePath, t.pythonOptions())
		return res.Code, err
	}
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
		if _, ok := htmlProfileForABI(t.ABI); !ok {
			return nil, fmt.Errorf("unsupported HTML ABI %q", t.ABI)
		}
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

// VerifyDigest checks that t.OutputPath (and any companion artifacts) exists
// and matches the current Source SHA256 digest and target metadata.
func VerifyDigest(t ResolvedTarget) error {
	src, err := os.ReadFile(t.SourcePath)
	if err != nil {
		return fmt.Errorf("read %s: %w", t.DisplaySrc, err)
	}
	current, err := os.ReadFile(t.OutputPath)
	if os.IsNotExist(err) {
		return fmt.Errorf("%s: missing generated output for %s (missing generated Go file); run \"make generate-fari\" with faric installed", t.DisplayOut, t.DisplaySrc)
	}
	if err != nil {
		return fmt.Errorf("read %s: %w", t.DisplayOut, err)
	}
	verifySrc := src
	if filepath.Ext(t.SourcePath) == ".wav" {
		verifySrc = nil
	}
	switch t.Kind {
	case TargetJS:
		var dts, sm []byte
		if t.DTSOutputPath != "" {
			dts, err = os.ReadFile(t.DTSOutputPath)
			if err != nil {
				return fmt.Errorf("read %s for %s: %w", t.DTSOutputPath, t.DisplaySrc, err)
			}
		}
		if t.MapOutputPath != "" {
			sm, err = os.ReadFile(t.MapOutputPath)
			if err != nil {
				return fmt.Errorf("read %s for %s: %w", t.MapOutputPath, t.DisplaySrc, err)
			}
		}
		if err := CheckJSGenerated(verifySrc, current, dts, sm, t.jsOptions()); err != nil {
			return fmt.Errorf("%s for %s: %w", t.DisplayOut, t.DisplaySrc, err)
		}
		return nil
	case TargetPython:
		var stubs []byte
		if t.PYIOutputPath != "" {
			stubs, err = os.ReadFile(t.PYIOutputPath)
			if err != nil {
				return fmt.Errorf("read %s for %s: %w", t.PYIOutputPath, t.DisplaySrc, err)
			}
		}
		if err := CheckPythonGenerated(verifySrc, current, stubs, t.pythonOptions()); err != nil {
			return fmt.Errorf("%s for %s: %w", t.DisplayOut, t.DisplaySrc, err)
		}
		return nil
	}
	if err := t.checkGenerated(src, current); err != nil {
		return fmt.Errorf("%s for %s: %w; run \"make generate-fari\" with faric installed", t.DisplayOut, t.DisplaySrc, err)
	}
	return nil
}

type generatedArtifact struct {
	path string
	data []byte
}

func generateArtifacts(faric string, t ResolvedTarget) ([]generatedArtifact, error) {
	switch t.Kind {
	case TargetJS:
		res, err := GenerateJS(faric, t.SourcePath, t.OutputPath, t.jsOptions())
		if err != nil {
			return nil, err
		}
		artifacts := []generatedArtifact{{path: t.OutputPath, data: res.Code}}
		if t.DTSOutputPath != "" {
			artifacts = append(artifacts, generatedArtifact{path: t.DTSOutputPath, data: res.DTS})
		}
		if t.MapOutputPath != "" {
			artifacts = append(artifacts, generatedArtifact{path: t.MapOutputPath, data: res.SourceMap})
		}
		return artifacts, nil
	case TargetPython:
		res, err := GeneratePython(faric, t.SourcePath, t.pythonOptions())
		if err != nil {
			return nil, err
		}
		artifacts := []generatedArtifact{{path: t.OutputPath, data: res.Code}}
		if t.PYIOutputPath != "" {
			artifacts = append(artifacts, generatedArtifact{path: t.PYIOutputPath, data: res.Stubs})
		}
		return artifacts, nil
	default:
		data, err := Generate(faric, t)
		if err != nil {
			return nil, err
		}
		return []generatedArtifact{{path: t.OutputPath, data: data}}, nil
	}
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

	var artifacts []generatedArtifact
	var err error
	if compilerPath != "" {
		artifacts, err = generateArtifacts(compilerPath, t)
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
		for _, a := range artifacts {
			current, err := os.ReadFile(a.path)
			if err != nil {
				return res, fmt.Errorf("%s: %w", a.path, err)
			}
			if !bytes.Equal(current, a.data) {
				return res, fmt.Errorf("%s is out of date for %s; run \"make generate-fari\" with faric installed", a.path, t.DisplaySrc)
			}
		}
		res.Action = "verified"
		logResult(opts.Out, res)
		return res, nil
	}

	anyChanged := false
	for _, a := range artifacts {
		changed, err := PublishIfChanged(a.path, a.data)
		if err != nil {
			return res, fmt.Errorf("publish %s: %w", a.path, err)
		}
		if changed {
			anyChanged = true
		}
	}
	if anyChanged {
		res.Action = "generated"
	} else {
		res.Action = "unchanged"
	}
	logResult(opts.Out, res)
	return res, nil
}

// SyncTarget runs or verifies a single ResolvedTarget according to opts.
func SyncTarget(t ResolvedTarget, opts Options) (Result, error) {
	compilerPath, cleanup, err := resolveCompilerForSync(opts)
	if err != nil {
		return Result{Target: t}, err
	}
	defer cleanup()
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

func resolveCompilerForSync(opts Options) (string, func(), error) {
	compilerPath, cleanup, err := ResolveOrBuildCompiler(opts.Faric, opts.WireDir, opts.BuildCompiler)
	if err != nil {
		if opts.Auto && errors.Is(err, ErrCompilerNotFound) {
			return "", func() {}, nil
		}
		return "", func() {}, err
	}
	return compilerPath, cleanup, nil
}

func syncTargets(targets []ResolvedTarget, opts Options) ([]Result, error) {
	compilerPath, cleanup, err := resolveCompilerForSync(opts)
	if err != nil {
		return nil, err
	}
	defer cleanup()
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
	case TargetJS:
		dest = res.Target.Format + " (js)"
	case TargetWebEmbed:
		dest = res.Target.Package + " (web_embed)"
	case TargetPython:
		dest = "python"
		if res.Target.Package != "" {
			dest = res.Target.Package + " (python)"
		}
	}
	fmt.Fprintf(out, "faribuild: %s %s (%s -> %s)\n", res.Action, res.Target.DisplayOut, res.Target.DisplaySrc, dest)
}
