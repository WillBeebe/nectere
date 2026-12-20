package faribuild

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
)

const (
	// TargetJS compiles a Fari 4 module, surface, or stylesheet via `faric js`.
	TargetJS = "js"
	// TargetWebEmbed compiles a Fari 4 web app via `faric web -mode embed`.
	TargetWebEmbed = "web_embed"
	// TargetPython compiles a Fari program or schema module via `faric python`.
	TargetPython = "python"

	JSFormatESM  = "esm"
	JSFormatCJS  = "cjs"
	JSFormatIIFE = "iife"

	WebModeEmbed     = "embed"
	WebRuntimeJS     = "js"
	WebRuntimeWasm   = "wasm"
	WebRuntimeHybrid = "hybrid"
)

// JSOptions configures `faric js` code generation and validation.
type JSOptions struct {
	Format    string
	Global    string
	DTS       bool
	JSDoc     bool
	Table     bool
	SourceMap bool
}

// JSResult holds the compiled JavaScript output and optional companion artifacts.
type JSResult struct {
	Code      []byte
	DTS       []byte
	SourceMap []byte
}

// WebEmbedOptions configures `faric web -mode embed` code generation and validation.
type WebEmbedOptions struct {
	Package   string
	Runtime   string
	CSSFiles  []string
	SourceMap bool
}

// PythonOptions configures `faric python` code generation and validation.
type PythonOptions struct {
	Package       string
	Stubs         bool
	Async         bool
	OptimizeTable bool
	RouteAdapter  string
}

// PythonResult holds generated Python source and optional .pyi type stubs.
type PythonResult struct {
	Code  []byte
	Stubs []byte
}

func normalizeJSOptions(outName string, opts JSOptions) (JSOptions, string, error) {
	format := strings.TrimSpace(opts.Format)
	if format == "" {
		switch filepath.Ext(outName) {
		case ".cjs":
			format = JSFormatCJS
		default:
			format = JSFormatESM
		}
	}
	switch format {
	case JSFormatESM, JSFormatCJS, JSFormatIIFE:
	default:
		return JSOptions{}, "", fmt.Errorf("unsupported js format %q (want esm, cjs, or iife)", format)
	}
	opts.Format = format
	opts.Global = strings.TrimSpace(opts.Global)
	if opts.Global != "" && format != JSFormatIIFE {
		return JSOptions{}, "", errors.New("js global is only valid with format iife")
	}

	base := filepath.Base(outName)
	ext := filepath.Ext(base)
	switch ext {
	case ".mjs", ".js", ".cjs":
	case ".", "":
		switch format {
		case JSFormatCJS:
			base = "module.cjs"
		case JSFormatIIFE:
			base = "module.js"
		default:
			base = "module.mjs"
		}
	default:
		return JSOptions{}, "", fmt.Errorf("js output %q must end with .mjs, .js, or .cjs", outName)
	}
	return opts, base, nil
}

// GenerateJS compiles sourcePath via `faric js` into an isolated temp directory,
// avoiding O_EXCL collisions, and verifies banners, SHA-256 digests, and companions.
func GenerateJS(faric, sourcePath, outName string, opts JSOptions) (JSResult, error) {
	if faric == "" {
		return JSResult{}, ErrCompilerNotFound
	}
	srcExt := filepath.Ext(sourcePath)
	if srcExt != ".fari" && srcExt != ".wav" {
		return JSResult{}, fmt.Errorf("js source %q must be .fari or .wav", sourcePath)
	}
	normOpts, tmpBaseName, err := normalizeJSOptions(outName, opts)
	if err != nil {
		return JSResult{}, err
	}
	src, err := os.ReadFile(sourcePath)
	if err != nil {
		return JSResult{}, fmt.Errorf("read %s: %w", sourcePath, err)
	}

	tmpDir, err := os.MkdirTemp("", "faribuild-js-*")
	if err != nil {
		return JSResult{}, err
	}
	defer os.RemoveAll(tmpDir)

	tmpOut := filepath.Join(tmpDir, tmpBaseName)
	args := []string{"js", "-format", normOpts.Format}
	if normOpts.Global != "" {
		args = append(args, "-global", normOpts.Global)
	}
	if normOpts.DTS {
		args = append(args, "-dts")
	}
	if normOpts.JSDoc {
		args = append(args, "-jsdoc")
	}
	if normOpts.Table {
		args = append(args, "-table")
	}
	if normOpts.SourceMap {
		args = append(args, "-sourcemap")
	}
	args = append(args, "-o", tmpOut, sourcePath)

	var stderr bytes.Buffer
	cmd := exec.Command(faric, args...)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return JSResult{}, fmt.Errorf("faric %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return JSResult{}, fmt.Errorf("faric %s: %w", strings.Join(args, " "), err)
	}

	var res JSResult
	res.Code, err = os.ReadFile(tmpOut)
	if err != nil {
		return JSResult{}, fmt.Errorf("read generated js output: %w", err)
	}
	if normOpts.DTS {
		dtsPath := strings.TrimSuffix(tmpOut, filepath.Ext(tmpOut)) + ".d.ts"
		res.DTS, err = os.ReadFile(dtsPath)
		if err != nil {
			return JSResult{}, fmt.Errorf("read generated dts output: %w", err)
		}
	}
	if normOpts.SourceMap {
		res.SourceMap, err = os.ReadFile(tmpOut + ".map")
		if err != nil {
			return JSResult{}, fmt.Errorf("read generated sourcemap output: %w", err)
		}
	}

	verifySrc := src
	if srcExt == ".wav" {
		// .wav hashes the recovered Fari source inside faric rather than raw WAV bytes.
		verifySrc = nil
	}
	if err := CheckJSGenerated(verifySrc, res.Code, res.DTS, res.SourceMap, normOpts); err != nil {
		return JSResult{}, fmt.Errorf("faric js output for %s invalid: %w", sourcePath, err)
	}
	return res, nil
}

// CheckJSGenerated verifies banners, Source SHA256 digests (when src is non-nil),
// optional .d.ts header/digest, and optional Source Map v3 JSON validity.
func CheckJSGenerated(src, code, dts, sourceMap []byte, opts JSOptions) error {
	if len(code) == 0 {
		return errors.New("missing generated JavaScript output")
	}
	if err := checkJSHeaderAndDigest("//", validJSBanner, src, code); err != nil {
		return err
	}
	if opts.JSDoc && !bytes.Contains(code, []byte("// @ts-check")) {
		return errors.New("missing // @ts-check annotation for jsdoc output")
	}
	if opts.Format == JSFormatIIFE && opts.Global != "" {
		needle := fmt.Sprintf("globalScope[%q]", opts.Global)
		if !bytes.Contains(code, []byte(needle)) {
			return fmt.Errorf("missing IIFE global binding %s", needle)
		}
	}
	if opts.DTS || len(dts) > 0 {
		if len(dts) == 0 {
			return errors.New("missing generated TypeScript .d.ts declaration")
		}
		if err := checkJSHeaderAndDigest("//", validJSBanner, src, dts); err != nil {
			return fmt.Errorf("dts: %w", err)
		}
	}
	if opts.SourceMap || len(sourceMap) > 0 {
		if len(sourceMap) == 0 {
			return errors.New("missing generated Source Map v3 output")
		}
		var sm struct {
			Version  int      `json:"version"`
			Sources  []string `json:"sources"`
			Mappings string   `json:"mappings"`
		}
		if err := json.Unmarshal(sourceMap, &sm); err != nil || sm.Version != 3 {
			return errors.New("invalid Source Map v3 JSON")
		}
		if !bytes.Contains(code, []byte("//# sourceMappingURL=")) {
			return errors.New("missing sourceMappingURL comment")
		}
	}
	return nil
}

func validJSBanner(line []byte) bool {
	s := string(line)
	return s == "// Code generated by fari4/codegen.EmitJSSurface; DO NOT EDIT." ||
		s == "// Code generated by fari4/stylesheet.CompileJS; DO NOT EDIT." ||
		validGeneratedBanner(line)
}

func checkJSHeaderAndDigest(prefix string, bannerOK func([]byte) bool, src, data []byte) error {
	line1, rest, ok1 := cutHeaderLine(data)
	if !ok1 {
		return errors.New("missing faric generated-code banner")
	}
	if prefix == "//" && string(line1) == "// @ts-check" {
		line1, rest, ok1 = cutHeaderLine(rest)
		if !ok1 {
			return errors.New("missing faric generated-code banner")
		}
	}
	if !bannerOK(line1) {
		return errors.New("missing faric generated-code banner")
	}
	line2, _, ok2 := cutHeaderLine(rest)
	if !ok2 {
		return errors.New("missing Source SHA256 header")
	}
	gotHex, hasPrefix := strings.CutPrefix(string(line2), prefix+" Source SHA256: ")
	if !hasPrefix || !isLowerHexSHA256(gotHex) {
		return errors.New("missing or malformed Source SHA256 header")
	}
	if src != nil {
		wantSum := fmt.Sprintf("%x", sha256.Sum256(src))
		if gotHex != wantSum {
			return fmt.Errorf("stale Source SHA256 (file has %s, source is %s)", gotHex, wantSum)
		}
	}
	return nil
}

// GenerateWebEmbed compiles sourcePath via `faric web -mode embed` and validates
// the emitted Go package and contract constants.
func GenerateWebEmbed(faric, sourcePath string, opts WebEmbedOptions) ([]byte, error) {
	if faric == "" {
		return nil, ErrCompilerNotFound
	}
	if !token.IsIdentifier(opts.Package) || opts.Package == "_" || opts.Package == "main" {
		return nil, fmt.Errorf("invalid Go package name %q", opts.Package)
	}
	srcExt := filepath.Ext(sourcePath)
	if srcExt != ".fari" && srcExt != ".wav" {
		return nil, fmt.Errorf("web source %q must be .fari or .wav", sourcePath)
	}
	runtimeName := strings.TrimSpace(opts.Runtime)
	switch runtimeName {
	case "", WebRuntimeJS, WebRuntimeWasm, WebRuntimeHybrid:
	default:
		return nil, fmt.Errorf("unsupported web runtime %q (want js, wasm, or hybrid)", opts.Runtime)
	}

	src, err := os.ReadFile(sourcePath)
	if err != nil {
		return nil, fmt.Errorf("read %s: %w", sourcePath, err)
	}

	tmpDir, err := os.MkdirTemp("", "faribuild-web-*")
	if err != nil {
		return nil, err
	}
	defer os.RemoveAll(tmpDir)

	tmpOut := filepath.Join(tmpDir, "embed_gen.go")
	args := []string{"web", "-mode", WebModeEmbed, "-package", opts.Package}
	if runtimeName != "" {
		args = append(args, "-runtime", runtimeName)
	}
	for _, css := range opts.CSSFiles {
		args = append(args, "-css", css)
	}
	if opts.SourceMap {
		args = append(args, "-sourcemap")
	}
	args = append(args, "-o", tmpOut, sourcePath)

	var stderr bytes.Buffer
	cmd := exec.Command(faric, args...)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return nil, fmt.Errorf("faric %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return nil, fmt.Errorf("faric %s: %w", strings.Join(args, " "), err)
	}
	data, err := os.ReadFile(tmpOut)
	if err != nil {
		return nil, fmt.Errorf("read generated web embed output: %w", err)
	}
	verifySrc := src
	if srcExt == ".wav" {
		verifySrc = nil
	}
	if err := CheckWebEmbedGenerated(opts.Package, verifySrc, data, opts); err != nil {
		return nil, fmt.Errorf("faric web -mode embed output for %s invalid: %w", sourcePath, err)
	}
	return data, nil
}

// CheckWebEmbedGenerated verifies a `faric web -mode embed` Go file's banner,
// Source SHA256 digest (when src is non-nil), Contract SHA256, package declaration,
// FariMode = "embed", and optional FariRuntime constant.
func CheckWebEmbedGenerated(pkg string, src, data []byte, opts WebEmbedOptions) error {
	if !token.IsIdentifier(pkg) || pkg == "_" || pkg == "main" {
		return fmt.Errorf("invalid Go package name %q", pkg)
	}
	if len(data) == 0 {
		return errors.New("missing generated Go output")
	}
	line1, rest1, ok1 := cutHeaderLine(data)
	if !ok1 || !bytes.HasPrefix(line1, []byte("// Code generated by faric web (embed) from ")) || !bytes.HasSuffix(line1, []byte(". DO NOT EDIT.")) {
		return errors.New("missing faric web (embed) generated-code banner")
	}
	line2, rest2, ok2 := cutHeaderLine(rest1)
	if !ok2 {
		return errors.New("missing Source SHA256 header")
	}
	gotSourceHex, hasSrc := strings.CutPrefix(string(line2), "// Source SHA256: ")
	if !hasSrc || !isLowerHexSHA256(gotSourceHex) {
		return errors.New("missing or malformed Source SHA256 header")
	}
	if src != nil {
		wantSum := fmt.Sprintf("%x", sha256.Sum256(src))
		if gotSourceHex != wantSum {
			return fmt.Errorf("stale Source SHA256 (file has %s, source is %s)", gotSourceHex, wantSum)
		}
	}
	line3, _, ok3 := cutHeaderLine(rest2)
	if !ok3 {
		return errors.New("missing Contract SHA256 header")
	}
	gotContractHex, hasContract := strings.CutPrefix(string(line3), "// Contract SHA256: ")
	if !hasContract || !isLowerHexSHA256(gotContractHex) {
		return errors.New("missing or malformed Contract SHA256 header")
	}

	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, pkg+"_embed.go", data, 0)
	if err != nil {
		return fmt.Errorf("invalid generated Go source: %w", err)
	}
	if file.Name == nil || file.Name.Name != pkg {
		return fmt.Errorf("expected package %s declaration", pkg)
	}
	consts := extractStringConsts(file, "FariMode", "FariRuntime", "FariContractSHA256", "SourceSHA256")
	if consts["FariMode"] != WebModeEmbed {
		return fmt.Errorf("expected const FariMode = %q, got %q", WebModeEmbed, consts["FariMode"])
	}
	if opts.Runtime != "" && consts["FariRuntime"] != opts.Runtime {
		return fmt.Errorf("expected const FariRuntime = %q, got %q", opts.Runtime, consts["FariRuntime"])
	}
	if consts["SourceSHA256"] != gotSourceHex {
		return fmt.Errorf("const SourceSHA256 %q != header %q", consts["SourceSHA256"], gotSourceHex)
	}
	if consts["FariContractSHA256"] != gotContractHex {
		return fmt.Errorf("const FariContractSHA256 %q != header %q", consts["FariContractSHA256"], gotContractHex)
	}
	return nil
}

func extractStringConsts(file *ast.File, names ...string) map[string]string {
	tracked := make(map[string]bool, len(names))
	for _, n := range names {
		tracked[n] = true
	}
	out := make(map[string]string, len(names))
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
				if !tracked[ident.Name] || i >= len(vs.Values) {
					continue
				}
				if lit, ok := vs.Values[i].(*ast.BasicLit); ok && lit.Kind == token.STRING {
					if unquoted, err := strconv.Unquote(lit.Value); err == nil {
						out[ident.Name] = unquoted
					}
				}
			}
		}
	}
	return out
}

func validatePythonPackage(pkg string) error {
	if pkg == "" {
		return nil
	}
	for _, seg := range strings.Split(pkg, ".") {
		if seg == "" {
			return fmt.Errorf("invalid Python package name %q", pkg)
		}
		for i := 0; i < len(seg); i++ {
			c := seg[i]
			if i == 0 && !(c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z')) {
				return fmt.Errorf("invalid Python package name %q", pkg)
			}
			if i > 0 && !(c == '_' || (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || (c >= '0' && c <= '9')) {
				return fmt.Errorf("invalid Python package name %q", pkg)
			}
		}
	}
	return nil
}

// GeneratePython compiles sourcePath via `faric python` into a fresh temporary
// directory and validates generated .py and optional .pyi files.
func GeneratePython(faric, sourcePath string, opts PythonOptions) (PythonResult, error) {
	if faric == "" {
		return PythonResult{}, ErrCompilerNotFound
	}
	srcExt := filepath.Ext(sourcePath)
	if srcExt != ".fari" && srcExt != ".wav" {
		return PythonResult{}, fmt.Errorf("python source %q must be .fari or .wav", sourcePath)
	}
	opts.Package = strings.TrimSpace(opts.Package)
	if err := validatePythonPackage(opts.Package); err != nil {
		return PythonResult{}, err
	}
	opts.RouteAdapter = strings.TrimSpace(opts.RouteAdapter)
	switch opts.RouteAdapter {
	case "", "wsgi", "asgi", "http":
	default:
		return PythonResult{}, fmt.Errorf("unsupported python route adapter %q (want wsgi, asgi, or http)", opts.RouteAdapter)
	}

	src, err := os.ReadFile(sourcePath)
	if err != nil {
		return PythonResult{}, fmt.Errorf("read %s: %w", sourcePath, err)
	}

	tmpDir, err := os.MkdirTemp("", "faribuild-py-*")
	if err != nil {
		return PythonResult{}, err
	}
	defer os.RemoveAll(tmpDir)

	tmpOut := filepath.Join(tmpDir, "module.py")
	args := []string{"python"}
	if opts.Package != "" {
		args = append(args, "-package", opts.Package)
	}
	if opts.Stubs {
		args = append(args, "-stubs")
	}
	if opts.Async {
		args = append(args, "-async")
	}
	if opts.OptimizeTable {
		args = append(args, "-optimize-table")
	}
	if opts.RouteAdapter != "" {
		args = append(args, "-route-adapter", opts.RouteAdapter)
	}
	args = append(args, "-o", tmpOut, sourcePath)

	var stderr bytes.Buffer
	cmd := exec.Command(faric, args...)
	cmd.Stderr = &stderr
	if err := cmd.Run(); err != nil {
		msg := strings.TrimSpace(stderr.String())
		if msg != "" {
			return PythonResult{}, fmt.Errorf("faric %s: %w: %s", strings.Join(args, " "), err, msg)
		}
		return PythonResult{}, fmt.Errorf("faric %s: %w", strings.Join(args, " "), err)
	}

	var res PythonResult
	res.Code, err = os.ReadFile(tmpOut)
	if err != nil {
		return PythonResult{}, fmt.Errorf("read generated python output: %w", err)
	}
	if opts.Stubs {
		tmpStubs := strings.TrimSuffix(tmpOut, ".py") + ".pyi"
		res.Stubs, err = os.ReadFile(tmpStubs)
		if err != nil {
			return PythonResult{}, fmt.Errorf("read generated pyi stubs: %w", err)
		}
	}

	verifySrc := src
	if srcExt == ".wav" {
		verifySrc = nil
	}
	if err := CheckPythonGenerated(verifySrc, res.Code, res.Stubs, opts); err != nil {
		return PythonResult{}, fmt.Errorf("faric python output for %s invalid: %w", sourcePath, err)
	}
	return res, nil
}

// CheckPythonGenerated verifies Python banners, Source SHA256 digests, and
// optional .pyi type stub headers.
func CheckPythonGenerated(src, code, stubs []byte, opts PythonOptions) error {
	if len(code) == 0 {
		return errors.New("missing generated Python output")
	}
	if err := checkJSHeaderAndDigest("#", validPythonBanner, src, code); err != nil {
		return err
	}
	if opts.Stubs || len(stubs) > 0 {
		if len(stubs) == 0 {
			return errors.New("missing generated Python .pyi stubs")
		}
		if err := checkJSHeaderAndDigest("#", validPythonStubBanner, src, stubs); err != nil {
			return fmt.Errorf("stubs: %w", err)
		}
	}
	return nil
}

func validPythonBanner(line []byte) bool {
	s := string(line)
	if s == "# Code generated by fari4/codegen.EmitPythonLibrary; DO NOT EDIT." ||
		s == "# Code generated by fari4/codegen.EmitPythonSurface; DO NOT EDIT." ||
		s == "# Code generated by fari4/stylesheet.CompilePython; DO NOT EDIT." {
		return true
	}
	return validPrefixedVersionBanner(line, "# Code generated by faric from Fari source ", ". DO NOT EDIT.")
}

func validPythonStubBanner(line []byte) bool {
	s := string(line)
	if s == "# Type stubs generated by fari4/codegen.EmitPythonLibrary; DO NOT EDIT." ||
		s == "# Type stubs generated by fari4/codegen.EmitPythonSurface; DO NOT EDIT." ||
		s == "# Type stubs generated by fari4/stylesheet.CompilePythonStubs; DO NOT EDIT." {
		return true
	}
	return validPrefixedVersionBanner(line, "# Type stubs generated by faric from Fari source ", ". DO NOT EDIT.")
}

func validPrefixedVersionBanner(line []byte, prefix, suffix string) bool {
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
