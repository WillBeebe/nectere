// Command farimanifest generates the shared fariui/manifest.json and
// fariui/plans.json contract from checked-in Nectere visualizer assets,
// assets.go, fari_controls.go, and generated *_gen.go Fari surface packages.
// It requires no faric binary so any contributor or CI check can run it offline.
package main

import (
	"bytes"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"sort"
	"strconv"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

const (
	defaultManifestPath = "fariui/manifest.json"
	defaultPlansPath    = "fariui/plans.json"
)

type Manifest struct {
	SchemaVersion     int                 `json:"schema_version"`
	RuntimeModules    []string            `json:"runtime_modules"`
	AppJSManifest     []string            `json:"app_js_manifest"`
	AppJSChunks       map[string][]string `json:"app_js_chunks"`
	StaticAssets      []string            `json:"static_assets"`
	ControlPlans      map[string]string   `json:"control_plans"`
	TaskLinksSurface  string              `json:"task_links_surface,omitempty"`
	HTTPPlans         []HTTPPlan          `json:"http_plans"`
	ThemeSources      []string            `json:"theme_sources"`
	StyleSources      []string            `json:"style_sources,omitempty"`
	SharedStylesheets []string            `json:"shared_stylesheets,omitempty"`
	ESMModules        []ESMModuleEntry    `json:"esm_modules,omitempty"`
	Surfaces          []SurfaceEntry      `json:"surfaces"`
}

type ESMModuleEntry struct {
	Name           string `json:"name"`
	Kind           string `json:"kind"`
	Source         string `json:"source,omitempty"`
	Module         string `json:"module"`
	DTS            string `json:"dts,omitempty"`
	ABI            string `json:"abi,omitempty"`
	ContractSHA256 string `json:"contract_sha256,omitempty"`
	SourceSHA256   string `json:"source_sha256,omitempty"`
}

type HTTPPlan struct {
	URL     string `json:"url"`
	Surface string `json:"surface"`
	ABI     string `json:"abi"`
	SHA256  string `json:"sha256"`
}

type SurfaceEntry struct {
	Name           string `json:"name"`
	Package        string `json:"package"`
	GoDir          string `json:"go_dir"`
	Source         string `json:"source"`
	ABI            string `json:"abi"`
	ContractSHA256 string `json:"contract_sha256"`
	SourceSHA256   string `json:"source_sha256"`
	Role           string `json:"role"`
}

type PlansBundle struct {
	SchemaVersion int                        `json:"schema_version"`
	Contracts     map[string]PlanContract    `json:"contracts"`
	Plans         map[string]json.RawMessage `json:"plans"`
}

type PlanContract struct {
	ABI            string `json:"abi"`
	ContractSHA256 string `json:"contract_sha256"`
	SourceSHA256   string `json:"source_sha256"`
	RawBytes       int    `json:"raw_bytes"`
}

type genManifest struct {
	Package  string `json:"package"`
	Programs []struct {
		Source string `json:"source"`
		Target string `json:"target"`
		ABI    string `json:"abi"`
		Output string `json:"output"`
	} `json:"programs"`
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "farimanifest:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("farimanifest", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	repo := fs.String("repo", ".", "nectere repository root")
	manifestOut := fs.String("manifest", "", "output manifest JSON path (default: <repo>/fariui/manifest.json)")
	plansOut := fs.String("plans", "", "output compiled plans JSON path (default: <repo>/fariui/plans.json)")
	check := fs.Bool("check", false, "verify outputs without writing")
	verbose := fs.Bool("v", false, "print status")
	if err := fs.Parse(args); err != nil {
		return err
	}
	root, err := filepath.Abs(*repo)
	if err != nil {
		return err
	}
	mPath := *manifestOut
	if mPath == "" {
		mPath = filepath.Join(root, defaultManifestPath)
	}
	pPath := *plansOut
	if pPath == "" {
		pPath = filepath.Join(root, defaultPlansPath)
	}

	manifest, bundle, err := build(root)
	if err != nil {
		return err
	}
	mBytes, err := marshalPretty(manifest)
	if err != nil {
		return err
	}
	pBytes, err := marshalCompact(bundle)
	if err != nil {
		return err
	}

	for _, item := range []struct {
		label string
		path  string
		data  []byte
	}{
		{"manifest", mPath, mBytes},
		{"plans", pPath, pBytes},
	} {
		changed, err := publish(item.path, item.data, *check)
		if err != nil {
			return err
		}
		if *verbose {
			if *check {
				fmt.Fprintf(out, "checked %s (%d B)\n", item.path, len(item.data))
			} else if changed {
				fmt.Fprintf(out, "generated %s (%d B)\n", item.path, len(item.data))
			}
		}
	}
	return nil
}

func marshalPretty(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func marshalCompact(v any) ([]byte, error) {
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return buf.Bytes(), nil
}

func publish(path string, data []byte, check bool) (bool, error) {
	if check {
		cur, err := os.ReadFile(path)
		if err != nil {
			return false, fmt.Errorf("read %s: %w", path, err)
		}
		if !bytes.Equal(cur, data) {
			return false, fmt.Errorf("%s is out of date; run go run ./internal/faribuild/cmd/farimanifest", path)
		}
		return false, nil
	}
	changed, err := faribuild.PublishIfChanged(path, data)
	if err != nil {
		return false, err
	}
	if changed {
		_ = os.Chmod(path, 0644)
	}
	return changed, nil
}

func build(root string) (*Manifest, *PlansBundle, error) {
	appJS, chunks, err := parseAssetsGo(filepath.Join(root, "internal", "server", "assets.go"))
	if err != nil {
		return nil, nil, err
	}
	staticAssets, err := collectStaticAssets(filepath.Join(root, "internal", "server", "assets"))
	if err != nil {
		return nil, nil, err
	}
	ctrlByPkg, taskLinksPkg, err := parseFariControlsGo(filepath.Join(root, "internal", "server", "fari_controls.go"))
	if err != nil {
		return nil, nil, err
	}
	httpRoutesByPkg, err := parseServerHTTPPlans(filepath.Join(root, "internal", "server", "server.go"))
	if err != nil {
		return nil, nil, err
	}

	var surfaces []SurfaceEntry
	rawPlans := map[string]string{}
	seen := map[string]string{}

	scanRoots := []struct {
		rel  string
		role string
	}{
		{"internal/server/surfaces", "server"},
		{"fariui/surfaces", "shared_control"},
	}
	for _, sr := range scanRoots {
		abs := filepath.Join(root, filepath.FromSlash(sr.rel))
		found, err := collectSurfaces(root, abs, sr.role)
		if err != nil {
			if errors.Is(err, os.ErrNotExist) && sr.role == "shared_control" {
				continue
			}
			return nil, nil, err
		}
		for _, item := range found {
			if prev, dup := seen[item.entry.Name]; dup {
				return nil, nil, fmt.Errorf("duplicate Fari surface %q in %s and %s", item.entry.Name, prev, item.entry.GoDir)
			}
			seen[item.entry.Name] = item.entry.GoDir
			surfaces = append(surfaces, item.entry)
			rawPlans[item.entry.Name] = item.rawPlan
		}
	}
	sort.Slice(surfaces, func(i, j int) bool { return surfaces[i].Name < surfaces[j].Name })

	nameByPkg := map[string]string{}
	entryByName := map[string]SurfaceEntry{}
	for i := range surfaces {
		nameByPkg[surfaces[i].Package] = surfaces[i].Name
		entryByName[surfaces[i].Name] = surfaces[i]
	}

	controlPlans := map[string]string{}
	for jsKey, pkg := range ctrlByPkg {
		name, ok := nameByPkg[pkg]
		if !ok {
			return nil, nil, fmt.Errorf("fari_controls.go references unknown surface package %q", pkg)
		}
		controlPlans[jsKey] = name
	}
	taskLinksSurface := ""
	if taskLinksPkg != "" {
		name, ok := nameByPkg[taskLinksPkg]
		if !ok {
			return nil, nil, fmt.Errorf("fari_controls.go task links references unknown package %q", taskLinksPkg)
		}
		taskLinksSurface = name
	}

	var httpPlans []HTTPPlan
	for urlPath, pkg := range httpRoutesByPkg {
		name, ok := nameByPkg[pkg]
		if !ok {
			continue
		}
		ent := entryByName[name]
		httpPlans = append(httpPlans, HTTPPlan{
			URL:     urlPath,
			Surface: name,
			ABI:     ent.ABI,
			SHA256:  ent.ContractSHA256,
		})
	}
	sort.Slice(httpPlans, func(i, j int) bool { return httpPlans[i].URL < httpPlans[j].URL })

	// Refine "server" role using actual wiring.
	for i := range surfaces {
		if surfaces[i].Role != "server" {
			continue
		}
		pkg := surfaces[i].Package
		switch {
		case pkg == taskLinksPkg:
			surfaces[i].Role = "task_links"
		case hasValue(ctrlByPkg, pkg):
			surfaces[i].Role = "control"
		case hasValue(httpRoutesByPkg, pkg):
			surfaces[i].Role = "http_plan"
		}
	}

	themes := append(
		collectFariFiles(root, filepath.Join(root, "internal", "server", "themes")),
		collectFariFiles(root, filepath.Join(root, "fariui", "themes"))...,
	)
	sort.Strings(themes)
	styles := append(
		collectFariFiles(root, filepath.Join(root, "internal", "server", "styles")),
		collectFariFiles(root, filepath.Join(root, "fariui", "styles"))...,
	)
	sort.Strings(styles)
	sharedCSS := collectCSSFiles(root, filepath.Join(root, "fariui"))
	esmModules, err := collectESMModules(root, filepath.Join(root, "fariui", "esm"), entryByName)
	if err != nil {
		return nil, nil, err
	}

	runtimeMods := []string{}
	for _, candidate := range []string{"js/03_fari_surface.js", "js/03_fari_application.js"} {
		if slicesContains(appJS, candidate) {
			runtimeMods = append(runtimeMods, candidate)
		}
	}

	bundle := &PlansBundle{
		SchemaVersion: 1,
		Contracts:     make(map[string]PlanContract, len(surfaces)),
		Plans:         make(map[string]json.RawMessage, len(surfaces)),
	}
	for _, s := range surfaces {
		raw := rawPlans[s.Name]
		bundle.Contracts[s.Name] = PlanContract{
			ABI:            s.ABI,
			ContractSHA256: s.ContractSHA256,
			SourceSHA256:   s.SourceSHA256,
			RawBytes:       len(raw),
		}
		bundle.Plans[s.Name] = json.RawMessage(raw)
	}

	m := &Manifest{
		SchemaVersion:     1,
		RuntimeModules:    runtimeMods,
		AppJSManifest:     appJS,
		AppJSChunks:       chunks,
		StaticAssets:      staticAssets,
		ControlPlans:      controlPlans,
		TaskLinksSurface:  taskLinksSurface,
		HTTPPlans:         httpPlans,
		ThemeSources:      themes,
		StyleSources:      styles,
		SharedStylesheets: sharedCSS,
		ESMModules:        esmModules,
		Surfaces:          surfaces,
	}
	return m, bundle, nil
}

func hasValue(m map[string]string, target string) bool {
	for _, v := range m {
		if v == target {
			return true
		}
	}
	return false
}

func slicesContains(list []string, target string) bool {
	for _, v := range list {
		if v == target {
			return true
		}
	}
	return false
}

func collectStaticAssets(dir string) ([]string, error) {
	var out []string
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() {
			return nil
		}
		rel, err := filepath.Rel(dir, p)
		if err != nil {
			return err
		}
		rel = filepath.ToSlash(rel)
		if strings.HasPrefix(filepath.Base(rel), ".") {
			return nil
		}
		out = append(out, rel)
		return nil
	})
	if err != nil {
		return nil, err
	}
	sort.Strings(out)
	return out, nil
}

func collectFariFiles(repoRoot, dir string) []string {
	var out []string
	_ = filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil || d.IsDir() {
			return nil
		}
		if filepath.Ext(p) == ".fari" {
			if rel, rerr := filepath.Rel(repoRoot, p); rerr == nil {
				out = append(out, filepath.ToSlash(rel))
			}
		}
		return nil
	})
	sort.Strings(out)
	return out
}

func collectCSSFiles(repoRoot, dir string) []string {
	var out []string
	entries, err := os.ReadDir(dir)
	if err != nil {
		return out
	}
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".css" {
			continue
		}
		if rel, rerr := filepath.Rel(repoRoot, filepath.Join(dir, entry.Name())); rerr == nil {
			out = append(out, filepath.ToSlash(rel))
		}
	}
	sort.Strings(out)
	return out
}

func collectESMModules(repoRoot, dir string, byName map[string]SurfaceEntry) ([]ESMModuleEntry, error) {
	entries, err := os.ReadDir(dir)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return nil, nil
		}
		return nil, err
	}
	var out []ESMModuleEntry
	for _, entry := range entries {
		if entry.IsDir() || filepath.Ext(entry.Name()) != ".mjs" || strings.HasSuffix(entry.Name(), "_test.mjs") {
			continue
		}
		abs := filepath.Join(dir, entry.Name())
		raw, err := os.ReadFile(abs)
		if err != nil {
			return nil, err
		}
		relMod, err := filepath.Rel(repoRoot, abs)
		if err != nil {
			return nil, err
		}
		name := strings.TrimSuffix(entry.Name(), ".mjs")
		var dtsRel string
		if _, err := os.Stat(filepath.Join(dir, name+".d.ts")); err == nil {
			if rel, rerr := filepath.Rel(repoRoot, filepath.Join(dir, name+".d.ts")); rerr == nil {
				dtsRel = filepath.ToSlash(rel)
			}
		}
		srcSHA, contractSHA := parseJSHeaderDigests(raw)
		mod := ESMModuleEntry{
			Name:           name,
			Kind:           "surface",
			Module:         filepath.ToSlash(relMod),
			DTS:            dtsRel,
			SourceSHA256:   srcSHA,
			ContractSHA256: contractSHA,
		}
		switch {
		case name == "index":
			mod.Kind = "barrel"
		case name == "host":
			mod.Kind = "runtime"
		case name == "showcase_aurora":
			mod.Kind = "tokens"
			mod.Source = "fariui/themes/showcase.fari"
		default:
			if surf, ok := byName[name]; ok {
				mod.Source = surf.Source
				mod.ABI = surf.ABI
				if contractSHA != "" && surf.ContractSHA256 != "" && contractSHA != surf.ContractSHA256 {
					return nil, fmt.Errorf("%s: Contract SHA256 %s != surface %s", relMod, contractSHA, surf.ContractSHA256)
				}
			}
		}
		out = append(out, mod)
	}
	sort.Slice(out, func(i, j int) bool { return out[i].Name < out[j].Name })
	return out, nil
}

func parseJSHeaderDigests(data []byte) (sourceSHA, contractSHA string) {
	lines := strings.Split(string(data), "\n")
	limit := 6
	if len(lines) < limit {
		limit = len(lines)
	}
	for _, ln := range lines[:limit] {
		ln = strings.TrimSpace(strings.TrimSuffix(ln, "\r"))
		if v, ok := strings.CutPrefix(ln, "// Source SHA256: "); ok {
			sourceSHA = v
		} else if v, ok := strings.CutPrefix(ln, "// Contract SHA256: "); ok {
			contractSHA = v
		}
	}
	return sourceSHA, contractSHA
}

func parseAssetsGo(path string) ([]string, map[string][]string, error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return nil, nil, fmt.Errorf("parse %s: %w", path, err)
	}
	var manifest []string
	chunks := map[string][]string{}
	for _, decl := range file.Decls {
		gd, ok := decl.(*ast.GenDecl)
		if !ok || gd.Tok != token.VAR {
			continue
		}
		for _, spec := range gd.Specs {
			vs, ok := spec.(*ast.ValueSpec)
			if !ok || len(vs.Names) != 1 || len(vs.Values) != 1 {
				continue
			}
			vname := vs.Names[0].Name
			if vname != "appJSManifest" && vname != "appJSChunkManifest" {
				continue
			}
			cl, ok := vs.Values[0].(*ast.CompositeLit)
			if !ok {
				return nil, nil, fmt.Errorf("%s: %s is not a composite literal", path, vname)
			}
			for _, elt := range cl.Elts {
				fam, ok := elt.(*ast.CompositeLit)
				if !ok {
					continue
				}
				var famName string
				var mods []string
				for _, kvExpr := range fam.Elts {
					kv, ok := kvExpr.(*ast.KeyValueExpr)
					if !ok {
						continue
					}
					keyIdent, ok := kv.Key.(*ast.Ident)
					if !ok {
						continue
					}
					switch keyIdent.Name {
					case "name":
						if bl, ok := kv.Value.(*ast.BasicLit); ok {
							famName, _ = strconv.Unquote(bl.Value)
						}
					case "modules":
						if ml, ok := kv.Value.(*ast.CompositeLit); ok {
							for _, me := range ml.Elts {
								if bl, ok := me.(*ast.BasicLit); ok {
									s, err := strconv.Unquote(bl.Value)
									if err == nil {
										mods = append(mods, strings.TrimPrefix(s, "assets/"))
									}
								}
							}
						}
					}
				}
				if vname == "appJSManifest" {
					manifest = append(manifest, mods...)
				} else if famName != "" {
					urlKey := "/" + strings.TrimPrefix(famName, "/")
					chunks[urlKey] = mods
				}
			}
		}
	}
	if len(manifest) == 0 {
		return nil, nil, fmt.Errorf("%s: empty appJSManifest", path)
	}
	return manifest, chunks, nil
}

var reObjKey = regexp.MustCompile(`([a-zA-Z0-9_]+)\s*:\s*%s`)

func parseFariControlsGo(path string) (map[string]string, string, error) {
	ctrl := map[string]string{}
	taskLinksPkg := ""
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return ctrl, taskLinksPkg, nil
		}
		return nil, "", fmt.Errorf("parse %s: %w", path, err)
	}
	ast.Inspect(file, func(n ast.Node) bool {
		call, ok := n.(*ast.CallExpr)
		if !ok || len(call.Args) < 3 {
			return true
		}
		fmtLit, ok := call.Args[1].(*ast.BasicLit)
		if !ok || fmtLit.Kind != token.STRING {
			return true
		}
		fmtStr, err := strconv.Unquote(fmtLit.Value)
		if err != nil {
			return true
		}
		if strings.Contains(fmtStr, "fariControlPlans") {
			matches := reObjKey.FindAllStringSubmatch(fmtStr, -1)
			var pkgs []string
			for _, arg := range call.Args[2:] {
				if pkg := planJSONPkg(arg); pkg != "" {
					pkgs = append(pkgs, pkg)
				}
			}
			for i := 0; i < len(matches) && i < len(pkgs); i++ {
				ctrl[matches[i][1]] = pkgs[i]
			}
		} else if strings.Contains(fmtStr, "fariTaskLinksPlan") {
			if pkg := planJSONPkg(call.Args[2]); pkg != "" {
				taskLinksPkg = pkg
			}
		}
		return true
	})
	return ctrl, taskLinksPkg, nil
}

func planJSONPkg(expr ast.Expr) string {
	call, ok := expr.(*ast.CallExpr)
	if !ok {
		return ""
	}
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok || sel.Sel.Name != "PlanJSON" {
		return ""
	}
	id, ok := sel.X.(*ast.Ident)
	if !ok {
		return ""
	}
	return id.Name
}

var reHandleFari = regexp.MustCompile(`GET\s+(/assets/fari/[a-zA-Z0-9._/-]+)`)

func parseServerHTTPPlans(path string) (map[string]string, error) {
	routes := map[string]string{}
	data, err := os.ReadFile(path)
	if err != nil {
		if errors.Is(err, os.ErrNotExist) {
			return routes, nil
		}
		return nil, err
	}
	lines := strings.Split(string(data), "\n")
	var lastPkg string
	var lastVar string
	reVarPlan := regexp.MustCompile(`^\s*([a-zA-Z0-9_]+)\s*:=\s*buildStaticAsset\(\[\]byte\(([a-zA-Z0-9_]+)\.PlanJSON\(\)\)`)
	for _, ln := range lines {
		if m := reVarPlan.FindStringSubmatch(ln); m != nil {
			lastVar, lastPkg = m[1], m[2]
			continue
		}
		if m := reHandleFari.FindStringSubmatch(ln); m != nil {
			urlPath := m[1]
			if lastPkg != "" && (strings.Contains(ln, lastVar) || strings.Contains(urlPath, "task-steps")) {
				routes[urlPath] = lastPkg
			} else if lastPkg != "" {
				routes[urlPath] = lastPkg
			}
		}
	}
	return routes, nil
}

type collectedSurface struct {
	entry   SurfaceEntry
	rawPlan string
}

func collectSurfaces(repoRoot, dir, role string) ([]collectedSurface, error) {
	var out []collectedSurface
	err := filepath.WalkDir(dir, func(p string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() || d.Name() != "fari.gen.json" {
			return nil
		}
		raw, err := os.ReadFile(p)
		if err != nil {
			return err
		}
		var gm genManifest
		if err := json.Unmarshal(raw, &gm); err != nil {
			return fmt.Errorf("parse %s: %w", p, err)
		}
		pkgDir := filepath.Dir(p)
		for _, prog := range gm.Programs {
			if prog.Target != "go_html" {
				continue
			}
			genPath := filepath.Join(pkgDir, prog.Output)
			abi, csha, ssha, planStr, err := parseGeneratedGo(genPath)
			if err != nil {
				return err
			}
			sum := sha256.Sum256([]byte(planStr))
			actual := hex.EncodeToString(sum[:])
			if csha != "" && actual != csha {
				return fmt.Errorf("%s: FariContractSHA256 mismatch: expected %s, got %s", genPath, csha, actual)
			}
			if !json.Valid([]byte(planStr)) {
				return fmt.Errorf("%s: PlanJSON() is invalid JSON", genPath)
			}
			name := strings.TrimSuffix(filepath.Base(prog.Source), ".fari")
			goRel, _ := filepath.Rel(repoRoot, pkgDir)
			srcRel, _ := filepath.Rel(repoRoot, filepath.Join(pkgDir, prog.Source))
			out = append(out, collectedSurface{
				entry: SurfaceEntry{
					Name:           name,
					Package:        gm.Package,
					GoDir:          filepath.ToSlash(goRel),
					Source:         filepath.ToSlash(srcRel),
					ABI:            abi,
					ContractSHA256: actual,
					SourceSHA256:   ssha,
					Role:           role,
				},
				rawPlan: planStr,
			})
		}
		return nil
	})
	return out, err
}

func parseGeneratedGo(path string) (abi, contractSHA, sourceSHA, planJSON string, err error) {
	fset := token.NewFileSet()
	file, err := parser.ParseFile(fset, path, nil, 0)
	if err != nil {
		return "", "", "", "", fmt.Errorf("parse %s: %w", path, err)
	}
	for _, decl := range file.Decls {
		switch d := decl.(type) {
		case *ast.GenDecl:
			if d.Tok != token.CONST {
				continue
			}
			for _, spec := range d.Specs {
				vs, ok := spec.(*ast.ValueSpec)
				if !ok || len(vs.Names) != 1 || len(vs.Values) != 1 {
					continue
				}
				bl, ok := vs.Values[0].(*ast.BasicLit)
				if !ok || bl.Kind != token.STRING {
					continue
				}
				val, uerr := strconv.Unquote(bl.Value)
				if uerr != nil {
					continue
				}
				switch vs.Names[0].Name {
				case "FariABI":
					abi = val
				case "FariContractSHA256":
					contractSHA = val
				case "SourceSHA256":
					sourceSHA = val
				}
			}
		case *ast.FuncDecl:
			if d.Name.Name != "PlanJSON" || d.Body == nil || len(d.Body.List) == 0 {
				continue
			}
			ret, ok := d.Body.List[0].(*ast.ReturnStmt)
			if !ok || len(ret.Results) != 1 {
				continue
			}
			bl, ok := ret.Results[0].(*ast.BasicLit)
			if !ok || bl.Kind != token.STRING {
				continue
			}
			planJSON, err = strconv.Unquote(bl.Value)
			if err != nil {
				return "", "", "", "", fmt.Errorf("unquote PlanJSON in %s: %w", path, err)
			}
		}
	}
	if planJSON == "" {
		return "", "", "", "", fmt.Errorf("PlanJSON() not found in %s", path)
	}
	return abi, contractSHA, sourceSHA, planJSON, nil
}
