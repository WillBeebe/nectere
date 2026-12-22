// Command farijs compiles Nectere's shared fariui surfaces and Aurora theme
// tokens AOT into typed ESM (.mjs) modules and TypeScript declarations (.d.ts)
// via `faric js`, or verifies committed outputs offline in -check mode.
package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"sort"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/faribuild"
)

const (
	defaultSurfaceDir = "fariui/surfaces"
	defaultThemeFile  = "fariui/themes/showcase.fari"
	defaultOutDir     = "fariui/esm"
)

var extraServerSurfaces = []string{
	"internal/server/surfaces/themepicker/theme_picker.fari",
	"internal/server/surfaces/stylepicker/style_picker.fari",
}

type sourceSpec struct {
	Name       string `json:"name"`
	ExportName string `json:"export_name"`
	Kind       string `json:"kind"` // "surface" or "tokens"
	SourceRel  string `json:"source"`
	ModuleFile string `json:"module_file"`
	DTSFile    string `json:"dts_file"`
	jsOpts     faribuild.JSOptions
}

func main() {
	if err := run(os.Args[1:], os.Stdout); err != nil {
		fmt.Fprintln(os.Stderr, "farijs:", err)
		os.Exit(1)
	}
}

func run(args []string, out io.Writer) error {
	fsFlags := flag.NewFlagSet("farijs", flag.ContinueOnError)
	fsFlags.SetOutput(io.Discard)

	repo := fsFlags.String("repo", ".", "nectere repository root")
	outDir := fsFlags.String("out", "", "ESM output directory (default: <repo>/fariui/esm)")
	faric := fsFlags.String("faric", "", "explicit faric executable (overrides FARIC and PATH)")
	wireDir := fsFlags.String("fari-wire", "", "fari/wire checkout to build faric into /tmp when needed")
	buildFaric := fsFlags.Bool("build", true, "build cmd/faric into /tmp from fari/wire when generating without PATH faric")
	check := fsFlags.Bool("check", false, "verify checked-in ESM and .d.ts outputs without writing")
	verbose := fsFlags.Bool("v", false, "print per-module status")

	if err := fsFlags.Parse(args); err != nil {
		return err
	}
	if fsFlags.NArg() != 0 {
		return errors.New("unexpected positional arguments")
	}

	root, err := filepath.Abs(*repo)
	if err != nil {
		return err
	}
	dstDir := *outDir
	if dstDir == "" {
		dstDir = filepath.Join(root, filepath.FromSlash(defaultOutDir))
	}

	if *outDir == "" {
		if err := verifyHostRuntime(dstDir); err != nil {
			return err
		}
	}

	specs, err := collectSpecs(root)
	if err != nil {
		return err
	}

	if *check && *faric == "" && strings.TrimSpace(os.Getenv("FARIC")) == "" {
		return checkOffline(root, dstDir, specs, out, *verbose)
	}

	compiler, cleanup, err := faribuild.ResolveOrBuildCompiler(*faric, *wireDir, *buildFaric)
	if err != nil {
		return err
	}
	defer cleanup()

	return generateOrCheckWithCompiler(root, dstDir, compiler, specs, *check, out, *verbose)
}

func collectSpecs(root string) ([]sourceSpec, error) {
	surfRoot := filepath.Join(root, filepath.FromSlash(defaultSurfaceDir))
	var fariFiles []string
	err := filepath.WalkDir(surfRoot, func(path string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.IsDir() || filepath.Ext(d.Name()) != ".fari" {
			return nil
		}
		fariFiles = append(fariFiles, path)
		return nil
	})
	if err != nil {
		return nil, fmt.Errorf("walk %s: %w", surfRoot, err)
	}
	sort.Strings(fariFiles)
	if len(fariFiles) == 0 {
		return nil, fmt.Errorf("no .fari surface files under %s", surfRoot)
	}
	for _, rel := range extraServerSurfaces {
		abs := filepath.Join(root, filepath.FromSlash(rel))
		if _, err := os.Stat(abs); err != nil {
			return nil, fmt.Errorf("stat %s: %w", abs, err)
		}
		fariFiles = append(fariFiles, abs)
	}

	specs := make([]sourceSpec, 0, len(fariFiles)+1)
	seenNames := map[string]bool{
		"index": true,
		"host":  true,
	}
	for _, abs := range fariFiles {
		name := strings.TrimSuffix(filepath.Base(abs), ".fari")
		if seenNames[name] {
			return nil, fmt.Errorf("duplicate or reserved fariui surface %q", name)
		}
		seenNames[name] = true
		rel, err := filepath.Rel(root, abs)
		if err != nil {
			return nil, err
		}
		specs = append(specs, sourceSpec{
			Name:       name,
			ExportName: snakeToCamel(name),
			Kind:       "surface",
			SourceRel:  filepath.ToSlash(rel),
			ModuleFile: name + ".mjs",
			DTSFile:    name + ".d.ts",
			jsOpts: faribuild.JSOptions{
				Format: faribuild.JSFormatESM,
				DTS:    true,
				Table:  true,
			},
		})
	}

	themeAbs := filepath.Join(root, filepath.FromSlash(defaultThemeFile))
	if _, err := os.Stat(themeAbs); err != nil {
		return nil, fmt.Errorf("stat %s: %w", themeAbs, err)
	}
	specs = append(specs, sourceSpec{
		Name:       "showcase_aurora",
		ExportName: "showcaseAurora",
		Kind:       "tokens",
		SourceRel:  defaultThemeFile,
		ModuleFile: "showcase_aurora.mjs",
		DTSFile:    "showcase_aurora.d.ts",
		jsOpts: faribuild.JSOptions{
			Format: faribuild.JSFormatESM,
			DTS:    true,
		},
	})

	sort.Slice(specs, func(i, j int) bool {
		return specs[i].Name < specs[j].Name
	})
	return specs, nil
}

func checkOffline(root, dstDir string, specs []sourceSpec, out io.Writer, verbose bool) error {
	for _, spec := range specs {
		srcBytes, err := os.ReadFile(filepath.Join(root, filepath.FromSlash(spec.SourceRel)))
		if err != nil {
			return fmt.Errorf("read %s: %w", spec.SourceRel, err)
		}
		mjsBytes, err := os.ReadFile(filepath.Join(dstDir, spec.ModuleFile))
		if err != nil {
			return fmt.Errorf("read %s: %w", filepath.Join(defaultOutDir, spec.ModuleFile), err)
		}
		dtsBytes, err := os.ReadFile(filepath.Join(dstDir, spec.DTSFile))
		if err != nil {
			return fmt.Errorf("read %s: %w", filepath.Join(defaultOutDir, spec.DTSFile), err)
		}
		if err := faribuild.CheckJSGenerated(srcBytes, mjsBytes, dtsBytes, nil, spec.jsOpts); err != nil {
			return fmt.Errorf("%s: %w", spec.ModuleFile, err)
		}
		if verbose {
			fmt.Fprintf(out, "farijs: verified-digest %s (%s)\n", spec.ModuleFile, spec.SourceRel)
		}
	}

	idxJS, idxDTS, err := renderBarrel(specs)
	if err != nil {
		return err
	}
	for _, item := range []struct {
		file string
		want []byte
	}{
		{"index.mjs", idxJS},
		{"index.d.ts", idxDTS},
	} {
		cur, err := os.ReadFile(filepath.Join(dstDir, item.file))
		if err != nil {
			return fmt.Errorf("read %s: %w", item.file, err)
		}
		if !bytes.Equal(cur, item.want) {
			return fmt.Errorf("%s is out of date; run go run ./internal/faribuild/cmd/farijs", item.file)
		}
	}
	return nil
}

func generateOrCheckWithCompiler(root, dstDir, compiler string, specs []sourceSpec, check bool, out io.Writer, verbose bool) error {
	for _, spec := range specs {
		srcAbs := filepath.Join(root, filepath.FromSlash(spec.SourceRel))
		res, err := faribuild.GenerateJS(compiler, srcAbs, spec.ModuleFile, spec.jsOpts)
		if err != nil {
			return fmt.Errorf("generate %s: %w", spec.SourceRel, err)
		}
		for _, artifact := range []struct {
			file string
			data []byte
		}{
			{spec.ModuleFile, res.Code},
			{spec.DTSFile, res.DTS},
		} {
			dst := filepath.Join(dstDir, artifact.file)
			changed, err := publishOrCheck(dst, artifact.data, check)
			if err != nil {
				return err
			}
			if verbose {
				action := "unchanged"
				if check {
					action = "verified"
				} else if changed {
					action = "generated"
				}
				fmt.Fprintf(out, "farijs: %s %s (%s)\n", action, artifact.file, spec.SourceRel)
			}
		}
	}

	idxJS, idxDTS, err := renderBarrel(specs)
	if err != nil {
		return err
	}
	for _, item := range []struct {
		file string
		data []byte
	}{
		{"index.mjs", idxJS},
		{"index.d.ts", idxDTS},
	} {
		dst := filepath.Join(dstDir, item.file)
		changed, err := publishOrCheck(dst, item.data, check)
		if err != nil {
			return err
		}
		if verbose && (check || changed) {
			action := "generated"
			if check {
				action = "verified"
			}
			fmt.Fprintf(out, "farijs: %s %s\n", action, item.file)
		}
	}
	return nil
}

func publishOrCheck(path string, data []byte, check bool) (bool, error) {
	if check {
		cur, err := os.ReadFile(path)
		if err != nil {
			return false, fmt.Errorf("read %s: %w", path, err)
		}
		if !bytes.Equal(cur, data) {
			return false, fmt.Errorf("%s is out of date; run go run ./internal/faribuild/cmd/farijs", path)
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

func renderBarrel(specs []sourceSpec) ([]byte, []byte, error) {
	manifestJSON, err := json.MarshalIndent(specs, "", "  ")
	if err != nil {
		return nil, nil, err
	}

	var jsBuf, dtsBuf strings.Builder
	banner := "// Code generated by internal/faribuild/cmd/farijs. DO NOT EDIT.\n\n"
	jsBuf.WriteString(banner)
	dtsBuf.WriteString(banner)

	jsBuf.WriteString("export * as host from \"./host.mjs\";\n")
	jsBuf.WriteString("export { isSafeRouteUrl, mountApplication, mountSurface } from \"./host.mjs\";\n")
	dtsBuf.WriteString("export * as host from \"./host\";\n")
	dtsBuf.WriteString("export * from \"./host\";\n")
	for _, spec := range specs {
		fmt.Fprintf(&jsBuf, "export * as %s from \"./%s\";\n", spec.ExportName, spec.ModuleFile)
		dtsImport := strings.TrimSuffix(spec.ModuleFile, ".mjs")
		fmt.Fprintf(&dtsBuf, "export * as %s from \"./%s\";\n", spec.ExportName, dtsImport)
	}
	jsBuf.WriteString("\nexport const fariuiModules = Object.freeze(")
	jsBuf.Write(manifestJSON)
	jsBuf.WriteString(");\n")

	dtsBuf.WriteString("\nexport interface FariuiModuleEntry {\n")
	dtsBuf.WriteString("  readonly name: string;\n")
	dtsBuf.WriteString("  readonly export_name: string;\n")
	dtsBuf.WriteString("  readonly kind: \"surface\" | \"tokens\";\n")
	dtsBuf.WriteString("  readonly source: string;\n")
	dtsBuf.WriteString("  readonly module_file: string;\n")
	dtsBuf.WriteString("  readonly dts_file: string;\n")
	dtsBuf.WriteString("}\n\n")
	dtsBuf.WriteString("export declare const fariuiModules: readonly FariuiModuleEntry[];\n")
	return []byte(jsBuf.String()), []byte(dtsBuf.String()), nil
}

func verifyHostRuntime(dstDir string) error {
	for _, name := range []string{"host.mjs", "host.d.ts"} {
		info, err := os.Stat(filepath.Join(dstDir, name))
		if err != nil {
			return fmt.Errorf("checked-in runtime %s missing: %w", name, err)
		}
		if info.IsDir() || info.Size() == 0 {
			return fmt.Errorf("checked-in runtime %s is empty or a directory", name)
		}
	}
	return nil
}

func snakeToCamel(s string) string {
	parts := strings.Split(s, "_")
	var b strings.Builder
	for i, part := range parts {
		if part == "" {
			continue
		}
		if i == 0 {
			b.WriteString(part)
			continue
		}
		b.WriteString(strings.ToUpper(part[:1]) + part[1:])
	}
	return b.String()
}
