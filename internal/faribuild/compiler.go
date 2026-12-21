package faribuild

import (
	"bytes"
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
)

const (
	nectereModuleLine = "module github.com/WillBeebe/nectere/v2"
	fariWireModLine   = "module github.com/WillBeebe/fari/wire"
)

// ResolveFariWireDir locates the sibling fari/wire module checkout from explicit,
// FARI_WIRE, or by walking up from the current working directory to the Nectere
// repository root and inspecting ../fari/wire.
func ResolveFariWireDir(explicit string) (string, error) {
	if cand := strings.TrimSpace(explicit); cand != "" {
		return validateWireDir(cand)
	}
	if env := strings.TrimSpace(os.Getenv("FARI_WIRE")); env != "" {
		return validateWireDir(env)
	}
	wd, err := os.Getwd()
	if err != nil {
		return "", fmt.Errorf("getwd for fari/wire lookup: %w", err)
	}
	if root, ok := findModuleRoot(wd, nectereModuleLine); ok {
		sibling := filepath.Join(root, "..", "fari", "wire")
		if dir, err := validateWireDir(sibling); err == nil {
			return dir, nil
		}
	}
	// Fallback when executed from outside a Nectere checkout that still sits
	// beside ../fari/wire relative to cwd.
	if dir, err := validateWireDir(filepath.Join(wd, "..", "fari", "wire")); err == nil {
		return dir, nil
	}
	return "", errors.New("fari/wire checkout not found (pass -fari-wire or set FARI_WIRE)")
}

func findModuleRoot(start, moduleHeader string) (string, bool) {
	dir := filepath.Clean(start)
	for {
		if hasModuleHeader(filepath.Join(dir, "go.mod"), moduleHeader) {
			return dir, true
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return "", false
		}
		dir = parent
	}
}

func hasModuleHeader(goModPath, header string) bool {
	data, err := os.ReadFile(goModPath)
	if err != nil {
		return false
	}
	text := string(data)
	return strings.HasPrefix(text, header+"\n") || strings.HasPrefix(text, header+"\r\n")
}

func validateWireDir(candidate string) (string, error) {
	abs, err := filepath.Abs(candidate)
	if err != nil {
		return "", err
	}
	if !hasModuleHeader(filepath.Join(abs, "go.mod"), fariWireModLine) {
		return "", fmt.Errorf("%s is not a %s checkout", abs, fariWireModLine)
	}
	info, err := os.Stat(filepath.Join(abs, "cmd", "faric"))
	if err != nil || !info.IsDir() {
		return "", fmt.Errorf("%s lacks cmd/faric", abs)
	}
	return abs, nil
}

func resolveGoBinary() string {
	if p, err := exec.LookPath("go"); err == nil {
		return p
	}
	goName := "go"
	if runtime.GOOS == "windows" {
		goName = "go.exe"
	}
	isExecFile := func(cand string) bool {
		info, err := os.Stat(cand)
		if err != nil || info.IsDir() {
			return false
		}
		return runtime.GOOS == "windows" || info.Mode()&0111 != 0
	}
	for _, root := range []string{os.Getenv("GOROOT"), runtime.GOROOT()} {
		if root = strings.TrimSpace(root); root != "" {
			if cand := filepath.Join(root, "bin", goName); isExecFile(cand) {
				return cand
			}
		}
	}
	if runtime.GOOS != "windows" {
		candidates := []string{
			"/usr/local/go/bin/go",
			"/usr/bin/go",
			"/opt/homebrew/bin/go",
			"/usr/lib/go/bin/go",
		}
		if matches, err := filepath.Glob("/usr/lib/go-*/bin/go"); err == nil && len(matches) > 0 {
			slices.Sort(matches)
			slices.Reverse(matches)
			candidates = append(candidates, matches...)
		}
		for _, cand := range candidates {
			if isExecFile(cand) {
				return cand
			}
		}
	}
	return "go"
}

// BuildCompilerToTemp builds cmd/faric from wireDir (or resolved sibling fari/wire)
// into a temporary binary under the OS temp directory (e.g. /tmp), returning the
// executable path and an idempotent cleanup function. No binary is ever written
// inside any git repository.
func BuildCompilerToTemp(wireDir string) (string, func(), error) {
	resolved, err := ResolveFariWireDir(wireDir)
	if err != nil {
		return "", func() {}, err
	}
	tmpBase := os.TempDir()
	if info, statErr := os.Stat("/tmp"); statErr == nil && info.IsDir() && strings.TrimSpace(os.Getenv("TMPDIR")) == "" {
		tmpBase = "/tmp"
	}
	tmpDir, err := os.MkdirTemp(tmpBase, "faribuild-faric-*")
	if err != nil {
		return "", func() {}, fmt.Errorf("create temp dir for faric: %w", err)
	}
	var once sync.Once
	cleanup := func() {
		once.Do(func() {
			_ = os.RemoveAll(tmpDir)
		})
	}

	binPath := filepath.Join(tmpDir, "faric")
	if runtime.GOOS == "windows" {
		binPath += ".exe"
	}
	var output bytes.Buffer
	cmd := exec.Command(resolveGoBinary(), "-C", resolved, "build", "-mod=readonly", "-o", binPath, "./cmd/faric")
	cmd.Stdout = &output
	cmd.Stderr = &output
	if err := cmd.Run(); err != nil {
		cleanup()
		msg := strings.TrimSpace(output.String())
		if msg != "" {
			return "", func() {}, fmt.Errorf("build faric from %s: %w: %s", resolved, err, msg)
		}
		return "", func() {}, fmt.Errorf("build faric from %s: %w", resolved, err)
	}
	return binPath, cleanup, nil
}

// ResolveOrBuildCompiler resolves faric from explicit/-faric, FARIC, or PATH.
// When optional lookup returns ErrCompilerNotFound and allowBuild is true, it
// builds faric from wireDir (or sibling ../fari/wire) into a temporary directory
// and returns the cleanup callback.
func ResolveOrBuildCompiler(explicit, wireDir string, allowBuild bool) (string, func(), error) {
	path, err := ResolveCompiler(explicit, true)
	if err == nil {
		return path, func() {}, nil
	}
	if !errors.Is(err, ErrCompilerNotFound) || !allowBuild {
		return "", func() {}, err
	}
	built, cleanup, buildErr := BuildCompilerToTemp(wireDir)
	if buildErr != nil {
		return "", func() {}, fmt.Errorf("%w (%v)", ErrCompilerNotFound, buildErr)
	}
	return built, cleanup, nil
}
