package extcompat_test

import (
	"archive/tar"
	"bufio"
	"bytes"
	"context"
	"crypto/ed25519"
	"crypto/hmac"
	"crypto/rand"
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	sdkexthelper "github.com/WillBeebe/nectere/sdk/exthelper"
	"github.com/WillBeebe/nectere/v2/exthelper"
)

type semverTriple struct {
	major int
	minor int
	patch int
	raw   string
}

func parseSemverTriple(raw string) (semverTriple, bool) {
	s := strings.TrimSpace(strings.TrimPrefix(raw, "v"))
	if s == "" || strings.ContainsAny(s, "-+") {
		return semverTriple{}, false
	}
	parts := strings.Split(s, ".")
	if len(parts) != 3 {
		return semverTriple{}, false
	}
	maj, err1 := strconv.Atoi(parts[0])
	min, err2 := strconv.Atoi(parts[1])
	pat, err3 := strconv.Atoi(parts[2])
	if err1 != nil || err2 != nil || err3 != nil || maj < 0 || min < 0 || pat < 0 {
		return semverTriple{}, false
	}
	return semverTriple{major: maj, minor: min, patch: pat, raw: raw}, true
}

func (a semverTriple) less(b semverTriple) bool {
	if a.major != b.major {
		return a.major < b.major
	}
	if a.minor != b.minor {
		return a.minor < b.minor
	}
	return a.patch < b.patch
}

func withEnvOverride(key, val string) []string {
	prefix := key + "="
	base := os.Environ()
	out := make([]string, 0, len(base)+1)
	for _, kv := range base {
		if strings.HasPrefix(kv, prefix) {
			continue
		}
		out = append(out, kv)
	}
	return append(out, prefix+val)
}

func goEnvValue(key string) string {
	out, err := exec.Command("go", "env", key).Output()
	if err != nil {
		return ""
	}
	return strings.TrimSpace(string(out))
}

func writeBytesFile(path string, data []byte, mode os.FileMode) error {
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		return err
	}
	return os.WriteFile(path, data, mode)
}

func copySingleFile(src, dst string, mode os.FileMode) error {
	data, err := os.ReadFile(src)
	if err != nil {
		return err
	}
	return writeBytesFile(dst, data, mode)
}

func extractGitArchive(repoRoot, ref, dstDir string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
	defer cancel()
	cmd := exec.CommandContext(ctx, "git", "-C", repoRoot, "archive", "--format=tar", ref)
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return err
	}
	cleanDst := filepath.Clean(dstDir)
	tr := tar.NewReader(stdout)
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = cmd.Wait()
			return fmt.Errorf("read git archive %s: %w", ref, err)
		}
		if hdr.Typeflag == tar.TypeXGlobalHeader || hdr.Typeflag == tar.TypeXHeader {
			continue
		}
		rel := filepath.Clean(hdr.Name)
		if filepath.IsAbs(rel) || rel == ".." || strings.HasPrefix(rel, ".."+string(filepath.Separator)) {
			_ = cmd.Wait()
			return fmt.Errorf("unsafe archive path %q in %s", hdr.Name, ref)
		}
		target := filepath.Join(cleanDst, rel)
		if target != cleanDst && !strings.HasPrefix(target, cleanDst+string(filepath.Separator)) {
			_ = cmd.Wait()
			return fmt.Errorf("archive path escapes root: %q", hdr.Name)
		}
		switch hdr.Typeflag {
		case tar.TypeDir:
			if err := os.MkdirAll(target, 0o755); err != nil {
				_ = cmd.Wait()
				return err
			}
		case tar.TypeReg, tar.TypeRegA:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				_ = cmd.Wait()
				return err
			}
			mode := os.FileMode(hdr.Mode).Perm()
			if mode == 0 {
				mode = 0o644
			}
			f, err := os.OpenFile(target, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, mode)
			if err != nil {
				_ = cmd.Wait()
				return err
			}
			if _, err := io.Copy(f, tr); err != nil {
				_ = f.Close()
				_ = cmd.Wait()
				return err
			}
			if err := f.Close(); err != nil {
				_ = cmd.Wait()
				return err
			}
		case tar.TypeSymlink:
			if err := os.MkdirAll(filepath.Dir(target), 0o755); err != nil {
				_ = cmd.Wait()
				return err
			}
			if err := os.Symlink(hdr.Linkname, target); err != nil {
				_ = cmd.Wait()
				return err
			}
		}
	}
	if err := cmd.Wait(); err != nil {
		return fmt.Errorf("git archive %s: %v (%s)", ref, err, strings.TrimSpace(stderr.String()))
	}
	return nil
}

func goBuildWithEnv(workDir, dest, pkg, overlayPath string) error {
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Minute)
	defer cancel()
	args := []string{"build", "-mod=readonly"}
	if overlayPath != "" {
		args = append(args, "-overlay", overlayPath)
	}
	args = append(args, "-o", dest, pkg)
	cmd := exec.CommandContext(ctx, "go", args...)
	cmd.Dir = workDir
	cmd.Env = withEnvOverride("GOWORK", "off")
	if out, err := cmd.CombinedOutput(); err != nil {
		return fmt.Errorf("go %v (dir=%s): %v\n%s", args, workDir, err, strings.TrimSpace(string(out)))
	}
	return os.Chmod(dest, 0o755)
}

type matrixHost struct {
	label   string
	srcDir  string
	extBin  string
	execBin string
}

type matrixHelpers struct {
	label        string
	pacerBin     string
	witnessBin   string
	concordiaBin string
}

func buildMatrixHost(label, srcDir, outDir, keyReplacePath string) (matrixHost, error) {
	absSrc, err := filepath.Abs(srcDir)
	if err != nil {
		return matrixHost{}, err
	}
	if realSrc, err := filepath.EvalSymlinks(absSrc); err == nil {
		absSrc = realSrc
	}
	keyPath := filepath.Join(absSrc, "internal", "extension", "key.go")
	if _, err := os.Stat(keyPath); err != nil {
		return matrixHost{}, fmt.Errorf("%s missing %s: %w", label, keyPath, err)
	}
	overlayBytes, err := json.MarshalIndent(map[string]any{
		"Replace": map[string]string{keyPath: keyReplacePath},
	}, "", "  ")
	if err != nil {
		return matrixHost{}, err
	}
	overlayPath := filepath.Join(outDir, "overlay.json")
	if err := writeBytesFile(overlayPath, append(overlayBytes, '\n'), 0o644); err != nil {
		return matrixHost{}, err
	}
	extBin := filepath.Join(outDir, "nectere-ext")
	execBin := filepath.Join(outDir, "nectere-exec")
	if err := goBuildWithEnv(absSrc, extBin, "./cmd/nectere-ext", overlayPath); err != nil {
		return matrixHost{}, fmt.Errorf("%s build nectere-ext: %w", label, err)
	}
	if err := goBuildWithEnv(absSrc, execBin, "./cmd/nectere-exec", overlayPath); err != nil {
		return matrixHost{}, fmt.Errorf("%s build nectere-exec: %w", label, err)
	}
	return matrixHost{label: label, srcDir: absSrc, extBin: extBin, execBin: execBin}, nil
}

func resolvePrevHost(repoRoot, candVerRaw, workDir, keyReplacePath string) (matrixHost, error) {
	if explicit := strings.TrimSpace(os.Getenv("NECTERE_EXTCOMPAT_PREV_HOST_SRC")); explicit != "" {
		return buildMatrixHost("env:"+filepath.Base(explicit), explicit, filepath.Join(workDir, "prev-host-env"), keyReplacePath)
	}
	candVer, hasCandVer := parseSemverTriple(candVerRaw)
	var attempts []string

	// 1. Prefer the nearest previous stable v2.* git tag (or explicit tag override).
	var candidateTags []string
	if envTag := strings.TrimSpace(os.Getenv("NECTERE_EXTCOMPAT_PREV_HOST_TAG")); envTag != "" {
		candidateTags = append(candidateTags, envTag)
	} else if out, err := exec.Command("git", "-C", repoRoot, "tag", "--list", "v2.*", "--sort=-v:refname").Output(); err == nil {
		var parsed []semverTriple
		for _, line := range strings.Split(strings.TrimSpace(string(out)), "\n") {
			line = strings.TrimSpace(line)
			sv, ok := parseSemverTriple(line)
			if !ok {
				continue
			}
			if hasCandVer && !sv.less(candVer) {
				continue
			}
			parsed = append(parsed, sv)
		}
		sort.Slice(parsed, func(i, j int) bool { return parsed[j].less(parsed[i]) })
		for i := 0; i < len(parsed) && i < 3; i++ {
			candidateTags = append(candidateTags, parsed[i].raw)
		}
	}
	for _, tag := range candidateTags {
		srcDir := filepath.Join(workDir, "prev-src-"+tag)
		outDir := filepath.Join(workDir, "prev-bin-"+tag)
		if err := os.MkdirAll(srcDir, 0o755); err != nil {
			attempts = append(attempts, fmt.Sprintf("tag %s mkdir: %v", tag, err))
			continue
		}
		if err := extractGitArchive(repoRoot, tag, srcDir); err != nil {
			attempts = append(attempts, fmt.Sprintf("tag %s archive: %v", tag, err))
			continue
		}
		h, err := buildMatrixHost("tag:"+tag, srcDir, outDir, keyReplacePath)
		if err == nil {
			return h, nil
		}
		attempts = append(attempts, err.Error())
	}

	// 2. Fallback to the newest cached github.com/WillBeebe/nectere/v2@v2.* module.
	if modCache := goEnvValue("GOMODCACHE"); modCache != "" {
		pattern := filepath.Join(modCache, "github.com", "!will!beebe", "nectere", "v2@v2.*")
		matches, _ := filepath.Glob(pattern)
		type cachedMod struct {
			sv  semverTriple
			dir string
		}
		var mods []cachedMod
		for _, dir := range matches {
			ver := strings.TrimPrefix(filepath.Base(dir), "v2@")
			sv, ok := parseSemverTriple(ver)
			if !ok || (hasCandVer && !sv.less(candVer)) {
				continue
			}
			if _, err := os.Stat(filepath.Join(dir, "go.sum")); err != nil {
				continue
			}
			mods = append(mods, cachedMod{sv: sv, dir: dir})
		}
		sort.Slice(mods, func(i, j int) bool { return mods[j].sv.less(mods[i].sv) })
		for _, m := range mods {
			h, err := buildMatrixHost("modcache:"+m.sv.raw, m.dir, filepath.Join(workDir, "prev-bin-mod-"+m.sv.raw), keyReplacePath)
			if err == nil {
				return h, nil
			}
			attempts = append(attempts, err.Error())
		}
	}

	if len(attempts) == 0 {
		return matrixHost{}, errors.New("no previous nectere v2 tag or cached module found")
	}
	return matrixHost{}, errors.New(strings.Join(attempts, " | "))
}

func readPinnedExtensionsVersion(modDir string) (semverTriple, bool) {
	raw, err := os.ReadFile(filepath.Join(modDir, "go.mod"))
	if err != nil {
		return semverTriple{}, false
	}
	for _, line := range strings.Split(string(raw), "\n") {
		fields := strings.Fields(strings.TrimSpace(line))
		if len(fields) >= 2 && fields[0] == "github.com/WillBeebe/nectere-extensions" {
			return parseSemverTriple(fields[1])
		}
	}
	return semverTriple{}, false
}

func resolvePrevHelpers(modDir, workDir string) (matrixHelpers, error) {
	if explicit := strings.TrimSpace(os.Getenv("NECTERE_EXTCOMPAT_PREV_HELPER_DIR")); explicit != "" {
		pacer := filepath.Join(explicit, "nectere-pacer")
		witness := filepath.Join(explicit, "nectere-gate-witness")
		if _, err := os.Stat(pacer); err != nil {
			return matrixHelpers{}, fmt.Errorf("NECTERE_EXTCOMPAT_PREV_HELPER_DIR missing nectere-pacer: %w", err)
		}
		if _, err := os.Stat(witness); err != nil {
			return matrixHelpers{}, fmt.Errorf("NECTERE_EXTCOMPAT_PREV_HELPER_DIR missing nectere-gate-witness: %w", err)
		}
		return matrixHelpers{label: "env:" + filepath.Base(explicit), pacerBin: pacer, witnessBin: witness}, nil
	}
	pinnedVer, hasPinned := readPinnedExtensionsVersion(modDir)
	modCache := goEnvValue("GOMODCACHE")
	if modCache == "" {
		return matrixHelpers{}, errors.New("GOMODCACHE is empty and NECTERE_EXTCOMPAT_PREV_HELPER_DIR is unset")
	}
	matches, _ := filepath.Glob(filepath.Join(modCache, "github.com", "!will!beebe", "nectere-extensions@v1.*"))
	type cachedExt struct {
		sv  semverTriple
		dir string
	}
	var exts []cachedExt
	for _, dir := range matches {
		ver := strings.TrimPrefix(filepath.Base(dir), "nectere-extensions@")
		sv, ok := parseSemverTriple(ver)
		if !ok || (hasPinned && !sv.less(pinnedVer)) {
			continue
		}
		exts = append(exts, cachedExt{sv: sv, dir: dir})
	}
	sort.Slice(exts, func(i, j int) bool { return exts[j].sv.less(exts[i].sv) })
	var attempts []string
	for _, e := range exts {
		outDir := filepath.Join(workDir, "prev-helpers-"+e.sv.raw)
		pacer := filepath.Join(outDir, "nectere-pacer")
		witness := filepath.Join(outDir, "nectere-gate-witness")
		if err := goBuildWithEnv(e.dir, pacer, "./cmd/nectere-pacer", ""); err != nil {
			attempts = append(attempts, fmt.Sprintf("%s pacer: %v", e.sv.raw, err))
			continue
		}
		if err := goBuildWithEnv(e.dir, witness, "./cmd/nectere-gate-witness", ""); err != nil {
			attempts = append(attempts, fmt.Sprintf("%s gate-witness: %v", e.sv.raw, err))
			continue
		}
		return matrixHelpers{label: "modcache:" + e.sv.raw, pacerBin: pacer, witnessBin: witness}, nil
	}
	if len(attempts) == 0 {
		return matrixHelpers{}, fmt.Errorf("no cached nectere-extensions version strictly below %q in GOMODCACHE", pinnedVer.raw)
	}
	return matrixHelpers{}, errors.New(strings.Join(attempts, " | "))
}

func resolveCandHelpers(modDir, workDir string) (matrixHelpers, error) {
	if explicit := strings.TrimSpace(os.Getenv("NECTERE_EXTCOMPAT_CAND_HELPER_DIR")); explicit != "" {
		outDir := filepath.Join(workDir, "cand-helpers-env")
		pacer := filepath.Join(outDir, "nectere-pacer")
		witness := filepath.Join(outDir, "nectere-gate-witness")
		if err := copySingleFile(filepath.Join(explicit, "nectere-pacer"), pacer, 0o755); err != nil {
			return matrixHelpers{}, fmt.Errorf("NECTERE_EXTCOMPAT_CAND_HELPER_DIR nectere-pacer: %w", err)
		}
		if err := copySingleFile(filepath.Join(explicit, "nectere-gate-witness"), witness, 0o755); err != nil {
			return matrixHelpers{}, fmt.Errorf("NECTERE_EXTCOMPAT_CAND_HELPER_DIR nectere-gate-witness: %w", err)
		}
		var concordia string
		if _, err := os.Stat(filepath.Join(explicit, "nectere-concordia")); err == nil {
			concordia = filepath.Join(outDir, "nectere-concordia")
			if err := copySingleFile(filepath.Join(explicit, "nectere-concordia"), concordia, 0o755); err != nil {
				return matrixHelpers{}, fmt.Errorf("NECTERE_EXTCOMPAT_CAND_HELPER_DIR nectere-concordia: %w", err)
			}
		}
		return matrixHelpers{
			label:        "env-dir",
			pacerBin:     pacer,
			witnessBin:   witness,
			concordiaBin: concordia,
		}, nil
	}
	outDir := filepath.Join(workDir, "cand-helpers-mod")
	pacer := filepath.Join(outDir, "nectere-pacer")
	witness := filepath.Join(outDir, "nectere-gate-witness")
	if err := goBuildWithEnv(modDir, pacer, "github.com/WillBeebe/nectere-extensions/cmd/nectere-pacer", ""); err != nil {
		return matrixHelpers{}, err
	}
	if err := goBuildWithEnv(modDir, witness, "github.com/WillBeebe/nectere-extensions/cmd/nectere-gate-witness", ""); err != nil {
		return matrixHelpers{}, err
	}
	pinnedVer, _ := readPinnedExtensionsVersion(modDir)
	return matrixHelpers{label: "mod:" + pinnedVer.raw, pacerBin: pacer, witnessBin: witness}, nil
}

type helperPackageSpec struct {
	name    string
	cmd     string
	witness bool
	binSrc  string
}

func stageSignedPlugin(extBin, privKeyPath, descriptorRoot, fallbackDescRoot, scratchDir, outRoot, execBin string, pkgs []helperPackageSpec) error {
	target := runtime.GOOS + "/" + runtime.GOARCH
	if execBin != "" {
		if err := copySingleFile(execBin, filepath.Join(outRoot, "bin", "nectere-exec"), 0o755); err != nil {
			return err
		}
	}
	var pkgDirs []string
	for _, h := range pkgs {
		dir := filepath.Join(scratchDir, "pkg-"+h.name)
		entry := filepath.Join("agents", h.name, "agent.json")
		desc, err := os.ReadFile(filepath.Join(descriptorRoot, entry))
		if err != nil && fallbackDescRoot != "" {
			desc, err = os.ReadFile(filepath.Join(fallbackDescRoot, entry))
		}
		if err != nil {
			return fmt.Errorf("read descriptor %s: %w", entry, err)
		}
		if err := writeBytesFile(filepath.Join(dir, entry), desc, 0o644); err != nil {
			return err
		}
		if err := writeBytesFile(filepath.Join(outRoot, "sidecars", "dag_runner", "executable-agents", h.name, "agent.json"), desc, 0o644); err != nil {
			return err
		}
		binRel := "bin/" + h.cmd
		if err := copySingleFile(h.binSrc, filepath.Join(dir, "targets", target, binRel), 0o755); err != nil {
			return err
		}
		caps := []string{"zero-token-helper"}
		if h.witness {
			caps = append(caps, "verifier/witness")
		}
		m := extManifest{
			Schema:       1,
			Name:         h.name,
			Version:      "1.3.0",
			Revision:     strings.Repeat("1", 40),
			Nectere:      extRange{Min: "0.0.0", Max: "999.0.0"},
			Nexum:        extRange{Min: "0.0.0", Max: "999.0.0"},
			Capabilities: caps,
			Entry:        filepath.ToSlash(entry),
			Protocol:     exthelper.ProtocolVersion,
			Files: []extFile{
				{Path: filepath.ToSlash(entry)},
				{Path: binRel, Target: target},
			},
		}
		mb, err := json.MarshalIndent(m, "", "  ")
		if err != nil {
			return err
		}
		if err := writeBytesFile(filepath.Join(dir, "nectere-extension.json"), append(mb, '\n'), 0o644); err != nil {
			return err
		}
		pkgDirs = append(pkgDirs, dir)
	}

	runExt := func(args ...string) error {
		ctx, cancel := context.WithTimeout(context.Background(), 2*time.Minute)
		defer cancel()
		cmd := exec.CommandContext(ctx, extBin, args...)
		if out, err := cmd.CombinedOutput(); err != nil {
			return fmt.Errorf("nectere-ext %v: %v\n%s", args, err, strings.TrimSpace(string(out)))
		}
		return nil
	}
	registry := filepath.Join(scratchDir, "registry")
	pinned := filepath.Join(scratchDir, "pinned")
	pubArgs := append([]string{"publish", "--registry", registry, "--key", privKeyPath, "--sequence", "1", "--pin", pinned}, pkgDirs...)
	if err := runExt(pubArgs...); err != nil {
		return err
	}
	return runExt("stage", "--root", pinned, "--out", outRoot, "--offline", "--cache", filepath.Join(registry, "v1", "objects"))
}

func runInteractiveNDJSON(ctx context.Context, binPath string, lines []string) ([]sdkexthelper.OutgoingMessage, string, error) {
	cmd := exec.CommandContext(ctx, binPath)
	stdin, err := cmd.StdinPipe()
	if err != nil {
		return nil, "", err
	}
	stdout, err := cmd.StdoutPipe()
	if err != nil {
		return nil, "", err
	}
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	if err := cmd.Start(); err != nil {
		return nil, "", err
	}
	reader := bufio.NewReaderSize(stdout, 1<<20)
	frames := make([]sdkexthelper.OutgoingMessage, 0, len(lines))
	for idx, line := range lines {
		ftype := ndjsonFrameType(line)
		if _, err := stdin.Write([]byte(line + "\n")); err != nil {
			_ = stdin.Close()
			_ = cmd.Wait()
			return frames, sanitizeNDJSONText(stderr.String()), fmt.Errorf("write frame[%d] type=%s: %w", idx, ftype, err)
		}
		respLine, err := reader.ReadString('\n')
		if err != nil {
			_ = stdin.Close()
			_ = cmd.Wait()
			return frames, sanitizeNDJSONText(stderr.String()), fmt.Errorf("read reply for frame[%d] type=%s: %w", idx, ftype, err)
		}
		var m sdkexthelper.OutgoingMessage
		if err := json.Unmarshal([]byte(respLine), &m); err != nil {
			_ = stdin.Close()
			_ = cmd.Wait()
			return frames, sanitizeNDJSONText(stderr.String()), fmt.Errorf("decode reply for frame[%d] type=%s (bytes=%d): %w", idx, ftype, len(respLine), err)
		}
		frames = append(frames, m)
	}
	_ = stdin.Close()
	waitErr := cmd.Wait()
	return frames, sanitizeNDJSONText(stderr.String()), waitErr
}

// TestFourWayHostHelperCompatibilityMatrix verifies all four
// (prev, cand) x (prev, cand) host/helper combinations using real tagged/cached
// host and helper binaries with a disposable Ed25519 trust root.
//
// Set NECTERE_EXTCOMPAT_REQUIRE_MATRIX=1 to fail instead of skipping when a
// previous host or helper artifact is unavailable offline. The cand x cand cell
// always runs and never skips.
func TestFourWayHostHelperCompatibilityMatrix(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping 4-way host/helper matrix under -short")
	}
	requireMatrix := os.Getenv("NECTERE_EXTCOMPAT_REQUIRE_MATRIX") == "1"

	modDir, err := os.Getwd()
	if err != nil {
		t.Fatal(err)
	}
	repoRoot, err := filepath.Abs("../..")
	if err != nil {
		t.Fatal(err)
	}
	candVerRaw, err := os.ReadFile(filepath.Join(repoRoot, ".runtime_version"))
	if err != nil {
		t.Fatalf("read .runtime_version: %v", err)
	}
	candVer := strings.TrimSpace(string(candVerRaw))

	workDir := t.TempDir()
	pub, priv, err := ed25519.GenerateKey(rand.Reader)
	if err != nil {
		t.Fatal(err)
	}
	privKeyPath := filepath.Join(workDir, "priv.key")
	pubKeyPath := filepath.Join(workDir, "pub.key")
	keyReplacePath := filepath.Join(workDir, "key.go")
	if err := writeBytesFile(privKeyPath, []byte(hex.EncodeToString(priv.Seed())+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := writeBytesFile(pubKeyPath, []byte(hex.EncodeToString(pub)+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := writeBytesFile(keyReplacePath, fmt.Appendf(nil, "package extension\nconst PublicKey = %q\n", hex.EncodeToString(pub)), 0o644); err != nil {
		t.Fatal(err)
	}

	candHost, err := buildMatrixHost("cand:"+candVer, repoRoot, filepath.Join(workDir, "cand-host"), keyReplacePath)
	if err != nil {
		t.Fatalf("build candidate host: %v", err)
	}
	candHelpers, err := resolveCandHelpers(modDir, workDir)
	if err != nil {
		t.Fatalf("resolve candidate helpers: %v", err)
	}
	if candHelpers.concordiaBin != "" {
		t.Run("cand_concordia_probe", func(t *testing.T) {
			out, err := exec.Command(candHelpers.concordiaBin, "--version-json").CombinedOutput()
			if err != nil {
				t.Fatalf("nectere-concordia --version-json: %v\n%s", err, out)
			}
			var vi sdkexthelper.VersionInfo
			if err := json.Unmarshal(out, &vi); err != nil || vi.Binary != "nectere-concordia" || vi.SDKVersion == "" || vi.ProtocolVersion != exthelper.ProtocolVersion {
				t.Fatalf("unexpected nectere-concordia VersionInfo: err=%v vi=%+v raw=%s", err, vi, out)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			frames, stderr, err := runInteractiveNDJSON(ctx, candHelpers.concordiaBin, []string{
				`{"id":"p1","type":"ping"}`,
				`{"id":"s1","type":"shutdown"}`,
			})
			if err != nil || len(frames) != 2 || !frames[0].OK || frames[0].Type != "pong" || !frames[0].ZeroLLMTokens || !frames[1].OK || frames[1].Type != "shutdown_ack" {
				t.Fatalf("nectere-concordia NDJSON probe failed: err=%v frames=%s stderr=%s", err, summarizeOutgoingFrames(frames), sanitizeNDJSONText(stderr))
			}
			t.Logf("nectere-concordia verified: helper=%q sdk=%q protocol=%d", vi.HelperVersion, vi.SDKVersion, vi.ProtocolVersion)
		})
	}

	prevHost, prevHostErr := resolvePrevHost(repoRoot, candVer, workDir, keyReplacePath)
	prevHelpers, prevHelpersErr := resolvePrevHelpers(modDir, workDir)

	gateWS := t.TempDir()
	gateContent := `{"matrix":"extcompat","status":"ok"}`
	if err := writeBytesFile(filepath.Join(gateWS, "result.json"), []byte(gateContent), 0o600); err != nil {
		t.Fatal(err)
	}
	gateSum := sha256.Sum256([]byte(gateContent))

	cells := []struct {
		name       string
		host       matrixHost
		hostErr    error
		helpers    matrixHelpers
		helpersErr error
		mandatory  bool
	}{
		{"prev_host_x_prev_helper", prevHost, prevHostErr, prevHelpers, prevHelpersErr, false},
		{"prev_host_x_cand_helper", prevHost, prevHostErr, candHelpers, nil, false},
		{"cand_host_x_prev_helper", candHost, nil, prevHelpers, prevHelpersErr, false},
		{"cand_host_x_cand_helper", candHost, nil, candHelpers, nil, true},
	}

	for _, cell := range cells {
		t.Run(cell.name, func(t *testing.T) {
			if cell.hostErr != nil {
				if cell.mandatory || requireMatrix {
					t.Fatalf("previous host unavailable: %v", cell.hostErr)
				}
				t.Skipf("previous host unavailable: %v", cell.hostErr)
			}
			if cell.helpersErr != nil {
				if cell.mandatory || requireMatrix {
					t.Fatalf("previous helpers unavailable: %v", cell.helpersErr)
				}
				t.Skipf("previous helpers unavailable: %v", cell.helpersErr)
			}

			cellDir := t.TempDir()
			cellRoot := filepath.Join(cellDir, "root")
			pkgs := []helperPackageSpec{
				{name: "zero-token-gate-witness", cmd: "nectere-gate-witness", witness: true, binSrc: cell.helpers.witnessBin},
				{name: "throughput-pacer-daemon", cmd: "nectere-pacer", witness: false, binSrc: cell.helpers.pacerBin},
			}
			if err := stageSignedPlugin(cell.host.extBin, privKeyPath, cell.host.srcDir, repoRoot, filepath.Join(cellDir, "scratch"), cellRoot, cell.host.execBin, pkgs); err != nil {
				t.Fatalf("stage signed plugin (%s x %s): %v", cell.host.label, cell.helpers.label, err)
			}

			if out, err := exec.Command(cell.host.extBin, "verify", "--pub", pubKeyPath, "--plugin", cellRoot).CombinedOutput(); err != nil {
				t.Fatalf("nectere-ext verify failed: %v\n%s", err, out)
			}
			ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
			defer cancel()
			chkOut, err := exec.CommandContext(ctx, cell.host.extBin, "check", "--json", "--pub", pubKeyPath, "--plugin", cellRoot).CombinedOutput()
			if err != nil {
				t.Fatalf("nectere-ext check failed: %v\n%s", err, chkOut)
			}
			var chkReport struct {
				OK    bool   `json:"ok"`
				Error string `json:"error"`
			}
			if err := json.Unmarshal(chkOut, &chkReport); err != nil || !chkReport.OK {
				t.Fatalf("unexpected nectere-ext check report: err=%v raw=%s", err, chkOut)
			}

			cellExec := filepath.Join(cellRoot, "bin", "nectere-exec")
			var versions []string
			for _, role := range []struct {
				bin   string
				short string
			}{
				{"nectere-pacer", "pacer"},
				{"nectere-gate-witness", "gate-witness"},
			} {
				directVer, err := exec.Command(filepath.Join(cellRoot, "bin", role.bin), "--version").CombinedOutput()
				if err != nil {
					t.Fatalf("direct %s --version: %v\n%s", role.bin, err, directVer)
				}
				delegatedVer, err := exec.Command(cellExec, "--role", role.short, "--version").CombinedOutput()
				if err != nil || string(delegatedVer) != string(directVer) {
					t.Fatalf("nectere-exec --role %s --version = %q (%v), want %q", role.short, delegatedVer, err, directVer)
				}
				versions = append(versions, strings.TrimSpace(string(directVer)))

				oneshot := exec.CommandContext(ctx, cellExec, "--role", role.short, "--oneshot")
				oneshot.Stdin = strings.NewReader(`{"id":"1","type":"init"}`)
				oneshotOut, err := oneshot.CombinedOutput()
				var initResp sdkexthelper.OutgoingMessage
				if err != nil || json.Unmarshal(oneshotOut, &initResp) != nil || !initResp.OK || !initResp.ZeroLLMTokens || initResp.ProtocolVersion != exthelper.ProtocolVersion || len(initResp.Capabilities) == 0 {
					t.Fatalf("nectere-exec --role %s --oneshot init failed: err=%v out=%s", role.short, err, oneshotOut)
				}
			}

			pacerFrames, pacerStderr, err := runInteractiveNDJSON(ctx, filepath.Join(cellRoot, "bin", "nectere-pacer"), []string{
				`{"id":"i1","type":"init","exec_auth":{"version":1,"sidecar_url":"http://127.0.0.1:19999","exec_token":"tok-matrix","swarm_id":"swm-matrix","member_name":"pacer","role":"operator","public_id":"pub-pacer"}}`,
				`{"id":"t1","type":"turn","swarm_id":"swm-matrix","payload":{"now_utc":"2026-12-09T18:55:00Z","ready_tasks":18,"active_workers":6,"quota_buckets":[{"bucket_id":"pool-a","remaining_pct":82}]}}`,
				`{"id":"s1","type":"shutdown"}`,
			})
			if err != nil || len(pacerFrames) != 3 || !pacerFrames[0].OK || !pacerFrames[1].OK || pacerFrames[1].Action != "increase" || !pacerFrames[2].OK {
				t.Fatalf("pacer NDJSON failed: err=%v frames=%s stderr=%s", err, summarizeOutgoingFrames(pacerFrames), sanitizeNDJSONText(pacerStderr))
			}

			gateTurn := fmt.Sprintf(
				`{"id":"t1","type":"turn","swarm_id":"swm-matrix","workspace_root":%q,"payload":{"swarm_id":"swm-matrix","task_name":"t1","submit_review":false,"checks":[{"name":"sha","kind":"file_exists","path":"result.json","expected_sha256":"%x"},{"name":"json","kind":"json_valid","path":"result.json","required_keys":["matrix","status"]}]}}`,
				gateWS, gateSum,
			)
			gateFrames, gateStderr, err := runInteractiveNDJSON(ctx, filepath.Join(cellRoot, "bin", "nectere-gate-witness"), []string{
				`{"id":"i1","type":"init","exec_auth":{"version":1,"sidecar_url":"http://127.0.0.1:19999","exec_token":"tok-matrix","swarm_id":"swm-matrix","member_name":"witness","role":"verifier","public_id":"pub-witness"}}`,
				gateTurn,
				`{"id":"s1","type":"shutdown"}`,
			})
			if err != nil || len(gateFrames) != 3 || !gateFrames[0].OK || !gateFrames[1].OK || gateFrames[1].Action != "approve" || !gateFrames[2].OK {
				t.Fatalf("gate-witness NDJSON failed: err=%v frames=%s stderr=%s", err, summarizeOutgoingFrames(gateFrames), sanitizeNDJSONText(gateStderr))
			}

			t.Logf("PASS cell=%s host=%s helpers=%s binaries=[%s]", cell.name, cell.host.label, cell.helpers.label, strings.Join(versions, ", "))
		})
	}
}

func mintExecToken(t *testing.T, hmacKey, swarmID, memberName, role, publicID, convID string, gen uint64) string {
	t.Helper()
	var jtiBuf [16]byte
	if _, err := rand.Read(jtiBuf[:]); err != nil {
		t.Fatal(err)
	}
	if strings.TrimSpace(convID) == "" {
		convID = "exec:" + swarmID + ":" + memberName
	}
	now := time.Now().UTC()
	claims := struct {
		Version        int    `json:"v"`
		TokenID        string `json:"jti"`
		SwarmID        string `json:"swarm_id"`
		MemberName     string `json:"member_name"`
		Role           string `json:"role"`
		PublicID       string `json:"public_id"`
		ConversationID string `json:"conv_id,omitempty"`
		IssuedAt       int64  `json:"iat"`
		ExpiresAt      int64  `json:"exp"`
		Generation     uint64 `json:"gen,omitempty"`
	}{
		Version:        1,
		TokenID:        hex.EncodeToString(jtiBuf[:]),
		SwarmID:        swarmID,
		MemberName:     memberName,
		Role:           role,
		PublicID:       publicID,
		ConversationID: convID,
		IssuedAt:       now.Unix(),
		ExpiresAt:      now.Add(10 * time.Minute).Unix(),
		Generation:     gen,
	}
	rawPayload, err := json.Marshal(claims)
	if err != nil {
		t.Fatal(err)
	}
	encPayload := base64.RawURLEncoding.EncodeToString(rawPayload)
	mac := hmac.New(sha256.New, []byte(strings.TrimSpace(hmacKey)))
	mac.Write([]byte("nectere-exec-token/v1|" + encPayload))
	encMAC := base64.RawURLEncoding.EncodeToString(mac.Sum(nil))
	return "nexexec1." + encPayload + "." + encMAC
}

func (d *publicDaemon) callRaw(t *testing.T, actor, tool string, args map[string]any) (int, bool, string, json.RawMessage) {
	t.Helper()
	cloned := make(map[string]any, len(args)+3)
	for k, v := range args {
		cloned[k] = v
	}
	cloned["_caller_conv_id"] = actor
	cloned["_caller_step_idx"] = 1
	cloned["_caller_sig"] = d.signCaller(actor, tool)
	rawBody, err := json.Marshal(map[string]any{"name": tool, "arguments": cloned})
	if err != nil {
		t.Fatal(err)
	}
	req, err := http.NewRequest(http.MethodPost, fmt.Sprintf("http://127.0.0.1:%d/api/mcp/call", d.port), bytes.NewReader(rawBody))
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set("Authorization", "Bearer "+d.token)
	req.Header.Set("Content-Type", "application/json")
	client := http.Client{Timeout: 40 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	body, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	var res struct {
		IsError bool `json:"isError"`
		Content []struct {
			Text string `json:"text"`
		} `json:"content"`
		Structured json.RawMessage `json:"structuredContent"`
	}
	_ = json.Unmarshal(body, &res)
	var msgs []string
	for _, c := range res.Content {
		msgs = append(msgs, c.Text)
	}
	if len(msgs) == 0 && resp.StatusCode != http.StatusOK {
		msgs = append(msgs, strings.TrimSpace(string(body)))
	}
	return resp.StatusCode, res.IsError, strings.Join(msgs, "; "), res.Structured
}

func execHTTPRequest(t *testing.T, baseURL, execToken, method, path string, body any) (int, []byte) {
	t.Helper()
	var rdr io.Reader
	if body != nil {
		raw, err := json.Marshal(body)
		if err != nil {
			t.Fatal(err)
		}
		rdr = bytes.NewReader(raw)
	}
	req, err := http.NewRequest(method, baseURL+path, rdr)
	if err != nil {
		t.Fatal(err)
	}
	req.Header.Set(sdkexthelper.HeaderExecToken, execToken)
	req.Header.Set("Authorization", "Bearer "+execToken)
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	client := http.Client{Timeout: 20 * time.Second}
	resp, err := client.Do(req)
	if err != nil {
		t.Fatal(err)
	}
	defer resp.Body.Close()
	data, err := io.ReadAll(resp.Body)
	if err != nil {
		t.Fatal(err)
	}
	return resp.StatusCode, data
}

func assertRejectedStatus(t *testing.T, label string, status int, body []byte) {
	t.Helper()
	if status != http.StatusUnauthorized && status != http.StatusForbidden {
		t.Fatalf("%s: expected HTTP 401/403, got %d (body=%s)", label, status, strings.TrimSpace(string(body)))
	}
}

type statusCaptureWriter struct {
	http.ResponseWriter
	status int
}

func (w *statusCaptureWriter) WriteHeader(code int) {
	w.status = code
	w.ResponseWriter.WriteHeader(code)
}

type recordedProxyCall struct {
	method string
	path   string
	status int
}

type countingSidecarProxy struct {
	server *httptest.Server
	mu     sync.Mutex
	target *url.URL
	calls  []recordedProxyCall
}

func newCountingSidecarProxy(t *testing.T, port int) *countingSidecarProxy {
	t.Helper()
	p := &countingSidecarProxy{}
	p.setPort(t, port)
	p.server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		p.mu.Lock()
		tgt := p.target
		p.mu.Unlock()
		cw := &statusCaptureWriter{ResponseWriter: w, status: http.StatusOK}
		httputil.NewSingleHostReverseProxy(tgt).ServeHTTP(cw, r)
		p.mu.Lock()
		p.calls = append(p.calls, recordedProxyCall{method: r.Method, path: r.URL.Path, status: cw.status})
		p.mu.Unlock()
	}))
	t.Cleanup(p.server.Close)
	return p
}

func (p *countingSidecarProxy) setPort(t *testing.T, port int) {
	t.Helper()
	u, err := url.Parse(fmt.Sprintf("http://127.0.0.1:%d", port))
	if err != nil {
		t.Fatal(err)
	}
	p.mu.Lock()
	p.target = u
	p.mu.Unlock()
}

func (p *countingSidecarProxy) drain() []recordedProxyCall {
	p.mu.Lock()
	defer p.mu.Unlock()
	out := append([]recordedProxyCall(nil), p.calls...)
	p.calls = nil
	return out
}

// TestPackagedDaemonRevokedPermissionRejectsRealHelper verifies that revoking
// real external executable helpers on a packaged dag-runner daemon rejects all
// subsequent helper and SDK client calls (both immediately and across restart)
// with zero accepted unauthorized writes or witness reviews.
func TestPackagedDaemonRevokedPermissionRejectsRealHelper(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping packaged daemon revocation test under -short")
	}
	pl := getSharedRealPlugin(t)
	dataDir := t.TempDir()
	d, stop := startPublicDaemon(t, pl.root, dataDir)

	const coord = "extcompat-revoke-coord"
	const otherCoord = "extcompat-other-coord"
	createSwarm := func(actor, title string) string {
		raw := d.call(t, actor, "nex_swarm_init", map[string]any{
			"title":         title,
			"planner":       "manual",
			"goal_purpose":  title,
			"auto_dispatch": false,
			"auto_settle":   false,
		})
		var created struct {
			SwarmID string `json:"swarm_id"`
		}
		if err := json.Unmarshal(raw, &created); err != nil || created.SwarmID == "" {
			t.Fatalf("missing swarm_id: err=%v raw=%s", err, raw)
		}
		return created.SwarmID
	}
	sid := createSwarm(coord, "Revoked permission E2E")
	sidOther := createSwarm(otherCoord, "Other swarm isolation")
	if sidOther == sid {
		t.Fatalf("expected distinct sidOther, both returned %q", sid)
	}

	d.call(t, coord, "nex_worker_spawn", map[string]any{
		"swarm_id": sid,
		"members": []map[string]any{
			{"name": "worker", "role": "worker", "brief": "Produce artifact", "start_parked": true},
			{"name": "pacer", "role": "operator", "agent": "throughput-pacer-daemon", "brief": "Pace swarm", "start_parked": true},
			{"name": "witness", "role": "verifier", "agent": "zero-token-gate-witness", "brief": "Verify artifact", "start_parked": true},
		},
	})

	type memberInfo struct {
		Role                string `json:"role"`
		State               string `json:"state"`
		PublicID            string `json:"public_id"`
		ConversationID      string `json:"conversation_id"`
		ExecTokenGeneration uint64 `json:"exec_token_generation"`
	}
	type taskInfo struct {
		Status  string            `json:"status"`
		Reviews []json.RawMessage `json:"reviews"`
	}
	type swarmPayload struct {
		Swarm struct {
			Members map[string]*memberInfo `json:"members"`
			Tasks   map[string]*taskInfo   `json:"tasks"`
		} `json:"swarm"`
	}
	fetchSwarmRaw := func(daemon *publicDaemon) (string, swarmPayload) {
		t.Helper()
		req, err := http.NewRequest(http.MethodGet, fmt.Sprintf("http://127.0.0.1:%d/api/swarms/%s", daemon.port, sid), nil)
		if err != nil {
			t.Fatal(err)
		}
		req.Header.Set("Authorization", "Bearer "+daemon.token)
		resp, err := (&http.Client{Timeout: 20 * time.Second}).Do(req)
		if err != nil {
			t.Fatal(err)
		}
		defer resp.Body.Close()
		body, err := io.ReadAll(resp.Body)
		if err != nil {
			t.Fatal(err)
		}
		if resp.StatusCode != http.StatusOK {
			t.Fatalf("GET /api/swarms/%s: HTTP %d (%s)", sid, resp.StatusCode, body)
		}
		var parsed swarmPayload
		if err := json.Unmarshal(body, &parsed); err != nil {
			t.Fatal(err)
		}
		return string(body), parsed
	}

	rawJSON, snap := fetchSwarmRaw(d)
	workerMem := snap.Swarm.Members["worker"]
	pacerMem := snap.Swarm.Members["pacer"]
	witnessMem := snap.Swarm.Members["witness"]
	if workerMem == nil || pacerMem == nil || witnessMem == nil {
		t.Fatalf("missing expected members: %+v", snap.Swarm.Members)
	}
	pacerTok := mintExecToken(t, d.hmacKey, sid, "pacer", pacerMem.Role, pacerMem.PublicID, pacerMem.ConversationID, pacerMem.ExecTokenGeneration)
	witnessTok := mintExecToken(t, d.hmacKey, sid, "witness", witnessMem.Role, witnessMem.PublicID, witnessMem.ConversationID, witnessMem.ExecTokenGeneration)
	if strings.Contains(rawJSON, pacerTok) || strings.Contains(rawJSON, witnessTok) || strings.Contains(rawJSON, "nexexec1.") {
		t.Fatal("GET /api/swarms leaked raw exec token")
	}

	baseURL := fmt.Sprintf("http://127.0.0.1:%d", d.port)
	proxy := newCountingSidecarProxy(t, d.port)
	pacerEnv := sdkexthelper.ExecAuthEnvelope{
		Version:    1,
		SidecarURL: proxy.server.URL,
		ExecToken:  pacerTok,
		SwarmID:    sid,
		MemberName: "pacer",
		Role:       pacerMem.Role,
		PublicID:   pacerMem.PublicID,
	}
	witnessEnv := sdkexthelper.ExecAuthEnvelope{
		Version:    1,
		SidecarURL: proxy.server.URL,
		ExecToken:  witnessTok,
		SwarmID:    sid,
		MemberName: "witness",
		Role:       witnessMem.Role,
		PublicID:   witnessMem.PublicID,
	}

	// Pre-revocation baseline: both tokens are accepted on sid, and pacer cannot read sidOther.
	if st, body := execHTTPRequest(t, baseURL, witnessTok, http.MethodGet, "/api/swarms/"+sid, nil); st != http.StatusOK {
		t.Fatalf("pre-revocation witness GET /api/swarms/%s failed: HTTP %d (%s)", sid, st, body)
	}
	if st, body := execHTTPRequest(t, baseURL, pacerTok, http.MethodGet, "/api/swarms/"+sidOther, nil); st != http.StatusForbidden {
		t.Fatalf("cross-swarm pacer GET expected HTTP 403, got %d (%s)", st, body)
	}
	pacerInit, err := json.Marshal(sdkexthelper.IncomingMessage{ID: "i1", Type: "init", ExecAuth: &pacerEnv})
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	proxy.drain()
	preFrames, preStderr, err := runInteractiveNDJSON(ctx, filepath.Join(pl.root, "bin", "nectere-pacer"), []string{
		string(pacerInit),
		fmt.Sprintf(`{"id":"t1","type":"turn","swarm_id":%q,"payload":{"fetch_from_sidecar":true,"now_utc":"2026-12-09T04:10:00Z"}}`, sid),
		`{"id":"s1","type":"shutdown"}`,
	})
	if err != nil || len(preFrames) != 3 || !preFrames[0].OK || !preFrames[1].OK || !preFrames[1].ZeroLLMTokens || !preFrames[2].OK {
		t.Fatalf("pre-revocation real nectere-pacer failed: err=%v frames=%s stderr=%s", err, summarizeOutgoingFrames(preFrames), sanitizeNDJSONText(preStderr))
	}
	preCalls := proxy.drain()
	sawPreOK := false
	for _, c := range preCalls {
		if c.status == http.StatusOK && c.path == "/api/swarms/"+sid {
			sawPreOK = true
		}
	}
	if !sawPreOK {
		t.Fatalf("expected pre-revocation nectere-pacer to receive HTTP 200 on /api/swarms/%s, saw %+v", sid, preCalls)
	}

	// Create and claim a task awaiting witness, then kill both helpers to revoke tokens before reporting.
	d.call(t, coord, "nex_task_create", map[string]any{
		"swarm_id":  sid,
		"name":      "t_post",
		"purpose":   "Verify post-revocation calls are rejected",
		"read_only": true,
		"witnesses": []string{"witness"},
	})
	d.call(t, coord, "nex_task_claim", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_post",
		"assignee":  "worker",
	})
	d.call(t, coord, "nex_worker_manage", map[string]any{
		"swarm_id": sid,
		"action":   "kill",
		"names":    []string{"pacer", "witness"},
		"force":    true,
	})
	_, afterKill := fetchSwarmRaw(d)
	if afterKill.Swarm.Members["pacer"].State != "killed" || afterKill.Swarm.Members["witness"].State != "killed" {
		t.Fatalf("expected pacer and witness killed, got pacer=%q witness=%q", afterKill.Swarm.Members["pacer"].State, afterKill.Swarm.Members["witness"].State)
	}
	if st, isErr, msg, _ := d.callRaw(t, workerMem.ConversationID, "nex_work_report", map[string]any{
		"swarm_id":  sid,
		"task_name": "t_post",
		"content":   "ok\n",
		"summary":   "Submitted after helper revocation",
	}); st != http.StatusOK || isErr {
		t.Logf("nex_work_report after witness kill returned status=%d isErr=%v msg=%s", st, isErr, msg)
	}

	assertAllProxyCallsRejected := func(label string, calls []recordedProxyCall) {
		t.Helper()
		if len(calls) == 0 {
			t.Fatalf("%s: expected real helper to attempt at least one daemon request", label)
		}
		for _, c := range calls {
			if c.status != http.StatusUnauthorized && c.status != http.StatusForbidden {
				t.Fatalf("%s: daemon did not reject %s %s (got HTTP %d); all calls=%+v", label, c.method, c.path, c.status, calls)
			}
		}
	}

	// Post-revocation: real external helper binaries must receive zero accepted calls from daemon.
	// Note: PacerEngine treats telemetry enrichment and advisory posting as best-effort (returning OK=true
	// with advisory_posted=false when the sidecar rejects), so verify the daemon itself rejected 100% of
	// HTTP/MCP requests AND no advisory was posted.
	proxy.drain()
	postPacerFrames, postPacerStderr, err := runInteractiveNDJSON(ctx, filepath.Join(pl.root, "bin", "nectere-pacer"), []string{
		string(pacerInit),
		fmt.Sprintf(`{"id":"t2","type":"turn","swarm_id":%q,"payload":{"fetch_from_sidecar":true,"emit_advisory":true,"rate_limit_429_count":10,"now_utc":"2026-12-09T04:11:00Z"}}`, sid),
		`{"id":"s2","type":"shutdown"}`,
	})
	assertAllProxyCallsRejected("revoked nectere-pacer", proxy.drain())
	if err == nil && len(postPacerFrames) >= 2 {
		if m, ok := postPacerFrames[1].Data.(map[string]any); ok {
			if posted, _ := m["advisory_posted"].(bool); posted {
				t.Fatalf("revoked nectere-pacer reported advisory_posted=true: %s", summarizeOutgoingFrames(postPacerFrames[1:2]))
			}
		}
		if postPacerFrames[1].MCPCalls != 0 {
			t.Fatalf("revoked nectere-pacer reported MCPCalls=%d, want 0", postPacerFrames[1].MCPCalls)
		}
	} else if err != nil {
		t.Logf("revoked nectere-pacer exited with error (acceptable): %v stderr=%s", err, sanitizeNDJSONText(postPacerStderr))
	}

	witnessInit, err := json.Marshal(sdkexthelper.IncomingMessage{ID: "i1", Type: "init", ExecAuth: &witnessEnv})
	if err != nil {
		t.Fatal(err)
	}
	proxy.drain()
	postWitnessFrames, postWitnessStderr, err := runInteractiveNDJSON(ctx, filepath.Join(pl.root, "bin", "nectere-gate-witness"), []string{
		string(witnessInit),
		fmt.Sprintf(`{"id":"t2","type":"turn","swarm_id":%q,"task_name":"t_post","payload":{"swarm_id":%q,"task_name":"t_post","submit_review":true,"checks":[{"name":"inline","kind":"artifact_check","inline_content":"ok","must_contain":["ok"]}]}}`, sid, sid),
		`{"id":"s2","type":"shutdown"}`,
	})
	assertAllProxyCallsRejected("revoked nectere-gate-witness", proxy.drain())
	if err != nil {
		t.Logf("revoked nectere-gate-witness exited with error (acceptable): %v stderr=%s", err, sanitizeNDJSONText(postWitnessStderr))
	} else if len(postWitnessFrames) >= 2 && postWitnessFrames[1].OK {
		t.Fatalf("revoked nectere-gate-witness review submission unexpectedly succeeded: %s", summarizeOutgoingFrames(postWitnessFrames[1:2]))
	}

	checkDirectRevoked := func(phase string, port int) {
		t.Helper()
		url := fmt.Sprintf("http://127.0.0.1:%d", port)
		for _, tc := range []struct {
			label string
			tok   string
			env   sdkexthelper.ExecAuthEnvelope
			tool  string
			args  map[string]any
		}{
			{
				label: phase + "/pacer",
				tok:   pacerTok,
				env:   sdkexthelper.ExecAuthEnvelope{Version: 1, SidecarURL: url, ExecToken: pacerTok, SwarmID: sid, MemberName: "pacer", Role: pacerMem.Role, PublicID: pacerMem.PublicID},
				tool:  "nex_board_post",
				args:  map[string]any{"swarm_id": sid, "text": "UNAUTHORIZED_POST_REVOCATION"},
			},
			{
				label: phase + "/witness",
				tok:   witnessTok,
				env:   sdkexthelper.ExecAuthEnvelope{Version: 1, SidecarURL: url, ExecToken: witnessTok, SwarmID: sid, MemberName: "witness", Role: witnessMem.Role, PublicID: witnessMem.PublicID},
				tool:  "nex_witness_review",
				args:  map[string]any{"swarm_id": sid, "task_name": "t_post", "dissent": false, "summary": "UNAUTHORIZED_REVIEW"},
			},
		} {
			st, body := execHTTPRequest(t, url, tc.tok, http.MethodGet, "/api/swarms/"+sid, nil)
			assertRejectedStatus(t, tc.label+" GET", st, body)
			st, body = execHTTPRequest(t, url, tc.tok, http.MethodPost, "/api/mcp/call", map[string]any{"name": tc.tool, "arguments": tc.args})
			assertRejectedStatus(t, tc.label+" POST "+tc.tool, st, body)

			cli, err := sdkexthelper.NewHTTPClient(tc.env)
			if err != nil {
				t.Fatalf("%s NewHTTPClient: %v", tc.label, err)
			}
			var sink map[string]any
			if err := cli.GetJSON(ctx, "/api/swarms/"+sid, &sink); err == nil {
				t.Fatalf("%s SDK GetJSON unexpectedly succeeded", tc.label)
			}
			if res, err := cli.CallMCP(ctx, tc.tool, tc.args); err == nil && (res == nil || !res.IsError) {
				t.Fatalf("%s SDK CallMCP(%s) unexpectedly succeeded: %+v", tc.label, tc.tool, res)
			}
		}
	}

	checkDirectRevoked("immediate", d.port)
	_, afterRevoke := fetchSwarmRaw(d)
	if len(afterRevoke.Swarm.Tasks["t_post"].Reviews) != 0 {
		t.Fatalf("expected 0 reviews on t_post after revocation, got %d", len(afterRevoke.Swarm.Tasks["t_post"].Reviews))
	}
	boardRaw := d.call(t, coord, "nex_board_read", map[string]any{"swarm_id": sid, "unread_only": false})
	if strings.Contains(string(boardRaw), "UNAUTHORIZED_POST_REVOCATION") {
		t.Fatalf("unauthorized post appeared on board after revocation: %s", boardRaw)
	}

	// Restart daemon and verify revocation persists on disk.
	stop()
	d, stop = startPublicDaemon(t, pl.root, dataDir)
	checkDirectRevoked("after_restart", d.port)
	_, afterRestart := fetchSwarmRaw(d)
	if len(afterRestart.Swarm.Tasks["t_post"].Reviews) != 0 {
		t.Fatalf("expected 0 reviews on t_post after restart, got %d", len(afterRestart.Swarm.Tasks["t_post"].Reviews))
	}
	stop()
}

// TestValidELFWrongRoleBinaryMismatchRejected verifies that swapping two real,
// valid, runnable helper executables (nectere-pacer <-> nectere-gate-witness)
// is rejected both against the original signed manifest/digest (with zero
// accepted reviews from packaged dag-runner) and when re-signed with a valid
// Ed25519 key via nectere-ext check's role identity verification.
func TestValidELFWrongRoleBinaryMismatchRejected(t *testing.T) {
	if testing.Short() {
		t.Skip("skipping valid-ELF wrong-role mismatch test under -short")
	}
	pl := getSharedRealPlugin(t)
	pacerSrc := filepath.Join(pl.root, "bin", "nectere-pacer")
	witnessSrc := filepath.Join(pl.root, "bin", "nectere-gate-witness")
	pacerBytes, err := os.ReadFile(pacerSrc)
	if err != nil {
		t.Fatal(err)
	}
	witnessBytes, err := os.ReadFile(witnessSrc)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS == "linux" {
		if !bytes.HasPrefix(pacerBytes, []byte{0x7f, 'E', 'L', 'F'}) || !bytes.HasPrefix(witnessBytes, []byte{0x7f, 'E', 'L', 'F'}) {
			t.Fatal("expected valid ELF headers on both staged helper binaries")
		}
	}
	if pacerVer, err := exec.Command(pacerSrc, "--version").CombinedOutput(); err != nil || !strings.HasPrefix(string(pacerVer), "nectere-pacer ") {
		t.Fatalf("unexpected standalone nectere-pacer --version: err=%v out=%q", err, pacerVer)
	}
	if witnessVer, err := exec.Command(witnessSrc, "--version").CombinedOutput(); err != nil || !strings.HasPrefix(string(witnessVer), "nectere-gate-witness ") {
		t.Fatalf("unexpected standalone nectere-gate-witness --version: err=%v out=%q", err, witnessVer)
	}

	t.Run("signed_swap", func(t *testing.T) {
		swapRoot := t.TempDir()
		if err := copyTree(pl.root, swapRoot); err != nil {
			t.Fatalf("clone plugin root: %v", err)
		}
		if err := writeBytesFile(filepath.Join(swapRoot, "bin", "nectere-pacer"), witnessBytes, 0o755); err != nil {
			t.Fatal(err)
		}
		if err := writeBytesFile(filepath.Join(swapRoot, "bin", "nectere-gate-witness"), pacerBytes, 0o755); err != nil {
			t.Fatal(err)
		}

		if out, err := exec.Command(pl.extBin, "verify", "--pub", pl.pubKeyPath, "--plugin", swapRoot).CombinedOutput(); err == nil {
			t.Fatalf("expected verify to reject swapped ELFs, succeeded: %s", out)
		}
		if out, err := exec.Command(pl.extBin, "check", "--json", "--pub", pl.pubKeyPath, "--plugin", swapRoot).CombinedOutput(); err == nil {
			t.Fatalf("expected check to reject swapped ELFs, succeeded: %s", out)
		}

		execBin := filepath.Join(swapRoot, "bin", "nectere-exec")
		for _, tc := range []struct {
			args  []string
			stdin string
		}{
			{args: []string{"--role", "pacer", "--version"}},
			{args: []string{"--role", "pacer", "--oneshot"}, stdin: `{"id":"1","type":"init"}`},
			{args: []string{"--role", "gate-witness", "--version"}},
			{args: []string{"--role", "gate-witness", "--oneshot"}, stdin: `{"id":"1","type":"init"}`},
		} {
			cmd := exec.Command(execBin, tc.args...)
			if tc.stdin != "" {
				cmd.Stdin = strings.NewReader(tc.stdin)
			}
			out, err := cmd.Output()
			if err == nil || cmd.ProcessState.ExitCode() != 1 || len(out) > 0 {
				t.Fatalf("nectere-exec %v did not fail closed on swapped ELF: err=%v out=%q", tc.args, err, out)
			}
		}

		dataDir := t.TempDir()
		d, stop := startPublicDaemon(t, swapRoot, dataDir)
		defer stop()

		const coord = "extcompat-swap-coord"
		initRaw := d.call(t, coord, "nex_swarm_init", map[string]any{
			"title":         "Swapped ELF rejection",
			"planner":       "manual",
			"goal_purpose":  "Verify swapped witness ELF yields zero accepted reviews",
			"auto_dispatch": false,
			"auto_settle":   false,
		})
		var created struct {
			SwarmID string `json:"swarm_id"`
		}
		if err := json.Unmarshal(initRaw, &created); err != nil || created.SwarmID == "" {
			t.Fatalf("missing swarm_id: err=%v raw=%s", err, initRaw)
		}
		sid := created.SwarmID

		st, isErr, msg, _ := d.callRaw(t, coord, "nex_worker_spawn", map[string]any{
			"swarm_id": sid,
			"members": []map[string]any{
				{"name": "worker", "role": "worker", "brief": "Produce artifact", "start_parked": true},
				{"name": "witness", "role": "verifier", "agent": "zero-token-gate-witness", "brief": "Verify digest", "start_parked": true},
			},
		})
		if st != http.StatusOK || isErr {
			if !strings.Contains(msg, "digest") {
				t.Fatalf("expected digest mismatch when spawning swapped witness, got status=%d msg=%s", st, msg)
			}
			var checkOut struct {
				Swarm struct {
					Members map[string]json.RawMessage `json:"members"`
				} `json:"swarm"`
			}
			d.request(t, http.MethodGet, "/api/swarms/"+sid, nil, &checkOut)
			if _, enrolled := checkOut.Swarm.Members["witness"]; enrolled {
				t.Fatalf("swapped witness must not be enrolled after failed spawn: %+v", checkOut.Swarm.Members)
			}
			t.Logf("nex_worker_spawn rejected swapped witness as expected (status=%d msg=%s)", st, msg)
			return
		}
		var swarmOut struct {
			Swarm struct {
				Members map[string]struct {
					ConversationID string `json:"conversation_id"`
				} `json:"members"`
				Tasks map[string]struct {
					Status  string            `json:"status"`
					Reviews []json.RawMessage `json:"reviews"`
				} `json:"tasks"`
			} `json:"swarm"`
		}
		d.request(t, http.MethodGet, "/api/swarms/"+sid, nil, &swarmOut)
		workerConv := swarmOut.Swarm.Members["worker"].ConversationID
		d.call(t, coord, "nex_task_create", map[string]any{
			"swarm_id":            sid,
			"name":                "t_swap",
			"purpose":             "Ensure swapped ELF submits no review",
			"read_only":           true,
			"acceptance_criteria": fmt.Sprintf(`{"artifact_sha256":"%x"}`, sha256.Sum256([]byte("payload\n"))),
			"witnesses":           []string{"witness"},
		})
		d.call(t, coord, "nex_task_claim", map[string]any{"swarm_id": sid, "task_name": "t_swap", "assignee": "worker"})
		_, _, _, _ = d.callRaw(t, workerConv, "nex_work_report", map[string]any{
			"swarm_id":  sid,
			"task_name": "t_swap",
			"content":   "payload\n",
			"summary":   "Report against swapped witness ELF",
		})
		time.Sleep(300 * time.Millisecond)
		d.request(t, http.MethodGet, "/api/swarms/"+sid, nil, &swarmOut)
		if got := len(swarmOut.Swarm.Tasks["t_swap"].Reviews); got != 0 {
			t.Fatalf("expected 0 reviews from swapped valid ELF witness, got %d: %s", got, swarmOut.Swarm.Tasks["t_swap"].Reviews)
		}
	})

	t.Run("resigned_wrong_role", func(t *testing.T) {
		repoRoot, err := filepath.Abs("../..")
		if err != nil {
			t.Fatal(err)
		}
		dir := t.TempDir()
		pub, priv, err := ed25519.GenerateKey(rand.Reader)
		if err != nil {
			t.Fatal(err)
		}
		privPath := filepath.Join(dir, "priv.key")
		pubPath := filepath.Join(dir, "pub.key")
		keyReplacePath := filepath.Join(dir, "key.go")
		if err := writeBytesFile(privPath, []byte(hex.EncodeToString(priv.Seed())+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		if err := writeBytesFile(pubPath, []byte(hex.EncodeToString(pub)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := writeBytesFile(keyReplacePath, fmt.Appendf(nil, "package extension\nconst PublicKey = %q\n", hex.EncodeToString(pub)), 0o644); err != nil {
			t.Fatal(err)
		}
		badHost, err := buildMatrixHost("resign", repoRoot, filepath.Join(dir, "host"), keyReplacePath)
		if err != nil {
			t.Fatalf("build disposable host tools for re-sign test: %v", err)
		}
		badRoot := filepath.Join(dir, "root")
		pkgs := []helperPackageSpec{
			// Valid nectere-gate-witness ELF placed under throughput-pacer-daemon / bin/nectere-pacer.
			{name: "throughput-pacer-daemon", cmd: "nectere-pacer", witness: false, binSrc: witnessSrc},
			// Valid nectere-pacer ELF placed under zero-token-gate-witness / bin/nectere-gate-witness.
			{name: "zero-token-gate-witness", cmd: "nectere-gate-witness", witness: true, binSrc: pacerSrc},
		}
		if err := stageSignedPlugin(badHost.extBin, privPath, repoRoot, "", filepath.Join(dir, "scratch"), badRoot, badHost.execBin, pkgs); err != nil {
			t.Fatalf("stage re-signed wrong-role plugin: %v", err)
		}

		// Confirm the staged wrong-role binary really executes and declares the opposite role.
		if verOut, err := exec.Command(filepath.Join(badRoot, "bin", "nectere-pacer"), "--version").CombinedOutput(); err != nil || !strings.HasPrefix(string(verOut), "nectere-gate-witness ") {
			t.Fatalf("expected staged bin/nectere-pacer to run as nectere-gate-witness, got err=%v out=%q", err, verOut)
		}

		// Signature and SHA-256 verification must pass (it is validly re-signed).
		if out, err := exec.Command(badHost.extBin, "verify", "--pub", pubPath, "--plugin", badRoot).CombinedOutput(); err != nil {
			t.Fatalf("expected verify to pass on re-signed wrong-role plugin: %v\n%s", err, out)
		}

		// Conformance check must reject the valid-ELF wrong-role mismatch.
		chkOut, err := exec.Command(badHost.extBin, "check", "--json", "--pub", pubPath, "--plugin", badRoot).CombinedOutput()
		if err == nil {
			t.Fatalf("expected nectere-ext check to reject re-signed wrong-role ELF, succeeded: %s", chkOut)
		}
		var rep struct {
			OK    bool   `json:"ok"`
			Error string `json:"error"`
		}
		if uErr := json.Unmarshal(chkOut, &rep); uErr != nil || rep.OK {
			t.Fatalf("expected JSON ok=false from nectere-ext check, got err=%v rep=%+v raw=%s", uErr, rep, chkOut)
		}
		if !strings.Contains(rep.Error, "binary name") && !strings.Contains(rep.Error, "agent") && !strings.Contains(rep.Error, "handshake") {
			t.Fatalf("expected role/binary-name/handshake mismatch error from check, got: %q", rep.Error)
		}
		t.Logf("re-signed wrong-role ELF rejected as expected: %s", rep.Error)
	})
}
