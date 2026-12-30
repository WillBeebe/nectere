package bundles

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"encoding/json"
	"errors"
	"io"
	"os"
	"path/filepath"
	"strings"
	"testing"
)

const (
	testRootRev  = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	testVoiceRev = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
)

func setupVoiceFakeRepo(t *testing.T) (string, []string) {
	t.Helper()
	repo, _, docs := setupFakeBundleRepo(t)
	if err := os.WriteFile(filepath.Join(repo, ".runtime_version"), []byte("2.9.0\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return repo, docs
}

func voiceBundleDeps(t *testing.T, rootRev, voiceRev, parentVer string) Deps {
	t.Helper()
	base := fakeBundleDeps(t)
	return Deps{
		BuildExtBin: base.BuildExtBin,
		VerifyExt:   base.VerifyExt,
		ResolveGitSHA: func(repoRoot, sha string) (string, error) {
			return sha, nil
		},
		InspectBinary: func(binPath string) (BuildInfoJSON, error) {
			raw, err := os.ReadFile(binPath)
			if err != nil {
				return BuildInfoJSON{}, err
			}
			tag := string(raw)
			if strings.HasPrefix(tag, "bin:nectere-voice-enhanced") {
				info := BuildInfoJSON{
					Path: voiceModulePath + "/" + VoiceCommandRel,
					Deps: []BuildDep{
						{Path: adaConversationModulePath, Version: "v0.2.1"},
						{Path: rootModulePath, Version: parentVer},
					},
					Settings: []BuildSetting{
						{Key: "GOOS", Value: "linux"},
						{Key: "GOARCH", Value: "amd64"},
						{Key: "CGO_ENABLED", Value: "0"},
					},
				}
				if voiceRev != "" {
					info.Settings = append(info.Settings,
						BuildSetting{Key: "vcs.revision", Value: voiceRev},
						BuildSetting{Key: "vcs.modified", Value: "false"},
					)
				}
				return info, nil
			}
			info, err := base.InspectBinary(binPath)
			if err != nil {
				return info, err
			}
			if rootRev != "" && strings.HasPrefix(info.Path, rootModulePath+"/") {
				info.Settings = append(info.Settings,
					BuildSetting{Key: "vcs.revision", Value: rootRev},
					BuildSetting{Key: "vcs.modified", Value: "false"},
				)
			}
			return info, nil
		},
	}
}

func writeFakeBin(t *testing.T, dir, name, payload string) string {
	t.Helper()
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	p := filepath.Join(dir, name)
	if err := os.WriteFile(p, []byte(payload), 0o755); err != nil {
		t.Fatal(err)
	}
	return p
}

func readTarEntries(t *testing.T, archive string) (map[string][]byte, map[string]int64) {
	t.Helper()
	f, err := os.Open(archive)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	gzr, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	defer gzr.Close()
	tr := tar.NewReader(gzr)
	data := map[string][]byte{}
	modes := map[string]int64{}
	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			t.Fatal(err)
		}
		b, err := io.ReadAll(tr)
		if err != nil {
			t.Fatal(err)
		}
		data[hdr.Name] = b
		modes[hdr.Name] = hdr.Mode
	}
	return data, modes
}

func TestVoiceManifestBuildAndRejections(t *testing.T) {
	t.Setenv("GITHUB_SHA", "")
	repo, _ := setupVoiceFakeRepo(t)
	tmp := t.TempDir()
	stockBin := writeFakeBin(t, filepath.Join(tmp, "stock"), VoiceBinaryName, "bin:nectere-voice")
	enhBin := writeFakeBin(t, filepath.Join(tmp, "enh"), VoiceBinaryName, "bin:nectere-voice-enhanced")

	deps := voiceBundleDeps(t, testRootRev, testVoiceRev, "(devel)")
	stockM, err := BuildVoiceManifest(stockBin, repo, VoiceFlavorStock, "linux", "amd64", VoiceResolutionStandalone, deps)
	if err != nil {
		t.Fatalf("BuildVoiceManifest stock: %v", err)
	}
	if stockM.Module != rootModulePath || stockM.AdaConversationVersion != "" || stockM.Filename != VoiceBinaryName {
		t.Fatalf("unexpected stock manifest: %+v", stockM)
	}

	enhM, err := BuildVoiceManifest(enhBin, repo, VoiceFlavorEnhanced, "linux", "amd64", VoiceResolutionStagingWorkspace, deps)
	if err != nil {
		t.Fatalf("BuildVoiceManifest enhanced staging: %v", err)
	}
	if enhM.Module != voiceModulePath || enhM.AdaConversationVersion != "v0.2.1" || enhM.ParentVersion != "(devel)" {
		t.Fatalf("unexpected enhanced manifest: %+v", enhM)
	}

	// Standalone enhanced with (devel) parent must fail closed.
	if _, err := BuildVoiceManifest(enhBin, repo, VoiceFlavorEnhanced, "linux", "amd64", VoiceResolutionStandalone, deps); err == nil {
		t.Fatal("expected standalone enhanced with (devel) parent to fail")
	}
	// Standalone enhanced with published parent version succeeds.
	pubDeps := voiceBundleDeps(t, testRootRev, testVoiceRev, "v2.10.0")
	if _, err := BuildVoiceManifest(enhBin, repo, VoiceFlavorEnhanced, "linux", "amd64", VoiceResolutionStandalone, pubDeps); err != nil {
		t.Fatalf("BuildVoiceManifest enhanced standalone: %v", err)
	}

	// Stock binary claiming enhanced fails.
	if _, err := BuildVoiceManifest(stockBin, repo, VoiceFlavorEnhanced, "linux", "amd64", VoiceResolutionStagingWorkspace, deps); err == nil {
		t.Fatal("expected stock binary claiming enhanced to fail")
	}
	// Stock with staging-workspace fails.
	if _, err := BuildVoiceManifest(stockBin, repo, VoiceFlavorStock, "linux", "amd64", VoiceResolutionStagingWorkspace, deps); err == nil {
		t.Fatal("expected stock staging-workspace to fail")
	}
	// Target mismatch fails.
	if _, err := BuildVoiceManifest(enhBin, repo, VoiceFlavorEnhanced, "darwin", "arm64", VoiceResolutionStagingWorkspace, deps); err == nil {
		t.Fatal("expected target mismatch to fail")
	}

	// Replace directive, dirty vcs, CGO_ENABLED=1, stock linking AC, enhanced missing AC.
	for name, mutate := range map[string]func(*BuildInfoJSON){
		"replace": func(info *BuildInfoJSON) {
			info.Deps[0].Replace = json.RawMessage(`{"Path":"../ac"}`)
		},
		"dirty": func(info *BuildInfoJSON) {
			info.Settings = append(info.Settings, BuildSetting{Key: "vcs.modified", Value: "true"})
		},
		"cgo": func(info *BuildInfoJSON) {
			info.Settings = append(info.Settings, BuildSetting{Key: "CGO_ENABLED", Value: "1"})
		},
		"missing_ac": func(info *BuildInfoJSON) {
			info.Deps = []BuildDep{{Path: rootModulePath, Version: "(devel)"}}
		},
	} {
		t.Run(name, func(t *testing.T) {
			badDeps := deps
			badDeps.InspectBinary = func(p string) (BuildInfoJSON, error) {
				info, err := deps.InspectBinary(p)
				if err != nil {
					return info, err
				}
				mutate(&info)
				return info, nil
			}
			if _, err := BuildVoiceManifest(enhBin, repo, VoiceFlavorEnhanced, "linux", "amd64", VoiceResolutionStagingWorkspace, badDeps); err == nil {
				t.Fatalf("case %s: expected failure", name)
			}
		})
	}

	// CLI write + verify + tamper + unknown JSON field + trailing garbage.
	mfPath := filepath.Join(tmp, "enh", "manifest.json")
	var out, errBuf bytes.Buffer
	if rc := RunVoiceManifestCLI([]string{
		"--bin", enhBin, "--out", mfPath, "--flavor", VoiceFlavorEnhanced,
		"--os", "linux", "--arch", "amd64", "--resolution-mode", VoiceResolutionStagingWorkspace,
	}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("RunVoiceManifestCLI write rc=%d stderr=%s", rc, errBuf.String())
	}
	if rc := RunVoiceManifestCLI([]string{"--bin", enhBin, "--verify", mfPath}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("RunVoiceManifestCLI verify rc=%d stderr=%s", rc, errBuf.String())
	}
	rawMF, err := os.ReadFile(mfPath)
	if err != nil {
		t.Fatal(err)
	}
	tamperedBin := writeFakeBin(t, filepath.Join(tmp, "tampered"), VoiceBinaryName, "bin:nectere-voice-enhanced-modified")
	if _, _, _, err := VerifyVoiceBinaryAndManifest(tamperedBin, mfPath, deps); err == nil {
		t.Fatal("expected tampered binary to fail manifest verification")
	}
	for label, content := range map[string][]byte{
		"bad_schema": bytes.Replace(rawMF, []byte(`"schema_version": 1`), []byte(`"schema_version": 2`), 1),
		"unknown":    bytes.Replace(rawMF, []byte(`"schema_version": 1,`), []byte(`"schema_version": 1, "extra": true,`), 1),
		"trailing":   append(append([]byte(nil), rawMF...), []byte("{}\n")...),
	} {
		p := filepath.Join(tmp, label+".json")
		if err := os.WriteFile(p, content, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, _, err := ReadVoiceManifest(p); err == nil {
			t.Fatalf("ReadVoiceManifest(%s): expected error", label)
		}
	}
}

func TestAssembleAndVerifyEnhancedArchives(t *testing.T) {
	t.Setenv("GITHUB_SHA", testRootRev)
	repo, docs := setupVoiceFakeRepo(t)
	tmp := t.TempDir()
	stockDist := filepath.Join(tmp, "dist")
	enhDist := filepath.Join(tmp, "dist", "enhanced")
	if err := os.MkdirAll(stockDist, 0o755); err != nil {
		t.Fatal(err)
	}
	deps := voiceBundleDeps(t, testRootRev, testVoiceRev, "(devel)")

	files := hostFilesMap(t, repo, "nectere", docs, nil)
	stockArchive := filepath.Join(stockDist, "nectere-linux-amd64.tar.gz")
	writeTarGz(t, stockArchive, "nectere", files, nil)

	stockBin := writeFakeBin(t, filepath.Join(tmp, "voice", "stock"), VoiceBinaryName, "bin:nectere-voice")
	stockMF := filepath.Join(tmp, "voice", "stock", "manifest.json")
	enhBin := writeFakeBin(t, filepath.Join(tmp, "voice", "enh"), VoiceBinaryName, "bin:nectere-voice-enhanced")
	enhMF := filepath.Join(tmp, "voice", "enh", "manifest.json")
	var out, errBuf bytes.Buffer
	if rc := RunVoiceManifestCLI([]string{"--bin", stockBin, "--out", stockMF, "--flavor", "stock", "--os", "linux", "--arch", "amd64"}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("stock manifest rc=%d stderr=%s", rc, errBuf.String())
	}
	if rc := RunVoiceManifestCLI([]string{"--bin", enhBin, "--out", enhMF, "--flavor", "enhanced", "--os", "linux", "--arch", "amd64", "--resolution-mode", "staging-workspace"}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("enhanced manifest rc=%d stderr=%s", rc, errBuf.String())
	}

	// Reject same directory, stock manifest, and wrong filename.
	if _, err := AssembleEnhancedArchive(stockArchive, "nectere", enhBin, enhMF, stockArchive, deps); err == nil {
		t.Fatal("expected same output path rejection")
	}
	if _, err := AssembleEnhancedArchive(stockArchive, "nectere", stockBin, stockMF, filepath.Join(enhDist, "nectere-linux-amd64.tar.gz"), deps); err == nil {
		t.Fatal("expected stock manifest rejection")
	}
	if _, err := AssembleEnhancedArchive(stockArchive, "nectere", enhBin, enhMF, filepath.Join(enhDist, "nectere-darwin-arm64.tar.gz"), deps); err == nil {
		t.Fatal("expected wrong output filename rejection")
	}

	// Assemble core enhanced bundle into distinct directory.
	enhArchive := filepath.Join(enhDist, "nectere-linux-amd64.tar.gz")
	out.Reset()
	errBuf.Reset()
	if rc := RunAssembleEnhancedCLI([]string{
		"--stock-archive", stockArchive, "--host", "nectere",
		"--voice-bin", enhBin, "--voice-manifest", enhMF, "--out", enhArchive,
	}, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("assemble-enhanced rc=%d stderr=%s", rc, errBuf.String())
	}

	// Reject re-assembling an archive that already carries voice-manifest.json.
	if _, err := AssembleEnhancedArchive(enhArchive, "nectere", enhBin, enhMF, filepath.Join(tmp, "dist", "enhanced2", "nectere-linux-amd64.tar.gz"), deps); err == nil {
		t.Fatal("expected already-enhanced archive rejection")
	}
	// Reject stock archive missing bin/nectere-voice.
	noVoiceFiles := hostFilesMap(t, repo, "nectere", docs, map[string]string{"bin/nectere-voice": ""})
	noVoiceArchive := filepath.Join(tmp, "dist-novoice", "nectere-linux-amd64.tar.gz")
	if err := os.MkdirAll(filepath.Dir(noVoiceArchive), 0o755); err != nil {
		t.Fatal(err)
	}
	writeTarGz(t, noVoiceArchive, "nectere", noVoiceFiles, nil)
	if _, err := AssembleEnhancedArchive(noVoiceArchive, "nectere", enhBin, enhMF, filepath.Join(tmp, "dist", "enhanced3", "nectere-linux-amd64.tar.gz"), deps); err == nil {
		t.Fatal("expected missing bin/nectere-voice rejection")
	}

	// Inspect tar entries and modes.
	entries, modes := readTarEntries(t, enhArchive)
	if string(entries["nectere/bin/nectere-voice"]) != "bin:nectere-voice-enhanced" {
		t.Fatalf("unexpected voice binary payload: %q", entries["nectere/bin/nectere-voice"])
	}
	if modes["nectere/bin/nectere-voice"]&0o777 != 0o755 {
		t.Fatalf("unexpected voice binary mode: %#o", modes["nectere/bin/nectere-voice"])
	}
	rawMF, err := os.ReadFile(enhMF)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(entries["nectere/voice-manifest.json"], rawMF) {
		t.Fatal("embedded voice-manifest.json differs from input manifest")
	}

	// Cross-flavor verification matrix (with GITHUB_SHA set and distinct voice revision).
	out.Reset()
	errBuf.Reset()
	if rc := RunCLI([]string{"--only", "core", stockDist, "linux", "amd64"}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("stock verify failed rc=%d stderr=%s", rc, errBuf.String())
	}
	if rc := RunCLI([]string{"--only", "core", enhDist, "linux", "amd64"}, repo, deps, &out, &errBuf); rc == 0 {
		t.Fatal("expected enhanced archive to fail default stock verification")
	}
	if rc := RunCLI([]string{"--only", "core", "--voice-flavor", "enhanced", "--voice-manifest", enhMF, stockDist, "linux", "amd64"}, repo, deps, &out, &errBuf); rc == 0 {
		t.Fatal("expected stock archive to fail enhanced verification")
	}
	out.Reset()
	errBuf.Reset()
	if rc := RunCLI([]string{enhDist, "linux", "amd64", "--only", "core", "--voice-flavor", "enhanced", "--voice-manifest", enhMF}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("enhanced verify failed rc=%d stderr=%s", rc, errBuf.String())
	}
	if !strings.Contains(out.String(), "voice=enhanced") {
		t.Errorf("expected voice=enhanced in stdout, got %q", out.String())
	}

	// Manifest without vcs_revision must fail when GITHUB_SHA is set.
	noRevDeps := voiceBundleDeps(t, testRootRev, "", "(devel)")
	noRevMF := filepath.Join(tmp, "voice", "enh-norev.json")
	if rc := RunVoiceManifestCLI([]string{"--bin", enhBin, "--out", noRevMF, "--flavor", "enhanced", "--os", "linux", "--arch", "amd64", "--resolution-mode", "staging-workspace"}, repo, noRevDeps, &out, &errBuf); rc != 0 {
		t.Fatalf("norev manifest rc=%d stderr=%s", rc, errBuf.String())
	}
	noRevDist := filepath.Join(tmp, "dist", "enhanced-norev")
	if _, err := AssembleEnhancedArchive(stockArchive, "nectere", enhBin, noRevMF, filepath.Join(noRevDist, "nectere-linux-amd64.tar.gz"), noRevDeps); err != nil {
		t.Fatal(err)
	}
	if rc := RunCLI([]string{"--only", "core", "--voice-flavor", "enhanced", "--voice-manifest", noRevMF, noRevDist, "linux", "amd64"}, repo, noRevDeps, &out, &errBuf); rc == 0 {
		t.Fatal("expected missing vcs_revision to fail when GITHUB_SHA is set")
	}

	// Tampered embedded voice-manifest.json fails.
	badEntries := map[string][]byte{}
	for k, v := range entries {
		badEntries[strings.TrimPrefix(k, "nectere/")] = v
	}
	badEntries[VoiceManifestMember] = append(bytes.TrimSpace(rawMF), []byte(" \n")...)
	badDist := filepath.Join(tmp, "dist", "enhanced-bad-mf")
	if err := os.MkdirAll(badDist, 0o755); err != nil {
		t.Fatal(err)
	}
	writeTarGz(t, filepath.Join(badDist, "nectere-linux-amd64.tar.gz"), "nectere", badEntries, nil)
	if rc := RunCLI([]string{"--only", "core", "--voice-flavor", "enhanced", "--voice-manifest", enhMF, badDist, "linux", "amd64"}, repo, deps, &out, &errBuf); rc == 0 {
		t.Fatal("expected tampered embedded voice-manifest.json to fail")
	}

	// Tampered dag-runner linking ada-conversation fails in both stock and enhanced verification.
	acDagDeps := deps
	acDagDeps.InspectBinary = func(p string) (BuildInfoJSON, error) {
		info, err := deps.InspectBinary(p)
		if err != nil {
			return info, err
		}
		if strings.HasSuffix(info.Path, "/dag-runner") {
			info.Deps = append(info.Deps, BuildDep{Path: adaConversationModulePath, Version: "v0.2.1"})
		}
		return info, nil
	}
	if rc := RunCLI([]string{"--only", "core", stockDist, "linux", "amd64"}, repo, acDagDeps, &out, &errBuf); rc == 0 {
		t.Fatal("expected dag-runner linking ada-conversation to fail")
	}

	// Host tar bundle (codex-nectere) works with --host, while --only hosts fails closed on MCPB.
	codexFiles := hostFilesMap(t, repo, "codex-nectere", docs, nil)
	codexStock := filepath.Join(stockDist, "codex-nectere-linux-amd64.tar.gz")
	writeTarGz(t, codexStock, "codex-nectere", codexFiles, nil)
	if _, err := AssembleEnhancedArchive(codexStock, "codex-nectere", enhBin, enhMF, filepath.Join(enhDist, "codex-nectere-linux-amd64.tar.gz"), deps); err != nil {
		t.Fatalf("assemble codex-nectere: %v", err)
	}
	if rc := RunCLI([]string{"--host", "codex-nectere", "--voice-flavor", "enhanced", "--voice-manifest", enhMF, enhDist, "linux", "amd64"}, repo, deps, &out, &errBuf); rc != 0 {
		t.Fatalf("verify codex-nectere enhanced rc=%d stderr=%s", rc, errBuf.String())
	}
	if rc := RunCLI([]string{"--only", "hosts", "--voice-flavor", "enhanced", "--voice-manifest", enhMF, enhDist, "linux", "amd64"}, repo, deps, &out, &errBuf); rc == 0 {
		t.Fatal("expected --only hosts enhanced to fail closed on MCPB")
	}
}
