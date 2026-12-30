package bundles

import (
	"archive/tar"
	"bytes"
	"compress/gzip"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
)

const (
	VoiceManifestSchemaVersion      = 1
	VoiceManifestMember             = "voice-manifest.json"
	VoiceBinaryName                 = "nectere-voice"
	VoiceCommandRel                 = "cmd/nectere-voice"
	VoiceFlavorStock                = "stock"
	VoiceFlavorEnhanced             = "enhanced"
	VoiceResolutionStandalone       = "standalone"
	VoiceResolutionStagingWorkspace = "staging-workspace"

	rootModulePath            = "github.com/WillBeebe/nectere/v2"
	voiceModulePath           = "github.com/WillBeebe/nectere/voice"
	adaConversationModulePath = "github.com/WillBeebe/ada-conversation"

	maxVoiceManifestBytes = 1 << 20
)

// VoiceManifest is the versioned descriptor for a separately built stock or
// enhanced nectere-voice executable consumed during packaging and verification.
type VoiceManifest struct {
	SchemaVersion          int    `json:"schema_version"`
	Flavor                 string `json:"flavor"`
	Module                 string `json:"module"`
	Command                string `json:"command"`
	Filename               string `json:"filename"`
	RuntimeVersion         string `json:"runtime_version"`
	TargetOS               string `json:"target_os"`
	TargetArch             string `json:"target_arch"`
	BinarySHA256           string `json:"binary_sha256"`
	BinaryBytes            int64  `json:"binary_bytes"`
	ParentModule           string `json:"parent_module"`
	ParentVersion          string `json:"parent_version,omitempty"`
	AdaConversationVersion string `json:"ada_conversation_version,omitempty"`
	ResolutionMode         string `json:"resolution_mode"`
	VCSRevision            string `json:"vcs_revision,omitempty"`
	VCSModified            bool   `json:"vcs_modified"`
}

// VerifyOptions controls optional voice-distribution checks during bundle verification.
type VerifyOptions struct {
	// Host restricts verification to a single tar bundle host when non-empty.
	Host string
	// VoiceFlavor selects "stock" (default when empty) or "enhanced".
	VoiceFlavor string
	// VoiceManifestPath points to the versioned VoiceManifest required when VoiceFlavor is "enhanced".
	VoiceManifestPath string
}

type resolvedVoiceSpec struct {
	flavor      string
	manifest    *VoiceManifest
	rawManifest []byte
}

func resolveVoiceSpec(opts VerifyOptions, targetOS, arch string) (resolvedVoiceSpec, error) {
	flavor := opts.VoiceFlavor
	if flavor == "" {
		flavor = VoiceFlavorStock
	}
	switch flavor {
	case VoiceFlavorStock:
		if opts.VoiceManifestPath != "" {
			return resolvedVoiceSpec{}, errors.New("voice-manifest is only valid with --voice-flavor enhanced")
		}
		return resolvedVoiceSpec{flavor: VoiceFlavorStock}, nil
	case VoiceFlavorEnhanced:
		if opts.VoiceManifestPath == "" {
			return resolvedVoiceSpec{}, errors.New("--voice-flavor enhanced requires --voice-manifest")
		}
		m, raw, err := ReadVoiceManifest(opts.VoiceManifestPath)
		if err != nil {
			return resolvedVoiceSpec{}, err
		}
		if m.Flavor != VoiceFlavorEnhanced {
			return resolvedVoiceSpec{}, fmt.Errorf("voice manifest flavor is %q, expected %q", m.Flavor, VoiceFlavorEnhanced)
		}
		if m.TargetOS != targetOS || m.TargetArch != arch {
			return resolvedVoiceSpec{}, fmt.Errorf("voice manifest target is %s/%s, expected %s/%s", m.TargetOS, m.TargetArch, targetOS, arch)
		}
		return resolvedVoiceSpec{flavor: VoiceFlavorEnhanced, manifest: &m, rawManifest: raw}, nil
	default:
		return resolvedVoiceSpec{}, fmt.Errorf("invalid voice flavor %q (want %s or %s)", flavor, VoiceFlavorStock, VoiceFlavorEnhanced)
	}
}

func isLowerHex(s string, wantLen int) bool {
	if len(s) != wantLen {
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

func isSafeToken(s string) bool {
	if s == "" || s == "." || s == ".." {
		return false
	}
	return !strings.ContainsAny(s, "/\\ \t\r\n")
}

func hasReplaceDirective(dep BuildDep) bool {
	trimmed := bytes.TrimSpace(dep.Replace)
	return len(trimmed) > 0 && string(trimmed) != "null"
}

func buildInfoMaps(info BuildInfoJSON) (map[string]BuildDep, map[string]string) {
	deps := make(map[string]BuildDep, len(info.Deps))
	for _, d := range info.Deps {
		deps[d.Path] = d
	}
	settings := make(map[string]string, len(info.Settings))
	for _, s := range info.Settings {
		settings[s.Key] = s.Value
	}
	return deps, settings
}

// ValidateVoiceManifest checks structural and flavor invariants of a VoiceManifest.
func ValidateVoiceManifest(m VoiceManifest) error {
	if m.SchemaVersion != VoiceManifestSchemaVersion {
		return fmt.Errorf("unsupported voice manifest schema_version %d (want %d)", m.SchemaVersion, VoiceManifestSchemaVersion)
	}
	if m.Command != VoiceCommandRel {
		return fmt.Errorf("voice manifest command is %q (want %q)", m.Command, VoiceCommandRel)
	}
	if m.Filename != VoiceBinaryName {
		return fmt.Errorf("voice manifest filename is %q (want %q)", m.Filename, VoiceBinaryName)
	}
	if !isSafeToken(m.RuntimeVersion) {
		return fmt.Errorf("invalid voice manifest runtime_version %q", m.RuntimeVersion)
	}
	if !isSafeToken(m.TargetOS) || !isSafeToken(m.TargetArch) {
		return fmt.Errorf("invalid voice manifest target %q/%q", m.TargetOS, m.TargetArch)
	}
	if !isLowerHex(m.BinarySHA256, 64) {
		return fmt.Errorf("invalid voice manifest binary_sha256 %q", m.BinarySHA256)
	}
	if m.BinaryBytes <= 0 {
		return fmt.Errorf("voice manifest binary_bytes must be positive, got %d", m.BinaryBytes)
	}
	if m.ParentModule != rootModulePath {
		return fmt.Errorf("voice manifest parent_module is %q (want %q)", m.ParentModule, rootModulePath)
	}
	if m.VCSModified {
		return errors.New("voice manifest records vcs_modified=true; refuse dirty build")
	}
	if m.VCSRevision != "" && !isLowerHex(m.VCSRevision, 40) && !isLowerHex(m.VCSRevision, 64) {
		return fmt.Errorf("invalid voice manifest vcs_revision %q", m.VCSRevision)
	}
	if m.ResolutionMode != VoiceResolutionStandalone && m.ResolutionMode != VoiceResolutionStagingWorkspace {
		return fmt.Errorf("invalid voice manifest resolution_mode %q", m.ResolutionMode)
	}
	switch m.Flavor {
	case VoiceFlavorStock:
		if m.Module != rootModulePath {
			return fmt.Errorf("stock voice manifest module is %q (want %q)", m.Module, rootModulePath)
		}
		if m.AdaConversationVersion != "" {
			return fmt.Errorf("stock voice manifest must not declare ada_conversation_version (%q)", m.AdaConversationVersion)
		}
		if m.ResolutionMode != VoiceResolutionStandalone {
			return fmt.Errorf("stock voice manifest resolution_mode must be %q (got %q)", VoiceResolutionStandalone, m.ResolutionMode)
		}
	case VoiceFlavorEnhanced:
		if m.Module != voiceModulePath {
			return fmt.Errorf("enhanced voice manifest module is %q (want %q)", m.Module, voiceModulePath)
		}
		if m.AdaConversationVersion == "" || m.AdaConversationVersion == "(devel)" {
			return fmt.Errorf("enhanced voice manifest requires pinned ada_conversation_version (got %q)", m.AdaConversationVersion)
		}
		if m.ParentVersion == "" {
			return errors.New("enhanced voice manifest requires parent_version")
		}
		if m.ResolutionMode == VoiceResolutionStandalone && m.ParentVersion == "(devel)" {
			return errors.New("standalone enhanced voice manifest must not use (devel) parent_version")
		}
	default:
		return fmt.Errorf("invalid voice manifest flavor %q", m.Flavor)
	}
	return nil
}

// ReadVoiceManifest reads and strictly validates a versioned VoiceManifest file.
func ReadVoiceManifest(path string) (VoiceManifest, []byte, error) {
	f, err := os.Open(path)
	if err != nil {
		return VoiceManifest{}, nil, err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxVoiceManifestBytes+1))
	if err != nil {
		return VoiceManifest{}, nil, err
	}
	if len(raw) > maxVoiceManifestBytes {
		return VoiceManifest{}, nil, fmt.Errorf("voice manifest %s exceeds %d bytes", path, maxVoiceManifestBytes)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	var m VoiceManifest
	if err := dec.Decode(&m); err != nil {
		return VoiceManifest{}, nil, fmt.Errorf("parse voice manifest %s: %w", path, err)
	}
	var trailing any
	if err := dec.Decode(&trailing); !errors.Is(err, io.EOF) {
		return VoiceManifest{}, nil, fmt.Errorf("parse voice manifest %s: unexpected trailing data", path)
	}
	if err := ValidateVoiceManifest(m); err != nil {
		return VoiceManifest{}, nil, err
	}
	return m, raw, nil
}

func readRegularBinary(binPath string) ([]byte, string, error) {
	st, err := os.Lstat(binPath)
	if err != nil {
		return nil, "", err
	}
	if !st.Mode().IsRegular() {
		return nil, "", fmt.Errorf("voice binary %s must be a regular file", binPath)
	}
	raw, err := os.ReadFile(binPath)
	if err != nil {
		return nil, "", err
	}
	if len(raw) == 0 {
		return nil, "", fmt.Errorf("voice binary %s is empty", binPath)
	}
	sum := sha256.Sum256(raw)
	return raw, hex.EncodeToString(sum[:]), nil
}

func verifyFileSHA256AndSize(path, wantSHA string, wantBytes int64) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	h := sha256.New()
	n, err := io.Copy(h, f)
	if err != nil {
		return err
	}
	if n != wantBytes {
		return fmt.Errorf("%s size is %d bytes, expected %d", filepath.Base(path), n, wantBytes)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != wantSHA {
		return fmt.Errorf("%s sha256 is %s, expected %s", filepath.Base(path), got, wantSHA)
	}
	return nil
}

func inspectBinaryBytes(raw []byte, deps Deps) (BuildInfoJSON, error) {
	tmp, err := os.CreateTemp("", "nectere-voice-inspect-*")
	if err != nil {
		return BuildInfoJSON{}, err
	}
	tmpPath := tmp.Name()
	defer os.Remove(tmpPath)
	if _, err := tmp.Write(raw); err != nil {
		tmp.Close()
		return BuildInfoJSON{}, err
	}
	if err := tmp.Close(); err != nil {
		return BuildInfoJSON{}, err
	}
	return deps.InspectBinary(tmpPath)
}

func verifyVoiceBuildInfo(info BuildInfoJSON, flavor string, manifest *VoiceManifest) error {
	for _, d := range info.Deps {
		if hasReplaceDirective(d) {
			return fmt.Errorf("%s has replace directive on %s", VoiceBinaryName, d.Path)
		}
	}
	deps, settings := buildInfoMaps(info)
	if got := settings["CGO_ENABLED"]; got != "0" {
		return fmt.Errorf("%s has CGO_ENABLED=%q, expected \"0\"", VoiceBinaryName, got)
	}
	if settings["vcs.modified"] == "true" {
		return fmt.Errorf("%s was built with vcs.modified=true", VoiceBinaryName)
	}
	switch flavor {
	case VoiceFlavorStock:
		wantPath := rootModulePath + "/" + VoiceCommandRel
		if info.Path != wantPath {
			return fmt.Errorf("%s contains the wrong command: %s", VoiceBinaryName, info.Path)
		}
		if ac, ok := deps[adaConversationModulePath]; ok {
			return fmt.Errorf("stock %s must not link %s (%s)", VoiceBinaryName, adaConversationModulePath, ac.Version)
		}
	case VoiceFlavorEnhanced:
		wantPath := voiceModulePath + "/" + VoiceCommandRel
		if info.Path != wantPath {
			return fmt.Errorf("enhanced %s contains the wrong command: %s (expected %s)", VoiceBinaryName, info.Path, wantPath)
		}
		ac, ok := deps[adaConversationModulePath]
		if !ok || ac.Version == "" || ac.Version == "(devel)" {
			return fmt.Errorf("enhanced %s must link a pinned %s module", VoiceBinaryName, adaConversationModulePath)
		}
	default:
		return fmt.Errorf("invalid voice flavor %q", flavor)
	}
	if manifest != nil {
		if manifest.Flavor != flavor {
			return fmt.Errorf("voice manifest flavor %q does not match expected %q", manifest.Flavor, flavor)
		}
		if got := settings["GOOS"]; got != manifest.TargetOS {
			return fmt.Errorf("%s has GOOS=%q, expected %q", VoiceBinaryName, got, manifest.TargetOS)
		}
		if got := settings["GOARCH"]; got != manifest.TargetArch {
			return fmt.Errorf("%s has GOARCH=%q, expected %q", VoiceBinaryName, got, manifest.TargetArch)
		}
		if info.Path != manifest.Module+"/"+manifest.Command {
			return fmt.Errorf("%s path %q does not match manifest %q", VoiceBinaryName, info.Path, manifest.Module+"/"+manifest.Command)
		}
		if flavor == VoiceFlavorEnhanced {
			if ac := deps[adaConversationModulePath]; ac.Version != manifest.AdaConversationVersion {
				return fmt.Errorf("enhanced %s links %s %q, expected %q", VoiceBinaryName, adaConversationModulePath, ac.Version, manifest.AdaConversationVersion)
			}
			parent, ok := deps[rootModulePath]
			if !ok || parent.Version != manifest.ParentVersion {
				return fmt.Errorf("enhanced %s links %s %q, expected %q", VoiceBinaryName, rootModulePath, parent.Version, manifest.ParentVersion)
			}
			if manifest.ResolutionMode == VoiceResolutionStandalone && parent.Version == "(devel)" {
				return fmt.Errorf("standalone enhanced %s must not link %s (devel)", VoiceBinaryName, rootModulePath)
			}
		}
		if manifest.VCSRevision != "" {
			if got := settings["vcs.revision"]; got != manifest.VCSRevision {
				return fmt.Errorf("%s has vcs.revision=%q, expected %q", VoiceBinaryName, got, manifest.VCSRevision)
			}
			if got := settings["vcs.modified"]; got != "false" {
				return fmt.Errorf("%s has vcs.modified=%q, expected \"false\"", VoiceBinaryName, got)
			}
		}
	}
	return nil
}

// BuildVoiceManifest inspects a compiled nectere-voice binary and produces a
// validated VoiceManifest without invoking compilation.
func BuildVoiceManifest(binPath, repoRoot, flavor, targetOS, targetArch, resolutionMode string, deps Deps) (VoiceManifest, error) {
	deps = withDefaultDeps(deps)
	raw, digest, err := readRegularBinary(binPath)
	if err != nil {
		return VoiceManifest{}, err
	}
	info, err := inspectBinaryBytes(raw, deps)
	if err != nil {
		return VoiceManifest{}, err
	}
	rtRaw, err := os.ReadFile(filepath.Join(repoRoot, ".runtime_version"))
	if err != nil {
		return VoiceManifest{}, fmt.Errorf("read .runtime_version: %w", err)
	}
	rtVer := strings.TrimSpace(string(rtRaw))
	modDeps, settings := buildInfoMaps(info)
	m := VoiceManifest{
		SchemaVersion:  VoiceManifestSchemaVersion,
		Flavor:         flavor,
		Command:        VoiceCommandRel,
		Filename:       VoiceBinaryName,
		RuntimeVersion: rtVer,
		TargetOS:       targetOS,
		TargetArch:     targetArch,
		BinarySHA256:   digest,
		BinaryBytes:    int64(len(raw)),
		ParentModule:   rootModulePath,
		ResolutionMode: resolutionMode,
		VCSRevision:    settings["vcs.revision"],
		VCSModified:    settings["vcs.modified"] == "true",
	}
	switch flavor {
	case VoiceFlavorStock:
		m.Module = rootModulePath
	case VoiceFlavorEnhanced:
		m.Module = voiceModulePath
		m.AdaConversationVersion = modDeps[adaConversationModulePath].Version
		m.ParentVersion = modDeps[rootModulePath].Version
	default:
		return VoiceManifest{}, fmt.Errorf("invalid voice flavor %q (want %s or %s)", flavor, VoiceFlavorStock, VoiceFlavorEnhanced)
	}
	if err := ValidateVoiceManifest(m); err != nil {
		return VoiceManifest{}, err
	}
	if err := verifyVoiceBuildInfo(info, flavor, &m); err != nil {
		return VoiceManifest{}, err
	}
	return m, nil
}

// VerifyVoiceBinaryAndManifest verifies a nectere-voice binary against its
// versioned manifest from a single immutable read of the binary bytes.
func VerifyVoiceBinaryAndManifest(binPath, manifestPath string, deps Deps) (VoiceManifest, []byte, []byte, error) {
	deps = withDefaultDeps(deps)
	m, rawManifest, err := ReadVoiceManifest(manifestPath)
	if err != nil {
		return VoiceManifest{}, nil, nil, err
	}
	rawBin, digest, err := readRegularBinary(binPath)
	if err != nil {
		return VoiceManifest{}, nil, nil, err
	}
	if int64(len(rawBin)) != m.BinaryBytes {
		return VoiceManifest{}, nil, nil, fmt.Errorf("voice binary size is %d bytes, expected %d", len(rawBin), m.BinaryBytes)
	}
	if digest != m.BinarySHA256 {
		return VoiceManifest{}, nil, nil, fmt.Errorf("voice binary sha256 is %s, expected %s", digest, m.BinarySHA256)
	}
	info, err := inspectBinaryBytes(rawBin, deps)
	if err != nil {
		return VoiceManifest{}, nil, nil, err
	}
	if err := verifyVoiceBuildInfo(info, m.Flavor, &m); err != nil {
		return VoiceManifest{}, nil, nil, err
	}
	return m, rawManifest, rawBin, nil
}

func isKnownTarHost(host string) bool {
	return slices.Contains(CoreHosts, host) || slices.Contains(HostTarBundles, host)
}

func writeFileAtomic(path string, data []byte, perm os.FileMode) error {
	dir := filepath.Dir(path)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, ".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(tmpName)
		}
	}()
	if _, err := tmp.Write(data); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Chmod(perm); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, path); err != nil {
		return err
	}
	keep = true
	return nil
}

// AssembleEnhancedArchive builds an enhanced <host>-<os>-<arch>.tar.gz in a
// distinct output directory by substituting a separately verified enhanced
// nectere-voice binary and embedding its verified voice-manifest.json.
func AssembleEnhancedArchive(stockArchive, host, binPath, manifestPath, outArchive string, deps Deps) (VoiceManifest, error) {
	if !isKnownTarHost(host) {
		return VoiceManifest{}, fmt.Errorf("unknown tar bundle host %q", host)
	}
	m, rawManifest, rawBin, err := VerifyVoiceBinaryAndManifest(binPath, manifestPath, deps)
	if err != nil {
		return VoiceManifest{}, err
	}
	if m.Flavor != VoiceFlavorEnhanced {
		return VoiceManifest{}, fmt.Errorf("assemble-enhanced requires flavor %q (got %q)", VoiceFlavorEnhanced, m.Flavor)
	}
	wantName := fmt.Sprintf("%s-%s-%s.tar.gz", host, m.TargetOS, m.TargetArch)
	if filepath.Base(stockArchive) != wantName {
		return VoiceManifest{}, fmt.Errorf("stock archive name is %q, expected %q for manifest target %s/%s", filepath.Base(stockArchive), wantName, m.TargetOS, m.TargetArch)
	}
	if filepath.Base(outArchive) != wantName {
		return VoiceManifest{}, fmt.Errorf("output archive name is %q, expected %q", filepath.Base(outArchive), wantName)
	}
	absStock, err := filepath.Abs(stockArchive)
	if err != nil {
		return VoiceManifest{}, err
	}
	absOut, err := filepath.Abs(outArchive)
	if err != nil {
		return VoiceManifest{}, err
	}
	if absOut == absStock || filepath.Dir(absOut) == filepath.Dir(absStock) {
		return VoiceManifest{}, errors.New("output archive must live in a distinct directory from the stock archive")
	}

	inFile, err := os.Open(absStock)
	if err != nil {
		return VoiceManifest{}, err
	}
	defer inFile.Close()
	gzr, err := gzip.NewReader(inFile)
	if err != nil {
		return VoiceManifest{}, err
	}
	defer gzr.Close()
	tr := tar.NewReader(gzr)

	if err := os.MkdirAll(filepath.Dir(absOut), 0o755); err != nil {
		return VoiceManifest{}, err
	}
	tmp, err := os.CreateTemp(filepath.Dir(absOut), ".enhanced-*.tar.gz.tmp")
	if err != nil {
		return VoiceManifest{}, err
	}
	tmpName := tmp.Name()
	keep := false
	defer func() {
		if !keep {
			_ = os.Remove(tmpName)
		}
	}()
	gzw := gzip.NewWriter(tmp)
	tw := tar.NewWriter(gzw)

	voiceEntry := host + "/bin/" + VoiceBinaryName
	manifestEntry := host + "/" + VoiceManifestMember
	replaced := 0
	var manifestModTime = tar.Header{}.ModTime

	for {
		hdr, err := tr.Next()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = tw.Close()
			_ = gzw.Close()
			_ = tmp.Close()
			return VoiceManifest{}, err
		}
		if hdr.Name == manifestEntry {
			_ = tw.Close()
			_ = gzw.Close()
			_ = tmp.Close()
			return VoiceManifest{}, fmt.Errorf("stock archive already contains %s", manifestEntry)
		}
		isReg := hdr.Typeflag == tar.TypeReg || hdr.Typeflag == tar.TypeRegA
		if hdr.Name == voiceEntry {
			if !isReg {
				_ = tw.Close()
				_ = gzw.Close()
				_ = tmp.Close()
				return VoiceManifest{}, fmt.Errorf("stock archive entry %s is not a regular file", voiceEntry)
			}
			replaced++
			if replaced > 1 {
				_ = tw.Close()
				_ = gzw.Close()
				_ = tmp.Close()
				return VoiceManifest{}, fmt.Errorf("stock archive contains duplicate %s", voiceEntry)
			}
			manifestModTime = hdr.ModTime
			newHdr := &tar.Header{
				Name:     voiceEntry,
				Typeflag: tar.TypeReg,
				Mode:     0o755,
				Size:     int64(len(rawBin)),
				ModTime:  hdr.ModTime,
			}
			if err := tw.WriteHeader(newHdr); err != nil {
				_ = tw.Close()
				_ = gzw.Close()
				_ = tmp.Close()
				return VoiceManifest{}, err
			}
			if _, err := tw.Write(rawBin); err != nil {
				_ = tw.Close()
				_ = gzw.Close()
				_ = tmp.Close()
				return VoiceManifest{}, err
			}
			continue
		}
		outHdr := *hdr
		if err := tw.WriteHeader(&outHdr); err != nil {
			_ = tw.Close()
			_ = gzw.Close()
			_ = tmp.Close()
			return VoiceManifest{}, err
		}
		if isReg && hdr.Size > 0 {
			if _, err := io.Copy(tw, tr); err != nil {
				_ = tw.Close()
				_ = gzw.Close()
				_ = tmp.Close()
				return VoiceManifest{}, err
			}
		}
	}
	if _, err := io.Copy(io.Discard, gzr); err != nil {
		_ = tw.Close()
		_ = gzw.Close()
		_ = tmp.Close()
		return VoiceManifest{}, err
	}
	if replaced != 1 {
		_ = tw.Close()
		_ = gzw.Close()
		_ = tmp.Close()
		return VoiceManifest{}, fmt.Errorf("stock archive missing %s", voiceEntry)
	}
	mfHdr := &tar.Header{
		Name:     manifestEntry,
		Typeflag: tar.TypeReg,
		Mode:     0o644,
		Size:     int64(len(rawManifest)),
		ModTime:  manifestModTime,
	}
	if err := tw.WriteHeader(mfHdr); err != nil {
		_ = tw.Close()
		_ = gzw.Close()
		_ = tmp.Close()
		return VoiceManifest{}, err
	}
	if _, err := tw.Write(rawManifest); err != nil {
		_ = tw.Close()
		_ = gzw.Close()
		_ = tmp.Close()
		return VoiceManifest{}, err
	}
	if err := tw.Close(); err != nil {
		_ = gzw.Close()
		_ = tmp.Close()
		return VoiceManifest{}, err
	}
	if err := gzw.Close(); err != nil {
		_ = tmp.Close()
		return VoiceManifest{}, err
	}
	if err := tmp.Chmod(0o644); err != nil {
		_ = tmp.Close()
		return VoiceManifest{}, err
	}
	if err := tmp.Sync(); err != nil {
		_ = tmp.Close()
		return VoiceManifest{}, err
	}
	if err := tmp.Close(); err != nil {
		return VoiceManifest{}, err
	}
	if err := os.Rename(tmpName, absOut); err != nil {
		return VoiceManifest{}, err
	}
	keep = true
	return m, nil
}

// RunVoiceManifestCLI emits or verifies a versioned VoiceManifest for nectere-voice.
func RunVoiceManifestCLI(args []string, repoRoot string, deps Deps, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("voice-manifest", flag.ContinueOnError)
	fs.SetOutput(stderr)
	binPath := fs.String("bin", "", "Path to compiled nectere-voice binary")
	outPath := fs.String("out", "", "Output path for generated manifest JSON")
	verifyPath := fs.String("verify", "", "Existing manifest JSON to verify against --bin")
	flavor := fs.String("flavor", "", "Voice binary flavor (stock|enhanced)")
	targetOS := fs.String("os", "", "Target GOOS")
	targetArch := fs.String("arch", "", "Target GOARCH")
	resMode := fs.String("resolution-mode", VoiceResolutionStandalone, "Dependency resolution mode (standalone|staging-workspace)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || *binPath == "" || (*outPath == "" && *verifyPath == "") || (*outPath != "" && *verifyPath != "") {
		fmt.Fprintln(stderr, "usage: voice-manifest --bin FILE (--out FILE --flavor stock|enhanced --os OS --arch ARCH [--resolution-mode standalone|staging-workspace] | --verify FILE)")
		return 2
	}
	if *verifyPath != "" {
		m, _, _, err := VerifyVoiceBinaryAndManifest(*binPath, *verifyPath, deps)
		if err != nil {
			fmt.Fprintln(stderr, err)
			return 1
		}
		fmt.Fprintf(stdout, "voice-manifest: OK flavor=%s target=%s/%s resolution=%s sha256=%s bytes=%d\n",
			m.Flavor, m.TargetOS, m.TargetArch, m.ResolutionMode, m.BinarySHA256, m.BinaryBytes)
		return 0
	}
	if *flavor == "" || *targetOS == "" || *targetArch == "" {
		fmt.Fprintln(stderr, "voice-manifest: --flavor, --os, and --arch are required with --out")
		return 2
	}
	m, err := BuildVoiceManifest(*binPath, repoRoot, *flavor, *targetOS, *targetArch, *resMode, deps)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	encoded, err := json.MarshalIndent(m, "", "  ")
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	encoded = append(encoded, '\n')
	if err := writeFileAtomic(*outPath, encoded, 0o644); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "voice-manifest: wrote %s flavor=%s target=%s/%s resolution=%s sha256=%s bytes=%d\n",
		*outPath, m.Flavor, m.TargetOS, m.TargetArch, m.ResolutionMode, m.BinarySHA256, m.BinaryBytes)
	return 0
}

// RunAssembleEnhancedCLI assembles an enhanced tar.gz bundle from a stock
// archive, a separately verified optional nectere-voice binary, and its manifest.
func RunAssembleEnhancedCLI(args []string, deps Deps, stdout, stderr io.Writer) int {
	fs := flag.NewFlagSet("assemble-enhanced", flag.ContinueOnError)
	fs.SetOutput(stderr)
	stockArchive := fs.String("stock-archive", "", "Path to existing stock <host>-<os>-<arch>.tar.gz")
	host := fs.String("host", "nectere", "Bundle host name (e.g. nectere, codex-nectere)")
	voiceBin := fs.String("voice-bin", "", "Path to verified enhanced nectere-voice binary")
	voiceManifest := fs.String("voice-manifest", "", "Path to verified enhanced voice manifest JSON")
	outArchive := fs.String("out", "", "Output enhanced archive path (must be in a distinct directory)")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			return 0
		}
		return 2
	}
	if fs.NArg() != 0 || *stockArchive == "" || *voiceBin == "" || *voiceManifest == "" || *outArchive == "" {
		fmt.Fprintln(stderr, "usage: assemble-enhanced --stock-archive FILE [--host NAME] --voice-bin FILE --voice-manifest FILE --out FILE")
		return 2
	}
	m, err := AssembleEnhancedArchive(*stockArchive, *host, *voiceBin, *voiceManifest, *outArchive, deps)
	if err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	fmt.Fprintf(stdout, "assemble-enhanced: wrote %s host=%s target=%s/%s resolution=%s voice_sha256=%s\n",
		*outArchive, *host, m.TargetOS, m.TargetArch, m.ResolutionMode, m.BinarySHA256)
	return 0
}
