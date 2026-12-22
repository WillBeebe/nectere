// Command nectere-rel builds, signs, verifies, and inspects build-once
// multi-platform Nectere release tarballs and Ed25519-signed manifests.
package main

import (
	"archive/tar"
	"compress/gzip"
	"crypto/ed25519"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"sort"
	"strconv"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/release"
)

type stringListFlag []string

func (s *stringListFlag) String() string { return strings.Join(*s, ",") }
func (s *stringListFlag) Set(v string) error {
	*s = append(*s, v)
	return nil
}

func main() {
	os.Exit(run(os.Args[1:], os.Stdout, os.Stderr))
}

func run(args []string, stdout, stderr io.Writer) int {
	if stdout == nil {
		stdout = os.Stdout
	}
	if stderr == nil {
		stderr = os.Stderr
	}
	if len(args) == 0 {
		printUsage(stderr)
		return 1
	}
	sub := strings.TrimSpace(args[0])
	rest := args[1:]

	var err error
	switch sub {
	case "--version", "-version", "version":
		fmt.Fprintf(stdout, "nectere-rel %s\n", activeconv.BinaryVersion)
		return 0
	case "help", "--help", "-h":
		printUsage(stdout)
		return 0
	case "keygen":
		err = cmdKeygen(rest, stdout)
	case "pack":
		err = cmdPack(rest, stdout)
	case "sign":
		err = cmdSign(rest, stdout)
	case "verify":
		err = cmdVerify(rest, stdout)
	case "inspect":
		err = cmdInspect(rest, stdout)
	default:
		fmt.Fprintf(stderr, "nectere-rel: unknown subcommand %q\n", sub)
		printUsage(stderr)
		return 1
	}
	if err != nil {
		fmt.Fprintf(stderr, "nectere-rel %s: %v\n", sub, err)
		return 1
	}
	return 0
}

func printUsage(w io.Writer) {
	fmt.Fprintln(w, `Usage: nectere-rel <subcommand> [flags]

Subcommands:
  keygen   --out-priv <path> --out-pub <path> [--json]
  pack     --version <ver> --channel <ch> --git-sha <sha> --platform <os/arch>
           --bin-dir <dir> --out-tar <path> [--assets-dir <dir>] [--url <url>]
           [--manifest <path>] [--mode graceful_then_requeue]
           [--drain-timeout-sec 180] [--waves 1,25,50,100] [--soak-seconds 300]
  sign     --manifest <path> --key <priv-hex-or-path> [--out-sig <path>] [--embed] [--json]
  verify   --manifest <path> [--sig <path>] --pub <pub-hex-or-path>
           [--tarball <path>] [--platform <os/arch>] [--json]
  inspect  --manifest <path> [--tarball <path>] [--json]
  --version`)
}

func cmdKeygen(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("keygen", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	outPriv := fs.String("out-priv", "", "output path for hex Ed25519 private key (0600)")
	outPub := fs.String("out-pub", "", "output path for hex Ed25519 public key (0644)")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	privPath := strings.TrimSpace(*outPriv)
	pubPath := strings.TrimSpace(*outPub)
	if privPath == "" || pubPath == "" {
		return errors.New("both --out-priv and --out-pub are required")
	}

	pub, priv, err := release.GenerateKeyPair()
	if err != nil {
		return err
	}
	if err := release.SavePrivateKey(privPath, priv); err != nil {
		return err
	}
	if err := release.SavePublicKey(pubPath, pub); err != nil {
		return err
	}
	pubHex, err := release.EncodePublicKeyHex(pub)
	if err != nil {
		return err
	}
	keyID := release.KeyID(pub)

	if *asJSON {
		return writeJSON(stdout, map[string]any{
			"key_id":     keyID,
			"public_key": pubHex,
			"priv_path":  privPath,
			"pub_path":   pubPath,
		})
	}
	fmt.Fprintf(stdout, "Generated Ed25519 keypair (key_id=%s)\nPrivate key (0600): %s\nPublic key:         %s\nPublic key hex:     %s\n",
		keyID, privPath, pubPath, pubHex)
	return nil
}

func cmdPack(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("pack", flag.ContinueOnError)
	fs.SetOutput(io.Discard)

	verFlag := fs.String("version", "", "release version (e.g. v1.3.0)")
	channelFlag := fs.String("channel", release.DefaultChannel, "release channel (stable|canary)")
	gitSHAFlag := fs.String("git-sha", "", "source git commit SHA")
	platformFlag := fs.String("platform", runtime.GOOS+"/"+runtime.GOARCH, "target os/arch (e.g. linux/amd64)")
	binDirFlag := fs.String("bin-dir", "", "directory containing compiled binaries")
	assetsDirFlag := fs.String("assets-dir", "", "optional directory containing additional release assets")
	outTarFlag := fs.String("out-tar", "", "output .tar.gz bundle path")
	urlFlag := fs.String("url", "", "primary download URL for this platform bundle")
	var urlsFlag stringListFlag
	fs.Var(&urlsFlag, "urls", "additional/mirror download URLs (comma-separated or repeatable)")
	manifestFlag := fs.String("manifest", "", "optional release-manifest.json path to create or upsert")
	modeFlag := fs.String("mode", release.RolloutModeGracefulThenRequeue, "rollout mode (graceful_then_requeue|opportunistic_idle|fast_requeue)")
	drainSecFlag := fs.Int("drain-timeout-sec", release.DefaultDrainTimeoutSec, "graceful drain timeout in seconds")
	wavesFlag := fs.String("waves", "1,25,50,100", "comma-separated rollout wave percentages")
	soakSecFlag := fs.Int("soak-seconds", release.DefaultSoakSeconds, "soak window between waves in seconds")
	minProtoFlag := fs.Int("min-proto-v", 0, "minimum supported protocol version")
	builtAtFlag := fs.String("built-at", "", "optional RFC3339 build timestamp (UTC)")
	asJSON := fs.Bool("json", false, "output JSON")

	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	visited := make(map[string]bool)
	fs.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})

	version := strings.TrimSpace(*verFlag)
	if err := release.ValidateVersion(version); err != nil {
		return err
	}
	channel := strings.TrimSpace(*channelFlag)
	if channel == "" {
		channel = release.DefaultChannel
	}
	plat := strings.TrimSpace(*platformFlag)
	if !isPlatformPair(plat) {
		return fmt.Errorf("invalid --platform %q (want os/arch)", plat)
	}
	binDir := strings.TrimSpace(*binDirFlag)
	if binDir == "" {
		return errors.New("--bin-dir is required")
	}
	outTar := strings.TrimSpace(*outTarFlag)
	if outTar == "" {
		return errors.New("--out-tar is required")
	}

	waves, err := parseIntCSV(*wavesFlag)
	if err != nil {
		return fmt.Errorf("invalid --waves: %w", err)
	}

	var builtAt time.Time
	if strings.TrimSpace(*builtAtFlag) != "" {
		t, perr := time.Parse(time.RFC3339Nano, strings.TrimSpace(*builtAtFlag))
		if perr != nil {
			return fmt.Errorf("invalid --built-at %q: %w", *builtAtFlag, perr)
		}
		builtAt = t.UTC()
	}

	if err := buildReproducibleTarGz(outTar, binDir, strings.TrimSpace(*assetsDirFlag)); err != nil {
		return err
	}

	tarSHA, tarSize, binaries, err := release.InspectBundle(outTar)
	if err != nil {
		return fmt.Errorf("inspect created bundle: %w", err)
	}
	if len(binaries) == 0 {
		return fmt.Errorf("bundle %s contains no executable binaries from %s", outTar, binDir)
	}

	primaryURL := strings.TrimSpace(*urlFlag)
	var extraURLs []string
	for _, raw := range urlsFlag {
		for _, part := range strings.Split(raw, ",") {
			if t := strings.TrimSpace(part); t != "" {
				extraURLs = append(extraURLs, t)
			}
		}
	}
	if primaryURL == "" {
		if len(extraURLs) > 0 {
			primaryURL = extraURLs[0]
			extraURLs = extraURLs[1:]
		} else {
			primaryURL = filepath.Base(outTar)
		}
	}

	bundle := release.PlatformBundle{
		URL:      primaryURL,
		URLs:     extraURLs,
		SHA256:   tarSHA,
		Size:     tarSize,
		Binaries: binaries,
	}.Clone()

	manifestPath := strings.TrimSpace(*manifestFlag)
	var m release.Manifest
	if manifestPath != "" {
		existing, exists, err := loadOptionalManifest(manifestPath)
		if err != nil {
			return err
		}
		if exists {
			if existing.Version != "" && existing.Version != version {
				return fmt.Errorf("existing manifest %s has version %q, cannot pack %q", manifestPath, existing.Version, version)
			}
			if visited["channel"] && existing.Channel != "" && existing.Channel != channel {
				return fmt.Errorf("existing manifest %s has channel %q, cannot pack %q", manifestPath, existing.Channel, channel)
			}
			m = existing.Clone()
			m.Signature = nil
			m.KeyID = ""
		} else {
			m = release.Manifest{
				Schema:  release.ManifestSchemaVersion,
				Version: version,
				Channel: channel,
				Rollout: release.DefaultRolloutPolicy(),
			}
		}
		if m.Channel == "" {
			m.Channel = channel
		}
		if gitSHA := strings.TrimSpace(*gitSHAFlag); gitSHA != "" {
			m.GitSHA = gitSHA
		}
		if strings.TrimSpace(m.GitSHA) == "" {
			return errors.New("--git-sha is required")
		}
		if !builtAt.IsZero() {
			m.BuiltAt = builtAt
		} else if m.BuiltAt.IsZero() {
			m.BuiltAt = time.Now().UTC()
		}
		if visited["min-proto-v"] {
			m.MinProtoV = *minProtoFlag
		}
		if !exists || visited["waves"] {
			m.Rollout.Waves = waves
		}
		if !exists || visited["soak-seconds"] {
			m.Rollout.SoakSeconds = *soakSecFlag
		}
		if !exists || visited["mode"] {
			m.Rollout.Mode = strings.TrimSpace(*modeFlag)
		}
		if !exists || visited["drain-timeout-sec"] {
			m.Rollout.DrainTimeoutSec = *drainSecFlag
		}
		if m.Platforms == nil {
			m.Platforms = make(map[string]release.PlatformBundle)
		}
		m.Platforms[plat] = bundle
		m.ApplyDefaults()
		if err := m.ValidateUnsigned(); err != nil {
			return err
		}
		rawJSON, err := m.MarshalJSONIndent()
		if err != nil {
			return err
		}
		if err := writeFileAtomic(manifestPath, rawJSON, 0o644); err != nil {
			return err
		}
	}

	if *asJSON {
		out := map[string]any{
			"version":  version,
			"channel":  channel,
			"platform": plat,
			"tarball":  outTar,
			"sha256":   tarSHA,
			"size":     tarSize,
			"binaries": binaries,
		}
		if manifestPath != "" {
			out["manifest"] = manifestPath
			if digest, derr := m.DigestSHA256(); derr == nil {
				out["manifest_sha256"] = digest
			}
		}
		return writeJSON(stdout, out)
	}

	fmt.Fprintf(stdout, "Packed %s (%s) -> %s (size=%d sha256=%s binaries=%d)\n",
		version, plat, outTar, tarSize, tarSHA, len(binaries))
	if manifestPath != "" {
		fmt.Fprintf(stdout, "Updated manifest: %s\n", manifestPath)
	}
	return nil
}

func cmdSign(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("sign", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	manifestFlag := fs.String("manifest", "", "path to release-manifest.json")
	keyFlag := fs.String("key", "", "Ed25519 private key (hex/base64/PEM or file path)")
	outSigFlag := fs.String("out-sig", "", "output path for detached Ed25519 signature")
	embedFlag := fs.Bool("embed", false, "also embed key_id and signature into the manifest JSON")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	manifestPath := strings.TrimSpace(*manifestFlag)
	if manifestPath == "" {
		return errors.New("--manifest is required")
	}
	keySpec := strings.TrimSpace(*keyFlag)
	if keySpec == "" {
		return errors.New("--key is required")
	}
	outSig := strings.TrimSpace(*outSigFlag)
	if outSig == "" && !*embedFlag {
		return errors.New("--out-sig is required unless --embed is set")
	}

	rawManifest, err := os.ReadFile(filepath.Clean(manifestPath))
	if err != nil {
		return fmt.Errorf("read manifest %s: %w", manifestPath, err)
	}
	m, err := release.ParseManifestJSON(rawManifest)
	if err != nil {
		return err
	}
	if err := m.ValidateUnsigned(); err != nil {
		return err
	}

	priv, err := loadOrParsePrivateKey(keySpec)
	if err != nil {
		return err
	}
	pub, ok := priv.Public().(ed25519.PublicKey)
	if !ok {
		return errors.New("failed to derive Ed25519 public key")
	}
	keyID := release.KeyID(pub)

	var sig []byte
	if *embedFlag {
		signed, serr := release.SignManifest(m, priv)
		if serr != nil {
			return serr
		}
		rawSigned, merr := signed.MarshalJSONIndent()
		if merr != nil {
			return merr
		}
		if err := writeFileAtomic(manifestPath, rawSigned, 0o644); err != nil {
			return err
		}
		sig = signed.Signature
	} else {
		sig, err = release.SignManifestDetached(m, priv)
		if err != nil {
			return err
		}
	}

	sigHex, err := release.EncodeSignatureHex(sig)
	if err != nil {
		return err
	}
	if outSig != "" {
		if err := writeFileAtomic(outSig, []byte(sigHex+"\n"), 0o644); err != nil {
			return err
		}
	}
	digest, _ := m.DigestSHA256()

	if *asJSON {
		res := map[string]any{
			"manifest":        manifestPath,
			"manifest_sha256": digest,
			"key_id":          keyID,
			"embedded":        *embedFlag,
			"signature":       sigHex,
		}
		if outSig != "" {
			res["sig_path"] = outSig
		}
		return writeJSON(stdout, res)
	}
	if outSig != "" {
		fmt.Fprintf(stdout, "Signed %s -> %s (key_id=%s sha256=%s)\n", manifestPath, outSig, keyID, digest)
	} else {
		fmt.Fprintf(stdout, "Signed %s embedded (key_id=%s sha256=%s)\n", manifestPath, keyID, digest)
	}
	return nil
}

func cmdVerify(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("verify", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	manifestFlag := fs.String("manifest", "", "path to release-manifest.json")
	sigFlag := fs.String("sig", "", "path to detached signature file (release-manifest.json.sig)")
	var pubFlag stringListFlag
	fs.Var(&pubFlag, "pub", "trusted Ed25519 public key(s) (hex/base64/PEM, file:<path>, or file path; repeatable)")
	tarballFlag := fs.String("tarball", "", "optional release tarball to verify SHA-256, safety, and binary digests")
	platformFlag := fs.String("platform", "", "platform key os/arch (defaults to host os/arch when --tarball is set)")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}

	manifestPath := strings.TrimSpace(*manifestFlag)
	if manifestPath == "" {
		return errors.New("--manifest is required")
	}
	trustedPubs, err := parseTrustedPublicKeys(pubFlag)
	if err != nil {
		return err
	}

	manifestBytes, err := os.ReadFile(filepath.Clean(manifestPath))
	if err != nil {
		return fmt.Errorf("read manifest %s: %w", manifestPath, err)
	}
	var detachedSig []byte
	if sigPath := strings.TrimSpace(*sigFlag); sigPath != "" {
		detachedSig, err = os.ReadFile(filepath.Clean(sigPath))
		if err != nil {
			return fmt.Errorf("read signature %s: %w", sigPath, err)
		}
		if len(strings.TrimSpace(string(detachedSig))) == 0 {
			return fmt.Errorf("signature file %s is empty", sigPath)
		}
	}

	m, err := release.VerifyManifestJSON(manifestBytes, detachedSig, trustedPubs...)
	if err != nil {
		return err
	}

	plat := strings.TrimSpace(*platformFlag)
	tarballPath := strings.TrimSpace(*tarballFlag)
	if tarballPath != "" && plat == "" {
		plat = runtime.GOOS + "/" + runtime.GOARCH
	}

	var verifiedBundle *release.PlatformBundle
	if plat != "" {
		bundle, ok := m.Platforms[plat]
		if !ok {
			return fmt.Errorf("platform %q not present in manifest %s", plat, manifestPath)
		}
		verifiedBundle = &bundle
	}

	if tarballPath != "" {
		tmpRoot, err := os.MkdirTemp("", "nectere-rel-verify-*")
		if err != nil {
			return fmt.Errorf("create temp verify dir: %w", err)
		}
		defer os.RemoveAll(tmpRoot)

		if _, err := release.ExtractAndVerifyBundle(tarballPath, tmpRoot, m.Version, *verifiedBundle); err != nil {
			return err
		}
	}

	digest, _ := m.DigestSHA256()
	if *asJSON {
		out := map[string]any{
			"verified":        true,
			"version":         m.Version,
			"channel":         m.Channel,
			"manifest_sha256": digest,
			"platforms":       len(m.Platforms),
		}
		if plat != "" {
			out["platform"] = plat
		}
		if tarballPath != "" {
			out["tarball"] = tarballPath
			out["binaries"] = len(verifiedBundle.Binaries)
		}
		return writeJSON(stdout, out)
	}

	if tarballPath != "" {
		fmt.Fprintf(stdout, "Verified manifest %s (%s/%s sha256=%s) and tarball %s (%s, %d binaries)\n",
			manifestPath, m.Channel, m.Version, digest, tarballPath, plat, len(verifiedBundle.Binaries))
	} else {
		fmt.Fprintf(stdout, "Verified manifest %s (%s/%s sha256=%s, %d platforms)\n",
			manifestPath, m.Channel, m.Version, digest, len(m.Platforms))
	}
	return nil
}

func cmdInspect(args []string, stdout io.Writer) error {
	fs := flag.NewFlagSet("inspect", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	manifestFlag := fs.String("manifest", "", "path to release-manifest.json")
	tarballFlag := fs.String("tarball", "", "optional tarball path to inspect")
	asJSON := fs.Bool("json", false, "output JSON")
	if err := fs.Parse(args); err != nil {
		return err
	}

	manifestPath := strings.TrimSpace(*manifestFlag)
	if manifestPath == "" && fs.NArg() == 1 && strings.TrimSpace(*tarballFlag) == "" {
		manifestPath = strings.TrimSpace(fs.Arg(0))
	} else if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments: %s", strings.Join(fs.Args(), " "))
	}
	tarballPath := strings.TrimSpace(*tarballFlag)
	if manifestPath == "" && tarballPath == "" {
		return errors.New("--manifest or --tarball is required")
	}

	var m *release.Manifest
	var manifestDigest string
	var hasDetachedSig bool
	var validationErr string
	if manifestPath != "" {
		raw, err := os.ReadFile(filepath.Clean(manifestPath))
		if err != nil {
			return fmt.Errorf("read manifest %s: %w", manifestPath, err)
		}
		parsed, err := release.ParseManifestJSON(raw)
		if err != nil {
			return err
		}
		if verr := parsed.ValidateUnsigned(); verr != nil {
			validationErr = verr.Error()
		} else {
			manifestDigest, _ = parsed.DigestSHA256()
		}
		if _, serr := os.Stat(manifestPath + ".sig"); serr == nil {
			hasDetachedSig = true
		}
		m = &parsed
	}

	var bundleInfo map[string]any
	if tarballPath != "" {
		sha, size, bins, err := release.InspectBundle(tarballPath)
		if err != nil {
			return err
		}
		bundleInfo = map[string]any{
			"path":     tarballPath,
			"sha256":   sha,
			"size":     size,
			"binaries": bins,
		}
	}

	if *asJSON {
		out := make(map[string]any)
		if m != nil {
			out["manifest"] = m
			out["manifest_sha256"] = manifestDigest
			out["has_embedded_sig"] = len(m.Signature) > 0
			out["has_detached_sig"] = hasDetachedSig
			if validationErr != "" {
				out["validation_error"] = validationErr
			}
		}
		if bundleInfo != nil {
			out["bundle"] = bundleInfo
		}
		return writeJSON(stdout, out)
	}

	if m != nil {
		fmt.Fprintf(stdout, "Version:         %s\n", m.Version)
		fmt.Fprintf(stdout, "Channel:         %s\n", m.Channel)
		fmt.Fprintf(stdout, "Schema:          %d\n", m.Schema)
		fmt.Fprintf(stdout, "Git SHA:         %s\n", m.GitSHA)
		if !m.BuiltAt.IsZero() {
			fmt.Fprintf(stdout, "Built At:        %s\n", m.BuiltAt.UTC().Format(time.RFC3339))
		}
		if m.MinProtoV > 0 {
			fmt.Fprintf(stdout, "Min Proto V:     %d\n", m.MinProtoV)
		}
		if manifestDigest != "" {
			fmt.Fprintf(stdout, "Manifest SHA256: %s\n", manifestDigest)
		}
		if validationErr != "" {
			fmt.Fprintf(stdout, "Validation Err:  %s\n", validationErr)
		}
		fmt.Fprintf(stdout, "Signature:       embedded=%t detached=%t key_id=%s\n",
			len(m.Signature) > 0, hasDetachedSig, m.KeyID)
		fmt.Fprintf(stdout, "Rollout:         mode=%s drain_timeout=%ds soak=%ds waves=%v\n",
			m.Rollout.Mode, m.Rollout.DrainTimeoutSec, m.Rollout.SoakSeconds, m.Rollout.Waves)

		plats := make([]string, 0, len(m.Platforms))
		for p := range m.Platforms {
			plats = append(plats, p)
		}
		sort.Strings(plats)
		for _, p := range plats {
			b := m.Platforms[p]
			fmt.Fprintf(stdout, "Platform %s:\n  URL:      %s\n  Size:     %d\n  SHA256:   %s\n  Binaries: %d\n",
				p, b.URL, b.Size, b.SHA256, len(b.Binaries))
			binNames := make([]string, 0, len(b.Binaries))
			for name := range b.Binaries {
				binNames = append(binNames, name)
			}
			sort.Strings(binNames)
			for _, name := range binNames {
				fmt.Fprintf(stdout, "    - %s: %s\n", name, b.Binaries[name])
			}
		}
	}
	if bundleInfo != nil {
		fmt.Fprintf(stdout, "Tarball %s: size=%d sha256=%s\n",
			bundleInfo["path"], bundleInfo["size"], bundleInfo["sha256"])
		bins := bundleInfo["binaries"].(map[string]string)
		names := make([]string, 0, len(bins))
		for n := range bins {
			names = append(names, n)
		}
		sort.Strings(names)
		for _, n := range names {
			fmt.Fprintf(stdout, "  - %s: %s\n", n, bins[n])
		}
	}
	return nil
}

type archiveFileEntry struct {
	relPath string
	srcPath string
	mode    int64
}

func buildReproducibleTarGz(outTar, binDir, assetsDir string) error {
	absBin, err := filepath.Abs(filepath.Clean(binDir))
	if err != nil {
		return fmt.Errorf("resolve --bin-dir %q: %w", binDir, err)
	}
	binInfo, err := os.Stat(absBin)
	if err != nil || !binInfo.IsDir() {
		return fmt.Errorf("--bin-dir %q must be an existing directory", binDir)
	}

	entries := make(map[string]archiveFileEntry)
	if err := filepath.WalkDir(absBin, func(p string, d fs.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		if d.Type()&os.ModeSymlink != 0 {
			return fmt.Errorf("symlinks not permitted in --bin-dir: %s", p)
		}
		if d.IsDir() {
			return nil
		}
		if !d.Type().IsRegular() {
			return fmt.Errorf("unsupported non-regular file in --bin-dir: %s", p)
		}
		rel, err := filepath.Rel(absBin, p)
		if err != nil {
			return err
		}
		slashRel := filepath.ToSlash(rel)
		if _, err := release.CleanSafeRelPath(slashRel); err != nil {
			return err
		}
		tarRel := slashRel
		if !strings.HasPrefix(tarRel, "bin/") {
			tarRel = path.Join("bin", slashRel)
		}
		entries[tarRel] = archiveFileEntry{
			relPath: tarRel,
			srcPath: p,
			mode:    0o755,
		}
		return nil
	}); err != nil {
		return err
	}
	if len(entries) == 0 {
		return fmt.Errorf("--bin-dir %q contains no regular files", binDir)
	}

	if assetsDir != "" {
		absAssets, err := filepath.Abs(filepath.Clean(assetsDir))
		if err != nil {
			return fmt.Errorf("resolve --assets-dir %q: %w", assetsDir, err)
		}
		assetsInfo, err := os.Stat(absAssets)
		if err != nil || !assetsInfo.IsDir() {
			return fmt.Errorf("--assets-dir %q must be an existing directory", assetsDir)
		}
		if err := filepath.WalkDir(absAssets, func(p string, d fs.DirEntry, walkErr error) error {
			if walkErr != nil {
				return walkErr
			}
			if d.Type()&os.ModeSymlink != 0 {
				return fmt.Errorf("symlinks not permitted in --assets-dir: %s", p)
			}
			if d.IsDir() {
				return nil
			}
			if !d.Type().IsRegular() {
				return fmt.Errorf("unsupported non-regular file in --assets-dir: %s", p)
			}
			rel, err := filepath.Rel(absAssets, p)
			if err != nil {
				return err
			}
			slashRel := filepath.ToSlash(rel)
			if _, err := release.CleanSafeRelPath(slashRel); err != nil {
				return err
			}
			if _, dup := entries[slashRel]; dup {
				return fmt.Errorf("asset path %q collides with binary path", slashRel)
			}
			info, err := d.Info()
			if err != nil {
				return err
			}
			mode := int64(0o644)
			if info.Mode()&0o111 != 0 {
				mode = 0o755
			}
			entries[slashRel] = archiveFileEntry{
				relPath: slashRel,
				srcPath: p,
				mode:    mode,
			}
			return nil
		}); err != nil {
			return err
		}
	}

	// Collect deterministic set of parent directories + sorted file paths.
	dirSet := make(map[string]struct{})
	filePaths := make([]string, 0, len(entries))
	for rel := range entries {
		filePaths = append(filePaths, rel)
		for dir := path.Dir(rel); dir != "." && dir != ""; dir = path.Dir(dir) {
			dirSet[dir] = struct{}{}
		}
	}
	dirs := make([]string, 0, len(dirSet))
	for d := range dirSet {
		dirs = append(dirs, d)
	}
	sort.Strings(dirs)
	sort.Strings(filePaths)

	cleanOut := filepath.Clean(outTar)
	outDir := filepath.Dir(cleanOut)
	if err := os.MkdirAll(outDir, 0o755); err != nil {
		return fmt.Errorf("create output directory %q: %w", outDir, err)
	}
	tmp, err := os.CreateTemp(outDir, "."+filepath.Base(cleanOut)+".tmp-*")
	if err != nil {
		return fmt.Errorf("create temp tarball: %w", err)
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()

	epoch := time.Unix(0, 0).UTC()
	gz, err := gzip.NewWriterLevel(tmp, gzip.BestCompression)
	if err != nil {
		_ = tmp.Close()
		return err
	}
	gz.Header.ModTime = epoch
	gz.Header.OS = 255 // unknown/reproducible

	tw := tar.NewWriter(gz)
	for _, d := range dirs {
		if err := tw.WriteHeader(&tar.Header{
			Name:     d,
			Typeflag: tar.TypeDir,
			Mode:     0o755,
			Uid:      0,
			Gid:      0,
			Uname:    "",
			Gname:    "",
			ModTime:  epoch,
			Format:   tar.FormatPAX,
		}); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			_ = tmp.Close()
			return err
		}
	}
	for _, rel := range filePaths {
		ent := entries[rel]
		if err := writeArchiveFile(tw, ent, epoch); err != nil {
			_ = tw.Close()
			_ = gz.Close()
			_ = tmp.Close()
			return err
		}
	}

	if err := tw.Close(); err != nil {
		_ = gz.Close()
		_ = tmp.Close()
		return err
	}
	if err := gz.Close(); err != nil {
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
	if err := os.Chmod(tmpName, 0o644); err != nil {
		return err
	}
	if err := os.Rename(tmpName, cleanOut); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func writeArchiveFile(tw *tar.Writer, ent archiveFileEntry, epoch time.Time) error {
	f, err := os.Open(ent.srcPath)
	if err != nil {
		return err
	}
	defer f.Close()

	info, err := f.Stat()
	if err != nil {
		return err
	}
	hdr := &tar.Header{
		Name:     ent.relPath,
		Typeflag: tar.TypeReg,
		Size:     info.Size(),
		Mode:     ent.mode,
		Uid:      0,
		Gid:      0,
		Uname:    "",
		Gname:    "",
		ModTime:  epoch,
		Format:   tar.FormatPAX,
	}
	if err := tw.WriteHeader(hdr); err != nil {
		return err
	}
	n, err := io.Copy(tw, f)
	if err != nil {
		return err
	}
	if n != info.Size() {
		return fmt.Errorf("short write for %s (%d != %d)", ent.relPath, n, info.Size())
	}
	return nil
}

func loadOptionalManifest(path string) (release.Manifest, bool, error) {
	raw, err := os.ReadFile(filepath.Clean(path))
	if errors.Is(err, os.ErrNotExist) {
		return release.Manifest{}, false, nil
	}
	if err != nil {
		return release.Manifest{}, false, fmt.Errorf("read manifest %s: %w", path, err)
	}
	m, err := release.ParseManifestJSON(raw)
	if err != nil {
		return release.Manifest{}, false, err
	}
	return m, true, nil
}

func loadOrParsePrivateKey(spec string) (ed25519.PrivateKey, error) {
	trimmed := strings.TrimSpace(spec)
	if trimmed == "" {
		return nil, fmt.Errorf("%w: empty private key", release.ErrInvalidKey)
	}
	if strings.HasPrefix(trimmed, "file:") {
		return release.LoadPrivateKey(strings.TrimSpace(strings.TrimPrefix(trimmed, "file:")))
	}
	if info, err := os.Stat(trimmed); err == nil && !info.IsDir() {
		return release.LoadPrivateKey(trimmed)
	}
	priv, err := release.ParsePrivateKey(trimmed)
	if err != nil {
		return nil, fmt.Errorf("load/parse private key %q: %w", trimmed, err)
	}
	return priv, nil
}

func parseTrustedPublicKeys(specs []string) ([]ed25519.PublicKey, error) {
	var keys []ed25519.PublicKey
	for _, raw := range specs {
		for _, part := range strings.Split(raw, ",") {
			item := strings.TrimSpace(part)
			if item == "" {
				continue
			}
			if strings.HasPrefix(item, "file:") {
				k, err := release.LoadPublicKey(strings.TrimSpace(strings.TrimPrefix(item, "file:")))
				if err != nil {
					return nil, err
				}
				keys = append(keys, k)
				continue
			}
			if info, err := os.Stat(item); err == nil && !info.IsDir() {
				k, err := release.LoadPublicKey(item)
				if err != nil {
					return nil, err
				}
				keys = append(keys, k)
				continue
			}
			k, err := release.ParsePublicKey(item)
			if err != nil {
				return nil, err
			}
			keys = append(keys, k)
		}
	}
	if len(keys) == 0 {
		return nil, fmt.Errorf("%w: --pub is required", release.ErrInvalidKey)
	}
	return keys, nil
}

func parseIntCSV(raw string) ([]int, error) {
	trimmed := strings.TrimSpace(raw)
	if trimmed == "" {
		return nil, nil
	}
	parts := strings.Split(trimmed, ",")
	out := make([]int, 0, len(parts))
	for _, part := range parts {
		p := strings.TrimSpace(part)
		if p == "" {
			continue
		}
		v, err := strconv.Atoi(p)
		if err != nil {
			return nil, fmt.Errorf("bad integer %q: %w", p, err)
		}
		out = append(out, v)
	}
	return out, nil
}

func isPlatformPair(s string) bool {
	parts := strings.Split(s, "/")
	return len(parts) == 2 && strings.TrimSpace(parts[0]) != "" && strings.TrimSpace(parts[1]) != ""
}

func writeFileAtomic(targetPath string, data []byte, mode os.FileMode) error {
	clean := filepath.Clean(targetPath)
	dir := filepath.Dir(clean)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(dir, "."+filepath.Base(clean)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	cleanup := true
	defer func() {
		if cleanup {
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(mode); err != nil {
		_ = tmp.Close()
		return err
	}
	if _, err := tmp.Write(data); err != nil {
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
	if err := os.Rename(tmpName, clean); err != nil {
		return err
	}
	cleanup = false
	return nil
}

func writeJSON(w io.Writer, v any) error {
	enc := json.NewEncoder(w)
	enc.SetIndent("", "  ")
	return enc.Encode(v)
}
