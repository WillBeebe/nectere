// Package exchange connects the private local compute authority to an
// authenticated Comlink circuit. It is disabled until explicitly configured.
package exchange

import (
	"bytes"
	"crypto/ed25519"
	"crypto/rand"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math"
	"math/bits"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/internal/compute"
	"github.com/WillBeebe/nectere/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/chargeledger"
	"github.com/WillBeebe/nexum/v3/nex"
	"github.com/WillBeebe/pactum"
)

const ConfigEnv = "NECTERE_COMPUTE_CONFIG"

type Pins struct {
	Party   pactum.PublicKeyDoc `json:"party"`
	Grant   ed25519.PublicKey   `json:"grant"`
	Builder nex.Public          `json:"builder"`
}

type PeerConfig struct {
	Peer        string                     `json:"peer"`
	DaemonID    string                     `json:"daemon_id"`
	Pins        Pins                       `json:"pins"`
	Reciprocity *compute.ReciprocityPolicy `json:"reciprocity,omitempty"`
}

type Config struct {
	Dir                string                     `json:"dir"`
	Credential         string                     `json:"credential"`
	Machine            fabrica.Machine            `json:"machine"`
	Profile            compute.Profile            `json:"profile,omitzero"`
	Profiles           []compute.Profile          `json:"profiles,omitempty"`
	WorkspaceRoot      string                     `json:"workspace_root,omitempty"`
	MaxConcurrent      int                        `json:"max_concurrent,omitempty"`
	ArtifactDir        string                     `json:"artifact_dir,omitempty"`
	MaxArtifactBytes   int64                      `json:"max_artifact_bytes,omitempty"`
	DefaultReciprocity *compute.ReciprocityPolicy `json:"default_reciprocity,omitempty"`
	Peer               string                     `json:"peer,omitempty"`
	DaemonID           string                     `json:"daemon_id,omitempty"`
	Pins               Pins                       `json:"pins,omitzero"`
	Peers              []PeerConfig               `json:"peers,omitempty"`
	Enabled            bool                       `json:"enabled"`
	TelemetryFile      string                     `json:"telemetry_file,omitempty"`
	Quotas             []compute.QuotaAuthority   `json:"quotas,omitempty"`
}

// AllPeers returns the configured compute peers in declaration order.
// Single-peer configs using top-level peer/daemon_id/pins return a one-element slice.
func (c Config) AllPeers() []PeerConfig {
	if len(c.Peers) > 0 {
		out := make([]PeerConfig, len(c.Peers))
		for i, pc := range c.Peers {
			out[i] = clonePeerConfig(pc)
		}
		return out
	}
	if c.Peer != "" || c.DaemonID != "" || c.Pins.Party.PartyID != "" || c.Pins.Party.PublicKey != "" || len(c.Pins.Grant) != 0 || len(c.Pins.Builder.Signing) != 0 {
		return []PeerConfig{clonePeerConfig(PeerConfig{Peer: c.Peer, DaemonID: c.DaemonID, Pins: c.Pins})}
	}
	return nil
}

// AllProfiles returns defensive copies of all configured profiles in declaration order.
// Single-profile configs using top-level profile return a one-element slice.
func (c Config) AllProfiles() []compute.Profile {
	if len(c.Profiles) > 0 {
		out := make([]compute.Profile, len(c.Profiles))
		for i, p := range c.Profiles {
			out[i] = cloneProfile(p)
		}
		return out
	}
	if hasSingleProfile(c.Profile) {
		return []compute.Profile{cloneProfile(c.Profile)}
	}
	return nil
}

// ResolveProfile selects a configured profile by exact name.
// When name is empty, it succeeds only when exactly one profile is configured.
func (c Config) ResolveProfile(name string) (compute.Profile, error) {
	profiles := c.AllProfiles()
	if len(profiles) == 0 {
		return compute.Profile{}, errors.New("no compute profiles configured")
	}
	name = strings.TrimSpace(name)
	if name == "" {
		if len(profiles) == 1 {
			return profiles[0], nil
		}
		names := make([]string, 0, len(profiles))
		for _, p := range profiles {
			names = append(names, p.Name)
		}
		slices.Sort(names)
		return compute.Profile{}, fmt.Errorf("multiple compute profiles configured; specify --profile (%s)", strings.Join(names, ", "))
	}
	for _, p := range profiles {
		if p.Name == name {
			return p, nil
		}
	}
	return compute.Profile{}, fmt.Errorf("unknown compute profile %q", name)
}

func (c Config) usesMultiProfileMode() bool {
	return len(c.Profiles) > 0 || c.MaxConcurrent > 1 || c.WorkspaceRoot != ""
}

func (c Config) effectiveMaxConcurrent() int {
	if c.MaxConcurrent <= 0 {
		return 1
	}
	return c.MaxConcurrent
}

func (c Config) reciprocityFor(pc PeerConfig) *compute.ReciprocityPolicy {
	if pc.Reciprocity != nil {
		return cloneReciprocityPolicy(pc.Reciprocity)
	}
	return cloneReciprocityPolicy(c.DefaultReciprocity)
}

func (c Config) hasAnyReciprocity() bool {
	if c.DefaultReciprocity != nil {
		return true
	}
	for _, pc := range c.AllPeers() {
		if pc.Reciprocity != nil {
			return true
		}
	}
	return false
}

func hasSingleProfile(p compute.Profile) bool {
	return p.Name != "" || p.Isolation != "" || len(p.Outputs) != 0 || p.MaxCharge != 0 ||
		p.Spec.Workspace != "" || len(p.Spec.Command) != 0 || len(p.Spec.WriteDirs) != 0 ||
		p.Spec.MemoryBytes != 0 || p.Spec.CPUPercent != 0 || p.Spec.TimeoutSeconds != 0 ||
		len(p.Spec.Accelerators) != 0 || p.Spec.MaxOpenFiles != 0
}

func cloneProfile(p compute.Profile) compute.Profile {
	out := p
	out.Outputs = slices.Clone(p.Outputs)
	out.Spec.Command = slices.Clone(p.Spec.Command)
	out.Spec.WriteDirs = slices.Clone(p.Spec.WriteDirs)
	out.Spec.Accelerators = slices.Clone(p.Spec.Accelerators)
	return out
}

func clonePeerConfig(pc PeerConfig) PeerConfig {
	out := pc
	out.Pins.Grant = slices.Clone(pc.Pins.Grant)
	out.Pins.Builder.Signing = slices.Clone(pc.Pins.Builder.Signing)
	out.Reciprocity = cloneReciprocityPolicy(pc.Reciprocity)
	return out
}

func cloneReciprocityPolicy(p *compute.ReciprocityPolicy) *compute.ReciprocityPolicy {
	if p == nil {
		return nil
	}
	cp := *p
	return &cp
}

func profileQuotesFrom(profiles []compute.Profile) []compute.ProfileQuote {
	if len(profiles) == 0 {
		return nil
	}
	out := make([]compute.ProfileQuote, len(profiles))
	for i, p := range profiles {
		out[i] = compute.ProfileQuote{
			Name:           p.Name,
			Isolation:      p.Isolation,
			CPUMilli:       int64(p.Spec.CPUPercent) * 10,
			MemoryMiB:      p.Spec.MemoryBytes >> 20,
			TimeoutSeconds: p.Spec.TimeoutSeconds,
			MaxCharge:      p.MaxCharge,
			Outputs:        slices.Clone(p.Outputs),
		}
	}
	return out
}

// PeerByNumber looks up a configured peer by its 128-character Comlink number.
func (c Config) PeerByNumber(num string) (PeerConfig, bool) {
	for _, pc := range c.AllPeers() {
		if pc.Peer == num {
			return pc, true
		}
	}
	return PeerConfig{}, false
}

func (c Config) peerByParty(partyID string) (PeerConfig, bool) {
	for _, pc := range c.AllPeers() {
		if pc.Pins.Party.PartyID == partyID {
			return pc, true
		}
	}
	return PeerConfig{}, false
}

// ResolvePeer selects a configured peer by party ID or Comlink number.
// When target is empty, it succeeds only when exactly one peer is configured.
func (c Config) ResolvePeer(target string) (PeerConfig, error) {
	peers := c.AllPeers()
	if len(peers) == 0 {
		return PeerConfig{}, errors.New("no compute peers configured")
	}
	target = strings.TrimSpace(target)
	if target == "" {
		if len(peers) == 1 {
			return peers[0], nil
		}
		names := make([]string, 0, len(peers))
		for _, pc := range peers {
			names = append(names, pc.Pins.Party.PartyID)
		}
		slices.Sort(names)
		return PeerConfig{}, fmt.Errorf("multiple compute peers configured; specify --peer (%s)", strings.Join(names, ", "))
	}
	for _, pc := range peers {
		if pc.Pins.Party.PartyID == target || pc.Peer == target {
			return pc, nil
		}
	}
	return PeerConfig{}, fmt.Errorf("unknown compute peer %q", target)
}

type secrets struct {
	Party   pactum.Keypair
	Grant   ed25519.PrivateKey
	Builder nex.Identity
}

func newKeys(id string) (secrets, error) {
	var k secrets
	var err error
	if k.Party, err = pactum.GenerateKeypair(id); err != nil {
		return k, err
	}
	if _, k.Grant, err = ed25519.GenerateKey(rand.Reader); err != nil {
		return k, err
	}
	k.Builder, err = nex.NewIdentity()
	return k, err
}

func (k secrets) public() (Pins, error) {
	pub, err := k.Builder.Public()
	if err != nil || len(k.Grant) != ed25519.PrivateKeySize || !bytes.Equal(k.Grant, ed25519.NewKeyFromSeed(k.Grant[:32])) {
		return Pins{}, errors.New("invalid compute keys")
	}
	return Pins{k.Party.PublicDoc(), k.Grant.Public().(ed25519.PublicKey), pub}, nil
}

func (p Pins) valid() bool {
	key, err := base64.StdEncoding.Strict().DecodeString(p.Party.PublicKey)
	return err == nil && len(key) == ed25519.PublicKeySize && p.Party.PartyID != "" && p.Party.Schema == pactum.PublicKeySchema && len(p.Grant) == ed25519.PublicKeySize && p.Builder.Validate() == nil &&
		!bytes.Equal(key, p.Grant) && !bytes.Equal(key, p.Builder.Signing) && !bytes.Equal(p.Grant, p.Builder.Signing)
}

// Keygen never prints a private key or places one in a process argument.
// On Darwin use a random Keychain item name. Linux uses a user-encrypted
// systemd credential, decrypted by the service account at startup.
func Keygen(id, credential string) (Pins, error) {
	k, err := newKeys(id)
	if err != nil {
		return Pins{}, err
	}
	raw, err := json.Marshal(k)
	if err != nil {
		return Pins{}, err
	}
	switch runtime.GOOS {
	case "darwin":
		if !keychainName(credential) {
			return Pins{}, errors.New("expected keychain:<32 hex digits>")
		}
		cmd := exec.Command("/usr/bin/security", "-i")
		cmd.Stdin = strings.NewReader(fmt.Sprintf("add-generic-password -s nectere.compute -a %s -w %s\n", credential, base64.StdEncoding.EncodeToString(raw)))
		if err := cmd.Run(); err != nil {
			return Pins{}, fmt.Errorf("store in Keychain: %w", err)
		}
	case "linux":
		if !filepath.IsAbs(credential) {
			return Pins{}, errors.New("expected absolute credential path")
		}
		data, err := sealLinuxCredential(credential, raw)
		if err != nil {
			return Pins{}, err
		}
		f, err := os.OpenFile(credential, os.O_CREATE|os.O_EXCL|os.O_WRONLY, 0600)
		if err != nil {
			return Pins{}, err
		}
		_, err = f.Write(data)
		if err = errors.Join(err, f.Close()); err != nil {
			return Pins{}, err
		}
	default:
		return Pins{}, errors.New("unsupported compute host")
	}
	got, err := loadKeys(credential)
	if err != nil || !bytes.Equal(got.Grant, k.Grant) {
		return Pins{}, errors.New("credential readback failed")
	}
	return k.public()
}

func keychainName(s string) bool {
	b, err := hex.DecodeString(strings.TrimPrefix(s, "keychain:"))
	return strings.HasPrefix(s, "keychain:") && err == nil && len(b) == 16
}

func loadKeys(name string) (secrets, error) {
	var raw []byte
	var err error
	switch {
	case runtime.GOOS == "darwin" && keychainName(name):
		raw, err = exec.Command("/usr/bin/security", "find-generic-password", "-s", "nectere.compute", "-a", name, "-w").Output()
		if err == nil {
			raw, err = base64.StdEncoding.DecodeString(strings.TrimSpace(string(raw)))
		}
	case runtime.GOOS == "linux" && filepath.IsAbs(name):
		raw, err = loadLinuxCredential(name)
	default:
		return secrets{}, errors.New("invalid credential location")
	}
	var k secrets
	if err != nil || json.Unmarshal(raw, &k) != nil {
		return secrets{}, errors.New("compute credential unavailable")
	}
	return k, nil
}

func checkPrivateParent(path string) error {
	st, err := os.Lstat(filepath.Dir(path))
	if err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return errors.New("compute credential parent directory must be private (0700)")
	}
	return nil
}

func systemdUserFlagUnsupported(stderr string) bool {
	san := sanitizeASCIISubstring(stderr)
	if len(san) <= 2048 {
		in := DefaultDecideSystemdUserFlagUnsupportedInput()
		in.Stderr = san
		res, err := DecideSystemdUserFlagUnsupported(in)
		return err == nil && res == "yes"
	}
	const step = 2048 - 32
	for off := 0; off < len(san); off += step {
		end := min(off+2048, len(san))
		in := DefaultDecideSystemdUserFlagUnsupportedInput()
		in.Stderr = san[off:end]
		if res, err := DecideSystemdUserFlagUnsupported(in); err == nil && res == "yes" {
			return true
		}
		if end == len(san) {
			break
		}
	}
	return false
}

func sanitizeASCIISubstring(s string) string {
	for i := range len(s) {
		if s[i] < 0x20 || s[i] > 0x7e {
			b := []byte(s)
			for j := i; j < len(b); j++ {
				if b[j] < 0x20 || b[j] > 0x7e {
					b[j] = '|'
				}
			}
			return string(b)
		}
	}
	return s
}

func sealLinuxCredential(path string, raw []byte) ([]byte, error) {
	cmd := exec.Command("/usr/bin/systemd-creds", "--user", "--name=nectere.compute", "encrypt", "-", "-")
	cmd.Stdin = bytes.NewReader(raw)
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	encrypted, err := cmd.Output()
	if err == nil {
		return encrypted, nil
	}
	if systemdUserFlagUnsupported(stderr.String()) {
		if perr := checkPrivateParent(path); perr != nil {
			return nil, perr
		}
		return raw, nil
	}
	return nil, fmt.Errorf("encrypt systemd credential: %w", err)
}

func loadLinuxCredential(path string) ([]byte, error) {
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
		return nil, errors.New("compute credential must be a private regular file")
	}
	cmd := exec.Command("/usr/bin/systemd-creds", "--user", "--name=nectere.compute", "decrypt", path, "-")
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	raw, err := cmd.Output()
	if err == nil {
		return raw, nil
	}
	if systemdUserFlagUnsupported(stderr.String()) {
		if perr := checkPrivateParent(path); perr != nil {
			return nil, perr
		}
		return os.ReadFile(path)
	}
	return nil, err
}

func decode(data []byte, v any) error {
	d := json.NewDecoder(bytes.NewReader(data))
	d.DisallowUnknownFields()
	if err := d.Decode(v); err != nil {
		return err
	}
	if d.Decode(new(any)) != io.EOF {
		return errors.New("trailing JSON")
	}
	return nil
}

// User settings are policy, so reject ambiguous keys before encoding/json
// can silently merge objects or overwrite an earlier authorization flag.
func checkConfigValue(d *json.Decoder, depth int) error {
	if depth > 32 {
		return errors.New("configuration nesting too deep")
	}
	token, err := d.Token()
	if err != nil {
		return err
	}
	switch token {
	case json.Delim('{'), json.Delim('['):
		seen := make(map[string]bool)
		for d.More() {
			if token == json.Delim('{') {
				k, err := d.Token()
				key, ok := k.(string)
				if err != nil || !ok || key == "" || strings.ContainsRune(key, '\uFFFD') {
					return errors.New("invalid configuration key")
				}
				folded := strings.ToUpper(key)
				if seen[folded] || (depth == 0 && key != strings.ToLower(key)) {
					return fmt.Errorf("ambiguous configuration key %q", key)
				}
				seen[folded] = true
			}
			if err := checkConfigValue(d, depth+1); err != nil {
				return err
			}
		}
		_, err = d.Token()
		return err
	case nil:
		return errors.New("null compute setting")
	default:
		if s, ok := token.(string); ok && strings.ContainsRune(s, '\uFFFD') {
			return errors.New("invalid configuration text")
		}
	}
	return nil
}

func Load(path string) (Config, error) {
	var c Config
	st, err := os.Lstat(path)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 || st.Size() > 65536 {
		return c, errors.New("compute configuration must be a private regular file")
	}
	data, err := os.ReadFile(path)
	if err != nil {
		return c, err
	}
	decoder := json.NewDecoder(bytes.NewReader(data))
	decoder.UseNumber()
	if err := checkConfigValue(decoder, 0); err != nil {
		return c, err
	}
	if err := decode(data, &c); err != nil {
		return c, err
	}
	return c, c.validate()
}

func (c Config) validate() error {
	authorities := make(map[[2]string]bool)
	for _, q := range c.Quotas {
		bucket := [2]string{q.Account, q.Bucket}
		if authorities[bucket] || q.Provider != c.Machine.ID {
			return errors.New("expected one local quota authority per account and bucket")
		}
		authorities[bucket] = true
	}
	hasSingleProf := hasSingleProfile(c.Profile)
	if len(c.Profiles) > 0 && hasSingleProf {
		return errors.New("configure either profile or profiles, not both")
	}
	profiles := c.AllProfiles()
	if len(profiles) == 0 {
		return errors.New("invalid compute profile")
	}
	if c.MaxConcurrent < 0 {
		return errors.New("max_concurrent must be non-negative")
	}
	if c.MaxArtifactBytes < 0 {
		return errors.New("max_artifact_bytes must be non-negative")
	}
	if c.MaxConcurrent > 1 && c.WorkspaceRoot == "" {
		return errors.New("workspace_root is required when max_concurrent exceeds 1")
	}
	if c.DefaultReciprocity != nil {
		if err := validateReciprocityPolicy(*c.DefaultReciprocity); err != nil {
			return fmt.Errorf("invalid default_reciprocity: %w", err)
		}
	}
	dir, err := checkCanonicalPrivateDir(c.Dir, "compute state")
	if err != nil {
		return err
	}
	var wsRoot string
	if c.WorkspaceRoot != "" {
		wsRoot, err = checkCanonicalPrivateDir(c.WorkspaceRoot, "workspace_root")
		if err != nil {
			return err
		}
		if pathsOverlap(dir, wsRoot) {
			return errors.New("workspace_root must be separate from compute state directory")
		}
	}
	var artifactDir string
	if c.ArtifactDir != "" {
		artifactDir, err = checkCanonicalPrivateDir(c.ArtifactDir, "artifact_dir")
		if err != nil {
			return err
		}
		if artifactDir == dir || (wsRoot != "" && pathsOverlap(wsRoot, artifactDir)) {
			return errors.New("artifact_dir must be separate from compute state root and workspace_root")
		}
	}
	if err := fabrica.ValidateInventory(fabrica.Inventory{Machines: []fabrica.Machine{c.Machine}}); err != nil {
		return err
	}
	multiMode := c.usesMultiProfileMode()
	seenProfile := make(map[string]bool, len(profiles))
	expectedIsolation := profiles[0].Isolation
	for _, p := range profiles {
		if err := p.Spec.Validate(); err != nil {
			return err
		}
		if p.Name == "" || p.Name != strings.TrimSpace(p.Name) || strings.IndexByte(p.Name, 0) >= 0 || !slices.Contains([]string{compute.Cooperative, compute.Isolated}, p.Isolation) || p.MaxCharge < 0 {
			return errors.New("invalid compute profile")
		}
		if p.Isolation != expectedIsolation {
			return fmt.Errorf("all compute profiles must use the same isolation (%q uses %q, expected %q)", p.Name, p.Isolation, expectedIsolation)
		}
		if seenProfile[p.Name] {
			return fmt.Errorf("duplicate compute profile %q", p.Name)
		}
		seenProfile[p.Name] = true

		ws, err := filepath.EvalSymlinks(p.Spec.Workspace)
		if err != nil || ws != p.Spec.Workspace || pathsOverlap(dir, ws) {
			return errors.New("use a separate canonical compute workspace")
		}
		if wsRoot != "" && pathsOverlap(wsRoot, ws) {
			return errors.New("compute workspace must be separate from workspace_root")
		}
		if artifactDir != "" && pathsOverlap(artifactDir, ws) {
			return errors.New("compute workspace must be separate from artifact_dir")
		}
		for _, o := range p.Outputs {
			if !filepath.IsLocal(o) || o == "." || filepath.Clean(o) != o || !slices.ContainsFunc(p.Spec.WriteDirs, func(d string) bool { return strings.HasPrefix(o, d+"/") }) {
				return errors.New("outputs must be below an approved write directory")
			}
		}
		if int64(p.Spec.CPUPercent) > 1<<50 || p.Spec.MemoryBytes%(1<<20) != 0 {
			return errors.New("invalid compute profile resources")
		}
		cpuMilli := int64(p.Spec.CPUPercent) * 10
		memMiB := p.Spec.MemoryBytes >> 20
		if !multiMode {
			// One dedicated workspace per authority. A profile consumes the entire
			// machine allocation so that two builds can never mix their outputs.
			if c.Machine.CPUMilli <= 0 || c.Machine.CPUMilli != cpuMilli || c.Machine.MemoryMiB != memMiB || len(c.Machine.Accelerators) != 0 || len(p.Spec.Accelerators) != 0 {
				return errors.New("inventory must match the approved one-slot profile")
			}
		} else {
			if c.Machine.CPUMilli <= 0 || cpuMilli > c.Machine.CPUMilli || c.Machine.MemoryMiB <= 0 || memMiB > c.Machine.MemoryMiB {
				return fmt.Errorf("profile %q exceeds machine inventory", p.Name)
			}
			if !profileAcceleratorsFitMachine(p.Spec.Accelerators, c.Machine) {
				return fmt.Errorf("profile %q accelerators exceed machine inventory", p.Name)
			}
		}
	}
	hasSingle := c.Peer != "" || c.DaemonID != "" || c.Pins.Party.PartyID != "" || c.Pins.Party.PublicKey != "" || len(c.Pins.Grant) != 0 || len(c.Pins.Builder.Signing) != 0
	if len(c.Peers) > 0 && hasSingle {
		return errors.New("configure either peer or peers, not both")
	}
	peers := c.AllPeers()
	if len(peers) == 0 && c.Enabled {
		return errors.New("invalid compute peer pins")
	}
	seenPeer := make(map[string]bool, len(peers))
	seenParty := make(map[string]bool, len(peers))
	seenDaemon := make(map[string]bool, len(peers))
	seenPartyKey := make(map[string]bool, len(peers))
	seenGrant := make(map[string]bool, len(peers))
	seenBuilder := make(map[string]bool, len(peers))
	for _, pc := range peers {
		if pc.Reciprocity != nil {
			if err := validateReciprocityPolicy(*pc.Reciprocity); err != nil {
				return fmt.Errorf("invalid reciprocity policy for peer %q: %w", pc.Pins.Party.PartyID, err)
			}
		}
		if _, err := hex.DecodeString(pc.DaemonID); err != nil || len(pc.DaemonID) != 64 || len(pc.Peer) != 128 || !pc.Pins.valid() || pc.Pins.Party.PartyID == c.Machine.ID {
			return errors.New("invalid compute peer pins")
		}
		grantKey := string(pc.Pins.Grant)
		builderID := pc.Pins.Builder.ID()
		if seenPeer[pc.Peer] || seenParty[pc.Pins.Party.PartyID] || seenDaemon[pc.DaemonID] || seenPartyKey[pc.Pins.Party.PublicKey] || seenGrant[grantKey] || seenBuilder[builderID] {
			return errors.New("duplicate compute peer configuration")
		}
		seenPeer[pc.Peer] = true
		seenParty[pc.Pins.Party.PartyID] = true
		seenDaemon[pc.DaemonID] = true
		seenPartyKey[pc.Pins.Party.PublicKey] = true
		seenGrant[grantKey] = true
		seenBuilder[builderID] = true
	}
	return nil
}

func checkCanonicalPrivateDir(p, label string) (string, error) {
	if strings.IndexByte(p, 0) >= 0 || !filepath.IsAbs(p) {
		return "", fmt.Errorf("%s needs a private directory", label)
	}
	st, err := os.Lstat(p)
	if err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 {
		return "", fmt.Errorf("%s needs a private directory", label)
	}
	realPath, err := filepath.EvalSymlinks(p)
	if err != nil || realPath != p {
		return "", fmt.Errorf("use a canonical %s directory", label)
	}
	return realPath, nil
}

func pathsOverlap(a, b string) bool {
	if a == "" || b == "" {
		return false
	}
	sep := string(filepath.Separator)
	return a == b || strings.HasPrefix(a, b+sep) || strings.HasPrefix(b, a+sep)
}

func validateReciprocityPolicy(p compute.ReciprocityPolicy) error {
	if p.Resource != "" {
		if len(p.Resource) > 256 || !utf8.ValidString(p.Resource) || p.Resource != strings.TrimSpace(p.Resource) {
			return errors.New("invalid reciprocity resource name")
		}
		for _, r := range p.Resource {
			if r == 0 || unicode.IsControl(r) {
				return errors.New("invalid reciprocity resource name")
			}
		}
	}
	total, carry := bits.Add64(p.LocalCreditLimit, p.PeerCreditLimit, 0)
	if carry != 0 || total == 0 || total > chargeledger.MaxChargeAmount || p.LocalCreditLimit > math.MaxInt64 || p.PeerCreditLimit > math.MaxInt64 {
		return errors.New("reciprocity credit supply out of range")
	}
	return nil
}

func profileAcceleratorsFitMachine(specAccels []leaseworker.AcceleratorSpec, machine fabrica.Machine) bool {
	if len(specAccels) == 0 {
		return true
	}
	if len(machine.Accelerators) == 0 {
		return false
	}
	m := machine
	m.Cordoned = false
	m.Cost = fabrica.CostModel{}
	if m.ID == "" {
		m.ID = "validate"
	}
	sched, err := fabrica.NewScheduler(fabrica.Inventory{Machines: []fabrica.Machine{m}})
	if err != nil {
		return false
	}
	reqs := make([]fabrica.AcceleratorRequirement, len(specAccels))
	for i, a := range specAccels {
		reqs[i] = fabrica.AcceleratorRequirement{Model: a.Model, Count: a.Count, MinVRAMMiB: a.MinVRAMMiB}
	}
	_, err = sched.Reserve(fabrica.ReserveRequest{
		RequestID:       "validate-profile",
		Owner:           "validate",
		AllowedMachines: []string{m.ID},
		CPUMilli:        1,
		MemoryMiB:       1,
		Accelerators:    reqs,
		DurationSeconds: 1,
	})
	return err == nil
}
