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
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"slices"
	"strings"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/internal/compute"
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
	Peer     string `json:"peer"`
	DaemonID string `json:"daemon_id"`
	Pins     Pins   `json:"pins"`
}

type Config struct {
	Dir           string                   `json:"dir"`
	Credential    string                   `json:"credential"`
	Machine       fabrica.Machine          `json:"machine"`
	Profile       compute.Profile          `json:"profile"`
	Peer          string                   `json:"peer,omitempty"`
	DaemonID      string                   `json:"daemon_id,omitempty"`
	Pins          Pins                     `json:"pins,omitzero"`
	Peers         []PeerConfig             `json:"peers,omitempty"`
	Enabled       bool                     `json:"enabled"`
	TelemetryFile string                   `json:"telemetry_file,omitempty"`
	Quotas        []compute.QuotaAuthority `json:"quotas,omitempty"`
}

// AllPeers returns the configured compute peers in declaration order.
// Single-peer configs using top-level peer/daemon_id/pins return a one-element slice.
func (c Config) AllPeers() []PeerConfig {
	if len(c.Peers) > 0 {
		return slices.Clone(c.Peers)
	}
	if c.Peer != "" || c.DaemonID != "" || c.Pins.Party.PartyID != "" || c.Pins.Party.PublicKey != "" || len(c.Pins.Grant) != 0 || len(c.Pins.Builder.Signing) != 0 {
		return []PeerConfig{{Peer: c.Peer, DaemonID: c.DaemonID, Pins: c.Pins}}
	}
	return nil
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
	return strings.Contains(stderr, "unrecognized option '--user'") || strings.Contains(stderr, "unknown option")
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
	p := c.Profile
	if err := p.Spec.Validate(); err != nil {
		return err
	}
	if p.Name == "" || !slices.Contains([]string{compute.Cooperative, compute.Isolated}, p.Isolation) || p.MaxCharge < 0 {
		return errors.New("invalid compute profile")
	}
	st, err := os.Lstat(c.Dir)
	if err != nil || !st.IsDir() || st.Mode().Perm()&0077 != 0 || !filepath.IsAbs(c.Dir) {
		return errors.New("compute state needs a private directory")
	}
	dir, err := filepath.EvalSymlinks(c.Dir)
	if err != nil || dir != c.Dir {
		return errors.New("use a canonical compute state directory")
	}
	ws, err := filepath.EvalSymlinks(p.Spec.Workspace)
	if err != nil || ws != p.Spec.Workspace || dir == ws || strings.HasPrefix(dir, ws+"/") || strings.HasPrefix(ws, dir+"/") {
		return errors.New("use a separate canonical compute workspace")
	}
	for _, o := range p.Outputs {
		if !filepath.IsLocal(o) || o == "." || filepath.Clean(o) != o || !slices.ContainsFunc(p.Spec.WriteDirs, func(d string) bool { return strings.HasPrefix(o, d+"/") }) {
			return errors.New("outputs must be below an approved write directory")
		}
	}
	// One dedicated workspace per authority. A profile consumes the entire
	// machine allocation so that two builds can never mix their outputs.
	if c.Machine.CPUMilli <= 0 || c.Machine.CPUMilli != int64(p.Spec.CPUPercent)*10 || p.Spec.MemoryBytes%(1<<20) != 0 || c.Machine.MemoryMiB != p.Spec.MemoryBytes>>20 || len(c.Machine.Accelerators) != 0 {
		return errors.New("inventory must match the approved one-slot profile")
	}
	if err := fabrica.ValidateInventory(fabrica.Inventory{Machines: []fabrica.Machine{c.Machine}}); err != nil {
		return err
	}
	hasSingle := c.Peer != "" || c.DaemonID != "" || c.Pins.Party.PartyID != "" || c.Pins.Party.PublicKey != "" || len(c.Pins.Grant) != 0 || len(c.Pins.Builder.Signing) != 0
	if len(c.Peers) > 0 && hasSingle {
		return errors.New("configure either peer or peers, not both")
	}
	peers := c.AllPeers()
	if len(peers) == 0 {
		return errors.New("invalid compute peer pins")
	}
	seenPeer := make(map[string]bool, len(peers))
	seenParty := make(map[string]bool, len(peers))
	seenDaemon := make(map[string]bool, len(peers))
	seenPartyKey := make(map[string]bool, len(peers))
	seenGrant := make(map[string]bool, len(peers))
	seenBuilder := make(map[string]bool, len(peers))
	for _, pc := range peers {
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
