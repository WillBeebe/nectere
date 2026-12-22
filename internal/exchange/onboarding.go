package exchange

import (
	"bytes"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"github.com/WillBeebe/fabrica"
	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/leaseworker"
	"github.com/WillBeebe/nexum/v3/nex"
	"golang.org/x/sys/unix"
)

// PeerCardSchema identifies public-only peer-card JSON documents shared during onboarding.
const PeerCardSchema = "nectere-compute/peer-card/v1"

// PeerBundleSchema identifies public-only multi-host peer-bundle JSON documents.
const PeerBundleSchema = "nectere-compute/peer-bundle/v1"

const (
	maxPeerDocumentBytes  = 2 << 20
	maxComlinkPolicyBytes = 256 << 10
	maxComlinkPolicyPeers = 128
	maxJSONScanDepth      = 32
)

// PeerBundle contains strictly public PeerCard entries for one operator's fleet
// so multi-host pairing exchanges one JSON document instead of N*M cards.
type PeerBundle struct {
	Schema   string     `json:"schema"`
	Operator string     `json:"operator,omitempty"`
	Cards    []PeerCard `json:"cards"`
}

// ComlinkPolicy mirrors Comlink's admission.CallPolicy JSON document.
type ComlinkPolicy struct {
	Incoming     bool     `json:"incoming"`
	AllowUnknown bool     `json:"allow_unknown"`
	Allowed      []string `json:"allowed"`
	Blocked      []string `json:"blocked"`
}

// PeerCard contains strictly public identity, endpoint, and profile-quote data
// safe to exchange with another operator before pairing.
type PeerCard struct {
	Schema   string                 `json:"schema"`
	PartyID  string                 `json:"party_id"`
	Peer     string                 `json:"peer"`
	DaemonID string                 `json:"daemon_id"`
	Pins     Pins                   `json:"pins"`
	Profiles []compute.ProfileQuote `json:"profiles,omitempty"`
}

// Validate checks that a PeerCard uses the expected schema and valid public pins.
func (card PeerCard) Validate() error {
	if card.Schema != PeerCardSchema {
		return fmt.Errorf("unexpected peer card schema %q", card.Schema)
	}
	if card.PartyID == "" || card.PartyID != strings.TrimSpace(card.PartyID) || strings.IndexByte(card.PartyID, 0) >= 0 {
		return errors.New("invalid peer card party_id")
	}
	if len(card.Peer) != 128 || card.Peer != strings.TrimSpace(card.Peer) {
		return errors.New("invalid peer card Comlink number")
	}
	for _, r := range card.Peer {
		if unicode.IsSpace(r) || unicode.IsControl(r) {
			return errors.New("invalid peer card Comlink number")
		}
	}
	if len(card.DaemonID) != 64 {
		return errors.New("invalid peer card daemon_id")
	}
	if _, err := hex.DecodeString(card.DaemonID); err != nil {
		return errors.New("invalid peer card daemon_id")
	}
	if !card.Pins.valid() {
		return errors.New("invalid peer card pins")
	}
	if card.Pins.Party.PartyID != card.PartyID {
		return errors.New("peer card party_id does not match pins.party.party_id")
	}
	return nil
}

// Validate checks that a PeerBundle uses PeerBundleSchema, contains at least one
// valid PeerCard, and has no duplicate peer/party/daemon/key identities.
func (b PeerBundle) Validate() error {
	if b.Schema != PeerBundleSchema {
		return fmt.Errorf("unexpected peer bundle schema %q", b.Schema)
	}
	if b.Operator != "" {
		if !utf8.ValidString(b.Operator) || b.Operator != strings.TrimSpace(b.Operator) {
			return errors.New("invalid peer bundle operator")
		}
		for _, r := range b.Operator {
			if r == 0 || unicode.IsControl(r) {
				return errors.New("invalid peer bundle operator")
			}
		}
	}
	if len(b.Cards) == 0 {
		return errors.New("peer bundle must contain at least one peer card")
	}
	seenPeer := make(map[string]bool, len(b.Cards))
	seenParty := make(map[string]bool, len(b.Cards))
	seenDaemon := make(map[string]bool, len(b.Cards))
	seenPartyKey := make(map[string]bool, len(b.Cards))
	seenGrant := make(map[string]bool, len(b.Cards))
	seenBuilder := make(map[string]bool, len(b.Cards))
	for i, card := range b.Cards {
		if err := card.Validate(); err != nil {
			return fmt.Errorf("cards[%d]: %w", i, err)
		}
		grantKey := string(card.Pins.Grant)
		builderID := card.Pins.Builder.ID()
		if seenPeer[card.Peer] ||
			seenParty[card.PartyID] ||
			seenDaemon[card.DaemonID] ||
			seenPartyKey[card.Pins.Party.PublicKey] ||
			seenGrant[grantKey] ||
			seenBuilder[builderID] {
			return fmt.Errorf("duplicate compute peer %q in bundle", card.PartyID)
		}
		seenPeer[card.Peer] = true
		seenParty[card.PartyID] = true
		seenDaemon[card.DaemonID] = true
		seenPartyKey[card.Pins.Party.PublicKey] = true
		seenGrant[grantKey] = true
		seenBuilder[builderID] = true
	}
	return nil
}

var forbiddenPeerJSONExactKeys = map[string]bool{
	"private_key":        true,
	"private":            true,
	"signing":            true,
	"signing_private":    true,
	"encryption_private": true,
	"access_token":       true,
	"refresh_token":      true,
	"token":              true,
	"secret":             true,
	"password":           true,
	"client_key":         true,
	"grant_private":      true,
	"credential":         true,
	"identity":           true,
	"seed":               true,
}

func scanNoPrivateKeyFields(raw []byte) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.UseNumber()
	var doc any
	if err := dec.Decode(&doc); err != nil {
		return err
	}
	var walk func(v any, trail string, depth int) error
	walk = func(v any, trail string, depth int) error {
		if depth > maxJSONScanDepth {
			return errors.New("peer JSON exceeds maximum nesting depth")
		}
		switch x := v.(type) {
		case map[string]any:
			for k, val := range x {
				kl := strings.ToLower(strings.TrimSpace(k))
				here := k
				if trail != "" {
					here = trail + "." + k
				}
				if forbiddenPeerJSONExactKeys[kl] ||
					strings.Contains(kl, "private") ||
					strings.Contains(kl, "secret") ||
					strings.Contains(kl, "password") ||
					strings.Contains(kl, "token") {
					return fmt.Errorf("refusing peer JSON containing private/secret key field %q", here)
				}
				if err := walk(val, here, depth+1); err != nil {
					return err
				}
			}
		case []any:
			for i, item := range x {
				if err := walk(item, fmt.Sprintf("%s[%d]", trail, i), depth+1); err != nil {
					return err
				}
			}
		}
		return nil
	}
	return walk(doc, "", 0)
}

// ParsePeerCard parses and strictly validates a single public-only PeerCard JSON document,
// rejecting unknown fields, trailing tokens, and any private/secret key fields.
func ParsePeerCard(raw []byte) (PeerCard, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return PeerCard{}, errors.New("empty peer card JSON")
	}
	if err := scanNoPrivateKeyFields(raw); err != nil {
		return PeerCard{}, err
	}
	var card PeerCard
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&card); err != nil {
		return PeerCard{}, fmt.Errorf("invalid peer card JSON: %w", err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return PeerCard{}, errors.New("trailing data in peer card JSON")
	}
	if err := card.Validate(); err != nil {
		return PeerCard{}, err
	}
	return card, nil
}

// BuildPeerBundle constructs a validated, public-only PeerBundle from one or more PeerCards.
func BuildPeerBundle(operator string, cards []PeerCard) (PeerBundle, error) {
	bundle := PeerBundle{
		Schema:   PeerBundleSchema,
		Operator: strings.TrimSpace(operator),
		Cards:    slices.Clone(cards),
	}
	if err := bundle.Validate(); err != nil {
		return PeerBundle{}, err
	}
	return bundle, nil
}

// ParsePeerBundle parses and strictly validates a public-only PeerBundle JSON document,
// rejecting unknown fields, trailing tokens, duplicate cards, and private/secret key fields.
func ParsePeerBundle(raw []byte) (PeerBundle, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return PeerBundle{}, errors.New("empty peer bundle JSON")
	}
	if err := scanNoPrivateKeyFields(raw); err != nil {
		return PeerBundle{}, err
	}
	var bundle PeerBundle
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&bundle); err != nil {
		return PeerBundle{}, fmt.Errorf("invalid peer bundle JSON: %w", err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return PeerBundle{}, errors.New("trailing data in peer bundle JSON")
	}
	if err := bundle.Validate(); err != nil {
		return PeerBundle{}, err
	}
	return bundle, nil
}

// PublicPins loads the configured local credential and returns only its public pins.
func PublicPins(credential string) (Pins, error) {
	k, err := loadKeys(credential)
	if err != nil {
		return Pins{}, err
	}
	return k.public()
}

// BuildPeerCard constructs a validated, public-only PeerCard from local config
// metadata and public pins. It never includes executables, paths, or private keys.
func BuildPeerCard(c Config, peerNumber, daemonID string, pins Pins) (PeerCard, error) {
	partyID := strings.TrimSpace(c.Machine.ID)
	if partyID == "" {
		return PeerCard{}, errors.New("config machine.id is required")
	}
	if pins.Party.PartyID != partyID {
		return PeerCard{}, errors.New("pins party_id must match config machine.id")
	}
	card := PeerCard{
		Schema:   PeerCardSchema,
		PartyID:  partyID,
		Peer:     strings.TrimSpace(peerNumber),
		DaemonID: strings.TrimSpace(daemonID),
		Pins:     pins,
		Profiles: profileQuotesFrom(c.AllProfiles()),
	}
	if err := card.Validate(); err != nil {
		return PeerCard{}, err
	}
	return card, nil
}

// EnsureDaemonID creates keyPath (0600, O_EXCL) with a fresh Nexum identity if
// absent and returns its 64-character public daemon ID.
func EnsureDaemonID(keyPath string) (string, error) {
	if strings.TrimSpace(keyPath) == "" || strings.IndexByte(keyPath, 0) >= 0 {
		return "", errors.New("daemon key path is required")
	}
	absPath, err := filepath.Abs(keyPath)
	if err != nil {
		return "", err
	}
	absPath = canonicalizeDarwinAlias(filepath.Clean(absPath))
	if _, err := ensurePrivateDirNoSymlink(filepath.Dir(absPath)); err != nil {
		return "", err
	}
	if _, err := os.Lstat(absPath); errors.Is(err, os.ErrNotExist) {
		id, err := nex.NewIdentity()
		if err != nil {
			return "", err
		}
		file, err := os.OpenFile(absPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL|unix.O_NOFOLLOW, 0o600)
		if err != nil {
			return "", err
		}
		if err := errors.Join(json.NewEncoder(file).Encode(id), file.Chmod(0o600), file.Close()); err != nil {
			_ = os.Remove(absPath)
			return "", err
		}
	} else if err != nil {
		return "", err
	}
	st, err := os.Lstat(absPath)
	if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0o077 != 0 {
		return "", errors.New("expected private regular daemon key")
	}
	data, err := os.ReadFile(absPath)
	var id nex.Identity
	if err != nil || json.Unmarshal(data, &id) != nil {
		return "", errors.New("cannot read daemon key")
	}
	pub, err := id.Public()
	if err != nil {
		return "", err
	}
	return pub.ID(), nil
}

// InitOptions configures InitConfig when scaffolding a new private exchange directory.
type InitOptions struct {
	BaseDir            string
	ConfigPath         string
	MachineID          string
	CPUMilli           int64
	MemoryMiB          int64
	MaxConcurrent      int
	DataDir            string
	DaemonKeyPath      string
	Credential         string
	ProfileName        string
	Isolation          string
	Command            []string
	WriteDirs          []string
	Outputs            []string
	MaxCharge          int64
	TimeoutSeconds     int
	WorkspaceRoot      string
	ArtifactDir        string
	MaxArtifactBytes   int64
	DefaultReciprocity *compute.ReciprocityPolicy
	Force              bool
}

// InitResult reports the paths and public identities produced by InitConfig.
type InitResult struct {
	ConfigPath    string `json:"config_path"`
	DaemonKeyPath string `json:"daemon_key_path"`
	Config        Config `json:"config"`
	Pins          Pins   `json:"pins"`
	DaemonID      string `json:"daemon_id"`
}

// InitConfig creates canonical 0700 directories, generates local compute keys
// and the Comlink daemon identity when absent, and atomically writes a 0600
// provider.json with enabled:false.
func InitConfig(opts InitOptions) (InitResult, error) {
	return initConfigWithKeygen(opts, Keygen, PublicPins)
}

func initConfigWithKeygen(opts InitOptions, keygenFn func(string, string) (Pins, error), pubPinsFn func(string) (Pins, error)) (InitResult, error) {
	var zero InitResult
	if strings.TrimSpace(opts.BaseDir) == "" {
		return zero, errors.New("base_dir is required")
	}
	machineID := strings.TrimSpace(opts.MachineID)
	if machineID == "" || strings.IndexByte(machineID, 0) >= 0 {
		return zero, errors.New("machine_id is required")
	}
	if opts.MaxConcurrent < 0 {
		return zero, errors.New("max_concurrent must be non-negative")
	}
	if opts.MaxArtifactBytes < 0 {
		return zero, errors.New("max_artifact_bytes must be non-negative")
	}
	if opts.MaxCharge < 0 {
		return zero, errors.New("max_charge must be non-negative")
	}

	baseDir, err := ensurePrivateDirNoSymlink(opts.BaseDir)
	if err != nil {
		return zero, fmt.Errorf("prepare base_dir: %w", err)
	}
	configPath := opts.ConfigPath
	if strings.TrimSpace(configPath) == "" {
		configPath = filepath.Join(baseDir, "provider.json")
	}
	configPath, err = filepath.Abs(configPath)
	if err != nil {
		return zero, err
	}
	configPath = canonicalizeDarwinAlias(filepath.Clean(configPath))
	if _, err := ensurePrivateDirNoSymlink(filepath.Dir(configPath)); err != nil {
		return zero, fmt.Errorf("prepare config parent: %w", err)
	}
	// The macOS default is a random keychain reference. Reinitializing a
	// configuration must keep that reference unless a replacement is explicit.
	reuseKeychain := false
	if st, err := os.Lstat(configPath); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
			return zero, fmt.Errorf("config path %q must be a regular non-symlink file", configPath)
		}
		if !opts.Force {
			return zero, fmt.Errorf("config file %q already exists (pass force to overwrite)", configPath)
		}
		if runtime.GOOS == "darwin" && strings.TrimSpace(opts.Credential) == "" {
			prev, err := Load(configPath)
			if err != nil {
				return zero, fmt.Errorf("load existing provider for identity reuse: %w", err)
			}
			if !strings.HasPrefix(prev.Credential, "keychain:") {
				return zero, errors.New("expected an existing keychain credential")
			}
			opts.Credential = prev.Credential
			reuseKeychain = true
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return zero, err
	}

	stateDir, err := ensurePrivateDirNoSymlink(filepath.Join(baseDir, "state"))
	if err != nil {
		return zero, fmt.Errorf("prepare state dir: %w", err)
	}
	workspaceDir, err := ensurePrivateDirNoSymlink(filepath.Join(baseDir, "workspace"))
	if err != nil {
		return zero, fmt.Errorf("prepare workspace dir: %w", err)
	}

	maxConcurrent := opts.MaxConcurrent
	if maxConcurrent == 0 {
		maxConcurrent = 1
	}
	var wsRoot string
	if maxConcurrent > 1 || strings.TrimSpace(opts.WorkspaceRoot) != "" {
		rawRoot := opts.WorkspaceRoot
		if strings.TrimSpace(rawRoot) == "" {
			rawRoot = filepath.Join(baseDir, "workspaces")
		}
		wsRoot, err = ensurePrivateDirNoSymlink(rawRoot)
		if err != nil {
			return zero, fmt.Errorf("prepare workspace_root: %w", err)
		}
	}

	var artifactDir string
	if strings.TrimSpace(opts.ArtifactDir) != "" {
		artifactDir, err = ensurePrivateDirNoSymlink(opts.ArtifactDir)
		if err != nil {
			return zero, fmt.Errorf("prepare artifact_dir: %w", err)
		}
	}

	daemonKeyPath := strings.TrimSpace(opts.DaemonKeyPath)
	if daemonKeyPath == "" {
		dataDir := strings.TrimSpace(opts.DataDir)
		if dataDir == "" {
			dataDir = filepath.Join(baseDir, "data")
		}
		realDataDir, err := ensurePrivateDirNoSymlink(dataDir)
		if err != nil {
			return zero, fmt.Errorf("prepare data dir: %w", err)
		}
		daemonKeyPath = filepath.Join(realDataDir, comlinkbridge.FederationDaemonKeyFilename)
	}
	daemonID, err := EnsureDaemonID(daemonKeyPath)
	if err != nil {
		return zero, fmt.Errorf("ensure daemon id: %w", err)
	}

	cpuMilli := opts.CPUMilli
	if cpuMilli == 0 {
		cpuMilli = 1000
	}
	memMiB := opts.MemoryMiB
	if memMiB == 0 {
		memMiB = 1024
	}
	if cpuMilli <= 0 || cpuMilli%10 != 0 || memMiB <= 0 {
		return zero, errors.New("cpu_milli must be a positive multiple of 10 and memory_mib must be positive")
	}

	slotCPU := cpuMilli
	slotMem := memMiB
	if maxConcurrent > 1 {
		slotCPU = (cpuMilli / int64(maxConcurrent) / 10) * 10
		if slotCPU <= 0 {
			slotCPU = 10
		}
		slotMem = memMiB / int64(maxConcurrent)
		if slotMem <= 0 {
			slotMem = 1
		}
	}

	profileName := strings.TrimSpace(opts.ProfileName)
	if profileName == "" {
		profileName = "default"
	}
	isolation := strings.TrimSpace(opts.Isolation)
	if isolation == "" {
		if runtime.GOOS == "darwin" {
			isolation = compute.Cooperative
		} else {
			isolation = compute.Isolated
		}
	}
	command := slices.Clone(opts.Command)
	if len(command) == 0 {
		command = []string{"/bin/true"}
	}
	outputs := slices.Clone(opts.Outputs)
	if len(outputs) == 0 {
		outputs = []string{"out/result.txt"}
	}
	writeDirs := slices.Clone(opts.WriteDirs)
	if len(writeDirs) == 0 {
		writeDirs = deriveWriteDirs(outputs)
	}
	for _, wd := range writeDirs {
		if err := ensureRelSubdirNoSymlink(workspaceDir, wd); err != nil {
			return zero, fmt.Errorf("prepare write_dir %q: %w", wd, err)
		}
	}
	timeoutSec := opts.TimeoutSeconds
	if timeoutSec == 0 {
		timeoutSec = 300
	}

	credential := strings.TrimSpace(opts.Credential)
	if credential == "" {
		if runtime.GOOS == "darwin" {
			var nonce [16]byte
			if _, err := rand.Read(nonce[:]); err != nil {
				return zero, err
			}
			credential = "keychain:" + hex.EncodeToString(nonce[:])
		} else {
			credential = filepath.Join(stateDir, "compute.cred")
		}
	}
	var pins Pins
	if runtime.GOOS == "linux" && filepath.IsAbs(credential) {
		if st, err := os.Lstat(credential); err == nil {
			if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() || st.Mode().Perm()&0o077 != 0 {
				return zero, errors.New("existing credential must be a private regular file")
			}
			pins, err = pubPinsFn(credential)
			if err != nil {
				return zero, fmt.Errorf("load existing credential: %w", err)
			}
			if pins.Party.PartyID != machineID {
				return zero, fmt.Errorf("existing credential party_id %q does not match machine_id %q", pins.Party.PartyID, machineID)
			}
		} else if errors.Is(err, os.ErrNotExist) {
			pins, err = keygenFn(machineID, credential)
			if err != nil {
				return zero, fmt.Errorf("generate compute credential: %w", err)
			}
		} else {
			return zero, err
		}
	} else {
		if existing, err := pubPinsFn(credential); err == nil {
			if existing.Party.PartyID != machineID {
				return zero, fmt.Errorf("existing credential party_id %q does not match machine_id %q", existing.Party.PartyID, machineID)
			}
			pins = existing
		} else if reuseKeychain {
			return zero, fmt.Errorf("load previous provider identity: %w", err)
		} else {
			pins, err = keygenFn(machineID, credential)
			if err != nil {
				return zero, fmt.Errorf("generate compute credential: %w", err)
			}
		}
	}

	prof := compute.Profile{
		Name:      profileName,
		Isolation: isolation,
		Outputs:   outputs,
		MaxCharge: opts.MaxCharge,
		Spec: leaseworker.Spec{
			Workspace:      workspaceDir,
			Command:        command,
			WriteDirs:      writeDirs,
			MemoryBytes:    slotMem << 20,
			CPUPercent:     int(slotCPU / 10),
			TimeoutSeconds: timeoutSec,
		},
	}

	cfg := Config{
		Dir:                stateDir,
		Credential:         credential,
		Machine:            fabrica.Machine{ID: machineID, CPUMilli: cpuMilli, MemoryMiB: memMiB},
		WorkspaceRoot:      wsRoot,
		ArtifactDir:        artifactDir,
		MaxArtifactBytes:   opts.MaxArtifactBytes,
		DefaultReciprocity: cloneReciprocityPolicy(opts.DefaultReciprocity),
		Enabled:            false,
	}
	if maxConcurrent > 1 || wsRoot != "" {
		cfg.MaxConcurrent = maxConcurrent
		cfg.Profiles = []compute.Profile{prof}
	} else {
		cfg.Profile = prof
	}
	if err := cfg.validate(); err != nil {
		return zero, fmt.Errorf("invalid initialized config: %w", err)
	}
	raw, err := marshalConfigJSON(cfg)
	if err != nil {
		return zero, err
	}
	if err := writeFileAtomicPrivate(configPath, raw); err != nil {
		return zero, err
	}
	return InitResult{
		ConfigPath:    configPath,
		DaemonKeyPath: daemonKeyPath,
		Config:        cfg,
		Pins:          pins,
		DaemonID:      daemonID,
	}, nil
}

// AddPeerToConfig validates card, rejects symlink targets/self/duplicates,
// migrates any legacy single top-level peer into peers[], appends the new peer
// (with optional per-peer reciprocity policy), and writes configPath atomically
// with mode 0600.
func AddPeerToConfig(configPath string, card PeerCard, policy *compute.ReciprocityPolicy) (Config, error) {
	if err := card.Validate(); err != nil {
		return Config{}, err
	}
	return addPeersToConfig(configPath, []PeerCard{card}, policy)
}

// AddPeerBundleToConfig validates every card in bundle, rejects symlink targets,
// self entries, and duplicates (against existing peers or within the bundle),
// migrates any legacy single top-level peer into peers[], appends all bundle peers
// (with optional per-peer reciprocity policy), and writes configPath atomically
// with mode 0600.
func AddPeerBundleToConfig(configPath string, bundle PeerBundle, policy *compute.ReciprocityPolicy) (Config, error) {
	if err := bundle.Validate(); err != nil {
		return Config{}, err
	}
	return addPeersToConfig(configPath, bundle.Cards, policy)
}

func addPeersToConfig(configPath string, cards []PeerCard, policy *compute.ReciprocityPolicy) (Config, error) {
	if len(cards) == 0 {
		return Config{}, errors.New("at least one peer card is required")
	}
	if policy != nil {
		if err := validateReciprocityPolicy(*policy); err != nil {
			return Config{}, fmt.Errorf("invalid reciprocity policy: %w", err)
		}
	}
	if strings.TrimSpace(configPath) == "" || strings.IndexByte(configPath, 0) >= 0 {
		return Config{}, errors.New("config path is required")
	}
	absPath, err := filepath.Abs(configPath)
	if err != nil {
		return Config{}, err
	}
	absPath = canonicalizeDarwinAlias(filepath.Clean(absPath))
	st, err := os.Lstat(absPath)
	if err != nil || st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() || st.Mode().Perm()&0o077 != 0 {
		return Config{}, errors.New("compute configuration must be a private regular non-symlink file")
	}
	realPath, err := filepath.EvalSymlinks(absPath)
	if err != nil || realPath != absPath {
		return Config{}, errors.New("compute configuration path must not traverse symlinks")
	}

	cfg, err := Load(absPath)
	if err != nil {
		return Config{}, err
	}
	var selfPins Pins
	var hasSelfPins bool
	if cfg.Credential != "" {
		if sp, err := PublicPins(cfg.Credential); err == nil {
			selfPins = sp
			hasSelfPins = true
		}
	}

	peers := cfg.AllPeers()
	cfg.Peer = ""
	cfg.DaemonID = ""
	cfg.Pins = Pins{}

	seenPeer := make(map[string]bool, len(peers)+len(cards))
	seenParty := make(map[string]bool, len(peers)+len(cards))
	seenDaemon := make(map[string]bool, len(peers)+len(cards))
	seenPartyKey := make(map[string]bool, len(peers)+len(cards))
	seenGrant := make(map[string]bool, len(peers)+len(cards))
	seenBuilder := make(map[string]bool, len(peers)+len(cards))
	for _, existing := range peers {
		seenPeer[existing.Peer] = true
		seenParty[existing.Pins.Party.PartyID] = true
		seenDaemon[existing.DaemonID] = true
		seenPartyKey[existing.Pins.Party.PublicKey] = true
		seenGrant[string(existing.Pins.Grant)] = true
		seenBuilder[existing.Pins.Builder.ID()] = true
	}

	for _, card := range cards {
		if err := card.Validate(); err != nil {
			return Config{}, err
		}
		if card.PartyID == cfg.Machine.ID {
			return Config{}, errors.New("cannot add self as compute peer")
		}
		if hasSelfPins && (bytes.Equal(selfPins.Grant, card.Pins.Grant) ||
			selfPins.Party.PublicKey == card.Pins.Party.PublicKey ||
			selfPins.Builder.ID() == card.Pins.Builder.ID()) {
			return Config{}, errors.New("cannot add self keys as compute peer")
		}
		grantKey := string(card.Pins.Grant)
		builderID := card.Pins.Builder.ID()
		if seenPeer[card.Peer] ||
			seenParty[card.PartyID] ||
			seenDaemon[card.DaemonID] ||
			seenPartyKey[card.Pins.Party.PublicKey] ||
			seenGrant[grantKey] ||
			seenBuilder[builderID] {
			return Config{}, fmt.Errorf("duplicate compute peer %q", card.PartyID)
		}
		seenPeer[card.Peer] = true
		seenParty[card.PartyID] = true
		seenDaemon[card.DaemonID] = true
		seenPartyKey[card.Pins.Party.PublicKey] = true
		seenGrant[grantKey] = true
		seenBuilder[builderID] = true

		peers = append(peers, PeerConfig{
			Peer:        card.Peer,
			DaemonID:    card.DaemonID,
			Pins:        card.Pins,
			Reciprocity: cloneReciprocityPolicy(policy),
		})
	}
	cfg.Peers = peers

	if err := cfg.validate(); err != nil {
		return Config{}, err
	}
	raw, err := marshalConfigJSON(cfg)
	if err != nil {
		return Config{}, err
	}
	if err := writeFileAtomicPrivate(absPath, raw); err != nil {
		return Config{}, err
	}
	return cfg, nil
}

// ValidComlinkPeerNumber reports whether s is a valid 128-character lowercase
// base36 Comlink handset number.
func ValidComlinkPeerNumber(s string) bool {
	if len(s) != 128 {
		return false
	}
	for i := 0; i < len(s); i++ {
		c := s[i]
		if !((c >= '0' && c <= '9') || (c >= 'a' && c <= 'z')) {
			return false
		}
	}
	return true
}

// ParseComlinkPolicy parses and strictly validates a Comlink CallPolicy JSON document.
func ParseComlinkPolicy(raw []byte) (ComlinkPolicy, error) {
	if len(bytes.TrimSpace(raw)) == 0 {
		return ComlinkPolicy{}, errors.New("empty comlink policy JSON")
	}
	if err := scanNoPrivateKeyFields(raw); err != nil {
		return ComlinkPolicy{}, err
	}
	var pol ComlinkPolicy
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&pol); err != nil {
		return ComlinkPolicy{}, fmt.Errorf("invalid comlink policy JSON: %w", err)
	}
	if err := dec.Decode(new(any)); err != io.EOF {
		return ComlinkPolicy{}, errors.New("trailing data in comlink policy JSON")
	}
	if len(pol.Allowed) > maxComlinkPolicyPeers || len(pol.Blocked) > maxComlinkPolicyPeers {
		return ComlinkPolicy{}, fmt.Errorf("comlink policy lists cannot exceed %d peers", maxComlinkPolicyPeers)
	}
	for label, list := range map[string][]string{"allowed": pol.Allowed, "blocked": pol.Blocked} {
		seen := make(map[string]bool, len(list))
		for _, n := range list {
			if !ValidComlinkPeerNumber(n) || seen[n] {
				return ComlinkPolicy{}, fmt.Errorf("invalid or duplicate peer in %s list", label)
			}
			seen[n] = true
		}
	}
	if pol.Allowed == nil {
		pol.Allowed = []string{}
	}
	if pol.Blocked == nil {
		pol.Blocked = []string{}
	}
	return pol, nil
}

// MergeComlinkPolicy returns a new ComlinkPolicy preserving existing incoming,
// allow_unknown, allowed, and blocked entries while deduplicating and appending
// valid 128-char peer numbers to allowed. When enableIncoming is true, incoming
// is set to true; allow_unknown is NEVER flipped to true.
func MergeComlinkPolicy(existing ComlinkPolicy, addPeers []string, enableIncoming bool) (ComlinkPolicy, error) {
	out := ComlinkPolicy{
		Incoming:     existing.Incoming,
		AllowUnknown: existing.AllowUnknown,
		Allowed:      append([]string{}, existing.Allowed...),
		Blocked:      append([]string{}, existing.Blocked...),
	}
	if out.Allowed == nil {
		out.Allowed = []string{}
	}
	if out.Blocked == nil {
		out.Blocked = []string{}
	}
	if enableIncoming {
		out.Incoming = true
	}
	seen := make(map[string]bool, len(out.Allowed)+len(addPeers))
	for _, n := range out.Allowed {
		if !ValidComlinkPeerNumber(n) || seen[n] {
			return ComlinkPolicy{}, errors.New("existing allowed list contains invalid or duplicate peer")
		}
		seen[n] = true
	}
	seenBlocked := make(map[string]bool, len(out.Blocked))
	for _, n := range out.Blocked {
		if !ValidComlinkPeerNumber(n) || seenBlocked[n] {
			return ComlinkPolicy{}, errors.New("existing blocked list contains invalid or duplicate peer")
		}
		seenBlocked[n] = true
	}
	for _, rawPeer := range addPeers {
		peer := strings.TrimSpace(rawPeer)
		if !ValidComlinkPeerNumber(peer) {
			return ComlinkPolicy{}, fmt.Errorf("invalid 128-character peer number %q", rawPeer)
		}
		if seen[peer] {
			continue
		}
		if len(out.Allowed) >= maxComlinkPolicyPeers {
			return ComlinkPolicy{}, fmt.Errorf("merged allowed list exceeds %d peers", maxComlinkPolicyPeers)
		}
		seen[peer] = true
		out.Allowed = append(out.Allowed, peer)
	}
	return out, nil
}

// PolicyMerge reads an existing Comlink policy JSON from inPath (refusing symlinks),
// preserves incoming/allow_unknown/allowed/blocked, deduplicates and appends
// addPeers to allowed (optionally setting incoming=true while never setting
// allow_unknown=true), and when outPath is non-empty atomically writes mode 0600 JSON.
func PolicyMerge(inPath, outPath string, addPeers []string, enableIncoming bool) (ComlinkPolicy, error) {
	inPath = strings.TrimSpace(inPath)
	if inPath == "" || strings.IndexByte(inPath, 0) >= 0 {
		return ComlinkPolicy{}, errors.New("existing policy input path is required")
	}
	absIn, err := filepath.Abs(inPath)
	if err != nil {
		return ComlinkPolicy{}, err
	}
	absIn = canonicalizeDarwinAlias(filepath.Clean(absIn))
	st, err := os.Lstat(absIn)
	if err != nil {
		return ComlinkPolicy{}, fmt.Errorf("read existing policy: %w", err)
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return ComlinkPolicy{}, errors.New("existing policy path must be a regular non-symlink file")
	}
	realIn, err := filepath.EvalSymlinks(absIn)
	if err != nil || realIn != absIn {
		return ComlinkPolicy{}, errors.New("existing policy path must not traverse symlinks")
	}
	if st.Size() > maxComlinkPolicyBytes {
		return ComlinkPolicy{}, errors.New("existing policy JSON exceeds maximum size")
	}
	fd, err := unix.Open(absIn, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return ComlinkPolicy{}, fmt.Errorf("open existing policy: %w", err)
	}
	f := os.NewFile(uintptr(fd), absIn)
	defer f.Close()
	fst, err := f.Stat()
	if err != nil {
		return ComlinkPolicy{}, fmt.Errorf("stat existing policy: %w", err)
	}
	if !fst.Mode().IsRegular() || !os.SameFile(st, fst) {
		return ComlinkPolicy{}, errors.New("existing policy path must be a regular non-symlink file")
	}
	rawIn, err := io.ReadAll(io.LimitReader(f, maxComlinkPolicyBytes+1))
	if err != nil {
		return ComlinkPolicy{}, fmt.Errorf("read existing policy: %w", err)
	}
	if len(rawIn) > maxComlinkPolicyBytes {
		return ComlinkPolicy{}, errors.New("existing policy JSON exceeds maximum size")
	}

	existing, err := ParseComlinkPolicy(rawIn)
	if err != nil {
		return ComlinkPolicy{}, err
	}
	merged, err := MergeComlinkPolicy(existing, addPeers, enableIncoming)
	if err != nil {
		return ComlinkPolicy{}, err
	}

	outPath = strings.TrimSpace(outPath)
	if outPath != "" {
		if strings.IndexByte(outPath, 0) >= 0 {
			return ComlinkPolicy{}, errors.New("invalid policy output path")
		}
		absOut, err := filepath.Abs(outPath)
		if err != nil {
			return ComlinkPolicy{}, err
		}
		absOut = canonicalizeDarwinAlias(filepath.Clean(absOut))
		parent := filepath.Dir(absOut)
		if st, err := os.Lstat(parent); err == nil {
			if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
				return ComlinkPolicy{}, fmt.Errorf("policy output parent %q must be a non-symlink directory", parent)
			}
		} else if errors.Is(err, os.ErrNotExist) {
			if _, err := ensurePrivateDirNoSymlink(parent); err != nil {
				return ComlinkPolicy{}, fmt.Errorf("prepare policy output directory: %w", err)
			}
		} else {
			return ComlinkPolicy{}, err
		}
		if realParent, err := filepath.EvalSymlinks(parent); err != nil || realParent != parent {
			return ComlinkPolicy{}, fmt.Errorf("policy output parent %q must not traverse symlinks", parent)
		}
		rawOut, err := json.MarshalIndent(merged, "", "  ")
		if err != nil {
			return ComlinkPolicy{}, err
		}
		if err := writeFileAtomicPrivate(absOut, append(rawOut, '\n')); err != nil {
			return ComlinkPolicy{}, err
		}
	}
	return merged, nil
}

func deriveWriteDirs(outputs []string) []string {
	seen := make(map[string]bool)
	var dirs []string
	for _, o := range outputs {
		slash := filepath.ToSlash(filepath.Clean(filepath.FromSlash(o)))
		if idx := strings.IndexByte(slash, '/'); idx > 0 {
			top := slash[:idx]
			if !seen[top] {
				seen[top] = true
				dirs = append(dirs, top)
			}
		}
	}
	if len(dirs) == 0 {
		return []string{"out"}
	}
	slices.Sort(dirs)
	return dirs
}

func marshalConfigJSON(cfg Config) ([]byte, error) {
	raw, err := json.MarshalIndent(cfg, "", "  ")
	if err != nil {
		return nil, err
	}
	return append(raw, '\n'), nil
}

func writeFileAtomicPrivate(path string, data []byte) error {
	parent := filepath.Dir(path)
	if st, err := os.Lstat(path); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
			return fmt.Errorf("target %q must be a regular non-symlink file", path)
		}
	} else if !errors.Is(err, os.ErrNotExist) {
		return err
	}
	var nonce [12]byte
	if _, err := rand.Read(nonce[:]); err != nil {
		return err
	}
	tmp := filepath.Join(parent, "."+filepath.Base(path)+".tmp-"+hex.EncodeToString(nonce[:]))
	f, err := os.OpenFile(tmp, os.O_WRONLY|os.O_CREATE|os.O_EXCL|unix.O_NOFOLLOW, 0o600)
	if err != nil {
		return err
	}
	success := false
	defer func() {
		if !success {
			_ = f.Close()
			_ = os.Remove(tmp)
		}
	}()
	if err := f.Chmod(0o600); err != nil {
		return err
	}
	if _, err := f.Write(data); err != nil {
		return err
	}
	if err := f.Sync(); err != nil {
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	if st, err := os.Lstat(path); err == nil && (st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular()) {
		return fmt.Errorf("target %q became a non-regular file", path)
	}
	if err := os.Rename(tmp, path); err != nil {
		return err
	}
	if dirF, err := os.Open(parent); err == nil {
		_ = dirF.Sync()
		_ = dirF.Close()
	}
	success = true
	return nil
}
