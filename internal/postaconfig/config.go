// Package postaconfig reads the operator's opt-in Posta settings. The daemon and
// dag-ctl share it so both apply the same file checks. It does not depend on the
// Posta service or on SQLite.
package postaconfig

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"time"

	libposta "github.com/WillBeebe/posta"
)

const (
	// Schema identifies the settings file format.
	Schema = "nectere/posta-config/v1"

	maxFileBytes = 64 << 10
)

// Delegation scopes for the read-only MCP view.
const (
	ScopeCounts   = "counts"   // Totals by state only.
	ScopeMetadata = "metadata" // Totals plus envelope ID, state, profile and deadline.
)

// ErrInvalid means the settings file exists but must not be used.
var ErrInvalid = errors.New("posta config: invalid settings")

// Config is <data_dir>/posta/config.json. A missing file means Posta is off.
type Config struct {
	Schema  string `json:"schema"`
	Enabled bool   `json:"enabled"`

	// SpoolDir defaults to <data_dir>/posta/spool.
	SpoolDir string `json:"spool_dir,omitempty"`
	// CheckpointDir is required. Keep it out of backups of the data directory:
	// a checkpoint restored together with the spool cannot reveal the rollback.
	CheckpointDir string `json:"checkpoint_dir"`

	// PublicIdentityFile is required. Without PrivateIdentityFile the service
	// runs locked: it can receive and list mail, but not open or sign.
	PublicIdentityFile  string `json:"public_identity_file"`
	PrivateIdentityFile string `json:"private_identity_file,omitempty"`

	// PauseWatcher stops the regular scan for new mail and expired items. Mail then
	// waits in the spool until the operator runs a sync.
	PauseWatcher bool `json:"pause_watcher,omitempty"`

	SSH SSH `json:"ssh,omitzero"`
	// DropHosts maps an SSH alias to the file holding that host's pinned public
	// receipt-signing identity.
	DropHosts map[string]string `json:"drop_hosts,omitempty"`

	MCPDelegations []Delegation `json:"mcp_delegations,omitempty"`
}

// SSH names the approved OpenSSH client. An empty Binary turns sending off.
type SSH struct {
	Binary             string `json:"binary,omitempty"`
	ConfigFile         string `json:"config_file,omitempty"`
	AllowNewConnection bool   `json:"allow_new_connection,omitempty"`
}

// Delegation lets one conversation read a redacted invitation summary through
// MCP. It never allows opening or changing an invitation.
type Delegation struct {
	ConversationID string    `json:"conversation_id"`
	Scope          string    `json:"scope"`
	Contacts       []string  `json:"contacts"`
	ExpiresAt      time.Time `json:"expires_at"`
}

// Path returns the settings file for a Nectere data directory.
func Path(dataDir string) string { return filepath.Join(dataDir, "posta", "config.json") }

// Load reads and checks the settings. A missing file, or one with enabled false,
// returns a disabled Config and no error.
func Load(dataDir string) (Config, error) {
	if strings.TrimSpace(dataDir) == "" {
		return Config{}, nil
	}
	path := Path(dataDir)
	raw, err := readPrivateFile(path)
	if errors.Is(err, os.ErrNotExist) {
		return Config{}, nil
	}
	if err != nil {
		return Config{}, err
	}
	var c Config
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(&c); err != nil {
		return Config{}, fmt.Errorf("%w: %v", ErrInvalid, err)
	}
	if _, err := dec.Token(); !errors.Is(err, io.EOF) {
		return Config{}, fmt.Errorf("%w: trailing data", ErrInvalid)
	}
	if c.Schema != Schema {
		return Config{}, fmt.Errorf("%w: schema must be %q", ErrInvalid, Schema)
	}
	if !c.Enabled {
		return Config{}, nil
	}
	if c.SpoolDir == "" {
		c.SpoolDir = filepath.Join(filepath.Dir(path), "spool")
	}
	return c, c.validate()
}

func (c Config) validate() error {
	paths := map[string]string{
		"spool_dir": c.SpoolDir, "checkpoint_dir": c.CheckpointDir, "public_identity_file": c.PublicIdentityFile,
	}
	for name, p := range map[string]string{
		"private_identity_file": c.PrivateIdentityFile, "ssh.binary": c.SSH.Binary, "ssh.config_file": c.SSH.ConfigFile,
	} {
		if p != "" {
			paths[name] = p
		}
	}
	for alias, p := range c.DropHosts {
		paths["drop_hosts."+alias] = p
	}
	for name, p := range paths {
		if !filepath.IsAbs(p) {
			return fmt.Errorf("%w: %s must be an absolute path", ErrInvalid, name)
		}
	}
	for _, d := range c.MCPDelegations {
		if strings.TrimSpace(d.ConversationID) == "" || d.ConversationID != strings.TrimSpace(d.ConversationID) {
			return fmt.Errorf("%w: delegation needs an exact conversation_id", ErrInvalid)
		}
		if d.Scope != ScopeCounts && d.Scope != ScopeMetadata {
			return fmt.Errorf("%w: delegation scope must be %q or %q", ErrInvalid, ScopeCounts, ScopeMetadata)
		}
		if len(d.Contacts) == 0 || slices.Contains(d.Contacts, "") {
			return fmt.Errorf("%w: delegation must name its contacts", ErrInvalid)
		}
		if d.ExpiresAt.IsZero() {
			return fmt.Errorf("%w: delegation needs expires_at", ErrInvalid)
		}
	}
	return nil
}

// KeyringDir and the two checkpoint files match the service's own defaults.
func (c Config) KeyringDir() string        { return filepath.Join(c.SpoolDir, "keyring") }
func (c Config) KeyringCheckpoint() string { return filepath.Join(c.CheckpointDir, "keyring.json") }
func (c Config) ServiceCheckpoint() string { return filepath.Join(c.CheckpointDir, "service.json") }

// Public loads the operator's own public identity.
func (c Config) Public() (libposta.PublicIdentity, error) {
	return libposta.LoadPublicIdentity(c.PublicIdentityFile)
}

// Private loads the operator's private identity, or returns nil when none is
// configured. The file must be private and must match the public identity.
func (c Config) Private() (*libposta.PrivateIdentity, error) {
	if c.PrivateIdentityFile == "" {
		return nil, nil
	}
	if _, err := readPrivateFile(c.PrivateIdentityFile); err != nil {
		return nil, err
	}
	priv, err := libposta.LoadPrivateIdentity(c.PrivateIdentityFile)
	if err != nil {
		return nil, err
	}
	pub, err := c.Public()
	if err != nil {
		return nil, err
	}
	if !priv.Public.Equal(pub) {
		return nil, fmt.Errorf("%w: private and public identity files do not match", ErrInvalid)
	}
	return priv, nil
}

// Delegated returns the current delegation for a conversation, if any.
func (c Config) Delegated(convID string, now time.Time) (Delegation, bool) {
	for _, d := range c.MCPDelegations {
		if convID != "" && d.ConversationID == convID && now.Before(d.ExpiresAt) {
			return d, true
		}
	}
	return Delegation{}, false
}

// readPrivateFile reads a small regular file that only its owner can access.
func readPrivateFile(path string) ([]byte, error) {
	before, err := os.Lstat(path)
	if err != nil {
		return nil, err
	}
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	info, err := f.Stat()
	if err != nil {
		return nil, err
	}
	if !before.Mode().IsRegular() || !os.SameFile(before, info) {
		return nil, fmt.Errorf("%w: %s must be a regular file", ErrInvalid, filepath.Base(path))
	}
	if info.Mode().Perm()&0o077 != 0 {
		return nil, fmt.Errorf("%w: %s must have mode 0600", ErrInvalid, filepath.Base(path))
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxFileBytes+1))
	if err != nil {
		return nil, err
	}
	if len(raw) > maxFileBytes {
		return nil, fmt.Errorf("%w: %s is too large", ErrInvalid, filepath.Base(path))
	}
	return raw, nil
}
