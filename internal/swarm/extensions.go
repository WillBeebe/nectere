package swarm

import (
	"errors"
	"fmt"
	"os"
	"path/filepath"

	"github.com/WillBeebe/nectere/v2/internal/extension"
)

// BindExtension checks the normalized runtime descriptor against its signed
// contract. Its authorization fields are deliberately absent from agent.json.
func BindExtension(m extension.Manifest, d AgentDescriptor, platform string) (AgentDescriptor, error) {
	if d.Name != m.Name || !d.Subagent || d.MainAgent || d.ConfigPath != "" || m.Has(extension.Witness) != (d.DefaultRole == RoleVerifier) {
		return d, fmt.Errorf("profile identity or role disagrees with %q", m.Name)
	}
	if m.Has(extension.Helper) {
		f := m.Binary(platform)
		c := d.CommandSpec
		if f.Path == "" || c == nil || c.Command != f.Path || c.Binary != "" || len(c.Args) != 0 || len(c.Env) != 0 || c.WorkDir != "" || c.Protocol != "" || c.TimeoutSeconds != 0 || d.QuotaClass != QuotaClassZeroToken {
			return d, errors.New("expected signed zero-token command with no overrides")
		}
		d.ExtensionHelper = true
		d.ExtensionSHA256 = f.SHA256
	} else if d.CommandSpec != nil {
		return d, errors.New("a declarative agent cannot run a helper")
	}
	d.ExtensionWitness = m.Has(extension.Witness)
	return d, nil
}

func bindInstalledExtensions(root string, next map[string]AgentDescriptor, pins map[string]agentSourcePin) error {
	if _, err := os.Lstat(filepath.Join(root, "extensions.lock.json")); os.IsNotExist(err) {
		if _, err := os.Lstat(filepath.Join(root, "extensions", "index.json")); err == nil {
			return errors.New("missing extension lock")
		}
		return nil
	}
	ms, err := extension.Load(root, extension.Trust())
	if err != nil {
		return err
	}
	for _, m := range ms {
		for _, file := range m.Files {
			if file.Path == m.Entry {
				pins[m.Name] = agentSourcePin{version: m.Version, digest: file.SHA256}
				break
			}
		}
		if m.Has(extension.Agent) {
			// Native hosts render flat profiles and overlays have a separate
			// generated config. Only bind portable profiles as signed inputs.
			if _, err := os.Lstat(filepath.Join(root, m.Entry)); os.IsNotExist(err) {
				if next[m.Name].CommandSpec != nil {
					return fmt.Errorf("unexpected executable for agent %s", m.Name)
				}
				continue
			}
		} else if !m.Has(extension.Helper) {
			continue
		}
		if err := extension.VerifyDescriptor(root, m); err != nil {
			return err
		}
		d := next[m.Name]
		if filepath.Base(d.Dir) != m.Name {
			return fmt.Errorf("descriptor directory differs from signed name %s", m.Name)
		}
		bound, err := BindExtension(m, d, extension.Target())
		if err != nil {
			return err
		}
		next[m.Name] = bound
	}
	return nil
}
