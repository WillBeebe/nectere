// Package codexinstall publishes a built Nectere bundle to the local Codex marketplace.
package codexinstall

import (
	"encoding/json"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/citools/cipolicy"
)

// CmdRunner runs external CLI commands (such as `codex plugin ...`).
type CmdRunner func(args []string) error

// DefaultCmdRunner executes the named command synchronously.
func DefaultCmdRunner(args []string) error {
	cmd := exec.Command(args[0], args[1:]...)
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr
	return cmd.Run()
}

type marketplaceIndex struct {
	Name    string `json:"name"`
	Plugins []struct {
		Name   string `json:"name"`
		Source struct {
			Source string `json:"source"`
			Path   string `json:"path"`
		} `json:"source"`
	} `json:"plugins"`
}

func checkMarketplaceState(indexPath string) (cipolicy.MarketplaceState, error) {
	raw, err := os.ReadFile(indexPath)
	if err != nil {
		if os.IsNotExist(err) {
			return cipolicy.MarketplaceStateMarketMissing, nil
		}
		return 0, err
	}
	var cur marketplaceIndex
	if err := json.Unmarshal(raw, &cur); err != nil {
		return cipolicy.MarketplaceStateMarketConflict, nil
	}
	var sources []struct{ Source, Path string }
	for _, p := range cur.Plugins {
		if p.Name == "codex-nectere" {
			sources = append(sources, struct{ Source, Path string }{p.Source.Source, p.Source.Path})
		}
	}
	if cur.Name != "nectere-local" || len(sources) != 1 || sources[0].Source != "local" || sources[0].Path != "./codex-nectere" {
		return cipolicy.MarketplaceStateMarketConflict, nil
	}
	return cipolicy.MarketplaceStateMarketMatches, nil
}

// Install stages bundle and publishes it either to copyOnly destination or CODEX_HOME/plugins/nectere-local.
func Install(repoRoot, bundleDir, copyOnly string, runner CmdRunner, stdout io.Writer) error {
	if runner == nil {
		runner = DefaultCmdRunner
	}
	codexHome := os.Getenv("CODEX_HOME")
	if codexHome == "" {
		home, err := os.UserHomeDir()
		if err != nil {
			return err
		}
		codexHome = filepath.Join(home, ".codex")
	}
	marketplace := filepath.Join(codexHome, "plugins", "nectere-local")
	indexPath := filepath.Join(marketplace, ".agents", "plugins", "marketplace.json")

	marketState := cipolicy.MarketplaceStateMarketMissing
	if copyOnly == "" {
		var err error
		marketState, err = checkMarketplaceState(indexPath)
		if err != nil {
			return err
		}
	}

	in, err := cipolicy.NewCodexInstallInput(copyOnly != "", marketState)
	if err != nil {
		return err
	}
	action, err := cipolicy.ResolveCodexInstall(in)
	if err != nil {
		return err
	}
	if action == cipolicy.CodexInstallActionActionRejectConflict {
		return fmt.Errorf("Conflicting Nectere marketplace in %s. Use CODEX_PLUGIN_LINK to copy only.", indexPath)
	}

	dest := copyOnly
	if action != cipolicy.CodexInstallActionActionCopyOnly {
		dest = filepath.Join(marketplace, "codex-nectere")
		if action == cipolicy.CodexInstallActionActionInitAndInstall {
			if err := os.MkdirAll(filepath.Dir(indexPath), 0o755); err != nil {
				return err
			}
			srcMarket := filepath.Join(repoRoot, "codex", "marketplace.json")
			if err := copyFile(srcMarket, indexPath); err != nil {
				return err
			}
		}
		if err := runner([]string{"codex", "plugin", "marketplace", "add", marketplace}); err != nil {
			return err
		}
	}

	if err := os.MkdirAll(filepath.Dir(dest), 0o755); err != nil {
		return err
	}
	tmpDir, err := os.MkdirTemp(filepath.Dir(dest), ".codex-install-*")
	if err != nil {
		return err
	}
	defer os.RemoveAll(tmpDir)

	staged := filepath.Join(tmpDir, "new")
	previous := filepath.Join(tmpDir, "previous")
	if err := copyTreeWithSymlinks(bundleDir, staged); err != nil {
		return err
	}

	hadPrevious := false
	if _, err := os.Lstat(dest); err == nil {
		if err := os.Rename(dest, previous); err != nil {
			return err
		}
		hadPrevious = true
	}

	rollback := func() {
		if _, err := os.Lstat(dest); err == nil {
			_ = os.Rename(dest, staged)
		}
		if hadPrevious {
			if _, err := os.Lstat(previous); err == nil {
				_ = os.Rename(previous, dest)
			}
		}
	}

	if err := os.Rename(staged, dest); err != nil {
		rollback()
		return err
	}
	if action != cipolicy.CodexInstallActionActionCopyOnly {
		if err := runner([]string{"codex", "plugin", "add", "codex-nectere@nectere-local"}); err != nil {
			rollback()
			return err
		}
	}

	if stdout != nil {
		fmt.Fprintf(stdout, "Installed Codex plugin bundle at %s\n", dest)
		if action != cipolicy.CodexInstallActionActionCopyOnly {
			fmt.Fprintln(stdout, "Review the five Nectere hooks in Settings > Hooks or /hooks.")
		}
	}
	return nil
}

func copyFile(src, dst string) error {
	info, err := os.Stat(src)
	if err != nil {
		return err
	}
	in, err := os.Open(src)
	if err != nil {
		return err
	}
	defer in.Close()
	out, err := os.OpenFile(dst, os.O_CREATE|os.O_WRONLY|os.O_TRUNC, info.Mode().Perm())
	if err != nil {
		return err
	}
	_, copyErr := io.Copy(out, in)
	closeErr := out.Close()
	if copyErr != nil {
		return copyErr
	}
	return closeErr
}

func copyTreeWithSymlinks(src, dst string) error {
	return filepath.WalkDir(src, func(path string, d os.DirEntry, walkErr error) error {
		if walkErr != nil {
			return walkErr
		}
		rel, err := filepath.Rel(src, path)
		if err != nil {
			return err
		}
		target := dst
		if rel != "." {
			target = filepath.Join(dst, rel)
		}
		info, err := os.Lstat(path)
		if err != nil {
			return err
		}
		if info.Mode()&os.ModeSymlink != 0 {
			linkTarget, err := os.Readlink(path)
			if err != nil {
				return err
			}
			return os.Symlink(linkTarget, target)
		}
		if info.IsDir() {
			return os.MkdirAll(target, info.Mode().Perm())
		}
		return copyFile(path, target)
	})
}

// RunCLI parses positional `<bundle> [copy_only]` arguments and runs Install.
func RunCLI(args []string, repoRoot string, runner CmdRunner, stdout, stderr io.Writer) int {
	if len(args) < 1 || len(args) > 2 {
		fmt.Fprintln(stderr, "usage: install-codex <bundle> [copy_only]")
		return 2
	}
	copyOnly := ""
	if len(args) == 2 {
		copyOnly = strings.TrimSpace(args[1])
	}
	if err := Install(repoRoot, args[0], copyOnly, runner, stdout); err != nil {
		fmt.Fprintln(stderr, err)
		return 1
	}
	return 0
}
