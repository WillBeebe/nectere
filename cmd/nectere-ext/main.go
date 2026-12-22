// Command nectere-ext signs, stages and tests Nectere extensions.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/extcheck"
	"github.com/WillBeebe/nectere/v2/internal/extdata"
	"github.com/WillBeebe/nectere/v2/internal/extension"
	"github.com/WillBeebe/nectere/v2/internal/release"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const usage = `nectere-ext check [--json] [--pub FILE] [DIR | --plugin ROOT]
nectere-ext verify [--pub FILE] (--registry ROOT | --plugin ROOT [--target os/arch] | DIR)
nectere-ext stage --root ROOT --out DIR [--offline] [--cache DIR] [--target os/arch]
nectere-ext pin --root ROOT --registry DIR --sequence N --index-sha256 HEX
nectere-ext publish --registry DIR --key FILE --sequence N [--merge-existing] [--pin ROOT] DIR...`

type report struct {
	OK     bool     `json:"ok"`
	Checks []string `json:"checks,omitempty"`
	Error  string   `json:"error,omitempty"`
}

func main() { os.Exit(run(os.Args[1:])) }
func run(args []string) int {
	if len(args) == 1 && (args[0] == "--help" || args[0] == "-h") {
		fmt.Println(usage)
		return 0
	}
	if len(args) == 1 && args[0] == "--version" {
		fmt.Println("nectere-ext", activeconv.BinaryVersion)
		return 0
	}
	invalid := func() int { fmt.Fprintln(os.Stderr, usage); return 2 }
	if len(args) == 0 {
		return invalid()
	}
	cmd := args[0]
	f := flag.NewFlagSet(cmd, flag.ContinueOnError)
	var plugin, registry, key, pub, pin, out, cache, digest string
	var sequence uint64
	root, platform := ".", extension.Target()
	var offline, mergeExisting bool
	asJSON := f.Bool("json", false, "print machine-readable results")
	switch cmd {
	case "verify", "check":
		f.StringVar(&plugin, "plugin", "", "installed plugin")
		f.StringVar(&pub, "pub", "", "trusted public key file for author testing")
		if cmd == "verify" {
			f.StringVar(&registry, "registry", "", "registry snapshot")
			f.StringVar(&platform, "target", platform, "target platform")
		}
	case "stage":
		f.StringVar(&root, "root", root, "source checkout")
		f.StringVar(&out, "out", "", "destination")
		f.StringVar(&platform, "target", platform, "target platform")
		f.StringVar(&cache, "cache", os.Getenv("NECTERE_EXT_CACHE"), "content cache")
		f.BoolVar(&offline, "offline", os.Getenv("NECTERE_EXT_OFFLINE") == "1", "disable downloads")
	case "pin":
		f.StringVar(&root, "root", "", "existing source checkout")
		f.StringVar(&registry, "registry", "", "signed registry snapshot")
		f.Uint64Var(&sequence, "sequence", 0, "expected new snapshot number")
		f.StringVar(&digest, "index-sha256", "", "independently reviewed SHA-256 of v1/index.json")
	case "publish":
		f.StringVar(&key, "key", "", "signing key path")
		f.StringVar(&registry, "registry", "", "registry output directory")
		f.Uint64Var(&sequence, "sequence", 0, "monotonic snapshot number")
		f.BoolVar(&mergeExisting, "merge-existing", false, "verify and extend an existing signed registry")
		f.StringVar(&pin, "pin", "", "also refresh checkout pins and generated sources")
	default:
		return invalid()
	}
	if err := f.Parse(args[1:]); errors.Is(err, flag.ErrHelp) {
		return 0
	} else if err != nil {
		return 2
	}
	k := extension.Trust()
	var r report
	finish := func(err error) int {
		r.OK = err == nil
		if err != nil {
			r.Error = err.Error()
		}
		if *asJSON {
			_ = json.NewEncoder(os.Stdout).Encode(r)
		} else if err != nil {
			fmt.Fprintln(os.Stderr, "nectere-ext:", err)
		} else {
			fmt.Println("OK", strings.Join(r.Checks, ", "))
		}
		if err != nil {
			return 1
		}
		return 0
	}
	if pub != "" {
		p, err := release.LoadPublicKey(pub)
		if err != nil {
			return finish(err)
		}
		k = p
	}
	switch cmd {
	case "pin":
		if root == "" || registry == "" || sequence == 0 || digest == "" || f.NArg() != 0 {
			return invalid()
		}
		if err := extension.RefreshPin(registry, root, sequence, digest, k); err != nil {
			return finish(err)
		}
		r.Checks = append(r.Checks, fmt.Sprintf("registry sequence %d", sequence), "index sha256 "+digest)
		return finish(nil)
	case "stage":
		if out == "" || f.NArg() != 0 {
			return invalid()
		}
		r.Checks = append(r.Checks, "stage "+platform)
		return finish(extension.Stage(root, out, platform, cache, offline, k))
	case "publish":
		if registry == "" || key == "" || sequence == 0 || f.NArg() == 0 {
			return invalid()
		}
		priv, err := release.LoadPrivateKey(key)
		if err != nil {
			return finish(err)
		}
		lock, err := extension.PublishWithOptions(registry, f.Args(), sequence, priv, extension.PublishOptions{
			MergeExisting: mergeExisting,
		})
		if err != nil {
			return finish(err)
		}
		r.Checks = append(r.Checks, "index sha256 "+lock.Index)
		if pin != "" {
			return finish(extension.Pin(registry, pin, lock, k))
		}
		return finish(nil)
	}
	count := f.NArg()
	dir := f.Arg(0)
	if cmd == "check" && count == 0 && plugin == "" {
		// An explicit package takes precedence over an enclosing checkout.
		if _, err := os.Lstat(extension.ManifestName); os.IsNotExist(err) {
			if _, err := os.Lstat("extensions.lock.json"); err == nil {
				plugin = "."
			}
		}
		if plugin == "" {
			dir, count = ".", 1
		}
	}
	if registry != "" {
		count++
	}
	if plugin != "" {
		count++
	}
	if count != 1 {
		return invalid()
	}
	if registry != "" {
		idx, err := extension.VerifyRegistry(registry, k)
		if err == nil {
			r.Checks = append(r.Checks, fmt.Sprintf("registry sequence %d (%d packages)", idx.Sequence, len(idx.Packages)))
		}
		return finish(err)
	}
	var ms []extension.Manifest
	if plugin != "" {
		var err error
		ms, err = extension.VerifyPlugin(plugin, platform, k)
		if err != nil {
			return finish(err)
		}
	} else {
		m, err := extension.VerifyDirectory(dir, k)
		if err != nil {
			return finish(err)
		}
		ms = []extension.Manifest{m}
	}
	r.Checks = append(r.Checks, "signatures, hashes and compatibility")
	if cmd == "verify" {
		return finish(nil)
	}
	// The suite uses a private temporary store, never a configured daemon or backend.
	for _, pair := range os.Environ() {
		name, _, _ := strings.Cut(pair, "=")
		if strings.HasPrefix(name, "NECTERE_") || strings.HasPrefix(name, "PLUGIN_") {
			os.Unsetenv(name)
		}
	}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Minute)
	defer cancel()
	if err := extcheck.Host(ctx, nil); err != nil {
		return finish(fmt.Errorf("host: %w", err))
	}
	r.Checks = append(r.Checks, "leases, HMAC identity, witness separation and receipts")
	for _, m := range ms {
		if err := conform(ctx, plugin, dir, m); err != nil {
			return finish(fmt.Errorf("%s: %w", m.Name, err))
		}
		r.Checks = append(r.Checks, m.Name)
	}
	return finish(nil)
}
func conform(ctx context.Context, plugin, dir string, m extension.Manifest) error {
	runtimeRoot := filepath.Join(dir, "targets", extension.Target())
	if plugin != "" {
		tmp, err := os.MkdirTemp("", "nectere-ext-input-*")
		if err != nil {
			return err
		}
		defer os.RemoveAll(tmp)
		if err := extension.Materialize(plugin, tmp, m); err != nil {
			return err
		}
		dir = tmp
		runtimeRoot = plugin
	}
	switch {
	case m.Has(extension.Skill):
		return extdata.ValidateSkill(dir, m.Entry)
	case m.Has(extension.Pipeline):
		return extdata.ValidatePipeline(dir, m.Entry)
	}
	d, found, err := swarm.ParseAgentDir(filepath.Join(dir, filepath.Dir(m.Entry)))
	if err != nil {
		return err
	}
	if !found {
		return errors.New("agent entry not found")
	}
	d, err = swarm.BindExtension(m, d, extension.Target())
	if err != nil {
		return err
	}
	if m.Has(extension.Helper) {
		return extcheck.Helper(ctx, runtimeRoot, d, m.Has(extension.Witness))
	}
	return extcheck.Host(ctx, &d)
}
