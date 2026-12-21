// Command nectere-compute talks only to the local Nectere compute socket.
package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"github.com/WillBeebe/nexum/v3/nex"
)

func main() {
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := runCLI(ctx, os.Args[1:], os.Stdin, os.Stdout, os.Stderr, defaultRunOptions()); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func runCLI(ctx context.Context, args []string, stdin io.Reader, stdout, stderr io.Writer, opts runOptions) error {
	if len(args) == 1 && (args[0] == "--version" || args[0] == "-version" || args[0] == "version") {
		_, err := fmt.Fprintln(stdout, "nectere-compute", activeconv.BinaryVersion)
		return err
	}
	fs := flag.NewFlagSet("nectere-compute", flag.ContinueOnError)
	fs.SetOutput(stderr)
	path := fs.String("config", os.Getenv(exchange.ConfigEnv), "private operator configuration")
	peer := fs.String("peer", "", "target peer party ID, Comlink number, or auto")
	profile := fs.String("profile", "", "target compute profile name")
	outDir := fs.String("out-dir", "", "destination directory for detached output artifacts")
	if err := fs.Parse(args); err != nil {
		return err
	}
	printJSON := json.NewEncoder(stdout).Encode
	sub := fs.Arg(0)
	subArgs := fs.Args()
	if len(subArgs) > 0 {
		subArgs = subArgs[1:]
	}
	switch sub {
	case "keygen":
		if *peer != "" || *profile != "" || *outDir != "" {
			return errors.New("keygen does not accept -peer, -profile, or -out-dir")
		}
		if fs.NArg() != 3 {
			return errors.New("keygen PARTY CREDENTIAL")
		}
		p, err := exchange.Keygen(fs.Arg(1), fs.Arg(2))
		if err != nil {
			return err
		}
		return printJSON(p)
	case "daemon-id":
		if *peer != "" || *profile != "" || *outDir != "" {
			return errors.New("daemon-id does not accept -peer, -profile, or -out-dir")
		}
		if fs.NArg() != 2 {
			return errors.New("daemon-id PATH_TO_COMLINK_DAEMON_KEY")
		}
		keyPath := fs.Arg(1)
		if _, err := os.Lstat(keyPath); errors.Is(err, os.ErrNotExist) {
			id, err := nex.NewIdentity()
			if err != nil {
				return err
			}
			file, err := os.OpenFile(keyPath, os.O_WRONLY|os.O_CREATE|os.O_EXCL, 0600)
			if err != nil {
				return err
			}
			if err := errors.Join(json.NewEncoder(file).Encode(id), file.Close()); err != nil {
				return err
			}
		}
		st, err := os.Lstat(keyPath)
		if err != nil || !st.Mode().IsRegular() || st.Mode().Perm()&0077 != 0 {
			return errors.New("expected private daemon key")
		}
		data, err := os.ReadFile(keyPath)
		var id nex.Identity
		if err != nil || json.Unmarshal(data, &id) != nil {
			return errors.New("cannot read daemon key")
		}
		pub, err := id.Public()
		if err != nil {
			return err
		}
		fmt.Fprintln(stdout, pub.ID())
		return nil
	case "init":
		if *peer != "" || *profile != "" || *outDir != "" {
			return errors.New("init does not accept -peer, -profile, or -out-dir")
		}
		explicitConfig := false
		fs.Visit(func(f *flag.Flag) {
			if f.Name == "config" {
				explicitConfig = true
			}
		})
		return runInitCommand(subArgs, *path, explicitConfig, stderr, stdout, opts)
	case "export-card":
		if *peer != "" || *profile != "" || *outDir != "" {
			return errors.New("export-card does not accept -peer, -profile, or -out-dir")
		}
		return runExportCardCommand(subArgs, *path, stderr, stdout, opts)
	case "export-bundle":
		if *peer != "" || *profile != "" || *outDir != "" {
			return errors.New("export-bundle does not accept -peer, -profile, or -out-dir")
		}
		return runExportBundleCommand(subArgs, *path, stdin, stderr, stdout, opts)
	case "pair":
		if *peer != "" || *profile != "" || *outDir != "" {
			return errors.New("pair does not accept -peer, -profile, or -out-dir")
		}
		return runPairCommand(subArgs, *path, stdin, stderr, stdout)
	case "policy-merge":
		if *peer != "" || *profile != "" || *outDir != "" {
			return errors.New("policy-merge does not accept -peer, -profile, or -out-dir")
		}
		return runPolicyMergeCommand(subArgs, stderr, stdout)
	}

	cfgPath, targetPeer, targetProfile, targetOutDir, posArgs, err := parseSubcommandCommonFlags(sub, subArgs, stderr, *path, *peer, *profile, *outDir)
	if err != nil {
		return err
	}
	if targetProfile != "" {
		switch sub {
		case "job", "offer", "run", "availability", "profiles":
		default:
			return fmt.Errorf("-profile is not supported for %q", sub)
		}
	}
	if targetOutDir != "" {
		switch sub {
		case "run", "fetch", "report":
		default:
			return fmt.Errorf("-out-dir is not supported for %q", sub)
		}
	}

	c, err := exchange.Load(cfgPath)
	if err != nil {
		return err
	}
	cmd := exchange.Command{Op: sub, Peer: strings.TrimSpace(targetPeer), Profile: strings.TrimSpace(targetProfile)}
	if len(posArgs) > 0 {
		cmd.ID = posArgs[0]
	}
	switch cmd.Op {
	case "job":
		if len(posArgs) != 0 {
			return errors.New("job does not accept positional arguments")
		}
		// Run on the provider, then send the resulting public job description
		// to the requesting harness. Nothing in this file can itself launch work.
		job, err := exchange.NewJobForPeerProfile(c, targetPeer, targetProfile)
		if err != nil {
			return err
		}
		if err := compute.ValidateJob(job); err != nil {
			return err
		}
		return printJSON(job)
	case "offer":
		if len(posArgs) != 0 {
			return errors.New("offer")
		}
		return runOfferForPeerProfile(ctx, c, targetPeer, targetProfile, opts, stdout)
	case "run":
		if len(posArgs) != 1 || strings.TrimSpace(posArgs[0]) == "" {
			return errors.New("run FILE")
		}
		return runRecoverableForPeerProfile(ctx, c, targetPeer, targetProfile, posArgs[0], targetOutDir, opts, stdout)
	case "fetch":
		if len(posArgs) != 1 || strings.TrimSpace(posArgs[0]) == "" {
			return errors.New("fetch REQUEST_ID")
		}
		if strings.TrimSpace(targetOutDir) == "" {
			return errors.New("-out-dir is required for fetch")
		}
		written, err := opts.fetchFn()(ctx, c, targetPeer, posArgs[0], targetOutDir)
		if err != nil {
			return err
		}
		if written == nil {
			written = []string{}
		}
		return printJSON(map[string]any{
			"request_id": posArgs[0],
			"out_dir":    targetOutDir,
			"files":      written,
		})
	case "reserve":
		if len(posArgs) != 0 {
			return errors.New("reserve reads job JSON from stdin")
		}
		d := json.NewDecoder(stdin)
		d.DisallowUnknownFields()
		if err := d.Decode(&cmd.Job); err != nil {
			return err
		}
	case "start":
		if len(posArgs) != 2 {
			return errors.New("start REQUEST_ID FENCE")
		}
		cmd.Fence, err = strconv.ParseInt(posArgs[1], 10, 64)
		if err != nil {
			return errors.New("start REQUEST_ID FENCE")
		}
	case "status", "release":
		if len(posArgs) != 1 || strings.TrimSpace(posArgs[0]) == "" {
			return fmt.Errorf("%s REQUEST_ID", cmd.Op)
		}
	case "availability", "paired", "balances", "profiles":
		if len(posArgs) != 0 {
			return fmt.Errorf("%s does not accept positional arguments", cmd.Op)
		}
	case "report":
		if len(posArgs) != 1 || strings.TrimSpace(posArgs[0]) == "" {
			return errors.New("report REQUEST_ID")
		}
		cmd.Op = "status"
	default:
		return errors.New("expected job, offer, run, reserve, start, status, release, paired, availability, report, balances, profiles, fetch, init, export-card, export-bundle, pair, policy-merge, daemon-id or keygen")
	}
	out, err := callRPC(ctx, opts, c.Dir, cmd)
	if err != nil {
		return err
	}
	switch sub {
	case "report":
		d := out.Decision
		if d == nil || d.State != compute.Released || d.Reason != "" {
			return errors.New("no successful result")
		}
		target := strings.TrimSpace(targetPeer)
		if target == "" {
			target = d.Request.Job.Provider
		}
		pc, err := c.ResolvePeer(target)
		if err != nil {
			return err
		}
		if err := compute.VerifyDecision(*d, pc.Pins.Grant); err != nil {
			return err
		}
		return emitVerifiedReleaseWithFetch(ctx, c, pc, commandPeer(c, pc, target), d.Request.Job, *d, targetOutDir, opts, stdout)
	case "balances":
		bals := out.Balances
		if bals == nil {
			bals = []compute.ReciprocityBalance{}
		}
		return printJSON(struct {
			Balances []compute.ReciprocityBalance `json:"balances"`
		}{Balances: bals})
	case "profiles":
		profs := out.Profiles
		if profs == nil {
			profs = map[string][]compute.ProfileQuote{}
		}
		return printJSON(struct {
			Available bool                              `json:"available"`
			Profiles  map[string][]compute.ProfileQuote `json:"profiles"`
		}{Available: out.Available, Profiles: profs})
	}
	return printJSON(out)
}

func parseSubcommandCommonFlags(sub string, subArgs []string, stderr io.Writer, globalConfig, globalPeer, globalProfile, globalOutDir string) (cfgPath, peer, profile, outDir string, posArgs []string, err error) {
	if sub == "" {
		return globalConfig, globalPeer, globalProfile, globalOutDir, nil, nil
	}
	subFS := flag.NewFlagSet(sub, flag.ContinueOnError)
	subFS.SetOutput(stderr)
	cFlag := subFS.String("config", "", "private operator configuration")
	pFlag := subFS.String("peer", "", "target peer party ID, Comlink number, or auto")
	profFlag := subFS.String("profile", "", "target compute profile name")
	outFlag := subFS.String("out-dir", "", "destination directory for detached output artifacts")
	if err := subFS.Parse(subArgs); err != nil {
		return "", "", "", "", nil, err
	}
	mergeFlag := func(name, g, s string) (string, error) {
		g = strings.TrimSpace(g)
		s = strings.TrimSpace(s)
		if g != "" && s != "" && g != s {
			return "", fmt.Errorf("conflicting values for -%s", name)
		}
		if s != "" {
			return s, nil
		}
		return g, nil
	}
	cfgPath, err = mergeFlag("config", globalConfig, *cFlag)
	if err != nil {
		return "", "", "", "", nil, err
	}
	peer, err = mergeFlag("peer", globalPeer, *pFlag)
	if err != nil {
		return "", "", "", "", nil, err
	}
	profile, err = mergeFlag("profile", globalProfile, *profFlag)
	if err != nil {
		return "", "", "", "", nil, err
	}
	outDir, err = mergeFlag("out-dir", globalOutDir, *outFlag)
	if err != nil {
		return "", "", "", "", nil, err
	}
	return cfgPath, peer, profile, outDir, subFS.Args(), nil
}
