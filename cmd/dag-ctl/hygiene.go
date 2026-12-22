package main

import (
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"sort"
	"strings"
	"text/tabwriter"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/comlinkconfig"
	"github.com/WillBeebe/nectere/v2/internal/hygiene"
)

func cmdHygiene(args []string) {
	if err := runHygiene(context.Background(), args, os.Stdout); err != nil {
		fatalf("%v", err)
	}
}

func hygieneBaseDir() string {
	if v := strings.TrimSpace(os.Getenv(hygiene.EnvPluginDataDir)); v != "" {
		return v
	}
	if dirs := activeconv.ActiveConvsBaseDirs(); len(dirs) > 0 {
		return dirs[0]
	}
	return ""
}

func runHygiene(ctx context.Context, args []string, out io.Writer) error {
	if len(args) == 0 {
		return fmt.Errorf("usage: dag-ctl hygiene status|scan|reclaim|report|doctor")
	}
	sub, rest := args[0], args[1:]
	fs := flag.NewFlagSet("hygiene "+sub, flag.ContinueOnError)
	fs.SetOutput(out)
	jsonOut := fs.Bool("json", false, "print JSON")
	var history bool
	var peer, origin string
	if sub == "doctor" {
		fs.BoolVar(&history, "history", false, "preview shared history access from the local environment")
		fs.StringVar(&peer, "peer", "", "limit the history preview to this Comlink peer number")
		fs.StringVar(&origin, "origin", "", "check relay access for this Comlink origin number")
	}
	classes := fs.String("class", "", "comma-separated classes (go_cache,go_tmp,member_tmp)")
	dryRun := fs.Bool("dry-run", false, "report what would be removed without deleting")
	since := fs.Duration("since", 7*24*time.Hour, "report window")
	if err := fs.Parse(rest); err != nil {
		return err
	}
	if history {
		if fs.NArg() != 0 {
			return fmt.Errorf("usage: dag-ctl hygiene doctor --history [--peer NUMBER] [--origin NUMBER] [--json]")
		}
		return printHistoryAccess(out, peer, origin, *jsonOut)
	}
	if peer != "" || origin != "" {
		return fmt.Errorf("--peer and --origin require --history")
	}
	base := hygieneBaseDir()
	switch sub {
	case "status":
		shard, ok, err := activeconv.ReadHostHygieneShard(base)
		if err != nil {
			return err
		}
		if !ok {
			fmt.Fprintln(out, "No hygiene census yet. Run `dag-ctl hygiene scan`.")
			return nil
		}
		return printHygieneShard(out, shard, *jsonOut)
	case "scan", "reclaim":
		opts := hygiene.RunOptions{
			Env:     hygiene.Env{PluginDataDir: base},
			Surface: "cli_" + sub,
			Actor:   "dag-ctl",
			Classes: splitCSV(*classes),
			DryRun:  *dryRun,
			Budget:  5 * time.Minute,
		}
		if sub == "reclaim" {
			opts.Reclaim = true
			// Explicit classes run as auto (still capped by each rule's ceiling).
			opts.Force = len(opts.Classes) > 0
		}
		rep, err := hygiene.Run(ctx, opts)
		if err != nil {
			return err
		}
		for _, e := range rep.Errors {
			fmt.Fprintln(os.Stderr, "warning:", e)
		}
		if sub == "reclaim" {
			for _, r := range rep.Reclaimed {
				verb := "removed"
				if r.DryRun {
					verb = "would remove"
				}
				fmt.Fprintf(out, "%s: %s %d item(s), %s (skipped %d, mode %s)\n", r.Class, verb, r.Items, activeconv.FormatBytes(r.Bytes), r.Skipped, r.Mode)
			}
			if len(rep.Reclaimed) == 0 {
				fmt.Fprintln(out, "Nothing to reclaim. Rules in shadow mode only report; pass --class to run one explicitly.")
			}
		}
		return printHygieneShard(out, rep.Shard, *jsonOut)
	case "report":
		recs, err := activeconv.ReadReclaimRecords(base, 5000)
		if err != nil {
			return err
		}
		return printHygieneReport(out, recs, time.Now().Add(-*since), *jsonOut)
	case "doctor":
		return runHygieneDoctor(out, base)
	default:
		return fmt.Errorf("unknown hygiene subcommand %q", sub)
	}
}

func printHistoryAccess(out io.Writer, peer, origin string, asJSON bool) error {
	p, err := comlinkconfig.PreviewHistoryAccess(peer, origin)
	if err != nil {
		return err
	}
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(p)
	}
	fmt.Fprintf(out, "Local policy   role=%s   comlink_configured=%t   history_enabled=%t   mesh_configured=%t\n",
		p.Role, p.ComlinkConfigured, p.HistoryEnabled, p.MeshConfigured)
	fmt.Fprintf(out, "Export filters   detail=%s   relay=%s\n", p.DetailPolicy, p.RelayPolicy)
	fmt.Fprintln(out, "Access requires a verified Comlink v2 circuit and matching pins. No live checks performed.")
	if p.Role == comlinkconfig.HistoryRoleRegistry {
		if p.Origin == "" {
			fmt.Fprintln(out, "Relay columns check the recipient only. Use --origin to check both peers.")
		} else {
			fmt.Fprintf(out, "Relay columns include the origin check for %s.\n", p.Origin)
		}
	}
	if len(p.Peers) == 0 {
		fmt.Fprintln(out, "No history peers configured.")
		return nil
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "PEER\tSOURCE\tPINNED\tSUMMARY\tDETAIL\tRELAY SUMMARY\tRELAY DETAIL")
	for _, row := range p.Peers {
		fmt.Fprintf(tw, "%s\t%s\t%t\t%t\t%t\t%t\t%t\n",
			row.Peer, row.Source, row.Pinned, row.Summary, row.Detail, row.RelaySummary, row.RelayDetail)
	}
	return tw.Flush()
}

func splitCSV(s string) []string {
	var out []string
	for _, p := range strings.Split(s, ",") {
		if p = strings.TrimSpace(p); p != "" {
			out = append(out, p)
		}
	}
	return out
}

func printHygieneShard(out io.Writer, shard activeconv.HostHygieneShard, asJSON bool) error {
	if asJSON {
		enc := json.NewEncoder(out)
		enc.SetIndent("", "  ")
		return enc.Encode(shard)
	}
	fmt.Fprintf(out, "Host %s, census %s (%s)\n", shard.Host, shard.UpdatedAt.Local().Format(time.RFC3339), shard.Surface)
	if shard.DiskTotalBytes > 0 {
		fmt.Fprintf(out, "Disk %s: %s free of %s\n", shard.DiskPath, activeconv.FormatBytes(int64(shard.DiskFreeBytes)), activeconv.FormatBytes(int64(shard.DiskTotalBytes)))
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "CLASS\tMODE\tSIZE\tITEMS\tRECLAIMABLE\tNOTE")
	for _, c := range shard.Classes {
		note := c.Note
		if c.BudgetBytes > 0 {
			note = strings.TrimSpace("budget " + activeconv.FormatBytes(c.BudgetBytes) + " " + note)
		}
		fmt.Fprintf(tw, "%s\t%s\t%s\t%d\t%s\t%s\n", c.Name, c.Mode, activeconv.FormatBytes(c.Bytes), c.Items, activeconv.FormatBytes(c.ReclaimableBytes), note)
	}
	return tw.Flush()
}

type hygieneReportRow struct {
	Class       string `json:"class"`
	Runs        int    `json:"runs"`
	Removed     int64  `json:"removed_bytes"`
	WouldRemove int64  `json:"would_remove_bytes"`
	Items       int    `json:"items"`
	Skipped     int    `json:"skipped"`
}

func printHygieneReport(out io.Writer, recs []activeconv.ReclaimRecord, cutoff time.Time, asJSON bool) error {
	rows := map[string]*hygieneReportRow{}
	for _, r := range recs {
		if ts, err := time.Parse(time.RFC3339Nano, r.Timestamp); err == nil && ts.Before(cutoff) {
			continue
		}
		row := rows[r.Class]
		if row == nil {
			row = &hygieneReportRow{Class: r.Class}
			rows[r.Class] = row
		}
		row.Runs++
		row.Items += r.Items
		row.Skipped += r.Skipped
		if r.DryRun {
			row.WouldRemove += r.Bytes
		} else {
			row.Removed += r.Bytes
		}
	}
	list := make([]hygieneReportRow, 0, len(rows))
	for _, r := range rows {
		list = append(list, *r)
	}
	sort.Slice(list, func(i, j int) bool { return list[i].Class < list[j].Class })
	if asJSON {
		return json.NewEncoder(out).Encode(list)
	}
	tw := tabwriter.NewWriter(out, 0, 4, 2, ' ', 0)
	fmt.Fprintln(tw, "CLASS\tRUNS\tREMOVED\tWOULD REMOVE (shadow/dry-run)\tITEMS\tSKIPPED")
	for _, r := range list {
		fmt.Fprintf(tw, "%s\t%d\t%s\t%s\t%d\t%d\n", r.Class, r.Runs, activeconv.FormatBytes(r.Removed), activeconv.FormatBytes(r.WouldRemove), r.Items, r.Skipped)
	}
	return tw.Flush()
}

// runHygieneDoctor checks host settings and prints the fix for each. It
// changes nothing.
func runHygieneDoctor(out io.Writer, base string) error {
	env := hygiene.ResolveEnv(hygiene.Env{PluginDataDir: base})
	pol := hygiene.PolicyFromEnv()
	ok := func(msg string) { fmt.Fprintln(out, "ok   ", msg) }
	fix := func(msg, how string) { fmt.Fprintf(out, "fix   %s\n      %s\n", msg, how) }

	if gf, err := exec.Command("go", "env", "GOFLAGS").Output(); err == nil {
		if strings.Contains(string(gf), "-trimpath") {
			ok("go env GOFLAGS has -trimpath (worktrees share Go cache entries)")
		} else {
			fix("go env GOFLAGS lacks -trimpath, so every worktree compiles its own copy of each package",
				"go env -w GOFLAGS=-trimpath   (also affects your own shell builds)")
		}
	}
	if st, err := hygiene.ScanGoCache(context.Background(), env.GoCache, hygiene.TrimOptions{}); err == nil {
		if st.Bytes > pol.GoCacheMaxBytes {
			fix(fmt.Sprintf("Go cache %s is over its %s budget", activeconv.FormatBytes(st.Bytes), activeconv.FormatBytes(pol.GoCacheMaxBytes)),
				"dag-ctl hygiene reclaim --class go_cache --dry-run, then without --dry-run")
		} else {
			ok(fmt.Sprintf("Go cache %s within %s budget", activeconv.FormatBytes(st.Bytes), activeconv.FormatBytes(pol.GoCacheMaxBytes)))
		}
	}
	for _, r := range hygiene.DefaultRules() {
		mode := activeconv.AdvisoryShadow
		if r.ModeOf != nil {
			mode = r.ModeOf(pol)
		}
		fmt.Fprintf(out, "mode  %-16s %s\n", r.Name, mode)
	}
	if _, ok2, _ := activeconv.ReadHostHygieneShard(base); !ok2 {
		fix("no host hygiene census yet", "dag-ctl hygiene scan")
	}
	if src := os.Getenv("NECTERE_DISK_GUARD_SOURCE"); src != "" {
		if !filepath.IsAbs(src) {
			fix("relative disk guard source", "set NECTERE_DISK_GUARD_SOURCE to an absolute file path")
		} else if b, err := os.ReadFile(src); err != nil {
			fix("cannot read disk guard source", "check NECTERE_DISK_GUARD_SOURCE")
		} else if strings.Contains(string(b), "clean\", \"-cache") {
			fix("disk guard purges the whole Go cache under pressure", "have the guard call `dag-ctl hygiene reclaim --class go_cache,go_tmp` first")
		}
	}
	return nil
}
