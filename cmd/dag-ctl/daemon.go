package main

import (
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/daemon"
)

var daemonValueFlags = map[string]bool{
	"host":         true,
	"data-dir":     true,
	"plugin-root":  true,
	"runner":       true,
	"runtime-file": true,
	"log-file":     true,
	"port":         true,
	"timeout":      true,
	"swarm":        true,
	"swarm-id":     true,
}

func cmdDaemon(args []string) {
	if err := runDaemon(args, os.Stdout); err != nil {
		fatalf("%v", err)
	}
}

func daemonHostName(id string) string {
	if id == daemon.HostAntigravity {
		return "antigravity"
	}
	return id
}

func runDaemon(args []string, stdout io.Writer) error {
	if stdout == nil {
		stdout = os.Stdout
	}
	sub, flagArgs := splitSwarmArgs(args, daemonValueFlags)
	if sub == "" {
		return errors.New("usage: dag-ctl daemon <start|status|stop|url> [--host auto|antigravity|codex|cursor|claude|opencode] [--json]")
	}
	sub = strings.ToLower(strings.TrimSpace(sub))

	fs := flag.NewFlagSet("daemon "+sub, flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	hostFlag := fs.String("host", "", "target host profile (auto|antigravity|codex|cursor|claude|opencode)")
	dataDirFlag := fs.String("data-dir", "", "override daemon data directory")
	pluginRootFlag := fs.String("plugin-root", "", "override plugin root directory")
	runnerFlag := fs.String("runner", "", "override dag-runner binary path")
	runtimeFileFlag := fs.String("runtime-file", "", "override runtime.json path")
	logFileFlag := fs.String("log-file", "", "override daemon log file path")
	portFlag := fs.Int("port", 0, "preferred localhost port (0 = ephemeral)")
	timeoutFlag := fs.Duration("timeout", 0, "bounded startup/stop timeout (e.g. 15s)")
	swarmFlag := fs.String("swarm", "", "optional swarm ID to deep-link in dashboard URL")
	swarmIDFlag := fs.String("swarm-id", "", "alias for --swarm")
	ensureFlag := fs.Bool("ensure", false, "start daemon if not running (for url subcommand)")
	startFlag := fs.Bool("start", false, "alias for --ensure")
	asJSON := fs.Bool("json", false, "output JSON")

	if err := fs.Parse(flagArgs); err != nil {
		return fmt.Errorf("usage: dag-ctl daemon %s [--host auto|antigravity|codex|cursor|claude|opencode] [--json]: %w", sub, err)
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected arguments for daemon %s: %s", sub, strings.Join(fs.Args(), " "))
	}

	opts := daemon.Options{
		Host:        strings.TrimSpace(*hostFlag),
		PluginRoot:  strings.TrimSpace(*pluginRootFlag),
		DataDir:     strings.TrimSpace(*dataDirFlag),
		RunnerPath:  strings.TrimSpace(*runnerFlag),
		RuntimeFile: strings.TrimSpace(*runtimeFileFlag),
		LogFile:     strings.TrimSpace(*logFileFlag),
		Port:        *portFlag,
	}
	if *timeoutFlag < 0 {
		return errors.New("--timeout must be non-negative")
	}

	ctx := context.Background()
	swarmID := nonEmptyStr(*swarmFlag, *swarmIDFlag)

	switch sub {
	case "start", "ensure":
		if *timeoutFlag > 0 {
			opts.StartupTimeout = *timeoutFlag
		}
		rt, started, err := daemon.EnsureRunning(ctx, opts)
		if err != nil {
			return err
		}
		dashURL := daemon.DashboardURL(rt, swarmID)
		resolvedHost := nonEmptyStr(rt.Host, daemon.ResolveHost(opts.Host))
		if *asJSON {
			raw, err := json.Marshal(map[string]any{
				"running":       true,
				"started":       started,
				"host":          resolvedHost,
				"pid":           rt.PID,
				"port":          rt.Port,
				"url":           fmt.Sprintf("http://127.0.0.1:%d", rt.Port),
				"dashboard_url": dashURL,
				"data_dir":      daemon.ResolveDataDir(opts),
				"runtime":       rt,
			})
			if err != nil {
				return err
			}
			writePrettyJSON(stdout, raw)
			return nil
		}
		fmt.Fprintf(stdout, "Nectere daemon ready (started=%t, host=%s, pid=%d, port=%d)\n",
			started, daemonHostName(resolvedHost), rt.PID, rt.Port)
		if dashURL != "" {
			fmt.Fprintf(stdout, "Dashboard: %s\n", dashURL)
		}
		return nil

	case "status":
		if *timeoutFlag > 0 {
			opts.HealthTimeout = *timeoutFlag
		}
		rep, err := daemon.Status(ctx, opts)
		if err != nil {
			return err
		}
		if swarmID != "" && rep.Runtime != nil {
			rep.DashboardURL = daemon.DashboardURL(rep.Runtime, swarmID)
		}
		if *asJSON {
			raw, err := json.Marshal(rep)
			if err != nil {
				return err
			}
			writePrettyJSON(stdout, raw)
			return nil
		}
		if rep.Running {
			fmt.Fprintf(stdout, "Nectere daemon: running (healthy=%t, host=%s, pid=%d, port=%d)\n",
				rep.Healthy, daemonHostName(rep.Host), rep.PID, rep.Port)
			if rep.DataDir != "" {
				fmt.Fprintf(stdout, "DataDir:   %s\n", rep.DataDir)
			}
			if rep.RuntimeFile != "" {
				fmt.Fprintf(stdout, "Runtime:   %s\n", rep.RuntimeFile)
			}
			if rep.DashboardURL != "" {
				fmt.Fprintf(stdout, "Dashboard: %s\n", rep.DashboardURL)
			}
			if !rep.Healthy && rep.Error != "" {
				fmt.Fprintf(stdout, "Error:     %s\n", rep.Error)
			}
			return nil
		}
		fmt.Fprintf(stdout, "Nectere daemon: stopped (host=%s, data_dir=%s)\n", daemonHostName(rep.Host), rep.DataDir)
		if rep.Error != "" {
			fmt.Fprintf(stdout, "Note:      %s\n", rep.Error)
		}
		return nil

	case "stop":
		if *timeoutFlag > 0 {
			opts.StopTimeout = *timeoutFlag
		}
		stopped, err := daemon.Stop(ctx, opts)
		if err != nil {
			return err
		}
		if *asJSON {
			raw, err := json.Marshal(map[string]any{
				"stopped":  stopped,
				"host":     daemon.ResolveHost(opts.Host),
				"data_dir": daemon.ResolveDataDir(opts),
			})
			if err != nil {
				return err
			}
			writePrettyJSON(stdout, raw)
			return nil
		}
		if stopped {
			fmt.Fprintln(stdout, "Nectere daemon stopped.")
		} else {
			fmt.Fprintln(stdout, "Nectere daemon is not running.")
		}
		return nil

	case "url":
		var dashURL string
		var port, pid int
		host := daemon.ResolveHost(opts.Host)
		if *ensureFlag || *startFlag {
			if *timeoutFlag > 0 {
				opts.StartupTimeout = *timeoutFlag
			}
			rt, _, err := daemon.EnsureRunning(ctx, opts)
			if err != nil {
				return err
			}
			dashURL = daemon.DashboardURL(rt, swarmID)
			port = rt.Port
			pid = rt.PID
			if rt.Host != "" {
				host = rt.Host
			}
		} else {
			if *timeoutFlag > 0 && *timeoutFlag < 5*time.Second {
				opts.HealthTimeout = *timeoutFlag
			}
			rep, err := daemon.Status(ctx, opts)
			if err != nil {
				return err
			}
			if !rep.Running || rep.Runtime == nil {
				return fmt.Errorf("nectere daemon is not running (run \"dag-ctl daemon start --host %s\")", daemonHostName(rep.Host))
			}
			dashURL = daemon.DashboardURL(rep.Runtime, swarmID)
			port = rep.Port
			pid = rep.PID
			host = rep.Host
		}
		if *asJSON {
			payload := map[string]any{
				"url":  dashURL,
				"host": host,
				"port": port,
				"pid":  pid,
			}
			if swarmID != "" {
				payload["swarm_id"] = swarmID
			}
			raw, err := json.Marshal(payload)
			if err != nil {
				return err
			}
			writePrettyJSON(stdout, raw)
			return nil
		}
		fmt.Fprintln(stdout, dashURL)
		return nil

	default:
		return fmt.Errorf("unknown daemon subcommand %q (want start|status|stop|url)", sub)
	}
}
