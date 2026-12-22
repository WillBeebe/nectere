// Binary nectere-tui launches the Nectere Bubble Tea Claude Code CLI client
// over bidirectional stream-json with live Swarm/Board/Mesh/Proof inspection
// and coordinator push-wake delivery.
package main

import (
	"context"
	"flag"
	"fmt"
	"io"
	"os"
	"os/signal"
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/claude/tui/internal/claudebidi"
	"github.com/WillBeebe/nectere/claude/tui/internal/tui"
	tea "github.com/charmbracelet/bubbletea"
)

// Version is reported by --version and may be overridden via -ldflags.
var Version = "1.3.0"

type stringSliceFlag []string

func (s *stringSliceFlag) String() string {
	return strings.Join(*s, ",")
}

func (s *stringSliceFlag) Set(val string) error {
	trimmed := strings.TrimSpace(val)
	if trimmed != "" {
		*s = append(*s, trimmed)
	}
	return nil
}

type resumeFlag struct {
	enabled   bool
	sessionID string
}

func (r *resumeFlag) String() string {
	if r == nil {
		return "false"
	}
	if r.sessionID != "" {
		return r.sessionID
	}
	if r.enabled {
		return "true"
	}
	return "false"
}

func (r *resumeFlag) Set(val string) error {
	trimmed := strings.TrimSpace(val)
	switch strings.ToLower(trimmed) {
	case "", "true", "1", "yes":
		r.enabled = true
	case "false", "0", "no":
		r.enabled = false
		r.sessionID = ""
	default:
		r.enabled = true
		r.sessionID = trimmed
	}
	return nil
}

func (r *resumeFlag) IsBoolFlag() bool { return true }

type cliOptions struct {
	Host            string
	DataDir         string
	RuntimeFile     string
	NoDaemon        bool
	SessionID       string
	Resume          bool
	ForkFrom        string
	SwarmID         string
	Model           string
	Effort          string
	PermissionMode  string
	Cwd             string
	ClaudeBin       string
	StrictMCP       bool
	ExtraMCPConfigs []string
	DisableAllHooks bool
	NoWake          bool
	NoMouse         bool
	NotifyFlag      string
	NotifyMode      tui.NotifyMode
	Version         bool
	InitialPrompt   string
}

func parseCLIOptions(args []string, stderr io.Writer) (*cliOptions, error) {
	opts := &cliOptions{
		Host:           "claude",
		PermissionMode: "default",
		StrictMCP:      true,
	}
	var extraMCP stringSliceFlag
	var resumeVal resumeFlag

	fs := flag.NewFlagSet("nectere-tui", flag.ContinueOnError)
	fs.SetOutput(stderr)

	fs.StringVar(&opts.Host, "host", opts.Host, "Nectere daemon host identifier")
	fs.StringVar(&opts.DataDir, "data-dir", "", "Nectere data directory override")
	fs.StringVar(&opts.RuntimeFile, "runtime-file", "", "Path to daemon runtime.json")
	fs.BoolVar(&opts.NoDaemon, "no-daemon", false, "Do not spawn daemon via dag-ctl; read existing runtime.json or run offline")
	fs.StringVar(&opts.SessionID, "session-id", "", "Explicit Claude session/conversation UUID")
	fs.Var(&resumeVal, "resume", "Resume existing Claude session (requires session ID via --resume=<id>, --resume <id>, or --session-id <id>)")
	fs.StringVar(&opts.ForkFrom, "fork-from", "", "Fork a new session from an existing Claude session ID")
	fs.StringVar(&opts.SwarmID, "swarm", "", "Initial Nectere swarm ID to inspect")
	fs.StringVar(&opts.Model, "model", "", "Claude model alias or full name")
	fs.StringVar(&opts.Effort, "effort", "", "Reasoning effort (low|medium|high|xhigh|max)")
	fs.StringVar(&opts.PermissionMode, "permission-mode", opts.PermissionMode, "Claude CLI permission mode")
	fs.StringVar(&opts.Cwd, "cwd", "", "Working directory for Claude subprocess")
	fs.StringVar(&opts.ClaudeBin, "claude-bin", "", "Path or name of claude CLI binary")
	fs.BoolVar(&opts.StrictMCP, "strict-mcp", opts.StrictMCP, "Pass --strict-mcp-config alongside staged MCP config")
	fs.Var(&extraMCP, "extra-mcp-config", "Additional --mcp-config file path (repeatable)")
	fs.BoolVar(&opts.DisableAllHooks, "disable-all-hooks", false, "Stage settings.json with disableAllHooks=true")
	fs.BoolVar(&opts.NoWake, "no-wake", false, "Show coordinator wakes as toasts without auto-injecting prompts")
	fs.BoolVar(&opts.NoMouse, "no-mouse", false, "Disable terminal mouse capture so native text selection works without Shift-drag")
	fs.StringVar(&opts.NotifyFlag, "notify", "", "Dialog alert mode: off|bell|desktop (env NECTERE_TUI_NOTIFY, default bell)")
	fs.BoolVar(&opts.Version, "version", false, "Print version and exit")

	if err := fs.Parse(args); err != nil {
		return nil, err
	}

	opts.ExtraMCPConfigs = []string(extraMCP)
	opts.Resume = resumeVal.enabled
	if opts.SessionID == "" && resumeVal.sessionID != "" {
		opts.SessionID = resumeVal.sessionID
	}
	if rest := fs.Args(); len(rest) > 0 {
		// Support positional `--resume <session-id>` convenience when no --session-id
		// was supplied and there is a single whitespace-free token after --resume.
		if opts.Resume && opts.SessionID == "" && opts.ForkFrom == "" && len(rest) == 1 && !strings.ContainsAny(rest[0], " \t\n") {
			opts.SessionID = strings.TrimSpace(rest[0])
		} else {
			opts.InitialPrompt = strings.TrimSpace(strings.Join(rest, " "))
		}
	}
	if opts.Resume && strings.TrimSpace(opts.SessionID) == "" && strings.TrimSpace(opts.ForkFrom) == "" {
		err := fmt.Errorf("--resume requires a session ID (use --resume <session-id>, --resume=<session-id>, or --session-id <id>)")
		if stderr != nil {
			_, _ = fmt.Fprintf(stderr, "nectere-tui: %v\n", err)
		}
		return nil, err
	}
	notifyMode, err := tui.ResolveNotifyMode(opts.NotifyFlag, os.Getenv)
	if err != nil {
		if stderr != nil {
			_, _ = fmt.Fprintf(stderr, "nectere-tui: %v\n", err)
		}
		return nil, err
	}
	opts.NotifyMode = notifyMode
	return opts, nil
}

func buildProgramOptions(opts *cliOptions) []tea.ProgramOption {
	progOpts := []tea.ProgramOption{tea.WithAltScreen()}
	if opts == nil || !opts.NoMouse {
		progOpts = append(progOpts, tea.WithMouseCellMotion())
	}
	return progOpts
}

func runMain(args []string, stdout, stderr io.Writer) int {
	opts, err := parseCLIOptions(args, stderr)
	if err != nil {
		if err == flag.ErrHelp {
			return 0
		}
		return 2
	}
	if opts.Version {
		_, _ = fmt.Fprintf(stdout, "nectere-tui %s\n", Version)
		return 0
	}

	permMode := claudebidi.NormalizePermissionMode(opts.PermissionMode)
	if permMode == "" {
		permMode = "default"
	}
	if err := claudebidi.ValidatePermissionForUID(permMode, os.Geteuid()); err != nil {
		_, _ = fmt.Fprintf(stderr, "nectere-tui: %v\n", err)
		return 1
	}

	cwd := strings.TrimSpace(opts.Cwd)
	if cwd == "" {
		wd, err := os.Getwd()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "nectere-tui: resolve cwd: %v\n", err)
			return 1
		}
		cwd = wd
	} else {
		abs, err := filepath.Abs(cwd)
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "nectere-tui: invalid --cwd %q: %v\n", opts.Cwd, err)
			return 1
		}
		cwd = abs
	}

	sessionID := strings.TrimSpace(opts.SessionID)
	if sessionID == "" && (!opts.Resume || strings.TrimSpace(opts.ForkFrom) != "") {
		generated, err := tui.NewUUIDv4()
		if err != nil {
			_, _ = fmt.Fprintf(stderr, "nectere-tui: generate session id: %v\n", err)
			return 1
		}
		sessionID = generated
	}
	convID := sessionID

	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	var daemon *tui.DaemonClient
	daemonCfg := tui.DaemonConfig{
		Host:        opts.Host,
		DataDir:     opts.DataDir,
		RuntimeFile: opts.RuntimeFile,
		NoDaemon:    opts.NoDaemon,
		SwarmID:     opts.SwarmID,
	}
	daemon, err = tui.ConnectDaemon(ctx, daemonCfg)
	if err != nil {
		if opts.NoDaemon && strings.TrimSpace(opts.RuntimeFile) == "" {
			_, _ = fmt.Fprintf(stderr, "nectere-tui: daemon unavailable (--no-daemon offline mode): %v\n", err)
			daemon = nil
		} else {
			_, _ = fmt.Fprintf(stderr, "nectere-tui: %v\n", err)
			return 1
		}
	}

	var (
		dataDirForStage string
		mcpURL          string
		sidecarToken    string
		convSig         string
	)
	if daemon != nil {
		dataDirForStage = daemon.DataDir()
		mcpURL = daemon.MCPURL()
		sidecarToken = daemon.Token()
		if hmacKey := daemon.HMACKey(); hmacKey != "" && convID != "" {
			convSig = tui.SignConvHeader(hmacKey, convID)
		}
	} else {
		dataDirForStage = strings.TrimSpace(opts.DataDir)
	}

	stageSlugID := convID
	if stageSlugID == "" {
		stageSlugID = fmt.Sprintf("tui-%d", time.Now().UnixNano())
	}
	staged, err := claudebidi.PrepareTUIConfigDir(claudebidi.ConfigDirOptions{
		DataDir:         dataDirForStage,
		ConvID:          stageSlugID,
		MCPURL:          mcpURL,
		DisableAllHooks: opts.DisableAllHooks,
		WorkspaceDir:    cwd,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "nectere-tui: stage config dir: %v\n", err)
		return 1
	}
	cleanupStaged := func() {
		if staged.Dir != "" {
			_ = claudebidi.CleanupStagedConfigDir(staged.Dir)
		}
	}
	defer cleanupStaged()

	strictMCP := opts.StrictMCP
	bidi, err := claudebidi.StartBidiSession(ctx, claudebidi.BidiConfig{
		Binary:           opts.ClaudeBin,
		WorkDir:          cwd,
		SessionID:        sessionID,
		Resume:           opts.Resume,
		ForkFromID:       strings.TrimSpace(opts.ForkFrom),
		Model:            strings.TrimSpace(opts.Model),
		Effort:           strings.TrimSpace(opts.Effort),
		PermissionMode:   permMode,
		MCPConfigPath:    staged.MCPConfig,
		ExtraMCPConfigs:  opts.ExtraMCPConfigs,
		StrictMCPConfig:  &strictMCP,
		DisableStrictMCP: !strictMCP,
		SettingsPath:     staged.SettingsPath,
		SidecarToken:     sidecarToken,
		ConvID:           convID,
		ConvSig:          convSig,
	})
	if err != nil {
		_, _ = fmt.Fprintf(stderr, "nectere-tui: start claude session: %v\n", err)
		return 1
	}
	defer func() {
		_ = bidi.Close()
	}()

	model := tui.NewModel(tui.Config{
		SessionID:      sessionID,
		ConvID:         convID,
		SwarmID:        strings.TrimSpace(opts.SwarmID),
		Model:          strings.TrimSpace(opts.Model),
		Effort:         strings.TrimSpace(opts.Effort),
		PermissionMode: permMode,
		WorkDir:        cwd,
		NoWake:         opts.NoWake,
		NotifyMode:     opts.NotifyMode,
		NotifyWriter:   stdout,
		Version:        Version,
		InitialPrompt:  opts.InitialPrompt,
	}, bidi, daemon)

	prog := tea.NewProgram(model, buildProgramOptions(opts)...)

	sigCh := make(chan os.Signal, 2)
	signal.Notify(sigCh, syscall.SIGTERM, syscall.SIGHUP)
	stopSigWatch := make(chan struct{})
	defer func() {
		signal.Stop(sigCh)
		close(stopSigWatch)
	}()
	go func() {
		select {
		case <-sigCh:
			cancel()
			_ = bidi.Close()
			cleanupStaged()
			prog.Quit()
		case <-stopSigWatch:
		}
	}()

	if _, err := prog.Run(); err != nil {
		_, _ = fmt.Fprintf(stderr, "nectere-tui: runtime error: %v\n", err)
		return 1
	}
	return 0
}

func main() {
	os.Exit(runMain(os.Args[1:], os.Stdout, os.Stderr))
}
