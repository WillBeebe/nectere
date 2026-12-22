package main

import (
	"bytes"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"runtime"
	"strings"

	"github.com/WillBeebe/nectere/v2/internal/comlinkbridge"
	"github.com/WillBeebe/nectere/v2/internal/compute"
	"github.com/WillBeebe/nectere/v2/internal/exchange"
	"golang.org/x/sys/unix"
)

const (
	maxPeerCardBytes    = 2 << 20
	maxHandsetFileBytes = 256 << 10
)

type multiStringFlag struct {
	vals []string
}

func (f *multiStringFlag) String() string {
	return strings.Join(f.vals, ",")
}

func (f *multiStringFlag) Set(v string) error {
	f.vals = append(f.vals, v)
	return nil
}

func (f *multiStringFlag) parseCommand() ([]string, error) {
	if len(f.vals) == 0 {
		return nil, nil
	}
	if len(f.vals) == 1 {
		trimmed := strings.TrimSpace(f.vals[0])
		if strings.HasPrefix(trimmed, "[") {
			var parsed []string
			if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
				return nil, fmt.Errorf("invalid --command JSON array: %w", err)
			}
			if len(parsed) == 0 {
				return nil, errors.New("--command array must not be empty")
			}
			for _, arg := range parsed {
				if arg == "" {
					return nil, errors.New("--command elements must not be empty")
				}
			}
			return parsed, nil
		}
	}
	out := make([]string, 0, len(f.vals))
	for _, v := range f.vals {
		if v == "" {
			return nil, errors.New("--command elements must not be empty")
		}
		out = append(out, v)
	}
	return out, nil
}

func (f *multiStringFlag) parseOutputs() ([]string, error) {
	if len(f.vals) == 0 {
		return nil, nil
	}
	if len(f.vals) == 1 {
		trimmed := strings.TrimSpace(f.vals[0])
		if strings.HasPrefix(trimmed, "[") {
			var parsed []string
			if err := json.Unmarshal([]byte(trimmed), &parsed); err != nil {
				return nil, fmt.Errorf("invalid --outputs JSON array: %w", err)
			}
			if len(parsed) == 0 {
				return nil, errors.New("--outputs array must not be empty")
			}
			for _, item := range parsed {
				if strings.TrimSpace(item) == "" {
					return nil, errors.New("--outputs entries must not be empty")
				}
			}
			return parsed, nil
		}
	}
	var out []string
	for _, v := range f.vals {
		for _, part := range strings.Split(v, ",") {
			trimmed := strings.TrimSpace(part)
			if trimmed == "" {
				return nil, errors.New("--outputs entries must not be empty")
			}
			out = append(out, trimmed)
		}
	}
	return out, nil
}

func runInitCommand(args []string, globalConfig string, globalConfigExplicit bool, stderr io.Writer, stdout io.Writer, opts runOptions) error {
	subFS := flag.NewFlagSet("init", flag.ContinueOnError)
	subFS.SetOutput(stderr)
	configFlag := subFS.String("config", "", "private operator configuration")
	baseDirFlag := subFS.String("base-dir", "", "base directory for compute state, workspace, and provider.json")
	machineIDFlag := subFS.String("machine-id", "", "local machine party ID")
	cpuMilliFlag := subFS.Int64("cpu-milli", 0, "machine CPU capacity in millicores (default 1000)")
	memoryMiBFlag := subFS.Int64("memory-mib", 0, "machine memory capacity in MiB (default 1024)")
	maxConcurrentFlag := subFS.Int("max-concurrent", 0, "maximum concurrent job slots (default 1)")
	dataDirFlag := subFS.String("data-dir", "", "data directory for Comlink daemon key (default <base-dir>/data)")
	profileNameFlag := subFS.String("profile-name", "", "initial profile name (default \"default\")")
	isolationFlag := subFS.String("isolation", "", "initial profile isolation mode")
	workspaceRootFlag := subFS.String("workspace-root", "", "per-job workspace root when max-concurrent > 1")
	artifactDirFlag := subFS.String("artifact-dir", "", "content-addressed directory for detached outputs")
	credentialFlag := subFS.String("credential", "", "explicit compute credential path or keychain item")
	timeoutSecFlag := subFS.Int("timeout-seconds", 0, "initial profile timeout in seconds (default 300)")
	maxChargeFlag := subFS.Int64("max-charge", 0, "initial profile max charge (default 0)")
	maxArtifactFlag := subFS.Int64("max-artifact-bytes", 0, "maximum detached artifact bytes per job")
	forceFlag := subFS.Bool("force", false, "overwrite an existing provider.json while keeping existing keys")
	var commandFlag multiStringFlag
	var outputsFlag multiStringFlag
	subFS.Var(&commandFlag, "command", "recipe command argv (JSON array, repeated flag, or single executable)")
	subFS.Var(&outputsFlag, "outputs", "declared recipe output paths (JSON array, comma-separated, or repeated flag)")

	if err := subFS.Parse(args); err != nil {
		return err
	}
	if subFS.NArg() != 0 {
		return errors.New("init does not accept positional arguments")
	}

	subConfig := strings.TrimSpace(*configFlag)
	if globalConfigExplicit && subConfig != "" && subConfig != strings.TrimSpace(globalConfig) {
		return errors.New("conflicting values for -config")
	}
	explicitConfig := globalConfigExplicit || subConfig != ""
	resolvedConfig := subConfig
	if resolvedConfig == "" {
		resolvedConfig = strings.TrimSpace(globalConfig)
	}
	baseDir := strings.TrimSpace(*baseDirFlag)
	if baseDir != "" && !explicitConfig {
		// Do not let an inherited NECTERE_COMPUTE_CONFIG redirect --base-dir.
		resolvedConfig = ""
	}
	if baseDir == "" {
		if resolvedConfig != "" {
			baseDir = filepath.Dir(resolvedConfig)
		} else {
			home, err := os.UserHomeDir()
			if err != nil {
				return fmt.Errorf("resolve home directory for --base-dir: %w", err)
			}
			baseDir = filepath.Join(home, ".local", "share", "nectere-compute")
		}
	}

	cmdSlice, err := commandFlag.parseCommand()
	if err != nil {
		return err
	}
	outSlice, err := outputsFlag.parseOutputs()
	if err != nil {
		return err
	}

	res, err := opts.initFn()(exchange.InitOptions{
		BaseDir:          baseDir,
		ConfigPath:       resolvedConfig,
		MachineID:        *machineIDFlag,
		CPUMilli:         *cpuMilliFlag,
		MemoryMiB:        *memoryMiBFlag,
		MaxConcurrent:    *maxConcurrentFlag,
		DataDir:          *dataDirFlag,
		Credential:       *credentialFlag,
		ProfileName:      *profileNameFlag,
		Isolation:        *isolationFlag,
		Command:          cmdSlice,
		Outputs:          outSlice,
		MaxCharge:        *maxChargeFlag,
		TimeoutSeconds:   *timeoutSecFlag,
		WorkspaceRoot:    *workspaceRootFlag,
		ArtifactDir:      *artifactDirFlag,
		MaxArtifactBytes: *maxArtifactFlag,
		Force:            *forceFlag,
	})
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(res)
}

func runExportCardCommand(args []string, cfgPath string, stderr io.Writer, stdout io.Writer, opts runOptions) error {
	subFS := flag.NewFlagSet("export-card", flag.ContinueOnError)
	subFS.SetOutput(stderr)
	configFlag := subFS.String("config", cfgPath, "private operator configuration")
	handsetNumberFlag := subFS.String("handset-number", "", "local 128-character Comlink handset number")
	handsetFileFlag := subFS.String("handset-file", "", "private handset.json path (reads only public credential.number)")
	dataDirFlag := subFS.String("data-dir", "", "data directory containing comlink_daemon.key (default <config_base>/data)")

	if err := subFS.Parse(args); err != nil {
		return err
	}
	if subFS.NArg() != 0 {
		return errors.New("export-card does not accept positional arguments")
	}

	card, err := buildLocalPeerCard(strings.TrimSpace(*configFlag), strings.TrimSpace(*handsetNumberFlag), strings.TrimSpace(*handsetFileFlag), strings.TrimSpace(*dataDirFlag), opts)
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(card)
}

func buildLocalPeerCard(resolvedConfig, number, handsetFile, dataDir string, opts runOptions) (exchange.PeerCard, error) {
	c, err := exchange.Load(resolvedConfig)
	if err != nil {
		return exchange.PeerCard{}, err
	}
	if number != "" && handsetFile != "" {
		return exchange.PeerCard{}, errors.New("specify either --handset-number or --handset-file, not both")
	}
	if handsetFile != "" {
		number, err = readHandsetPublicNumber(handsetFile)
		if err != nil {
			return exchange.PeerCard{}, err
		}
	}
	if number == "" {
		return exchange.PeerCard{}, errors.New("specify --handset-number or --handset-file")
	}
	if dataDir == "" {
		dataDir = filepath.Join(filepath.Dir(c.Dir), "data")
	}
	daemonKeyPath := filepath.Join(dataDir, comlinkbridge.FederationDaemonKeyFilename)
	daemonID, err := exchange.EnsureDaemonID(daemonKeyPath)
	if err != nil {
		return exchange.PeerCard{}, err
	}
	pins, err := opts.pinsFn()(c.Credential)
	if err != nil {
		return exchange.PeerCard{}, err
	}
	return exchange.BuildPeerCard(c, number, daemonID, pins)
}

func runExportBundleCommand(args []string, cfgPath string, stdin io.Reader, stderr io.Writer, stdout io.Writer, opts runOptions) error {
	subFS := flag.NewFlagSet("export-bundle", flag.ContinueOnError)
	subFS.SetOutput(stderr)
	configFlag := subFS.String("config", cfgPath, "private operator configuration")
	operatorFlag := subFS.String("operator", "", "optional operator label for PeerBundle")
	handsetNumberFlag := subFS.String("handset-number", "", "local 128-character Comlink handset number")
	handsetFileFlag := subFS.String("handset-file", "", "private handset.json path (reads only public credential.number)")
	dataDirFlag := subFS.String("data-dir", "", "data directory containing comlink_daemon.key (default <config_base>/data)")
	outFlag := subFS.String("out", "", "optional output file path for PeerBundle JSON (default stdout)")

	if err := subFS.Parse(args); err != nil {
		return err
	}

	var cards []exchange.PeerCard
	number := strings.TrimSpace(*handsetNumberFlag)
	handsetFile := strings.TrimSpace(*handsetFileFlag)
	if number != "" || handsetFile != "" {
		card, err := buildLocalPeerCard(strings.TrimSpace(*configFlag), number, handsetFile, strings.TrimSpace(*dataDirFlag), opts)
		if err != nil {
			return err
		}
		cards = append(cards, card)
	}

	seenStdin := false
	for _, src := range subFS.Args() {
		src = strings.TrimSpace(src)
		if src == "" {
			return errors.New("peer card source path must not be empty")
		}
		if src == "-" {
			if seenStdin {
				return errors.New("stdin '-' may only be specified once")
			}
			seenStdin = true
		}
		raw, err := readPeerCardInput(src, stdin)
		if err != nil {
			return err
		}
		parsed, err := parseCardsFromPeerBytes(raw, src == "-")
		if err != nil {
			return err
		}
		cards = append(cards, parsed...)
	}

	if len(cards) == 0 {
		return errors.New("specify one or more peer card files, '-', or --handset-file/--handset-number")
	}
	bundle, err := exchange.BuildPeerBundle(*operatorFlag, cards)
	if err != nil {
		return err
	}
	outPath := strings.TrimSpace(*outFlag)
	if outPath != "" {
		encoded, err := json.MarshalIndent(bundle, "", "  ")
		if err != nil {
			return err
		}
		if err := writePrivateJSONNonSymlink(outPath, append(encoded, '\n')); err != nil {
			return err
		}
		return json.NewEncoder(stdout).Encode(struct {
			Exported   bool   `json:"exported"`
			Schema     string `json:"schema"`
			Operator   string `json:"operator,omitempty"`
			CardsCount int    `json:"cards_count"`
			Out        string `json:"out"`
		}{
			Exported:   true,
			Schema:     bundle.Schema,
			Operator:   bundle.Operator,
			CardsCount: len(bundle.Cards),
			Out:        outPath,
		})
	}
	return json.NewEncoder(stdout).Encode(bundle)
}

// readHandsetPublicNumber extracts strictly the public credential.number field
// from a private non-symlink handset profile without decoding or retaining any
// private identity key material.
func readHandsetPublicNumber(path string) (string, error) {
	if strings.IndexByte(path, 0) >= 0 {
		return "", errors.New("invalid handset file path")
	}
	st, err := os.Lstat(path)
	if err != nil {
		return "", fmt.Errorf("handset file: %w", err)
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return "", errors.New("handset file must be a regular non-symlink file")
	}
	if st.Mode().Perm()&0o077 != 0 {
		return "", errors.New("handset file must have private permissions (0600)")
	}
	if st.Size() > maxHandsetFileBytes {
		return "", errors.New("handset file exceeds maximum size")
	}

	fd, err := unix.Open(path, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return "", fmt.Errorf("open handset file: %w", err)
	}
	f := os.NewFile(uintptr(fd), path)
	defer f.Close()

	fst, err := f.Stat()
	if err != nil {
		return "", fmt.Errorf("stat handset file: %w", err)
	}
	if !fst.Mode().IsRegular() || !os.SameFile(st, fst) || fst.Mode().Perm()&0o077 != 0 {
		return "", errors.New("handset file must be a private regular non-symlink file")
	}

	raw, err := io.ReadAll(io.LimitReader(f, maxHandsetFileBytes+1))
	defer clear(raw)
	if err != nil {
		return "", fmt.Errorf("read handset file: %w", err)
	}
	if len(raw) > maxHandsetFileBytes {
		return "", errors.New("handset file exceeds maximum size")
	}

	var doc struct {
		Credential struct {
			Number string `json:"number"`
		} `json:"credential"`
	}
	if err := json.Unmarshal(raw, &doc); err != nil {
		return "", fmt.Errorf("decode handset public credential: %w", err)
	}
	num := strings.TrimSpace(doc.Credential.Number)
	if num == "" {
		return "", errors.New("handset file missing public credential.number")
	}
	return num, nil
}

func runPairCommand(args []string, cfgPath string, stdin io.Reader, stderr io.Writer, stdout io.Writer) error {
	subFS := flag.NewFlagSet("pair", flag.ContinueOnError)
	subFS.SetOutput(stderr)
	configFlag := subFS.String("config", cfgPath, "private operator configuration")
	localCreditFlag := subFS.Uint64("local-credit-limit", 0, "optional per-peer local credit limit")
	peerCreditFlag := subFS.Uint64("peer-credit-limit", 0, "optional per-peer remote credit limit")
	reciprocityLocalFlag := subFS.Uint64("reciprocity-local", 0, "optional asymmetric per-peer local credit limit")
	reciprocityPeerFlag := subFS.Uint64("reciprocity-peer", 0, "optional asymmetric per-peer remote credit limit")
	resourceFlag := subFS.String("resource", "", "optional reciprocity resource name")
	policyInFlag := subFS.String("policy-in", "", "optional existing Comlink policy JSON to preserve and merge")
	policyOutFlag := subFS.String("policy-out", "", "optional output path for merged Comlink policy JSON")
	incomingFlag := subFS.Bool("incoming", false, "when merging Comlink policy, set incoming=true (never sets allow_unknown=true)")

	if err := subFS.Parse(args); err != nil {
		return err
	}
	if subFS.NArg() != 1 || strings.TrimSpace(subFS.Arg(0)) == "" {
		return errors.New("pair <card_or_bundle.json|->")
	}

	visited := make(map[string]bool)
	subFS.Visit(func(f *flag.Flag) {
		visited[f.Name] = true
	})
	if visited["local-credit-limit"] && visited["reciprocity-local"] && *localCreditFlag != *reciprocityLocalFlag {
		return errors.New("conflicting values for --local-credit-limit and --reciprocity-local")
	}
	if visited["peer-credit-limit"] && visited["reciprocity-peer"] && *peerCreditFlag != *reciprocityPeerFlag {
		return errors.New("conflicting values for --peer-credit-limit and --reciprocity-peer")
	}
	localCredit := *localCreditFlag
	if visited["reciprocity-local"] {
		localCredit = *reciprocityLocalFlag
	}
	peerCredit := *peerCreditFlag
	if visited["reciprocity-peer"] {
		peerCredit = *reciprocityPeerFlag
	}
	hasReciprocity := visited["local-credit-limit"] || visited["peer-credit-limit"] ||
		visited["reciprocity-local"] || visited["reciprocity-peer"] || strings.TrimSpace(*resourceFlag) != ""

	policyIn := strings.TrimSpace(*policyInFlag)
	policyOut := strings.TrimSpace(*policyOutFlag)
	if (policyIn == "") != (policyOut == "") {
		return errors.New("specify both --policy-in and --policy-out")
	}

	raw, err := readPeerCardInput(subFS.Arg(0), stdin)
	if err != nil {
		return err
	}
	cards, bundle, isBundle, err := parseSingleCardOrBundle(raw)
	if err != nil {
		return err
	}
	peerNumbers := make([]string, len(cards))
	partyIDs := make([]string, len(cards))
	for i, c := range cards {
		peerNumbers[i] = c.Peer
		partyIDs[i] = c.PartyID
	}

	var policy *compute.ReciprocityPolicy
	if hasReciprocity {
		policy = &compute.ReciprocityPolicy{
			LocalCreditLimit: localCredit,
			PeerCreditLimit:  peerCredit,
			Resource:         strings.TrimSpace(*resourceFlag),
		}
	}

	// Pre-validate policy-in and policy-out before mutating provider.json.
	if policyIn != "" {
		if err := ensureNonSymlinkParentForFile(policyOut); err != nil {
			return err
		}
		if _, err := exchange.PolicyMerge(policyIn, "", peerNumbers, *incomingFlag); err != nil {
			return err
		}
	}

	resolvedConfig := strings.TrimSpace(*configFlag)
	var updated exchange.Config
	if isBundle {
		updated, err = exchange.AddPeerBundleToConfig(resolvedConfig, bundle, policy)
	} else {
		updated, err = exchange.AddPeerToConfig(resolvedConfig, cards[0], policy)
	}
	if err != nil {
		return err
	}

	var policyBackup string
	var mergedPolicy *exchange.ComlinkPolicy
	if policyIn != "" {
		backupPath, err := backupIfSamePolicyTarget(policyIn, policyOut)
		if err != nil {
			return err
		}
		policyBackup = backupPath
		mp, err := exchange.PolicyMerge(policyIn, policyOut, peerNumbers, *incomingFlag)
		if err != nil {
			return err
		}
		mergedPolicy = &mp
	}

	type addedPeerSummary struct {
		PartyID  string `json:"party_id"`
		Peer     string `json:"peer"`
		DaemonID string `json:"daemon_id"`
	}
	type comlinkPolicyHint struct {
		AllowedEntry   string   `json:"allowed_entry"`
		AllowedEntries []string `json:"allowed_entries,omitempty"`
		WorkerPin      string   `json:"worker_pin"`
		WorkerPins     []string `json:"worker_pins,omitempty"`
		Note           string   `json:"note"`
	}
	added := make([]addedPeerSummary, len(cards))
	workerPins := make([]string, len(cards))
	for i, c := range cards {
		added[i] = addedPeerSummary{PartyID: c.PartyID, Peer: c.Peer, DaemonID: c.DaemonID}
		workerPins[i] = c.Peer + "=" + c.DaemonID
	}

	out := struct {
		Paired                           bool                    `json:"paired"`
		Operator                         string                  `json:"operator,omitempty"`
		PairedCount                      int                     `json:"paired_count"`
		PartyID                          string                  `json:"party_id,omitempty"`
		Peer                             string                  `json:"peer,omitempty"`
		DaemonID                         string                  `json:"daemon_id,omitempty"`
		PartyIDs                         []string                `json:"party_ids,omitempty"`
		AddedPeers                       []addedPeerSummary      `json:"added_peers,omitempty"`
		PeersCount                       int                     `json:"peers_count"`
		Enabled                          bool                    `json:"enabled"`
		PolicyMerged                     bool                    `json:"policy_merged,omitempty"`
		PolicyIn                         string                  `json:"policy_in,omitempty"`
		PolicyOut                        string                  `json:"policy_out,omitempty"`
		PolicyBackup                     string                  `json:"policy_backup,omitempty"`
		MergedPolicy                     *exchange.ComlinkPolicy `json:"merged_policy,omitempty"`
		SuggestedComlinkAllowlist        string                  `json:"suggested_comlink_allowlist"`
		SuggestedComlinkAllowlistEntries []string                `json:"suggested_comlink_allowlist_entries,omitempty"`
		SuggestedComlinkPolicy           comlinkPolicyHint       `json:"suggested_comlink_policy"`
	}{
		Paired:                           true,
		Operator:                         bundle.Operator,
		PairedCount:                      len(cards),
		PeersCount:                       len(updated.AllPeers()),
		Enabled:                          updated.Enabled,
		PolicyMerged:                     mergedPolicy != nil,
		PolicyIn:                         policyIn,
		PolicyOut:                        policyOut,
		PolicyBackup:                     policyBackup,
		MergedPolicy:                     mergedPolicy,
		SuggestedComlinkAllowlist:        strings.Join(peerNumbers, ","),
		SuggestedComlinkAllowlistEntries: peerNumbers,
		SuggestedComlinkPolicy: comlinkPolicyHint{
			AllowedEntry:   peerNumbers[0],
			AllowedEntries: peerNumbers,
			WorkerPin:      workerPins[0],
			WorkerPins:     workerPins,
			Note:           "Add allowed entries to allowed[] in your existing Comlink policy (backup with comlink policy-show first, merge via nectere-compute policy-merge or --policy-in/--policy-out, apply with comlink policy), and set enabled=true in provider.json when ready.",
		},
	}
	if !isBundle && len(cards) == 1 {
		out.PartyID = cards[0].PartyID
		out.Peer = cards[0].Peer
		out.DaemonID = cards[0].DaemonID
	} else {
		out.PartyIDs = partyIDs
		out.AddedPeers = added
	}
	return json.NewEncoder(stdout).Encode(out)
}

func runPolicyMergeCommand(args []string, stderr io.Writer, stdout io.Writer) error {
	subFS := flag.NewFlagSet("policy-merge", flag.ContinueOnError)
	subFS.SetOutput(stderr)
	inFlag := subFS.String("in", "", "existing Comlink policy JSON file")
	outFlag := subFS.String("out", "", "output path for merged Comlink policy JSON")
	incomingFlag := subFS.Bool("incoming", false, "set incoming=true on merged policy (never sets allow_unknown=true)")
	var addFlag multiStringFlag
	subFS.Var(&addFlag, "add", "128-character Comlink peer number, PeerCard file, or PeerBundle file (repeatable)")

	if err := subFS.Parse(args); err != nil {
		return err
	}

	inPath := strings.TrimSpace(*inFlag)
	outPath := strings.TrimSpace(*outFlag)
	if inPath == "" || outPath == "" {
		return errors.New("policy-merge requires --in <existing.json> and --out <merged.json>")
	}
	var sources []string
	for _, v := range addFlag.vals {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			sources = append(sources, trimmed)
		}
	}
	for _, v := range subFS.Args() {
		if trimmed := strings.TrimSpace(v); trimmed != "" {
			sources = append(sources, trimmed)
		}
	}
	if len(sources) == 0 {
		return errors.New("policy-merge requires at least one --add <num|card|bundle>")
	}

	var addPeers []string
	for _, src := range sources {
		if exchange.ValidComlinkPeerNumber(src) {
			addPeers = append(addPeers, src)
			continue
		}
		if !strings.ContainsAny(src, "/\\.") {
			if _, err := os.Lstat(src); errors.Is(err, os.ErrNotExist) {
				return fmt.Errorf("invalid 128-character peer number or missing file %q", src)
			}
		}
		raw, err := readPeerCardInput(src, nil)
		if err != nil {
			return err
		}
		cards, err := parseCardsFromPeerBytes(raw, false)
		if err != nil {
			return err
		}
		for _, c := range cards {
			addPeers = append(addPeers, c.Peer)
		}
	}

	merged, err := exchange.PolicyMerge(inPath, outPath, addPeers, *incomingFlag)
	if err != nil {
		return err
	}
	return json.NewEncoder(stdout).Encode(struct {
		Merged       bool     `json:"merged"`
		In           string   `json:"in"`
		Out          string   `json:"out"`
		Incoming     bool     `json:"incoming"`
		AllowUnknown bool     `json:"allow_unknown"`
		Allowed      []string `json:"allowed"`
		Blocked      []string `json:"blocked"`
	}{
		Merged:       true,
		In:           inPath,
		Out:          outPath,
		Incoming:     merged.Incoming,
		AllowUnknown: merged.AllowUnknown,
		Allowed:      merged.Allowed,
		Blocked:      merged.Blocked,
	})
}

func parseSingleCardOrBundle(raw []byte) ([]exchange.PeerCard, exchange.PeerBundle, bool, error) {
	var header struct {
		Schema string `json:"schema"`
	}
	if err := json.Unmarshal(raw, &header); err != nil {
		return nil, exchange.PeerBundle{}, false, fmt.Errorf("invalid peer JSON: %w", err)
	}
	if header.Schema == exchange.PeerBundleSchema {
		bundle, err := exchange.ParsePeerBundle(raw)
		if err != nil {
			return nil, exchange.PeerBundle{}, false, err
		}
		return bundle.Cards, bundle, true, nil
	}
	card, err := exchange.ParsePeerCard(raw)
	if err != nil {
		return nil, exchange.PeerBundle{}, false, err
	}
	return []exchange.PeerCard{card}, exchange.PeerBundle{}, false, nil
}

func parseCardsFromPeerBytes(raw []byte, allowStream bool) ([]exchange.PeerCard, error) {
	trimmed := bytes.TrimSpace(raw)
	if len(trimmed) == 0 {
		return nil, errors.New("empty peer JSON")
	}
	if allowStream && trimmed[0] == '[' {
		var items []json.RawMessage
		if err := json.Unmarshal(trimmed, &items); err != nil {
			return nil, fmt.Errorf("invalid peer card array JSON: %w", err)
		}
		var out []exchange.PeerCard
		for _, item := range items {
			cards, _, _, err := parseSingleCardOrBundle(item)
			if err != nil {
				return nil, err
			}
			out = append(out, cards...)
		}
		return out, nil
	}
	if allowStream {
		dec := json.NewDecoder(bytes.NewReader(trimmed))
		var out []exchange.PeerCard
		for {
			var elem json.RawMessage
			if err := dec.Decode(&elem); err != nil {
				if err == io.EOF {
					break
				}
				return nil, fmt.Errorf("invalid peer JSON stream: %w", err)
			}
			cards, _, _, err := parseSingleCardOrBundle(elem)
			if err != nil {
				return nil, err
			}
			out = append(out, cards...)
		}
		if len(out) == 0 {
			return nil, errors.New("empty peer JSON stream")
		}
		return out, nil
	}
	cards, _, _, err := parseSingleCardOrBundle(trimmed)
	return cards, err
}

func canonicalizeDarwinPath(p string) string {
	if runtime.GOOS != "darwin" {
		return p
	}
	for _, prefix := range []string{"/var", "/tmp"} {
		if p == prefix || strings.HasPrefix(p, prefix+"/") {
			return "/private" + p
		}
	}
	return p
}

func canonicalPolicyPath(p string) (string, error) {
	abs, err := filepath.Abs(strings.TrimSpace(p))
	if err != nil {
		return "", err
	}
	abs = canonicalizeDarwinPath(filepath.Clean(abs))
	if real, err := filepath.EvalSymlinks(abs); err == nil {
		return real, nil
	}
	return abs, nil
}

func ensureNonSymlinkParentForFile(path string) error {
	if strings.TrimSpace(path) == "" || strings.IndexByte(path, 0) >= 0 {
		return errors.New("invalid file path")
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	abs = canonicalizeDarwinPath(filepath.Clean(abs))
	if st, err := os.Lstat(abs); err == nil && (st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular()) {
		return fmt.Errorf("target %q must be a regular non-symlink file", path)
	}
	parent := filepath.Dir(abs)
	if st, err := os.Lstat(parent); err == nil {
		if st.Mode()&os.ModeSymlink != 0 || !st.IsDir() {
			return fmt.Errorf("parent %q must be a non-symlink directory", parent)
		}
		if realParent, err := filepath.EvalSymlinks(parent); err != nil || realParent != parent {
			return fmt.Errorf("parent %q must not traverse symlinks", parent)
		}
	}
	return nil
}

func backupIfSamePolicyTarget(policyIn, policyOut string) (string, error) {
	cIn, err := canonicalPolicyPath(policyIn)
	if err != nil {
		return "", err
	}
	cOut, err := canonicalPolicyPath(policyOut)
	if err != nil {
		return "", err
	}
	if cIn != cOut {
		return policyIn, nil
	}
	raw, err := os.ReadFile(cIn)
	if err != nil {
		return "", err
	}
	backupPath := cIn + ".bak"
	if err := writePrivateJSONNonSymlink(backupPath, raw); err != nil {
		return "", err
	}
	return backupPath, nil
}

func writePrivateJSONNonSymlink(path string, data []byte) error {
	if err := ensureNonSymlinkParentForFile(path); err != nil {
		return err
	}
	abs, err := filepath.Abs(path)
	if err != nil {
		return err
	}
	abs = filepath.Clean(abs)
	parent := filepath.Dir(abs)
	if err := os.MkdirAll(parent, 0o700); err != nil {
		return err
	}
	tmp, err := os.CreateTemp(parent, "."+filepath.Base(abs)+".tmp-*")
	if err != nil {
		return err
	}
	tmpName := tmp.Name()
	ok := false
	defer func() {
		if !ok {
			_ = tmp.Close()
			_ = os.Remove(tmpName)
		}
	}()
	if err := tmp.Chmod(0o600); err != nil {
		return err
	}
	if _, err := tmp.Write(data); err != nil {
		return err
	}
	if err := tmp.Sync(); err != nil {
		return err
	}
	if err := tmp.Close(); err != nil {
		return err
	}
	if err := os.Rename(tmpName, abs); err != nil {
		return err
	}
	ok = true
	return nil
}

func readPeerCardInput(source string, stdin io.Reader) ([]byte, error) {
	if source == "-" {
		raw, err := io.ReadAll(io.LimitReader(stdin, maxPeerCardBytes+1))
		if err != nil {
			return nil, fmt.Errorf("read peer card from stdin: %w", err)
		}
		if len(raw) > maxPeerCardBytes {
			return nil, errors.New("peer card JSON exceeds maximum size")
		}
		return raw, nil
	}
	if strings.IndexByte(source, 0) >= 0 {
		return nil, errors.New("invalid peer card path")
	}
	st, err := os.Lstat(source)
	if err != nil {
		return nil, fmt.Errorf("peer card file: %w", err)
	}
	if st.Mode()&os.ModeSymlink != 0 || !st.Mode().IsRegular() {
		return nil, errors.New("peer card file must be a regular non-symlink file")
	}
	if st.Size() > maxPeerCardBytes {
		return nil, errors.New("peer card JSON exceeds maximum size")
	}
	fd, err := unix.Open(source, unix.O_RDONLY|unix.O_NOFOLLOW|unix.O_NONBLOCK|unix.O_CLOEXEC, 0)
	if err != nil {
		return nil, fmt.Errorf("open peer card file: %w", err)
	}
	f := os.NewFile(uintptr(fd), source)
	defer f.Close()
	fst, err := f.Stat()
	if err != nil {
		return nil, fmt.Errorf("stat peer card file: %w", err)
	}
	if !fst.Mode().IsRegular() || !os.SameFile(st, fst) {
		return nil, errors.New("peer card file must be a regular non-symlink file")
	}
	raw, err := io.ReadAll(io.LimitReader(f, maxPeerCardBytes+1))
	if err != nil {
		return nil, fmt.Errorf("read peer card file: %w", err)
	}
	if len(raw) > maxPeerCardBytes {
		return nil, errors.New("peer card JSON exceeds maximum size")
	}
	return raw, nil
}
