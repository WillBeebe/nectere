package main

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/mcp"
	"github.com/WillBeebe/nectere/v2/internal/swarm"
)

const (
	agentsUsage       = "usage: dag-ctl agents [--all] [--json] [--search term]"
	swarmRoutingUsage = "usage: dag-ctl swarm routing <swarm_id> [--json] [--decline <decision-id>]"
)

type agentInventoryResponse struct {
	Version  string               `json:"version"`
	Profiles []swarm.AgentProfile `json:"profiles"`
}

type routingChoiceCLI struct {
	Task        string         `json:"task"`
	ID          string         `json:"id"`
	Considered  int            `json:"considered"`
	Eligible    []string       `json:"eligible,omitempty"`
	Exclusions  map[string]int `json:"exclusions,omitempty"`
	SuggestedID string         `json:"suggested_id,omitempty"`
	ReasonCode  string         `json:"reason_code"`
	Reason      string         `json:"reason"`
	Blocker     string         `json:"blocker,omitempty"`
	Declined    bool           `json:"declined,omitempty"`
}

type routingObservationCLI struct {
	ID             string         `json:"id"`
	Run            string         `json:"run"`
	Task           string         `json:"task"`
	Generation     uint64         `json:"generation"`
	Version        string         `json:"version"`
	Mode           string         `json:"mode"`
	Pilot          bool           `json:"pilot,omitempty"`
	Considered     int            `json:"considered"`
	Eligible       []string       `json:"eligible,omitempty"`
	Exclusions     map[string]int `json:"exclusions,omitempty"`
	Recommendation string         `json:"recommendation,omitempty"`
	Reason         string         `json:"reason"`
	ReviewStep     bool           `json:"review_step,omitempty"`
	Claimed        bool           `json:"claimed,omitempty"`
	Reported       bool           `json:"reported,omitempty"`
	Rework         int            `json:"rework,omitempty"`
	Dissent        bool           `json:"dissent,omitempty"`
	WorkMS         *int64         `json:"work_ms,omitempty"`
	Selected       string         `json:"selected,omitempty"`
	Model          string         `json:"model,omitempty"`
	Source         string         `json:"source,omitempty"`
	State          string         `json:"state"`
	Offered        bool           `json:"offered,omitempty"`
	Declined       bool           `json:"declined,omitempty"`
	Reviewed       bool           `json:"reviewed,omitempty"`
	FirstSeen      time.Time      `json:"first_seen"`
	Updated        time.Time      `json:"updated"`
}

type routingViewCLI struct {
	Mode         string                  `json:"mode"`
	Version      string                  `json:"version"`
	Decisions    []routingChoiceCLI      `json:"decisions"`
	Observations []routingObservationCLI `json:"observations,omitempty"`
	Dropped      uint64                  `json:"dropped,omitempty"`
	Total        int                     `json:"total"`
}

type routingEnvelopeCLI struct {
	Routing *routingViewCLI `json:"routing"`
}

func cmdAgents(args []string, out io.Writer) error {
	fs := flag.NewFlagSet("agents", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	all := fs.Bool("all", false, "show detailed inventory for all installed profiles")
	asJSON := fs.Bool("json", false, "output sanitized agent inventory JSON")
	search := fs.String("search", "", "filter profiles by ID, label, role, purpose, tags, or signals")
	if err := fs.Parse(args); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = fmt.Fprintln(out, agentsUsage)
			return flag.ErrHelp
		}
		return fmt.Errorf("%w\n%s", err, agentsUsage)
	}
	if fs.NArg() != 0 {
		return errors.New(agentsUsage)
	}
	rt, err := loadOperatorRuntime()
	if err != nil {
		return err
	}
	inv, err := fetchAgentInventory(rt)
	if err != nil {
		return err
	}
	term := strings.TrimSpace(*search)
	matched := filterAgentProfiles(inv.Profiles, term)
	if *asJSON {
		return writeSanitizedJSON(out, agentInventoryResponse{
			Version:  inv.Version,
			Profiles: matched,
		})
	}
	if !*all && term == "" {
		fmt.Fprintln(out, "Default roles")
		defaults := 0
		for _, p := range matched {
			if !p.Default {
				continue
			}
			defaults++
			status := "available"
			if !p.Available || !p.Trusted {
				status = "unavailable"
			}
			fmt.Fprintf(out, "  %s · %s (%s)\n", cleanCLIInline(p.Role), cleanCLIInline(p.ID), status)
		}
		if defaults == 0 {
			fmt.Fprintln(out, "  No defaults reported by this host.")
		}
		fmt.Fprintf(out, "\n%d other profiles. Use dag-ctl agents --search <term> or --all for details.\n", len(matched)-defaults)
		return nil
	}
	renderAgentInventoryPretty(out, inv, matched, term)
	return nil
}

func cmdSwarmRouting(args []string, out io.Writer) error {
	swarmID, flagArgs := splitSwarmArgs(args, map[string]bool{"decline": true})
	fs := flag.NewFlagSet("swarm routing", flag.ContinueOnError)
	fs.SetOutput(io.Discard)
	asJSON := fs.Bool("json", false, "output sanitized routing JSON")
	decline := fs.String("decline", "", "explicitly decline an optional routing decision by decision ID")
	if err := fs.Parse(flagArgs); err != nil {
		if errors.Is(err, flag.ErrHelp) {
			_, _ = fmt.Fprintln(out, swarmRoutingUsage)
			return flag.ErrHelp
		}
		return fmt.Errorf("%w\n%s", err, swarmRoutingUsage)
	}
	swarmID = strings.TrimSpace(swarmID)
	if swarmID == "" || fs.NArg() != 0 {
		return errors.New(swarmRoutingUsage)
	}
	declineSet := false
	fs.Visit(func(f *flag.Flag) {
		if f.Name == "decline" {
			declineSet = true
		}
	})
	declineID := strings.TrimSpace(*decline)
	if declineSet && declineID == "" {
		return errors.New("--decline requires a non-empty decision ID")
	}

	rt, err := loadOperatorRuntime()
	if err != nil {
		return err
	}

	var view *routingViewCLI
	if declineSet {
		view, err = declineSwarmRouting(rt, swarmID, declineID)
	} else {
		view, err = fetchSwarmRouting(rt, swarmID)
	}
	if err != nil {
		return err
	}
	if *asJSON {
		return writeSanitizedJSON(out, routingEnvelopeCLI{Routing: view})
	}
	if declineSet {
		renderSwarmRoutingPretty(out, swarmID, view, declineID)
	} else {
		renderSwarmRoutingPretty(out, swarmID, view, "")
	}
	return nil
}

func loadOperatorRuntime() (*mcp.RuntimeInfo, error) {
	rt, err := loadRuntime()
	if err != nil || rt == nil || rt.Port <= 0 || rt.Port > 65535 {
		return nil, errors.New("local Nectere sidecar is unavailable (start the Nectere daemon or plugin first)")
	}
	return rt, nil
}

func operatorSidecarClient() *http.Client {
	return &http.Client{
		Transport: dagHTTPTransport,
		Timeout:   dagHTTPClient.Timeout,
		CheckRedirect: func(*http.Request, []*http.Request) error {
			return http.ErrUseLastResponse
		},
	}
}

// operatorSidecarRequest issues a loopback-only authenticated request to the
// local sidecar without ever leaking credentials or raw server error bodies.
func operatorSidecarRequest(ctx context.Context, rt *mcp.RuntimeInfo, method, path string, body any) ([]byte, int, error) {
	if rt == nil || rt.Port <= 0 || rt.Port > 65535 {
		return nil, 0, errors.New("local Nectere sidecar is unavailable")
	}
	var rdr io.Reader
	if body != nil {
		b, err := json.Marshal(body)
		if err != nil {
			return nil, 0, errors.New("failed to encode request payload")
		}
		rdr = bytes.NewReader(b)
	}
	req, err := http.NewRequestWithContext(ctx, method, fmt.Sprintf("http://127.0.0.1:%d%s", rt.Port, path), rdr)
	if err != nil {
		return nil, 0, errors.New("failed to build local sidecar request")
	}
	req.Header.Set("Accept", "application/json")
	if body != nil {
		req.Header.Set("Content-Type", "application/json")
	}
	req.Header.Set("X-Sidecar-Token", rt.Token)

	resp, err := operatorSidecarClient().Do(req)
	if err != nil {
		return nil, 0, errors.New("unable to reach local Nectere sidecar")
	}
	defer resp.Body.Close()

	if resp.StatusCode < 200 || resp.StatusCode >= 300 {
		_, _ = io.Copy(io.Discard, io.LimitReader(resp.Body, 64<<10))
		return nil, resp.StatusCode, nil
	}
	out, err := io.ReadAll(io.LimitReader(resp.Body, (16<<20)+1))
	if err != nil {
		return nil, resp.StatusCode, errors.New("failed to read response from local Nectere sidecar")
	}
	if len(out) > 16<<20 {
		return nil, resp.StatusCode, errors.New("response from local Nectere sidecar exceeds size limit")
	}
	return out, resp.StatusCode, nil
}

func fetchAgentInventory(rt *mcp.RuntimeInfo) (agentInventoryResponse, error) {
	raw, code, err := operatorSidecarRequest(context.Background(), rt, http.MethodGet, "/api/agents/inventory", nil)
	if err != nil {
		return agentInventoryResponse{}, err
	}
	if code != http.StatusOK {
		return agentInventoryResponse{}, formatAgentInventoryHTTPError(code)
	}
	var envelope map[string]json.RawMessage
	if json.Unmarshal(raw, &envelope) != nil {
		return agentInventoryResponse{}, errors.New("invalid agent inventory response from local sidecar")
	}
	if _, hasProfiles := envelope["profiles"]; !hasProfiles {
		return agentInventoryResponse{}, errors.New("agent inventory is unavailable on this sidecar (legacy or unsupported response)")
	}
	var inv agentInventoryResponse
	if json.Unmarshal(raw, &inv) != nil {
		return agentInventoryResponse{}, errors.New("invalid agent inventory payload from local sidecar")
	}
	if inv.Profiles == nil {
		inv.Profiles = []swarm.AgentProfile{}
	}
	return inv, nil
}

func formatAgentInventoryHTTPError(code int) error {
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("agent inventory requires operator access (HTTP %d)", code)
	case http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return fmt.Errorf("agent inventory is not supported on this sidecar (HTTP %d); check the Nectere daemon or plugin version", code)
	case http.StatusServiceUnavailable:
		return fmt.Errorf("agent inventory is currently unavailable on this sidecar (HTTP %d)", code)
	default:
		return fmt.Errorf("agent inventory request failed (HTTP %d)", code)
	}
}

func fetchSwarmRouting(rt *mcp.RuntimeInfo, swarmID string) (*routingViewCLI, error) {
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/routing"
	raw, code, err := operatorSidecarRequest(context.Background(), rt, http.MethodGet, path, nil)
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, formatSwarmRoutingHTTPError(code, swarmID, "")
	}
	return decodeRoutingEnvelope(raw)
}

func declineSwarmRouting(rt *mcp.RuntimeInfo, swarmID, decisionID string) (*routingViewCLI, error) {
	path := "/api/swarms/" + url.PathEscape(swarmID) + "/routing/decline"
	raw, code, err := operatorSidecarRequest(context.Background(), rt, http.MethodPost, path, map[string]string{"id": decisionID})
	if err != nil {
		return nil, err
	}
	if code != http.StatusOK {
		return nil, formatSwarmRoutingHTTPError(code, swarmID, decisionID)
	}
	return decodeRoutingEnvelope(raw)
}

func decodeRoutingEnvelope(raw []byte) (*routingViewCLI, error) {
	var envelope map[string]json.RawMessage
	if json.Unmarshal(raw, &envelope) != nil {
		return nil, errors.New("invalid swarm routing response from local sidecar")
	}
	routingRaw, ok := envelope["routing"]
	if !ok {
		return nil, errors.New("swarm routing is unavailable on this sidecar (legacy or unsupported response)")
	}
	trimmed := bytes.TrimSpace(routingRaw)
	if len(trimmed) == 0 || bytes.Equal(trimmed, []byte("null")) {
		return nil, nil
	}
	var view routingViewCLI
	if json.Unmarshal(trimmed, &view) != nil {
		return nil, errors.New("invalid swarm routing payload from local sidecar")
	}
	if view.Decisions == nil {
		view.Decisions = []routingChoiceCLI{}
	}
	return &view, nil
}

func formatSwarmRoutingHTTPError(code int, swarmID, declineID string) error {
	cleanSwarm := cleanCLIInline(swarmID)
	switch code {
	case http.StatusUnauthorized, http.StatusForbidden:
		return fmt.Errorf("swarm routing requires operator access (HTTP %d)", code)
	case http.StatusNotFound:
		return fmt.Errorf("swarm routing is unavailable for %q (HTTP 404; swarm not found or sidecar does not support routing inspection)", cleanSwarm)
	case http.StatusMethodNotAllowed, http.StatusNotImplemented:
		return fmt.Errorf("swarm routing is not supported on this sidecar (HTTP %d); check the Nectere daemon or plugin version", code)
	case http.StatusBadRequest:
		if declineID != "" {
			return fmt.Errorf("invalid routing decline request for %q (HTTP 400)", cleanSwarm)
		}
		return fmt.Errorf("invalid swarm routing request for %q (HTTP 400)", cleanSwarm)
	case http.StatusConflict:
		return fmt.Errorf("routing decision %q could not be declined (HTTP 409): recommendation changed, is not optional, or is no longer active; refresh before deciding", cleanCLIInline(declineID))
	case http.StatusServiceUnavailable:
		return fmt.Errorf("swarm routing service is unavailable on this sidecar (HTTP %d)", code)
	default:
		return fmt.Errorf("swarm routing request failed (HTTP %d)", code)
	}
}

func filterAgentProfiles(profiles []swarm.AgentProfile, term string) []swarm.AgentProfile {
	q := strings.ToLower(strings.TrimSpace(term))
	out := make([]swarm.AgentProfile, 0, len(profiles))
	for _, p := range profiles {
		if q == "" || agentProfileMatches(p, q) {
			out = append(out, p)
		}
	}
	return out
}

func agentProfileMatches(p swarm.AgentProfile, lowerTerm string) bool {
	fields := []string{
		p.ID,
		p.Label,
		p.Role,
		p.Status,
		p.Purpose,
		p.Limits,
		p.Fallback,
		p.ManualReason,
		p.QuotaClass,
		p.HostFile,
	}
	fields = append(fields, p.CapabilityTags...)
	fields = append(fields, p.Signals...)
	for _, f := range fields {
		if strings.Contains(strings.ToLower(f), lowerTerm) {
			return true
		}
	}
	return false
}

func renderAgentInventoryPretty(out io.Writer, inv agentInventoryResponse, matched []swarm.AgentProfile, searchTerm string) {
	avail := 0
	defaults := 0
	for _, p := range matched {
		if p.Available {
			avail++
		}
		if p.Default {
			defaults++
		}
	}
	ver := cleanCLIInline(nonEmptyStr(inv.Version, "unknown"))
	if searchTerm != "" {
		fmt.Fprintf(out, "Agent inventory (version %s, search=%q): %d of %d profiles (%d available)\n",
			ver, cleanCLIInline(searchTerm), len(matched), len(inv.Profiles), avail)
	} else {
		fmt.Fprintf(out, "Agent inventory (version %s): %d profiles (%d available, %d default)\n",
			ver, len(matched), avail, defaults)
	}
	if len(matched) == 0 {
		fmt.Fprintln(out, "No matching agent profiles.")
		return
	}
	for _, p := range matched {
		availLabel := "unavailable"
		if p.Available {
			availLabel = "available"
		}
		flags := []string{
			"role=" + cleanCLIInline(nonEmptyStr(p.Role, "unknown")),
			"availability=" + availLabel,
			"status=" + cleanCLIInline(nonEmptyStr(p.Status, "unknown")),
		}
		if p.Default {
			flags = append(flags, "default")
		}
		if p.ReadOnly {
			flags = append(flags, "read-only")
		}
		if p.Executable {
			flags = append(flags, "executable")
		}
		if p.SignedExtension {
			flags = append(flags, "signed-extension")
		}
		label := cleanCLIInline(p.Label)
		id := cleanCLIInline(p.ID)
		if label != "" && label != id {
			fmt.Fprintf(out, "- %s (%s) [%s]\n", id, label, strings.Join(flags, " "))
		} else {
			fmt.Fprintf(out, "- %s [%s]\n", id, strings.Join(flags, " "))
		}
		if s := cleanCLIInline(p.Purpose); s != "" {
			fmt.Fprintf(out, "  purpose: %s\n", s)
		}
		if s := cleanCLIInline(p.Limits); s != "" {
			fmt.Fprintf(out, "  limits: %s\n", s)
		}
		meta := []string{
			"host_file=" + cleanCLIInline(nonEmptyStr(p.HostFile, "none")),
			"source=" + cleanCLIInline(nonEmptyStr(p.SourceVersion, "unknown")),
			"present=" + yesNo(p.Present),
			"trusted=" + yesNo(p.Trusted),
		}
		if q := cleanCLIInline(p.QuotaClass); q != "" {
			meta = append(meta, "quota="+q)
		}
		if fb := cleanCLIInline(p.Fallback); fb != "" {
			meta = append(meta, "fallback="+fb)
		}
		fmt.Fprintf(out, "  %s\n", strings.Join(meta, " | "))
		if len(p.CapabilityTags) > 0 {
			fmt.Fprintf(out, "  tags: %s\n", cleanCLIList(p.CapabilityTags))
		}
		if len(p.Signals) > 0 {
			fmt.Fprintf(out, "  signals: %s\n", cleanCLIList(p.Signals))
		}
		if s := cleanCLIInline(p.ManualReason); s != "" {
			fmt.Fprintf(out, "  manual_note: %s\n", s)
		}
	}
	fmt.Fprintln(out, "Note: Availability is display metadata only; runtime checks enforce role, permissions, and independence.")
}

func isExplicitRequirementReason(code string) bool {
	switch strings.ToLower(strings.TrimSpace(code)) {
	case "required", "explicit", "locked_rules":
		return true
	default:
		return false
	}
}

func renderSwarmRoutingPretty(out io.Writer, swarmID string, view *routingViewCLI, declinedID string) {
	cleanSwarm := cleanCLIInline(swarmID)
	if declinedID != "" {
		fmt.Fprintf(out, "Declined routing decision %s for swarm %s.\n", cleanCLIInline(declinedID), cleanSwarm)
	}
	if view == nil {
		fmt.Fprintf(out, "Swarm routing: %s | mode=off (routing observations and suggestions are disabled)\n", cleanSwarm)
		return
	}

	var blockers, explicitReqs, candidates, declined []routingChoiceCLI
	for _, d := range view.Decisions {
		switch {
		case strings.TrimSpace(d.Blocker) != "":
			blockers = append(blockers, d)
		case isExplicitRequirementReason(d.ReasonCode):
			explicitReqs = append(explicitReqs, d)
		case d.Declined:
			declined = append(declined, d)
		default:
			candidates = append(candidates, d)
		}
	}

	totalDecisions := view.Total
	if totalDecisions < len(view.Decisions) {
		totalDecisions = len(view.Decisions)
	}
	header := fmt.Sprintf("Swarm routing: %s | mode=%s | inventory=%s | decisions=%d/%d | observations=%d",
		cleanSwarm,
		cleanCLIInline(nonEmptyStr(view.Mode, "unknown")),
		cleanCLIInline(nonEmptyStr(view.Version, "unknown")),
		len(view.Decisions),
		totalDecisions,
		len(view.Observations),
	)
	if view.Dropped > 0 {
		header += fmt.Sprintf(" | dropped=%d", view.Dropped)
	}
	fmt.Fprintln(out, header)
	fmt.Fprintf(out, "Summary: blockers=%d explicit_requirements=%d candidates=%d declined=%d observed=%d\n",
		len(blockers), len(explicitReqs), len(candidates), len(declined), len(view.Observations))

	if len(view.Decisions) == 0 && len(view.Observations) == 0 {
		fmt.Fprintln(out, "No open routing decisions or observed records for this swarm.")
		if view.Dropped > 0 {
			fmt.Fprintf(out, "Dropped or evicted observations: %d\n", view.Dropped)
		}
		return
	}

	if len(blockers) > 0 {
		fmt.Fprintf(out, "\nBlockers (%d):\n", len(blockers))
		for _, d := range blockers {
			fmt.Fprintf(out, "  - task=%s | id=%s | reason=%s\n",
				cleanCLIInline(d.Task), cleanCLIInline(d.ID), cleanCLIInline(nonEmptyStr(d.ReasonCode, "blocked")))
			fmt.Fprintf(out, "    blocker: %s\n", cleanCLIInline(d.Blocker))
			writeRoutingCandidateLine(out, d)
		}
	}

	if len(explicitReqs) > 0 {
		fmt.Fprintf(out, "\nExplicit requirements (%d):\n", len(explicitReqs))
		for _, d := range explicitReqs {
			profile := cleanCLIInline(nonEmptyStr(d.SuggestedID, "none"))
			fmt.Fprintf(out, "  - task=%s | profile=%s | id=%s | reason=%s\n",
				cleanCLIInline(d.Task), profile, cleanCLIInline(d.ID), cleanCLIInline(d.ReasonCode))
			if s := cleanCLIInline(d.Reason); s != "" {
				fmt.Fprintf(out, "    detail: %s\n", s)
			}
			writeRoutingCandidateLine(out, d)
		}
	}

	if len(candidates) > 0 {
		fmt.Fprintf(out, "\nCandidates (%d):\n", len(candidates))
		for _, d := range candidates {
			candLabel := cleanCLIInline(d.SuggestedID)
			if candLabel == "" {
				candLabel = "none (" + cleanCLIInline(nonEmptyStr(d.ReasonCode, "ordinary")) + ")"
			}
			fmt.Fprintf(out, "  - task=%s | candidate=%s | id=%s | reason=%s\n",
				cleanCLIInline(d.Task), candLabel, cleanCLIInline(d.ID), cleanCLIInline(nonEmptyStr(d.ReasonCode, "ordinary")))
			if s := cleanCLIInline(d.Reason); s != "" {
				fmt.Fprintf(out, "    detail: %s\n", s)
			}
			writeRoutingCandidateLine(out, d)
			if view.Mode == "suggest" && strings.TrimSpace(d.SuggestedID) != "" && strings.TrimSpace(d.ID) != "" {
				fmt.Fprintf(out, "    decline: dag-ctl swarm routing %s --decline %s\n", cleanSwarm, cleanCLIInline(d.ID))
			}
		}
	}

	if len(declined) > 0 {
		fmt.Fprintf(out, "\nDeclined (%d):\n", len(declined))
		for _, d := range declined {
			fmt.Fprintf(out, "  - task=%s | declined_candidate=%s | id=%s | reason=%s\n",
				cleanCLIInline(d.Task), cleanCLIInline(nonEmptyStr(d.SuggestedID, "none")), cleanCLIInline(d.ID), cleanCLIInline(d.ReasonCode))
			fmt.Fprintln(out, "    detail: Suggestion declined for these inputs.")
			writeRoutingCandidateLine(out, d)
		}
	}

	if len(view.Observations) > 0 {
		fmt.Fprintf(out, "\nObserved (%d):\n", len(view.Observations))
		for _, r := range view.Observations {
			fmt.Fprintf(out, "  - id=%s | task_hash=%s | gen=%d | state=%s | reason=%s\n",
				cleanCLIInline(r.ID),
				cleanCLIInline(shortStr(r.Task, 12)),
				r.Generation,
				cleanCLIInline(nonEmptyStr(r.State, "unknown")),
				cleanCLIInline(nonEmptyStr(r.Reason, "unknown")),
			)
			fmt.Fprintf(out, "    candidates: %d considered | eligible: %s\n", r.Considered, formatEligibleList(r.Eligible))
			if excl := formatExclusions(r.Exclusions); excl != "" {
				fmt.Fprintf(out, "    exclusions: %s\n", excl)
			}
			selected := cleanCLIInline(nonEmptyStr(r.Selected, "none"))
			if r.Selected != "" && strings.TrimSpace(r.Source) != "" {
				selected += " (" + cleanCLIInline(r.Source) + ")"
			}
			parts := []string{
				"recommended: " + cleanCLIInline(nonEmptyStr(r.Recommendation, "none")),
				"selected: " + selected,
			}
			if m := cleanCLIInline(r.Model); m != "" {
				parts = append(parts, "model: "+m)
			}
			if r.WorkMS != nil {
				parts = append(parts, fmt.Sprintf("work_ms: %d", *r.WorkMS))
			}
			if flags := formatObservationFlags(r); len(flags) > 0 {
				parts = append(parts, "flags: "+strings.Join(flags, ", "))
			}
			fmt.Fprintf(out, "    %s\n", strings.Join(parts, " | "))
		}
		fmt.Fprintln(out, "  Note: Observed records are local history (hashed task keys, 7-day retention); recommendations do not grant permissions or confirm execution.")
	}
	if view.Dropped > 0 {
		fmt.Fprintf(out, "Dropped or evicted observations: %d\n", view.Dropped)
	}
}

func writeRoutingCandidateLine(out io.Writer, d routingChoiceCLI) {
	fmt.Fprintf(out, "    candidates: %d considered | eligible: %s\n", d.Considered, formatEligibleList(d.Eligible))
	if excl := formatExclusions(d.Exclusions); excl != "" {
		fmt.Fprintf(out, "    exclusions: %s\n", excl)
	}
}

func formatEligibleList(ids []string) string {
	if len(ids) == 0 {
		return "none"
	}
	return cleanCLIList(ids)
}

func formatExclusions(m map[string]int) string {
	if len(m) == 0 {
		return ""
	}
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	parts := make([]string, 0, len(keys))
	for _, k := range keys {
		parts = append(parts, fmt.Sprintf("%s=%d", cleanCLIInline(k), m[k]))
	}
	return strings.Join(parts, ", ")
}

func formatObservationFlags(r routingObservationCLI) []string {
	var flags []string
	if r.Pilot {
		flags = append(flags, "pilot")
	}
	if r.ReviewStep {
		flags = append(flags, "review_step")
	}
	if r.Offered {
		flags = append(flags, "offered")
	}
	if r.Declined {
		flags = append(flags, "declined")
	}
	if r.Claimed {
		flags = append(flags, "claimed")
	}
	if r.Reported {
		flags = append(flags, "reported")
	}
	if r.Reviewed {
		flags = append(flags, "reviewed")
	}
	if r.Dissent {
		flags = append(flags, "dissent")
	}
	if r.Rework > 0 {
		flags = append(flags, fmt.Sprintf("rework=%d", r.Rework))
	}
	return flags
}

func writeSanitizedJSON(out io.Writer, v any) error {
	raw, err := json.MarshalIndent(v, "", "  ")
	if err != nil {
		return errors.New("failed to encode JSON output")
	}
	_, err = fmt.Fprintln(out, string(raw))
	return err
}

func cleanCLIInline(s string) string {
	var b strings.Builder
	b.Grow(len(s))
	lastSpace := false
	for _, r := range s {
		if r < 0x20 || r == 0x7f {
			if !lastSpace {
				b.WriteByte(' ')
				lastSpace = true
			}
			continue
		}
		b.WriteRune(r)
		lastSpace = r == ' '
	}
	return strings.TrimSpace(b.String())
}

func cleanCLIList(items []string) string {
	cleaned := make([]string, 0, len(items))
	for _, item := range items {
		if c := cleanCLIInline(item); c != "" {
			cleaned = append(cleaned, c)
		}
	}
	if len(cleaned) == 0 {
		return "none"
	}
	return strings.Join(cleaned, ", ")
}

func yesNo(v bool) string {
	if v {
		return "yes"
	}
	return "no"
}
