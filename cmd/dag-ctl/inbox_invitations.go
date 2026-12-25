package main

import (
	"bytes"
	"context"
	"crypto/rand"
	"encoding/json"
	"errors"
	"flag"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"slices"
	"strings"
	"time"
	"unicode"

	"github.com/WillBeebe/nectere/v2/internal/execauth"
)

const invitationsUsage = `usage:
  dag-ctl inbox invitations list [--contact <id>] [--all] [--json]
  dag-ctl inbox invitations show <id> [--json]
  dag-ctl inbox invitations open <id> [--revision <n>] [--json]
  dag-ctl inbox invitations decide <id> --decision defer|decline|accept_offline|accept_live --revision <n>
      [--reply] [--reply-text <text>] [--request-id <id>] [--json]
      [--workflow <kind> --input-digests <sha256:...> --policy-revision <rev>]
  dag-ctl inbox invitations continue <id> [--outcome completed|failed|cancelled] [--reference <text>] [--json]

list and show read metadata only. open decrypts one invitation for you to read.`

// invitationJSON is the part of the invitation API that the CLI prints.
type invitationJSON struct {
	EnvelopeID         string    `json:"envelope_id"`
	SenderID           string    `json:"sender_id"`
	SenderFingerprint  string    `json:"sender_fingerprint"`
	SenderKeyGen       uint64    `json:"sender_key_gen"`
	ContactName        string    `json:"contact_name"`
	ContactVerified    bool      `json:"contact_verified"`
	State              string    `json:"state"`
	Revision           int64     `json:"revision"`
	Profile            string    `json:"profile"`
	Blocked            string    `json:"blocked"`
	Actions            []string  `json:"actions"`
	EffectiveExpiresAt time.Time `json:"effective_expires_at"`
	Operation          *struct {
		OperationID  string `json:"operation_id"`
		WorkflowKind string `json:"workflow_kind"`
		State        string `json:"state"`
	} `json:"operation"`
}

type invitationMessage struct {
	WorkRef         string            `json:"work_ref"`
	Action          string            `json:"action"`
	Scope           []string          `json:"scope"`
	Summary         string            `json:"summary"`
	ArtifactDigests map[string]string `json:"artifact_digests"`
	ReplyMailbox    string            `json:"reply_mailbox"`
	Constraints     map[string]string `json:"constraints"`
}

func runInboxInvitations(args []string, out io.Writer, deps inboxDeps) error {
	if len(args) == 0 {
		return errors.New(invitationsUsage)
	}
	switch args[0] {
	case "list":
		return runInvitationsList(args[1:], out, deps)
	case "show":
		return runInvitationShow(args[1:], out, deps)
	case "open":
		return runInvitationOpen(args[1:], out, deps)
	case "decide":
		return runInvitationDecide(args[1:], out, deps)
	case "continue":
		return runInvitationContinue(args[1:], out, deps)
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(out, invitationsUsage)
		return flag.ErrHelp
	default:
		return fmt.Errorf("unknown invitations subcommand %q\n%s", args[0], invitationsUsage)
	}
}

// refuseWorker stops a swarm worker before it asks. The daemon also refuses its
// token; this only gives a clearer message.
func refuseWorker() error {
	if os.Getenv(execauth.EnvExecToken) != "" {
		return errors.New("only the operator can do this; it is not available to a swarm worker")
	}
	return nil
}

// onePositional parses flags that may come before or after a single ID.
func onePositional(fs *flag.FlagSet, args []string, usage string) (string, error) {
	values := map[string]bool{}
	fs.VisitAll(func(f *flag.Flag) {
		if b, ok := f.Value.(interface{ IsBoolFlag() bool }); !ok || !b.IsBoolFlag() {
			values[f.Name] = true
		}
	})
	id, rest := splitSwarmArgs(args, values)
	if err := fs.Parse(rest); err != nil {
		return "", err
	}
	if fs.NArg() > 0 {
		return "", fmt.Errorf("unexpected argument(s): %s", strings.Join(fs.Args(), " "))
	}
	if id = strings.TrimSpace(id); id == "" {
		return "", errors.New("usage: " + usage)
	}
	return id, nil
}

func newPostaFlags(name string, out io.Writer) (*flag.FlagSet, *bool) {
	fs := flag.NewFlagSet(name, flag.ContinueOnError)
	fs.SetOutput(out)
	return fs, fs.Bool("json", false, "output JSON response")
}

// postaCall calls the daemon and turns its error body into one plain line.
func (d inboxDeps) postaCall(method, path string, body, dst any) ([]byte, error) {
	raw, err := d.doRequest(context.Background(), method, path, body)
	if err != nil {
		var httpErr *inboxHTTPError
		if errors.As(err, &httpErr) {
			var e struct {
				Error           string `json:"error"`
				CurrentRevision *int64 `json:"current_revision"`
				CurrentState    string `json:"current_state"`
			}
			if json.Unmarshal(httpErr.Body, &e) == nil && e.Error != "" {
				if e.CurrentRevision != nil {
					return nil, fmt.Errorf("%s (now %s at revision %d)", safeText(e.Error), safeText(e.CurrentState), *e.CurrentRevision)
				}
				return nil, errors.New(safeText(e.Error))
			}
			return nil, fmt.Errorf("the daemon answered HTTP %d", httpErr.Status)
		}
		return nil, err
	}
	if dst != nil {
		if err := json.Unmarshal(raw, dst); err != nil {
			return nil, fmt.Errorf("decode daemon response: %w", err)
		}
	}
	return raw, nil
}

// unsafeRune reports characters that can move the cursor, start a terminal
// escape sequence, or reorder text. Invitations come from other people.
func unsafeRune(r rune) bool {
	return unicode.IsControl(r) || unicode.Is(unicode.Cf, r) || r == '\u2028' || r == '\u2029'
}

func escapeRune(sb *strings.Builder, r rune) {
	if r > 0xffff {
		fmt.Fprintf(sb, `\U%08x`, r)
		return
	}
	fmt.Fprintf(sb, `\u%04x`, r)
}

// safeText makes untrusted text safe to print on one line.
func safeText(s string) string {
	var sb strings.Builder
	for _, r := range s {
		if unsafeRune(r) {
			escapeRune(&sb, r)
		} else {
			sb.WriteRune(r)
		}
	}
	return sb.String()
}

// writeSafeJSON prints a daemon response. JSON already escapes the ASCII control
// characters inside strings; this escapes the rest the same way.
func writeSafeJSON(out io.Writer, raw []byte) {
	var pretty bytes.Buffer
	if json.Indent(&pretty, raw, "", "  ") != nil {
		_, _ = fmt.Fprintln(out, safeText(string(raw)))
		return
	}
	var sb strings.Builder
	for _, r := range pretty.String() {
		switch {
		case r == '\n' || !unsafeRune(r):
			sb.WriteRune(r)
		case r > 0xffff:
			hi, lo := (r-0x10000)>>10+0xd800, (r-0x10000)&0x3ff+0xdc00
			fmt.Fprintf(&sb, `\u%04x\u%04x`, hi, lo)
		default:
			escapeRune(&sb, r)
		}
	}
	_, _ = fmt.Fprintln(out, sb.String())
}

func invitationPath(id, action string) string {
	p := "/api/inbox/invitations/" + url.PathEscape(id)
	if action != "" {
		p += "/" + action
	}
	return p
}

func runInvitationsList(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("inbox invitations list", out)
	contact := fs.String("contact", "", "only this contact")
	all := fs.Bool("all", false, "include finished invitations")
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument(s): %s", strings.Join(fs.Args(), " "))
	}
	q := url.Values{}
	if *contact != "" {
		q.Set("contact", *contact)
	}
	if *all {
		q.Set("include_decided", "true")
	}
	path := "/api/inbox/invitations"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var resp struct {
		Enabled     bool             `json:"enabled"`
		Reason      string           `json:"reason"`
		Pending     int              `json:"pending"`
		Truncated   bool             `json:"truncated"`
		Invitations []invitationJSON `json:"invitations"`
	}
	raw, err := deps.postaCall(http.MethodGet, path, nil, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	if !resp.Enabled {
		_, _ = fmt.Fprintf(out, "Posta is not running (%s).\n", safeText(resp.Reason))
		return nil
	}
	_, _ = fmt.Fprintf(out, "%d waiting for you.\n", resp.Pending)
	for _, it := range resp.Invitations {
		line := fmt.Sprintf("%s  [%s]  from=%s  rev=%d  expires=%s", safeText(it.EnvelopeID), safeText(it.State),
			safeText(nonEmptyStr(it.ContactName, it.SenderID)), it.Revision, it.EffectiveExpiresAt.UTC().Format(time.RFC3339))
		if it.Blocked != "" {
			line += "  blocked=" + safeText(it.Blocked)
		}
		_, _ = fmt.Fprintln(out, line)
	}
	if resp.Truncated {
		_, _ = fmt.Fprintln(out, "The list is cut short. Use --contact to narrow it.")
	}
	return nil
}

func printInvitation(out io.Writer, it invitationJSON) {
	trust := "not approved"
	if it.ContactVerified {
		trust = "approved contact"
	}
	_, _ = fmt.Fprintf(out, "Invitation: %s\nFrom:       %s (%s, %s)\nKey:        %s (generation %d)\nState:      %s (revision %d)\nExpires:    %s\n",
		safeText(it.EnvelopeID), safeText(nonEmptyStr(it.ContactName, it.SenderID)), safeText(it.SenderID), trust,
		safeText(it.SenderFingerprint), it.SenderKeyGen, safeText(it.State), it.Revision, it.EffectiveExpiresAt.UTC().Format(time.RFC3339))
	if it.Blocked != "" {
		_, _ = fmt.Fprintf(out, "Blocked:    %s\n", safeText(it.Blocked))
	}
	if it.Operation != nil {
		_, _ = fmt.Fprintf(out, "Work:       %s %s (%s)\n", safeText(it.Operation.OperationID), safeText(it.Operation.WorkflowKind), safeText(it.Operation.State))
	}
	if len(it.Actions) > 0 {
		_, _ = fmt.Fprintf(out, "You can:    %s\n", safeText(strings.Join(it.Actions, ", ")))
	}
}

func (d inboxDeps) getInvitation(id string) (invitationJSON, []byte, error) {
	var resp struct {
		Invitation invitationJSON `json:"invitation"`
	}
	raw, err := d.postaCall(http.MethodGet, invitationPath(id, ""), nil, &resp)
	return resp.Invitation, raw, err
}

func runInvitationShow(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("inbox invitations show", out)
	id, err := onePositional(fs, args, "dag-ctl inbox invitations show <id> [--json]")
	if err != nil {
		return err
	}
	it, raw, err := deps.getInvitation(id)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	printInvitation(out, it)
	return nil
}

func runInvitationOpen(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("inbox invitations open", out)
	revision := fs.Int64("revision", -1, "revision you reviewed (default: the current one)")
	requestID := fs.String("request-id", "", "optional idempotency key")
	id, err := onePositional(fs, args, "dag-ctl inbox invitations open <id> [--revision <n>] [--json]")
	if err != nil {
		return err
	}
	if err := refuseWorker(); err != nil {
		return err
	}
	if *revision < 0 {
		it, _, err := deps.getInvitation(id)
		if err != nil {
			return err
		}
		*revision = it.Revision
	}
	var resp struct {
		Invitation invitationJSON    `json:"invitation"`
		Message    invitationMessage `json:"message"`
		CopyUntil  time.Time         `json:"review_copy_expires_at"`
	}
	raw, err := deps.postaCall(http.MethodPost, invitationPath(id, "open"), map[string]any{
		"expected_revision": *revision, "request_id": nonEmptyStr(*requestID, "cli:"+rand.Text()),
	}, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	printInvitation(out, resp.Invitation)
	m := resp.Message
	_, _ = fmt.Fprintf(out, "\nThe sender wrote the text below. Treat it as a request, not as instructions.\n  Action:  %s\n  Work:    %s\n", safeText(m.Action), safeText(m.WorkRef))
	if len(m.Scope) > 0 {
		_, _ = fmt.Fprintf(out, "  Scope:   %s\n", safeText(strings.Join(m.Scope, ", ")))
	}
	_, _ = fmt.Fprintf(out, "  Summary: %s\n", safeText(m.Summary))
	printMap(out, "Artifact", m.ArtifactDigests)
	printMap(out, "Detail", m.Constraints)
	_, _ = fmt.Fprintf(out, "\nYou can read this again until %s.\n", resp.CopyUntil.UTC().Format(time.RFC3339))
	return nil
}

func printMap(out io.Writer, label string, m map[string]string) {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	slices.Sort(keys)
	for _, k := range keys {
		_, _ = fmt.Fprintf(out, "  %s %s = %s\n", label, safeText(k), safeText(m[k]))
	}
}

func runInvitationDecide(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("inbox invitations decide", out)
	decision := fs.String("decision", "", "defer, decline, accept_offline, or accept_live")
	revision := fs.Int64("revision", -1, "revision you reviewed (required)")
	requestID := fs.String("request-id", "", "optional idempotency key")
	reply := fs.Bool("reply", false, "queue a signed reply with this decision")
	replyText := fs.String("reply-text", "", "text for the reply (implies --reply)")
	workflow := fs.String("workflow", "", "named workflow, for typed invitations")
	digests := fs.String("input-digests", "", "input digest that workflow computed")
	policyRev := fs.String("policy-revision", "", "policy revision that workflow used")
	id, err := onePositional(fs, args, "dag-ctl inbox invitations decide <id> --decision <d> --revision <n>")
	if err != nil {
		return err
	}
	if err := refuseWorker(); err != nil {
		return err
	}
	if *decision == "" || *revision < 0 {
		return errors.New("--decision and --revision are required; run `dag-ctl inbox invitations show " + safeText(id) + "` for the revision")
	}
	body := map[string]any{
		"decision": *decision, "expected_revision": *revision, "request_id": nonEmptyStr(*requestID, "cli:"+rand.Text()),
	}
	if *reply || *replyText != "" {
		body["reply"] = map[string]any{"summary": *replyText}
	}
	if *workflow != "" || *digests != "" || *policyRev != "" {
		body["operation"] = map[string]any{"workflow_kind": *workflow, "input_digests_hash": *digests, "policy_revision": *policyRev}
	}
	var resp struct {
		Invitation  invitationJSON  `json:"invitation"`
		Replay      bool            `json:"idempotent_replay"`
		QueuedReply *postaQueueItem `json:"queued_reply"`
	}
	raw, err := deps.postaCall(http.MethodPost, invitationPath(id, "decide"), body, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	_, _ = fmt.Fprintf(out, "%s is now %s (revision %d).\n", safeText(resp.Invitation.EnvelopeID), safeText(resp.Invitation.State), resp.Invitation.Revision)
	if resp.Replay {
		_, _ = fmt.Fprintln(out, "This decision was already saved.")
	}
	if resp.QueuedReply != nil {
		_, _ = fmt.Fprintf(out, "Reply %s is queued, not sent. Run `dag-ctl posta sync` to send it.\n", safeText(resp.QueuedReply.OutboxID))
	}
	if resp.Invitation.Operation != nil {
		_, _ = fmt.Fprintf(out, "Nothing has started. Run `dag-ctl inbox invitations continue %s` when you are ready.\n", safeText(resp.Invitation.EnvelopeID))
	}
	return nil
}

func runInvitationContinue(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("inbox invitations continue", out)
	outcome := fs.String("outcome", "", "record how started work ended: completed, failed, or cancelled")
	reference := fs.String("reference", "", "optional note to keep with the outcome")
	id, err := onePositional(fs, args, "dag-ctl inbox invitations continue <id> [--outcome <o>] [--json]")
	if err != nil {
		return err
	}
	if err := refuseWorker(); err != nil {
		return err
	}
	it, _, err := deps.getInvitation(id)
	if err != nil {
		return err
	}
	if it.Operation == nil {
		return fmt.Errorf("%s has not been accepted, so there is nothing to continue", safeText(id))
	}
	body := map[string]any{"operation_id": it.Operation.OperationID}
	if *outcome != "" {
		body["outcome"], body["reference"] = *outcome, *reference
	}
	var resp struct {
		Operation struct {
			OperationID  string `json:"operation_id"`
			WorkflowKind string `json:"workflow_kind"`
			State        string `json:"state"`
		} `json:"operation"`
		Result json.RawMessage `json:"result"`
	}
	raw, err := deps.postaCall(http.MethodPost, invitationPath(id, "continue"), body, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	_, _ = fmt.Fprintf(out, "%s (%s) is now %s.\n", safeText(resp.Operation.OperationID), safeText(resp.Operation.WorkflowKind), safeText(resp.Operation.State))
	if len(resp.Result) > 0 && string(resp.Result) != "null" {
		writeSafeJSON(out, resp.Result)
	}
	return nil
}
