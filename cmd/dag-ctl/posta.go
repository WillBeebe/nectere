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
	"path/filepath"
	"strings"
	"syscall"
	"time"

	"github.com/WillBeebe/nectere/v2/internal/activeconv"
	"github.com/WillBeebe/nectere/v2/internal/postaconfig"
	libposta "github.com/WillBeebe/posta"
	"github.com/WillBeebe/posta/keyring"
)

const postaUsage = `usage:
  dag-ctl posta status [--json]
  dag-ctl posta contacts [--json]
  dag-ctl posta contacts pin <identity.pub.json> --fingerprint <sha256:...> --method <how you checked> [contact flags]
  dag-ctl posta contacts update <id> [contact flags]
  dag-ctl posta contacts rotate <statement.json> --fingerprint <new sha256:...>
  dag-ctl posta contacts refresh <id> --fingerprint <sha256:...> [--method <how you checked>]
  dag-ctl posta contacts revoke <id> --fingerprint <sha256:...> --reason <text>
      contact flags: --name --approve --disable --route (repeat) --ssh-alias --drop-alias --reply-alias
                     --comlink-id --comlink-number --nexum
  dag-ctl posta invite <contact> (--file <invitation.json> | --work-ref <ref> --action <a> --summary <text> [--scope <s>]...)
      [--route <r>] [--ttl 24h] [--request-id <id>] [--dry-run] [--json]
  dag-ctl posta outbox [--contact <id>] [--all] [--json]
  dag-ctl posta outbox cancel <id> --revision <n>
  dag-ctl posta outbox export <id> --out <file>
  dag-ctl posta sync [--no-send] [--pull <contact>]... [--pull-drop <host alias>]... [--dry-run] [--json]
  dag-ctl posta receive [--data-dir <dir>] < envelope
  dag-ctl posta receive --exchange --peer <contact> < request

invite only queues. sync sends what is queued. Add --dry-run to a contacts change, invite, or sync to preview it.
receive is for the restricted SSH command on this machine; it reads one sealed envelope.`

const (
	// These match the service's pilot limits. The daemon enforces its own.
	maxPostaEnvelopeBytes = 64 << 10
	maxPostaRequestBytes  = 1 << 20
	maxHeldEnvelopes      = 1000
	heldEnvelopeAge       = 7 * 24 * time.Hour

	postaSyncClientTimeout = 3 * time.Minute
)

type postaQueueItem struct {
	OutboxID      string    `json:"outbox_id"`
	ContactID     string    `json:"contact_id"`
	RouteID       string    `json:"route_id"`
	Profile       string    `json:"profile"`
	State         string    `json:"state"`
	Revision      int64     `json:"revision"`
	AttemptCount  int64     `json:"attempt_count"`
	ExpiresAt     time.Time `json:"expires_at"`
	LastErrorCode string    `json:"last_error_code"`
}

func cmdPosta(args []string, in io.Reader, out io.Writer) error {
	return runPosta(args, in, out, defaultInboxDeps())
}

func runPosta(args []string, in io.Reader, out io.Writer, deps inboxDeps) error {
	if len(args) == 0 {
		return errors.New(postaUsage)
	}
	switch args[0] {
	case "-h", "--help", "help":
		_, _ = fmt.Fprintln(out, postaUsage)
		return flag.ErrHelp
	case "receive":
		return runPostaReceive(args[1:], in, out, deps)
	}
	if err := refuseWorker(); err != nil {
		return err
	}
	switch args[0] {
	case "status":
		return runPostaStatus(args[1:], out, deps)
	case "contacts":
		return runPostaContacts(args[1:], out, deps)
	case "invite":
		return runPostaInvite(args[1:], out, deps)
	case "outbox":
		return runPostaOutbox(args[1:], out, deps)
	case "sync":
		return runPostaSync(args[1:], out, deps)
	default:
		return fmt.Errorf("unknown posta subcommand %q\n%s", args[0], postaUsage)
	}
}

type repeatedFlag []string

func (r *repeatedFlag) String() string     { return strings.Join(*r, ",") }
func (r *repeatedFlag) Set(v string) error { *r = append(*r, v); return nil }

func noPositional(fs *flag.FlagSet, args []string) error {
	if err := fs.Parse(args); err != nil {
		return err
	}
	if fs.NArg() > 0 {
		return fmt.Errorf("unexpected argument(s): %s", strings.Join(fs.Args(), " "))
	}
	return nil
}

func runPostaStatus(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("posta status", out)
	if err := noPositional(fs, args); err != nil {
		return err
	}
	var resp struct {
		Enabled bool   `json:"enabled"`
		Reason  string `json:"reason"`
		Sending bool   `json:"sending_configured"`
		Status  struct {
			LocalIdentityID     string    `json:"local_identity_id"`
			KeyLocked           bool      `json:"key_locked"`
			ReviewOnlyMode      bool      `json:"review_only_mode"`
			ClockRollbackPaused bool      `json:"clock_rollback_paused"`
			LastReconcileAt     time.Time `json:"last_reconcile_at"`
		} `json:"status"`
	}
	raw, err := deps.postaCall(http.MethodGet, "/api/posta/status", nil, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	if !resp.Enabled {
		_, _ = fmt.Fprintf(out, "Posta is not running (%s). Turn it on in <data dir>/posta/config.json.\n", safeText(resp.Reason))
		return nil
	}
	st := resp.Status
	_, _ = fmt.Fprintf(out, "Posta is running as %s.\nLast check for mail: %s\n", safeText(st.LocalIdentityID), st.LastReconcileAt.UTC().Format(time.RFC3339))
	for _, n := range []struct {
		on   bool
		text string
	}{
		{st.KeyLocked, "Your key is locked. Mail is stored, but you cannot open it or sign replies."},
		{st.ReviewOnlyMode, "Read-only: this data was restored from a backup and needs your review."},
		{st.ClockRollbackPaused, "Paused: the system clock moved backwards."},
		{!resp.Sending, "Sending over SSH is not set up. You can still export files."},
	} {
		if n.on {
			_, _ = fmt.Fprintln(out, n.text)
		}
	}
	return nil
}

func readSmallJSON(path string, dst any) error {
	f, err := os.Open(path)
	if err != nil {
		return err
	}
	defer f.Close()
	raw, err := io.ReadAll(io.LimitReader(f, maxPostaEnvelopeBytes+1))
	if err != nil {
		return err
	}
	if len(raw) > maxPostaEnvelopeBytes {
		return fmt.Errorf("%s is too large", path)
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(dst); err != nil {
		return fmt.Errorf("read %s: %w", path, err)
	}
	return nil
}

func runPostaContacts(args []string, out io.Writer, deps inboxDeps) error {
	if len(args) == 0 || strings.HasPrefix(args[0], "-") || args[0] == "list" {
		if len(args) > 0 && args[0] == "list" {
			args = args[1:]
		}
		return runPostaContactsList(args, out, deps)
	}
	action := args[0]
	switch action {
	case "pin", "update", "rotate", "refresh", "revoke":
	default:
		return fmt.Errorf("unknown contacts subcommand %q\n%s", action, postaUsage)
	}
	fs, asJSON := newPostaFlags("posta contacts "+action, out)
	dryRun := fs.Bool("dry-run", false, "show the change without saving it")
	fingerprint := fs.String("fingerprint", "", "fingerprint you checked with the contact")
	method := fs.String("method", "", "how you checked it, for example \"in person\"")
	reason := fs.String("reason", "", "why the key is revoked")
	approve := fs.Bool("approve", false, "allow mail to and from this contact")
	disable := fs.Bool("disable", false, "stop mail to and from this contact")
	text := map[string]*string{}
	for name, f := range map[string][2]string{
		"display_name": {"name", "display name"}, "ssh_host_alias": {"ssh-alias", "SSH host alias from your own SSH config"},
		"drop_host_alias": {"drop-alias", "drop host alias"}, "reply_mailbox_alias": {"reply-alias", "reply mailbox alias"},
		"comlink_identity": {"comlink-id", "Comlink identity"}, "comlink_peer_id": {"comlink-number", "full Comlink number"},
		"nexum_principal": {"nexum", "Nexum principal"},
	} {
		text[name] = fs.String(f[0], "", f[1])
	}
	var routes repeatedFlag
	fs.Var(&routes, "route", "allowed route: direct_ssh, drop_host, portus, or offline_file (repeat)")
	target, err := onePositional(fs, args[1:], "dag-ctl posta contacts "+action+" <id or file>")
	if err != nil {
		return err
	}
	body := map[string]any{"action": action, "contact_id": target, "dry_run": *dryRun}
	switch action {
	case "pin":
		var pub libposta.PublicIdentity
		if err := readSmallJSON(target, &pub); err != nil {
			return err
		}
		body["contact_id"], body["public_identity"] = pub.ID, pub
	case "rotate":
		var stmt keyring.RotationStatement
		if err := readSmallJSON(target, &stmt); err != nil {
			return err
		}
		body["contact_id"], body["rotation"] = stmt.ContactID, stmt
	}
	if action != "update" && !*dryRun && *fingerprint == "" {
		return errors.New("--fingerprint is required; use the value you checked with the contact, not only the one in a file")
	}
	for name, v := range map[string]string{"expected_fingerprint": *fingerprint, "method": *method, "reason": *reason} {
		if v != "" {
			body[name] = v
		}
	}
	if action == "pin" || action == "update" {
		if *approve && *disable {
			return errors.New("use --approve or --disable, not both")
		}
		if *approve || *disable {
			body["approved"] = *approve
		}
		for name, v := range text {
			if *v != "" {
				body[name] = *v
			}
		}
		if len(routes) > 0 {
			body["allowed_routes"] = []string(routes)
		}
	}
	var resp struct {
		Fingerprint string `json:"fingerprint"`
		Contact     struct {
			ContactID        string   `json:"contact_id"`
			PostaFingerprint string   `json:"posta_fingerprint"`
			Status           string   `json:"status"`
			AllowedRoutes    []string `json:"allowed_routes"`
		} `json:"contact"`
	}
	raw, err := deps.postaCall(http.MethodPost, "/api/posta/contacts", body, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	id := safeText(fmt.Sprint(body["contact_id"]))
	if *dryRun {
		_, _ = fmt.Fprintf(out, "Dry run, nothing saved. %s %s\n", action, id)
		if resp.Fingerprint != "" {
			_, _ = fmt.Fprintf(out, "Check this fingerprint with the contact: %s\n", safeText(resp.Fingerprint))
		}
		return nil
	}
	if action == "revoke" {
		_, _ = fmt.Fprintf(out, "Revoked %s. Waiting mail to and from this contact was stopped.\n", id)
		return nil
	}
	c := resp.Contact
	_, _ = fmt.Fprintf(out, "Saved %s  [%s]  %s  routes=%s\n", id, safeText(c.Status), safeText(c.PostaFingerprint), safeText(nonEmptyStr(strings.Join(c.AllowedRoutes, ","), "-")))
	return nil
}

func runPostaContactsList(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("posta contacts", out)
	if err := noPositional(fs, args); err != nil {
		return err
	}
	var resp struct {
		Contacts []struct {
			StatusLabel string `json:"status_label"`
			Contact     struct {
				ContactID        string   `json:"contact_id"`
				DisplayName      string   `json:"display_name"`
				PostaFingerprint string   `json:"posta_fingerprint"`
				ActiveKeyGen     uint64   `json:"active_key_gen"`
				Status           string   `json:"status"`
				AllowedRoutes    []string `json:"allowed_routes"`
			} `json:"contact"`
		} `json:"contacts"`
	}
	raw, err := deps.postaCall(http.MethodGet, "/api/posta/contacts", nil, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	if len(resp.Contacts) == 0 {
		_, _ = fmt.Fprintln(out, "No contacts yet.")
	}
	for _, c := range resp.Contacts {
		_, _ = fmt.Fprintf(out, "%s  %s  [%s, key: %s]  %s generation %d  routes=%s\n",
			safeText(c.Contact.ContactID), safeText(nonEmptyStr(c.Contact.DisplayName, "-")), safeText(c.Contact.Status),
			safeText(nonEmptyStr(c.StatusLabel, "ok")), safeText(c.Contact.PostaFingerprint), c.Contact.ActiveKeyGen,
			safeText(nonEmptyStr(strings.Join(c.Contact.AllowedRoutes, ","), "-")))
	}
	return nil
}

func runPostaInvite(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("posta invite", out)
	file := fs.String("file", "", "JSON invitation to send, instead of the text flags")
	workRef := fs.String("work-ref", "", "reference to the work")
	action := fs.String("action", "", "review, verify, attest, audit, implement, triage, or handoff")
	summary := fs.String("summary", "", "short request")
	var scope repeatedFlag
	fs.Var(&scope, "scope", "part of the work the request covers (repeat)")
	replyMailbox := fs.String("reply-mailbox", "", "alias the contact can reply to")
	route := fs.String("route", "", "delivery route (default: the contact's first allowed route)")
	ttl := fs.Duration("ttl", 24*time.Hour, "how long the invitation stays valid, up to 7 days")
	requestID := fs.String("request-id", "", "optional idempotency key")
	dryRun := fs.Bool("dry-run", false, "show what would be queued without queueing it")
	contact, err := onePositional(fs, args, "dag-ctl posta invite <contact> --work-ref <ref> --action <a> --summary <text>")
	if err != nil {
		return err
	}
	inv := libposta.Invitation{WorkRef: *workRef, Action: *action, Summary: *summary, Scope: scope, ReplyMailbox: *replyMailbox}
	if *file != "" {
		if *workRef != "" || *action != "" || *summary != "" || len(scope) > 0 || *replyMailbox != "" {
			return errors.New("use --file or the text flags, not both")
		}
		if err := readSmallJSON(*file, &inv); err != nil {
			return err
		}
	} else if *workRef == "" || *action == "" || *summary == "" {
		return errors.New("--work-ref, --action, and --summary are required, or use --file")
	}
	if *ttl < time.Second {
		return errors.New("--ttl must be at least one second")
	}
	body := map[string]any{"contact_id": contact, "route_id": *route, "ttl_seconds": int64(*ttl / time.Second), "invitation": inv, "dry_run": true}
	var pre struct {
		Preview struct {
			ContactName   string    `json:"contact_name"`
			KeyGeneration uint64    `json:"key_generation"`
			Fingerprint   string    `json:"fingerprint"`
			RouteID       string    `json:"route_id"`
			Deadline      time.Time `json:"deadline"`
			ContentSHA256 string    `json:"content_sha256"`
			Blocked       string    `json:"blocked"`
		} `json:"preview"`
	}
	raw, err := deps.postaCall(http.MethodPost, "/api/posta/invite", body, &pre)
	if err != nil {
		return err
	}
	p := pre.Preview
	if !*asJSON {
		_, _ = fmt.Fprintf(out, "To:       %s (%s)\nKey:      %s (generation %d)\nRoute:    %s\nDeadline: %s\nContent:  %s\n",
			safeText(contact), safeText(nonEmptyStr(p.ContactName, "no display name")), safeText(p.Fingerprint), p.KeyGeneration, safeText(p.RouteID),
			p.Deadline.UTC().Format(time.RFC3339), safeText(p.ContentSHA256))
	}
	if *dryRun {
		if *asJSON {
			writeSafeJSON(out, raw)
		} else if p.Blocked != "" {
			_, _ = fmt.Fprintf(out, "Dry run, nothing queued. It would be refused: %s\n", safeText(p.Blocked))
		} else {
			_, _ = fmt.Fprintln(out, "Dry run, nothing queued.")
		}
		return nil
	}
	if p.Blocked != "" {
		return fmt.Errorf("not queued: %s", safeText(p.Blocked))
	}
	// Queue exactly what the preview showed.
	body["dry_run"], body["request_id"] = false, nonEmptyStr(*requestID, "cli:"+rand.Text())
	body["expected_fingerprint"], body["expected_content_sha256"] = p.Fingerprint, p.ContentSHA256
	var resp struct {
		Queued postaQueueItem `json:"queued"`
	}
	if raw, err = deps.postaCall(http.MethodPost, "/api/posta/invite", body, &resp); err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	_, _ = fmt.Fprintf(out, "Queued as %s, not sent. Run `dag-ctl posta sync` to send it.\n", safeText(resp.Queued.OutboxID))
	return nil
}

func runPostaOutbox(args []string, out io.Writer, deps inboxDeps) error {
	if len(args) > 0 && (args[0] == "cancel" || args[0] == "export") {
		return runPostaOutboxAction(args[0], args[1:], out, deps)
	}
	if len(args) > 0 && args[0] == "list" {
		args = args[1:]
	}
	fs, asJSON := newPostaFlags("posta outbox", out)
	contact := fs.String("contact", "", "only this contact")
	all := fs.Bool("all", false, "include finished items")
	if err := noPositional(fs, args); err != nil {
		return err
	}
	q := url.Values{}
	if *contact != "" {
		q.Set("contact", *contact)
	}
	if *all {
		q.Set("include_finished", "true")
	}
	path := "/api/posta/outbox"
	if len(q) > 0 {
		path += "?" + q.Encode()
	}
	var resp struct {
		Outbox []postaQueueItem `json:"outbox"`
	}
	raw, err := deps.postaCall(http.MethodGet, path, nil, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	if len(resp.Outbox) == 0 {
		_, _ = fmt.Fprintln(out, "Nothing is waiting to be sent.")
	}
	for _, it := range resp.Outbox {
		printQueueItem(out, it)
	}
	return nil
}

func printQueueItem(out io.Writer, it postaQueueItem) {
	line := fmt.Sprintf("%s  [%s]  to=%s  via=%s  rev=%d  attempts=%d  expires=%s", safeText(it.OutboxID), safeText(it.State),
		safeText(it.ContactID), safeText(it.RouteID), it.Revision, it.AttemptCount, it.ExpiresAt.UTC().Format(time.RFC3339))
	if it.LastErrorCode != "" {
		line += "  last_error=" + safeText(it.LastErrorCode)
	}
	_, _ = fmt.Fprintln(out, line)
}

func runPostaOutboxAction(action string, args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("posta outbox "+action, out)
	revision := fs.Int64("revision", -1, "revision you reviewed (cancel)")
	dest := fs.String("out", "", "new file to write (export)")
	id, err := onePositional(fs, args, "dag-ctl posta outbox "+action+" <id>")
	if err != nil {
		return err
	}
	body := map[string]any{}
	if action == "cancel" {
		if *revision < 0 {
			return errors.New("--revision is required")
		}
		body["expected_revision"] = *revision
	} else {
		if *dest == "" {
			return errors.New("--out is required")
		}
		abs, err := filepath.Abs(*dest)
		if err != nil {
			return err
		}
		body["path"] = abs
	}
	var resp struct {
		Item postaQueueItem `json:"item"`
	}
	raw, err := deps.postaCall(http.MethodPost, "/api/posta/outbox/"+url.PathEscape(id)+"/"+action, body, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	printQueueItem(out, resp.Item)
	if action == "export" {
		_, _ = fmt.Fprintln(out, "Exported. It counts as delivered only when the contact's signed receipt comes back.")
	}
	return nil
}

func runPostaSync(args []string, out io.Writer, deps inboxDeps) error {
	fs, asJSON := newPostaFlags("posta sync", out)
	noSend := fs.Bool("no-send", false, "only check mail that already arrived here")
	dryRun := fs.Bool("dry-run", false, "show what would be sent or pulled")
	var pull, pullDrop repeatedFlag
	fs.Var(&pull, "pull", "contact whose machine holds mail for you (repeat)")
	fs.Var(&pullDrop, "pull-drop", "drop host alias to pull from (repeat)")
	if err := noPositional(fs, args); err != nil {
		return err
	}
	if deps.client != nil {
		client := *deps.client
		client.Timeout = postaSyncClientTimeout
		deps.client = &client
	}
	var resp struct {
		WouldSend []postaQueueItem `json:"would_send"`
		Sending   bool             `json:"sending_configured"`
		Sent      *struct {
			Deposited     int `json:"deposited"`
			Staged        int `json:"staged"`
			Uncertain     int `json:"uncertain"`
			Refused       int `json:"refused"`
			NeedsOperator int `json:"needs_operator"`
			Failed        int `json:"failed"`
		} `json:"sent"`
		Pulled *struct {
			Admitted int `json:"admitted"`
			Failed   int `json:"failed"`
		} `json:"pulled"`
		PullSourcesFailed int `json:"pull_sources_failed"`
		Reconciled        struct {
			Admitted int `json:"admitted_count"`
		} `json:"reconciled"`
	}
	raw, err := deps.postaCall(http.MethodPost, "/api/inbox/invitations/sync", map[string]any{
		"send": !*noSend, "dry_run": *dryRun, "pull_contacts": []string(pull), "pull_drop_hosts": []string(pullDrop),
	}, &resp)
	if err != nil {
		return err
	}
	if *asJSON {
		writeSafeJSON(out, raw)
		return nil
	}
	if *dryRun {
		_, _ = fmt.Fprintf(out, "Dry run, nothing sent. %d item(s) would be sent.\n", len(resp.WouldSend))
		for _, it := range resp.WouldSend {
			printQueueItem(out, it)
		}
		if !resp.Sending {
			_, _ = fmt.Fprintln(out, "Sending over SSH is not set up, so a real sync would be refused.")
		}
		return nil
	}
	if s := resp.Sent; s != nil {
		_, _ = fmt.Fprintf(out, "Sent: %d delivered, %d left at a drop host, %d not confirmed, %d refused, %d failed.\n", s.Deposited, s.Staged, s.Uncertain, s.Refused, s.Failed)
		if s.NeedsOperator > 0 {
			_, _ = fmt.Fprintf(out, "%d need you: open an approved SSH connection to the contact, then sync again.\n", s.NeedsOperator)
		}
	}
	if p := resp.Pulled; p != nil {
		_, _ = fmt.Fprintf(out, "Pulled: %d new, %d refused, %d source(s) could not be reached.\n", p.Admitted, p.Failed, resp.PullSourcesFailed)
	}
	_, _ = fmt.Fprintf(out, "Checked this machine: %d new.\n", resp.Reconciled.Admitted)
	return nil
}

// Outcomes of a receive request, as the sending side reads them.
const (
	receiveSchema   = "nectere/posta-receive/v1"
	receiveUnsigned = "stored_unsigned"
	receiveRetry    = "retry"
	receiveDenied   = "denied"
)

func writeReceiveOutcome(out io.Writer, outcome string) error {
	return json.NewEncoder(out).Encode(struct {
		Schema  string `json:"schema"`
		Outcome string `json:"outcome"`
	}{receiveSchema, outcome})
}

// runPostaReceive answers one restricted SSH request from standard input. The
// remote side controls every byte of it, so nothing else about the request, such
// as SSH_ORIGINAL_COMMAND, is read. When the daemon is stopped, a checked
// envelope is put in the spool and the daemon decides about it later.
func runPostaReceive(args []string, in io.Reader, out io.Writer, deps inboxDeps) error {
	fs := flag.NewFlagSet("posta receive", flag.ContinueOnError)
	fs.SetOutput(os.Stderr) // Standard output carries only the answer.
	dataDir := fs.String("data-dir", "", "Nectere data directory (default: the usual locations)")
	exchange := fs.Bool("exchange", false, "answer a pull request instead of storing an envelope")
	peer := fs.String("peer", "", "contact bound to this SSH key; set it in the forced command")
	if err := noPositional(fs, args); err != nil {
		return err
	}
	if *exchange != (*peer != "") {
		return errors.New("--exchange and --peer go together")
	}
	limit := maxPostaEnvelopeBytes
	path := "/api/posta/receive"
	if *exchange {
		limit, path = maxPostaRequestBytes, "/api/posta/exchange?peer="+url.QueryEscape(*peer)
	}
	raw, err := io.ReadAll(io.LimitReader(in, int64(limit)+1))
	if err != nil {
		return errors.New("could not read the request")
	}
	if len(raw) > limit {
		if *exchange {
			return errors.New("the request is too large")
		}
		return writeReceiveOutcome(out, receiveDenied)
	}

	stopped := false
	if deps.baseURL == "" {
		_, rtErr := deps.loadRuntime()
		stopped = rtErr != nil
	}
	answer, err := deps.doRequest(context.Background(), http.MethodPost, path, raw)
	if err == nil {
		_, err = out.Write(answer)
		return err
	}
	if *exchange {
		return errors.New("the request could not be answered now")
	}
	var httpErr *inboxHTTPError
	if errors.As(err, &httpErr) {
		return writeReceiveOutcome(out, receiveRetry)
	}
	if !stopped && !errors.Is(err, syscall.ECONNREFUSED) {
		// The daemon may have stored it. Saying nothing makes the sender check
		// again instead of assuming either way.
		return errors.New("the result is not known")
	}
	return writeReceiveOutcome(out, holdEnvelope(*dataDir, raw, time.Now()))
}

func enabledPostaConfig(dataDir string) (postaconfig.Config, bool) {
	dirs := []string{dataDir}
	if dataDir == "" {
		// An SSH command starts with a bare environment, so the home-directory
		// locations matter here.
		dirs = nil
		for _, p := range activeconv.RuntimePaths() {
			dirs = append(dirs, filepath.Dir(p))
		}
	}
	for _, dir := range dirs {
		if cfg, err := postaconfig.Load(dir); err == nil && cfg.Enabled {
			return cfg, true
		}
	}
	return postaconfig.Config{}, false
}

// holdEnvelope checks the recipient, the sender's pinned key and the signature,
// then writes the exact bytes where the daemon looks for mail. It cannot decrypt,
// and it cannot sign a receipt, because the daemon may still refuse the mail.
func holdEnvelope(dataDir string, raw []byte, now time.Time) string {
	cfg, ok := enabledPostaConfig(dataDir)
	if !ok {
		return receiveRetry
	}
	me, err := cfg.Public()
	if err != nil {
		return receiveRetry
	}
	env, err := libposta.UnmarshalEnvelopeBounded(raw, maxPostaEnvelopeBytes)
	if err != nil {
		return receiveDenied
	}
	incoming := filepath.Join(cfg.SpoolDir, "incoming")
	// The daemon creates these. Creating them here could start an empty keyring.
	for _, dir := range []string{cfg.KeyringDir(), incoming} {
		if info, err := os.Lstat(dir); err != nil || !info.IsDir() {
			return receiveRetry
		}
	}
	keys, err := keyring.Open(cfg.KeyringDir(), cfg.KeyringCheckpoint(), keyring.Options{Clock: func() time.Time { return now }})
	if err != nil {
		return receiveRetry
	}
	sender, err := keys.CheckSenderEnvelope(env, keyring.SenderCheckOptions{Now: now, Operation: keyring.OpReceipt})
	if errors.Is(err, keyring.ErrNeedsTrustRefresh) || errors.Is(err, keyring.ErrClockRollback) || errors.Is(err, keyring.ErrRollbackDetected) {
		return receiveRetry
	}
	if err != nil || !sender.Allowed {
		return receiveDenied
	}
	if err := libposta.Verify(env, me, sender.Public, libposta.OpenOptions{Now: now}); err != nil {
		return receiveDenied
	}
	final := filepath.Join(incoming, env.EnvelopeID+".posta.json")
	if old, err := os.ReadFile(final); err == nil {
		if bytes.Equal(old, raw) {
			return receiveUnsigned
		}
		return receiveDenied
	}
	if full(incoming, now) || writeNewFile(final, raw) != nil {
		return receiveRetry
	}
	return receiveUnsigned
}

// full bounds what can pile up while the daemon is stopped.
func full(dir string, now time.Time) bool {
	entries, err := os.ReadDir(dir)
	if err != nil {
		return true
	}
	recent := 0
	for _, e := range entries {
		if info, err := e.Info(); err == nil && now.Sub(info.ModTime()) < heldEnvelopeAge {
			recent++
		}
	}
	return recent >= maxHeldEnvelopes
}

// writeNewFile publishes complete bytes under a new name and never replaces a
// file. The leading dot keeps the daemon from reading a partial write.
func writeNewFile(path string, raw []byte) error {
	dir := filepath.Dir(path)
	tmp, err := os.CreateTemp(dir, ".receive-*")
	if err != nil {
		return err
	}
	defer os.Remove(tmp.Name())
	_, err = tmp.Write(raw)
	if err = errors.Join(err, tmp.Sync(), tmp.Close()); err != nil {
		return err
	}
	if err := os.Link(tmp.Name(), path); err != nil {
		return err
	}
	d, err := os.Open(dir)
	if err != nil {
		return err
	}
	return errors.Join(d.Sync(), d.Close())
}
