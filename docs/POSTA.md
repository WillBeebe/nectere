# Posta operator runbook

Posta lets an approved contact leave you a sealed work invitation while you are offline. You read it when you return, then decide. Nothing in an invitation can start a call, a job, a pairing or a reservation.

Posta is off by default, and local Nectere work does not need it.

**Support status:** pilot. The drills below pass in a local rehearsal where one person runs both sides with throwaway keys. A pilot between two independent owners has not been done yet. See the [pilot plan](https://github.com/WillBeebe/catena/blob/main/qualification/POSTA_PILOT.md).

## Turn it on

1. Make an identity with the [Posta CLI](https://github.com/WillBeebe/posta). Keep the private file on this machine.

   ```sh
   posta keygen --id alice --private ~/posta-keys/alice.json --public ~/posta-keys/alice.pub.json
   ```

2. Write `<data_dir>/posta/config.json` and make it private with `chmod 600`. The daemon refuses the file if others can read it, if it is a link, or if it has a field it does not know.

   ```json
   {
     "schema": "nectere/posta-config/v1",
     "enabled": true,
     "checkpoint_dir": "/Users/alice/posta-checkpoints",
     "public_identity_file": "/Users/alice/posta-keys/alice.pub.json",
     "private_identity_file": "/Users/alice/posta-keys/alice.json"
   }
   ```

3. Restart the daemon and run `dag-ctl posta status`.

| Setting | Meaning |
| --- | --- |
| `spool_dir` | Where sealed mail and the database live. Default: `<data_dir>/posta/spool`. Never use an existing Posta mailbox. |
| `checkpoint_dir` | Required. Leave it out of backups of the data directory. It is how the daemon notices that older data was restored. |
| `private_identity_file` | Leave it out to run locked: mail is stored, but you cannot open it or sign. |
| `ssh.binary` | Absolute path of the SSH client. Without it, nothing is sent. |
| `ssh.config_file` | Optional absolute path. Nectere reads your SSH configuration and never changes it. |
| `ssh.allow_new_connection` | Default `false`: sending needs a shared connection that you already opened. |
| `drop_hosts` | SSH alias to the file with that host's public identity. |
| `pause_watcher` | Default `false`. When `true`, spooled mail waits until you run a sync. |
| `mcp_delegations` | Lets one named conversation see counts or redacted metadata for named contacts until a set time. |

All paths are absolute. Changes need a daemon restart, except `mcp_delegations`, which is read on every request.

## Add a contact

Get the other operator's public identity file. Then check its fingerprint with them another way, such as in person or on a call you placed. The fingerprint inside the file proves nothing by itself.

```sh
dag-ctl posta contacts pin bob.pub.json --dry-run
dag-ctl posta contacts pin bob.pub.json --fingerprint sha256:... --method "in person" \
  --name "Bob" --approve --route offline_file
```

Trust goes stale after 24 hours. Mail still arrives, but sending and opening wait until you check again and run `dag-ctl posta contacts refresh bob --fingerprint sha256:...`.

## Send

```sh
dag-ctl posta invite bob --work-ref task:7 --action review --summary "Review the parser fix" --dry-run
dag-ctl posta invite bob --work-ref task:7 --action review --summary "Review the parser fix"
dag-ctl posta outbox
dag-ctl posta sync
```

`invite` seals and queues. `sync` sends. There is no automatic sending, so a queued item waits until you sync. An invitation lasts 24 hours by default and 7 days at most.

To carry a file by hand instead, run `dag-ctl posta outbox export <id> --out mail.json`. The recipient runs `dag-ctl posta receive < mail.json`.

| Outbox state | What it means |
| --- | --- |
| `queued` | Not sent yet. |
| `delivery_uncertain` | It may or may not have arrived. The next sync offers the same bytes again, which is safe. An exported file also shows this. |
| `staged_drop` | A drop host has it. The recipient does not yet. |
| `deposited` | The recipient's machine signed for it. This does not mean anyone read or accepted it. |
| `failed_key_blocked` | A key was revoked. It will not be sent. |

## Receive over SSH

Give each contact their own SSH key on your machine and restrict it to one command in `authorized_keys`:

```text
restrict,command="/usr/local/bin/dag-ctl posta receive --data-dir /Users/alice/nectere-data" ssh-ed25519 AAAA... bob
```

To let a contact collect mail that you hold for them, use `dag-ctl posta receive --exchange --peer bob`. Set the peer name in the forced command. Never take it from the request.

If the daemon is stopped, `receive` still checks the sender's key and signature, stores the sealed file and answers `stored_unsigned`. The daemon picks it up when it starts.

## Read and decide

Use **Inbox → Invitations** in the Nectere panel, or:

```sh
dag-ctl inbox invitations list
dag-ctl inbox invitations show <id>
dag-ctl inbox invitations open <id>
dag-ctl inbox invitations decide <id> --decision decline --revision 1 --reply-text "Not this week"
dag-ctl inbox invitations continue <id>
```

`list` and `show` read only the envelope. `open` decrypts it for you. You can read it again for 15 minutes; if you defer it, until it expires. Accepting starts nothing; `continue` is a separate step.

Reproduction, study, recheck, peer card and compute invitations must be accepted through their own workflow. The daemon does not connect those workflows or live calls yet, so `continue` says so and starts nothing.

## Privacy

Message text is never written unencrypted to the database, its write-ahead log, logs or metrics. These stay visible to anyone who can read the spool: sender and recipient IDs, key fingerprints, times, sizes and states. A drop host sees the same envelope details.

Only the operator should open or decide. The daemon refuses worker tokens and signed agent conversations. It cannot tell you apart from a local process that uses the daemon's own token without identifying itself, and local workers can read that token. Do not run workers you do not trust on a machine that holds real invitations.

## Turn parts off

Stop new continuations first: do not run `continue`, and let started work finish or reconcile it in the system that owns it. Then use only the switches you need. Each one is independent and needs a restart.

| Turn off | How | What still works |
| --- | --- | --- |
| Sending | Remove `ssh.binary` | Receiving, reading, deciding, and exporting files |
| Regular scan | Set `pause_watcher` to `true` | Everything else. Run `dag-ctl posta sync --no-send` to scan once. Expiry and crash cleanup also wait for that |
| Workflow adapters | None are connected today | Everything else |
| Agent summaries | Remove entries from `mcp_delegations` (no restart) | Everything else |
| All of Posta | Set `enabled` to `false` | The rest of Nectere. Senders keep their mail queued |

Turning Posta off deletes nothing. Sealed mail, keys, decisions and replay records stay, and turning it back on resumes from them. Invitations that expired meanwhile must be sent again.

Never point the older `posta` commands at this spool, and never copy its data into an older mailbox. The older format cannot hold the key history or the replay records.

To remove a contact's access, delete their line from `authorized_keys` and run `dag-ctl posta contacts update <id> --disable`. If their key may be stolen, use `revoke` instead.

## When something goes wrong

| What you see | What to do |
| --- | --- |
| `key_locked` | Add `private_identity_file` and restart. Stored mail is safe. |
| `trust_refresh_needed` | Check the fingerprint with the contact, then run `contacts refresh`. |
| "need you" after a sync | Open your approved SSH connection to that host, then sync again. |
| A contact changed keys | Get their signed statement, check the new fingerprint with them, then run `contacts rotate <statement.json> --fingerprint sha256:...`. |
| A contact's key may be stolen | Run `contacts revoke <id> --fingerprint sha256:... --reason "..."`. Waiting mail is cancelled at once. Pin a new key only after you check it. |
| `clock_rollback` | Fix the system clock. Cleanup is paused until time passes the last recorded moment. |
| `review_only` | The data is older than its checkpoint, usually after a restore. You can list mail, but not open or decide. See the limits below. |
| A call or job may have started before a crash | Look it up by its operation ID in Comlink, Nexum or Compute. Do not start it again to find out. |

## Known limits

- No command ends `review_only` mode yet. Until one exists, keep the restored copy for reading and ask senders to send again to a fresh spool.
- No command creates your own key change statement yet; the Posta Go library can. After you change your key, mail sealed to the old one cannot be opened, so finish waiting mail first.
- Real SSH delivery is tested with a temporary local SSH server, not between two real machines.
- Accepting and continuing typed invitations is not connected to the daemon.

## Rehearse it

```sh
go test -race -count=1 -run '^TestPilot' ./internal/posta
```

This runs an offline period, refusals from both sides, a changed key, a failed check, a provider restart, turning each part off, and a revoked key. It then searches every file, log, metric and report for message text. It uses temporary directories and opens no network connection. It needs a Posta version with managed keys; until that version is published, use a Go workspace that joins both checkouts.
