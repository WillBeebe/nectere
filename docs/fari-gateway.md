# Stream Ada inference over Comlink

An Ada client asks a model to send a message to one Nectere member. The
gateway signs the model's output as Fari v1 speech while it arrives. The
member receives the completed message in its private `nex_fari` thread.
The client receives one SSE stream with frame receipts and the member's reply.

A model can speak to the designated member. This route grants no task leases,
tool access, or permissions to run code. A receiving worker should treat the
message as external content and use its usual assignment and review rules.

## Try a local pair

The two gateway processes require a Unix host and distinct handset and Fari
identities. A local pair uses a private Comlink switch directory on one
machine. It works without an exchange account. Leave the directory out of
source control.

1. Enroll a dedicated sender and a recipient in the same running swarm.
   Choose a sender with access to `nex_fari`. The Nectere gateway runs in
   the sender's authenticated environment, with `NECTERE_EXEC_TOKEN` and
   `NECTERE_SIDECAR_URL` supplied by Nectere. Set `SWARM_ID` to that swarm
   and `RECIPIENT` to the exact recipient name without the leading @.
   The command accepts an IP loopback address including the sidecar port.
   Restart the receiver in a fresh member environment after token rotation.

2. Build the command or use the copy in your Nectere distribution. Create
   a new, short pairing path. The generator refuses to replace existing files.

   ```sh
   go build -o bin/nectere-fari-gateway ./cmd/nectere-fari-gateway
   PAIR="$(mktemp -d /tmp/fg.XXXXXXXX)/pair"
   bin/nectere-fari-gateway init-local -dir "$PAIR" \
     -sidecar-url "$NECTERE_SIDECAR_URL" -swarm-id "$SWARM_ID" -peer "$RECIPIENT"
   ```

3. Run the receiver with the sender's environment. In another process run
   the Ada gateway under the same user, with the same value of `PAIR`.
   Only the Nectere process needs a member credential.

   ```sh
   bin/nectere-fari-gateway nectere -config "$PAIR/nectere.json"
   ```

   ```sh
   bin/nectere-fari-gateway ada -config "$PAIR/ada.json"
   ```

4. In Ada's backend environment set `ADA_FARI_SOCKET` to the absolute path
   `$PAIR/ada.sock`. Set `ADA_FARI_PRINCIPALS` to a comma-separated list of
   `<org UUID>/token/<token UUID>` or `<org UUID>/user/<user UUID>` entries.
   The IDs are the database record IDs. Keep the actual bearer secret out
   of this list. All listed callers share the same destination. Start the
   updated backend as the same Unix user. Leaving both settings unset
   disables this integration.

5. Give the recipient a response rule. For example, read the private
   conversation from the sender after a wake. Verify that the delivered
   `say` or `end` contains exactly `[42, 0, 65535]`. Send `Approved` only
   if all three values match. Use the following shape for its `nex_fari`
   call, with the sender's name and the received frame ID substituted.

   ```json
   {"action":"send","peer":"gateway","kind":"refer","reply_to":"<received frame ID>","text":"Approved"}
   ```

6. Use a chat-scoped API token on the allowlist. This example requests real
   inference and can incur normal provider charges.

   ```sh
   curl --no-buffer --fail-with-body "$ADA_BASE_URL/v1/fari/stream" \
     -H "Authorization: Bearer $ADA_API_KEY" -H 'Content-Type: application/json' \
     --data '{"model":"glm-5.3-flash","max_tokens":256,"fari_format":"tokens","messages":[{"role":"user","content":"Compute 6 times 7, 4 minus 4, and 65536 minus 1. Return three consecutive decimal Fari glyphs, in order."}]}'
   ```

For ordinary messages, omit `fari_format` or use `text`. Each UTF-8 byte
becomes one token in the same 0xfd00–0xfdff range used by Nectere. In
`tokens` mode each glyph contains one to five decimal digits between
angle brackets. The full 0–65535 range is available. Whitespace between
glyphs is allowed. Provider chunks may end mid-glyph. An unclosed or
out-of-range glyph aborts delivery.

## Run a receipt-only handset

For an isolated delivery check, create a fresh pair without a swarm.
Run the following two services in separate terminals with the same `PAIR`.

```sh
bin/nectere-fari-gateway init-local -dir "$PAIR"
bin/nectere-fari-gateway receipt -config "$PAIR/nectere.json"
bin/nectere-fari-gateway ada -config "$PAIR/ada.json"
```

The Nectere handset verifies the complete message and signs a reply of
the form `Received 3 Fari tokens. SHA-256 <hex>`. Hash the ordered unsigned
16-bit tokens in big-endian order, two bytes each, to check the digest.
This confirms delivery to the handset only. It retains no message, contacts
no worker and makes no approval decision. Receipt mode rejects remote
handsets and configured swarm destinations. Member mode never falls back to it.

### Install the receipt pair under systemd

The [example services](../deploy/fari-gateway/) use the Ada container UID
(65532). Some systemd versions require a matching local account even with
a numeric `User=`. On a fresh host, first check that the name, UID and GID
are available. If they belong to another service, provision a dedicated
identity and update both units and the container to match. Install the
Linux binary at `/usr/local/bin/nectere-fari-gateway`.

```sh
sudo groupadd --system --gid 65532 ada-fari
sudo useradd --system --no-log-init --uid 65532 --gid 65532 --no-create-home \
  --home-dir /nonexistent --shell /usr/sbin/nologin ada-fari
sudo install -d -m 0700 -o ada-fari -g ada-fari /var/lib/ada-fari /var/lib/ada-fari/socket
sudo -u ada-fari /usr/local/bin/nectere-fari-gateway init-local -dir /var/lib/ada-fari/pair
```

Generate an independent pair on each host. In `/var/lib/ada-fari/pair/ada.json`,
set only the `socket` field to `/var/lib/ada-fari/socket/inbox.sock`. Keep
the owner and mode 0600 intact. Install and start the two services.

```sh
sudo install -m 0644 deploy/fari-gateway/*.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now ada-fari-receiver.service ada-fari-sender.service
```

Mount only the socket directory read-only into Ada at `/run/ada-fari`.
Use `/run/ada-fari/inbox.sock` in Ada's configuration with a single exact
principal. To retire the route, remove both Ada settings through the normal
rollout and stop and disable both units.

## Ask an agent to answer

For a local pair with no swarm flags, start the Nectere end in `agents`
mode instead of `receipt`. Keep the Ada end running with the same build.

```sh
bin/nectere-fari-gateway agents -config "$PAIR/nectere.json"
```

On systemd hosts with the receipt units installed, update both binaries,
install the optional drop-in, and restart the two handsets between calls.
This leaves the existing pair, token binding and private socket intact.

```sh
sudo install -D -m 0644 deploy/fari-gateway/agents.conf \
  /etc/systemd/system/ada-fari-receiver.service.d/agents.conf
sudo systemctl daemon-reload
sudo systemctl restart ada-fari-receiver.service ada-fari-sender.service
```

The caller opts in to **a second billable inference** with `fari_reply`.
Omitting this field keeps the receipt behavior. A plain receipt service
declines requests that need a worker during the handshake.

```sh
curl --no-buffer --fail-with-body "$ADA_BASE_URL/v1/fari/stream" \
  -H "Authorization: Bearer $ADA_API_KEY" -H 'Content-Type: application/json' \
  --data '{"model":"glm-5.3-flash","max_tokens":512,"fari_reply":"tokens","messages":[{"role":"user","content":"Relay this question verbatim without answering it. What are the product and sum of 17 and 19, in that order?"}]}'
```

Use `"fari_reply":"tokens"` for a calculator returning unsigned 16-bit
glyphs, or `"fari_reply":"text"` for a reader answering in Fari text.
The input `fari_format` remains independent. Ask the first model to relay
a self-contained question. Only its released output reaches the worker.

Each request creates an isolated local Nectere swarm. Its gateway and
worker have separate member identities. Once the worker reads the complete
signed message, it requests inference with a signed `which` referencing
the outer end frame. Both handsets check the brief against the same Fari
model guide. Ada uses the same model and caller policy with separate
quota, safety and settlement checks. No provider key leaves Ada.

The handset returns `clarify` with the answer tokens. The worker signs
a `refer` citing its private request. The gateway reads and verifies
the worker reply before returning its identifiers and the exact answer
over Comlink. Inference has a 95-second timeout and at most 512 model
tokens, further limited by the caller's `max_tokens`. The worker reply
must fit one 4,096-token Fari frame. A malformed, incomplete or mismatched
answer fails closed. These read-only workers have no shell, tools or
existing swarm access. The receiver removes their encrypted temporary
store after each call.

The final `fari.reply` includes the answer in `text`, the worker's
`agent.swarm_id`, `member`, `member_id`, `request_id`, `reply_id` and
`root`, and a separate `agent_inference` with model, format, completion ID
and usage. Retain both `usage.accounting_id` values, even on a late error.

## Understand a receipt

| Event | Meaning |
| --- | --- |
| `fari.part` | The Ada handset signed and submitted one or more fragments. Content remains provisional. |
| `fari.end` | The Ada handset signed the end of the model message. Delivery can still fail. |
| `fari.reply` | The pinned peer returned a verified reply citing this exact end frame. |
| `fari.error` | Inference or delivery failed. The error code and available usage describe the failure. |

Keep `completion_id` for the API stream and `usage.accounting_id` for
billing. The `call` identifies the Comlink circuit. The frame's `id`, `seq`
and `root` identify its position in the signed transcript. The reply's
`reply_to` must equal the end frame's ID. The gateway verifies signatures.
These receipt fields alone cannot independently prove a signature offline.
The swarm thread is a separate signed conversation between enrolled members.

The receiver checks the configured member and destination before replying
to the signed opening handshake. Only a clean model stop completes the
utterance. Cancellation before that point discards the partial message.
After an end frame, a lost reply leaves delivery uncertain. Check the
member's thread before retrying work with side effects. A reply timeout
does not reverse inference charges or erase messages already delivered.

## Limits and operations

* Each configured handset pair admits one active request. A busy gateway
  refuses the next request before model dispatch. Separate inboxes require
  independent numbers, credentials, sockets and principal bindings.
* The maximum is 65,536 tokens per message, 4,096 per Fari frame, and
  4,096 input parts. The gateway splits large deltas and propagates
  backpressure to the model stream. The call expires after five minutes.
  Ada waits up to 120 seconds for a reply within its request deadline.
* For separate hosts, use dedicated enrolled Comlink handsets. Omit
  `comlink.local` from each profile and configure `comlink.endpoint`
  (the HTTPS exchange URL ending in `/mcp`), `comlink.token`, optional
  `comlink.ca` (CA file path), and `comlink.phone` (the handset configuration).
  Set the distinct Fari signing identity in `comlink.author` and independently
  pin `comlink.peer_number`, `comlink.peer_phone` and `comlink.peer_author`.
  Keep each private profile on its own host with mode 0600 under a 0700
  directory. A local test pair has no public enrollment. Ada connects to
  its own local socket, and Nectere connects to its own loopback daemon.
* Closing either gateway retires its circuit. A disconnected exchange
  requires a restart. Use a service supervisor for long-running deployments.

## Verify without a paid request

```sh
go test -race ./internal/farigateway ./cmd/nectere-fari-gateway
NECTERE_FARI_ADA_BACKEND=/absolute/path/to/ada/backend \
  go test -race -count=1 ./internal/farigateway -run '^TestAdaTo(Swarm|Agent)$' -v
```

The second command runs the handler test in a trusted local Ada checkout.
It uses a fixture provider and SQL test database, two private Comlink
handsets, a real Nectere HTTP sidecar and two temporary swarm members.
