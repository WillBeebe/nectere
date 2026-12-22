# Local Memoria calls

A trusted Nectere host starts a local reader with private stdin and stdout
pipes. The parent calls `link.Dial` while the child calls `link.Answer`.
Both sides keep their own private keys in memory. They exchange fresh
public Comlink credentials, public Fari author keys and the socket
directory over the pipes. The parent sends one readiness byte after
installing its Fari handler. The child waits for that byte after installing
its own handler. The caller can then close the pipes.

Comlink uses a private temporary Unix socket directory with one allowed
peer per phone and `Only: true`. The parent owns the directory. Defer
`Close` on both ends. The pipes establish which ephemeral identities to
trust, so the host must authenticate the executable and decide the scope
before launching the reader.

The reader sends the grant first. Both sides alternate `Send` and
`Receive`. Fari v1 signs the opening `say`, subsequent `which` requests
and corresponding `clarify` replies. Each turn cites the immediately
preceding signed frame. The stream pins the Comlink call, ordered authors
and the digest of `nectere/memoria/recall/v1`. Both binaries must implement
the same version of the Memoria vocabulary.

A logical message contains 1–1,048,576 uint16 tokens. The first framing
token marks a final fragment (1), a full fragment with more to come (2)
or a request for the next fragment (3). Each signed frame carries up to
4,095 payload tokens. Senders wait for a signed continuation request
after every nonfinal fragment. A receiver returns the complete message
only after the final fragment arrives. The application checks its own
message types, grants and explicit completion before accepting a session.
An EOF alone carries no application acknowledgement.

Run `go test -race ./cogitamus/memread/link` from the Nectere root
on a host with Unix socket support. The tests close both bootstrap pipes
before sending any application data.
