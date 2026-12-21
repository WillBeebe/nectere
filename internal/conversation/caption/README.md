# Answered Comlink caption check

Run `go test -race -count=1 ./internal/conversation/caption` from the Nectere checkout. The adapter uses the public Fari RC1 wire module. To compare the compiler output and upstream runtime sources with [the reviewed pins](pins.sha256), run `make check-fari5-source FARI_WIRE=/path/to/fari/wire`.

Two local endpoints dial, answer and derive their own circuit keys. The answering host grants the reader one 20 ms mono PCM16 block and a local caption for that interval. It sends the negotiated track identity to the speaker in memory. The signed frame passes through Comlink envelope verification and the room receiver before the host measures its mean absolute amplitude. Frame zero becomes speech observation one. Only the measurement and its scoped reference enter the Fari window.

The circuit transports encrypted packets in order. The tests permute the arrival of the verified block, the draft and its correction. They also check replay, loss, short frames, cancellation and a producer restart with a fresh track and epoch on the same call. Missing audio creates a gap. A draft without a correction yields an abstention. The adapter has no recording sink or graph access. The final reply alone grants no authority to edit a task.
