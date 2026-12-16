# One local cooperation turn

This worker uses a Nectere run ledger for one bounded, private decision. It reads one JSON object from standard input. Supply the exact installed Ollama tag in `model`, the reading in `prompt`, an existing `cooperate/v1` purpose in `goal` and a JSON response schema in `schema`. No field for supplying an answer exists. Start the worker on the machine running Ollama.

```sh
go test -race ./cmd/nectere-local-turn
go build -o bin/nectere-local-turn ./cmd/nectere-local-turn
bin/nectere-local-turn --port 11434 < private-request.json > private-result.json
```

The worker calls only the loopback Ollama chat endpoint. It requests a single non-streaming structured result and checks the returned tag, completion state and size. It rejects redirects, tool calls and incomplete output. It has no authority to sign a home decision. The caller is responsible for choosing a trusted local model, protecting both files, verifying the handoff and applying its own decision schema and eligibility checks before any admission.

The task nonce is `answer`. The signed acceptance hash is `nex.Hash("local-turn/v1 " + model + " " + hexSHA256(prompt))`. The output contains a run ID and a completed node including the original output and a self-contained Nectere handoff. The ledger and temporary signing identities are local to this invocation. A consumer can check that the recorded route and prompt match the signed values. This checks the worker's assertion. It cannot attest the actual model weights or the quality of the response.
