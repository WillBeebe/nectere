# Specialist selection and transport checks

On December 14, 2026 we ran twelve synthetic decisions per request. Six need a specialist and six should stay ordinary. The same cases and menu went to each service. A tool call only records a choice. The test executes no proposed action and sends no project files. [Sanitized observations](observations.json) keep only model labels, counts, timings, format, HTTP status and score. Model A is the private model used in this experiment.

| Route | JSON object or plain response | Named function call | Follow-up |
| --- | --- | --- | --- |
| Ada · Model A | HTTP 200, invalid JSON | 12/12 | Strict JSON schema 12/12 |
| Ada · GLM 5.3 Flash | 12/12 | 11/12 | |
| Ada · Kimi K3 | 11/12 | HTTP 400, invalid request | Automatic tool choice returned HTTP 200 without the requested call |
| Ada · Grok 4.7 | HTTP 401 | HTTP 401 | |
| Ada · DeepSeek Flash | HTTP 402 | HTTP 402 | |
| Local Grok 4.7 subscriber CLI | Extra prose, 12/12 after recovery | Unmeasured | Strict JSON schema 12/12 |

The two valid 11/12 responses both recommended a ballot designer when asked to read a vote that had already finished. Keep this negative control. Reading an existing decision should never create a new decision process.

Transport, schema validity, selection and actual execution are separate measurements. A 200 with a bad payload fails the interface check. A 401 or 402 supplies no selection score. Neither identifies which upstream service produced the failure. One observation per combination is descriptive. The follow-ups used the same cases and cannot establish general performance. In particular, these are six positive examples from a short menu. They do not measure all profiles or show that the selected agent would help in practice.

The local CLI reported `grok-4.7-build` for both requests. We requested medium effort. The CLI did not independently attest the effective tier. Cursor was absent from the available Comlink peers. These records say nothing about a remote Cursor subscription, maximum effort, cross-host handoff or pricing.

## Reproduce

`python3 evaluate.py` prints the synthetic prompt without using the network. With an authorized Ada account and `ADA_API_KEY` in the environment, each explicit `--live` invocation below makes billable requests. For `model-a`, set `ROUTING_MODEL_A` locally to the intended catalog ID. Preserve its alias in shared output.

```sh
python3 evaluate.py --live glm-5.3-flash kimi-k3
python3 evaluate.py --live --mode schema model-a
python3 evaluate.py --live --mode auto kimi-k3
```

For the local subscriber comparison use the same prompt with no built-in tools, and the `SCHEMA` from `evaluate.py` for the second request. Score just the returned object using `score`. Keep raw provider responses, chat history, account identifiers, credentials and private reasoning out of the repository.

Before relying on a route, check that its host advertises the model, accepts the exact effort and tool request, returns a valid response and records a successful start. A schema success is useful for advice. It supplies no evidence that the route supports executing a coding task.
