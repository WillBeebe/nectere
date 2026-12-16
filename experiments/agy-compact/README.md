# Measuring native Antigravity checkpoint costs

This pilot compares four ways to solve the same interval-merging task. Each assignment starts in a fresh, sandboxed Antigravity CLI conversation. A deterministic local verifier checks the submitted Python function. One failed implementation gets one corrective turn in its original conversation. A second failure counts as a rejection.

| Arm | Plan | Checkpoint | Implementation and repair |
|---|---|---|---|
| steady | Medium | None | Medium |
| taper | Medium | None | Low |
| compact | Medium | Native `/compact` | Medium |
| both | Medium | Native `/compact` | Low |

This tests a forced reduction in reasoning effort on one model family. A separate turn isolates the cost of `/compact`. The script requires a native slash expansion log and positive usage for that turn. It does not measure autonomous Jev decisions, change any daemon policy or compact saved conversations. A slash expansion alone cannot establish the size of the retained prefix.

## Running the experiment

From the repository root, create a private results directory outside the checkout. The following live command consumes Antigravity quota. The same command resumes a partial run. Use a separate ledger for each run and model family.

```sh
study=$(mktemp -d)
python3 -B experiments/agy-compact/trial.py run "$study/sonnet.jsonl"
python3 -B experiments/agy-compact/trial.py report "$study/sonnet.jsonl"
```

Use `--family gemini-4-carbon` to run a separate Carbon study. Only use `--pilot` to resume or report the original two-arm Sonnet pilot. The report command and unit tests are offline.

```sh
python3 -B -m unittest discover -s experiments/agy-compact
```

The runner tests a short prompt and a longer prompt with synthetic examples. It reverses the seeded order for the second block. Each assignment permits at most six recorded turns including errors. It stops on a CLI error, insufficient quota, or before the next turn once reported usage reaches 450,000 tokens. The thresholds of 2% weekly and 5% five-hour remaining are preflight checks. They cannot predict the cost of the next turn. The runner uses the current account settings and never changes billing or signs into another account.

## Reading the results

For each arm, add the final cumulative CLI totals of every assigned conversation, including rejected tasks, repairs, summaries and any metered errors. Divide by the number of tasks that ultimately passed. A repaired task counts as one acceptance. The per-turn table shows differences between successive snapshots. Never sum the cumulative snapshots.

The primary figure uses the CLI's `total_tokens`. A separate measure adds `cache_read_tokens` for CLI versions that report cache reads outside the total, as observed on 1.5.31. Thinking is shown separately and never added again. These measures describe token volume. Neither is a dollar bill. The verifier uses no model tokens.

Savings equal 100 × (1 − treatment tokens per acceptance / steady tokens per acceptance). The report withholds the comparison until both arms have finished the same blocks with at least one acceptance each. Treat a resumed run marked `interrupted` as descriptive because cache state can change during a long interruption. A fresh matched run is preferable. The pilot is too small to infer production throughput or quality.

The verifier accepts a limited subset of Python, checks edge cases and input preservation, and limits execution time. It can reject solutions outside that subset. Review individual failures before generalizing the result.

## Ada replication

The Ada replication repeats the work in fresh Ada conversations. It makes a separate, metered summary request through Chat Completions and passes just the summary to the next turn. The Antigravity pilot stays separate because Ada does not expose its native `/compact` command.

Run from the repository root with an authorized `ADA_API_KEY`. Only `--live` makes metered requests. Keep the results directory private and outside source control. The runner saves synthetic answers for offline scoring and resumption. It drops provider reasoning, credentials and account identifiers.

```sh
study=$(mktemp -d)
python3 -B experiments/agy-compact/ada_trial.py "$study" --live
python3 -B experiments/agy-compact/ada_trial.py "$study"
```

Each family runs all four arms on four variants of the same problem. The original short and long cases require one implementation after planning. The revision variants require an initial draft and a subsequent change to support iterables and touching intervals. Every final submission can receive one corrective turn after a failed check. A planned revision is separate from a repair. The order rotates by block and reverses across families.

Sonnet requests medium effort at the start and low effort after the plan in the taper arms. The GLM analog switches from GLM 5.3 to GLM 5.3 Flash at low effort. The runner checks the returned model ID. The backend does not independently attest the effective reasoning level. At most two assignments run concurrently. A full run requests 96 turns before repairs, with up to 32 repair requests. The code requests 2,048 completion tokens per call. Actual service limits and billing depend on the account.

Ada reports usage per request. The runner sums prompt and completion tokens once per request, checks against the reported total when present, and treats cache and reasoning counts as details. Aggregate receipts with retries are reconciled with the per-attempt counts. A failed or unmetered request stops that series. No automatic fallback or silent model substitution is allowed. Do not pool interrupted data with a complete run. Use the same directory after an interruption only when prior receipts are complete. Replaying a completed run rechecks the answers and request hashes without making calls.

The primary report in `report.json` uses the unchanged strict checker. Its syntax and formatting requirements can reject functionally correct code. For the December 16 replication we separately audited the final submissions for behavior, retaining all original tokens, including failed attempts. That audit is a sensitivity check, not a new trial.
