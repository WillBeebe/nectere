# Can a swarm recognize trouble before the first review?

**This pilot found no reliable forecasting advantage.** Predictions were made after the first completed generation-one report, using 15 numeric features available at that moment. The two targets were dissent on the first recorded witness review and a wait longer than 60 seconds for that review. Both analyses require an observed review. They exclude never-reviewed work and cannot estimate a general stall rate.

## Snapshot and split

The local read-only [extractor](extract.py) queried board events from 48 Nectere databases under the Codex and Claude plugin data directories. These are historical runs, which may include synthetic or repeated work. They are not a representative production sample. We did not consult the terminal task objects, board text, task descriptions, prompts, artifacts or model identities. Local identifiers link events while extracting. The exported numeric rows and learned parameters remain private. Metadata can still reveal work patterns.

- 217 first-generation reports were linked to a claim. 204 qualified as completed with a known size and consistent timing. 200 had a usable first review across 36 swarms.
- Order the swarms by start time. Hold out the last 12 in full. Remove any earlier training outcome arriving at or after the first test swarm started. This removed three examples, leaving 142 training reports across 23 swarms and 55 test reports across 12.
- Dissent rose from 2/142 to 9/55, with all nine later dissents in four swarms. Slow reviews rose from 42/142 to 32/55. A change in workload or host could explain the shift. Different swarms can share projects and fixtures.

Features include elapsed and queue times, report length, declared work, worker and verifier spawn counts, outstanding claims and reports, earlier reviews and objections, retries, interventions and activity. Board counts approximate live state. The snapshot uses the first review per task as its outcome. Other reviews are valid history for subsequent tasks. Attribution assumes intact ordered board data. This is a local metadata analysis, with no independent proof replay.

## Scores on the 55 later cases

Lower Brier score is better. It measures the mean squared error of forecast probabilities. AUC measures ranking, with 0.5 representing a tie. The [full scores](results.json) include paired differences and descriptive intervals from 4,000 resamples of entire test swarms. Each gain triple lists mean baseline loss minus model loss, then the 2.5th and 97.5th percentiles. Only 12 test groups were available.

| Forecast | Dissent Brier | Dissent AUC | Slow Brier | Slow AUC |
|---|---:|---:|---:|---:|
| Earlier event rate | 0.1592 | 0.500 | 0.3251 | 0.500 |
| Regularized logistic | 0.1595 | 0.411 | 0.4385 | 0.620 |
| Five small networks averaged | 0.1586 | 0.184 | 0.4564 | 0.609 |
| Five neighbors in input space | 0.1636 | 0.500 | 0.3447 | 0.590 |
| Five neighbors in learned space | 0.1636 | 0.500 | 0.4567 | 0.595 |
| Networks with shuffled training labels | 0.1582 | 0.544 | 0.3056 | 0.694 |

Each [network](train.py) has 15 inputs, eight shared tanh units and two logistic outputs, for 146 parameters. The five runs use fixed seeds. Counts and times use log(1+x), with centering and scaling fitted on training examples only. Retrieval takes one nearest training example per swarm and averages the closest five distinct swarms, either in standardized input space or in the 40 concatenated hidden activations. The negative control shuffles paired labels within the training sample.

A tiny gain over logistic regression on dissent disappeared against the shuffled control. The slow-review network lost to the earlier event rate by 0.131 Brier points. Shuffled training labels also beat it. This is a reason to collect better evidence and avoid using the model for routing. A future study should collect genuinely pre-work features, distinguish no review from a slow review, reserve new project families, and compare predictions prospectively in shadow.

## Reproduce privately

From this directory, supply only approved local Nectere `swarms/` directories. SQLite opens in read-only mode with a separate read transaction for each database. Live stores change, so a new extraction can differ from this pilot. Keep the snapshot and weights outside the repository.

```sh
umask 077
study=$(mktemp -d)
python3 -B extract.py --out "$study/snapshot.json" \
  "$HOME/.codex/plugin_data/codex-nectere/swarms" \
  "$HOME/.claude/plugin_data/claude-nectere/swarms" \
  "$HOME/.claude/plugins/data/claude-nectere-nectere-local/swarms"
uv run --offline --python 3.12 --with numpy==2.5.5 python -B train.py \
  "$study/snapshot.json" --out "$study/forecast"
```

The model archive includes normalizers, feature order, seeds and weights. A SHA-256 of the numeric snapshot accompanies the private results. The repository includes only aggregate scores. Unit tests use synthetic data exclusively.
