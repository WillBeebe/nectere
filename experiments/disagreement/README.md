# When should the dependency readers look ahead?

Nectere 24f06ead · Offline paired experiment · 2 January 2027

**Use possible additional coverage as the trigger for this panel.** Nectere's three frozen graph readers share an encoder. They rank branches by neighbor count and how many neighbors are already known. They cannot see which branches cover the same names. The supplemental check uses those identities locally. It requires no new provider call.

## Validation on fresh synthetic graphs

| First choice rule | Extra searches | Optimal after three visits | New dependencies |
|---|---:|---:|---:|
| First reader | 0 | 14,325 / 15,000 | 146,206 |
| Current panel | 0 | 14,325 / 15,000 | 146,206 |
| Search only on a split | 0 | 14,325 / 15,000 | 146,206 |
| Search when a rival pair could win | 4,100 | 14,598 / 15,000 | 146,497 |
| Always search | 15,000 | 14,598 / 15,000 | 146,497 |
| Exhaustive verifier | — | 15,000 / 15,000 | 146,901 |

The two-step search gained coverage on 278 graphs, lost on two, and tied on 14,720. The optimal share rose from 95.50% to 97.32%. Total coverage improved 0.20%. The extra search considers two visits and can still make a bad choice for the third. The bounded version matched always searching on every graph. It skipped 72.7% of full searches, but its screening check also costs work. No latency saving was measured.

## Why the vote missed the opportunity

We enumerated all 784 ordered pairs of the 28 valid (degree, known) inputs. Readers one and three ranked all pairs alike. Reader two differed only on (3,2) versus (4,3), in both orders. Both yield one fresh dependency. Reader three therefore reproduces the first reader's ranking in this model version.

In 5,000 additional forced-split cases, four branches had each input, drawing one fresh neighbor each from six names. Choosing either side first and then using the normal panel gave optimal coverage in every case. These are constructed ties, excluded from the rate estimates. They do not establish that dissent is harmless in other panels.

## Protocol and controls

Use eight branches with one to six unique neighbors each and a random initial known set of zero to min(14, floor(pool size / 2)) names. Draw 5,000 graphs per pool of 10, 20 and 48 names. This avoids truncation by the 32-name memory. An initial trial allowing larger memories tripped the verification check and was discarded. The pilot used seed 20270102 plus pool size. After the pilot, freeze the trigger and repeat at 20270103 plus pool size. These are deterministic synthetic workloads, not live completion rates.

Only the first decision varies. The last two visits use the same adaptive majority procedure with fresh inputs in each arm. The test uses rankBranches and the Fari quorum rule, with signed voteBranch parity checks on the first ten graphs per group. The verifier independently enumerates all 56 triples using string sets and checks the traversal memory. Neither its optimum nor hidden rework labels are passed to the selectors.

Compute the best union of fresh names attainable by pairing the panel pick with any other branch. Sum the two largest individual fresh counts excluding that pick. If that upper bound is no larger than the incumbent union, stop. Otherwise evaluate candidate pairs and change the first pick only on strict improvement. A separate counterfactual arm checks that skipping never changes final coverage. For example, two branches with four new names each may cover exactly the same four. Two smaller branches can win if their combined coverage is greater.

The pilot gained coverage in 271 cases and lost one. The original broad overlap screen flagged 11,545 graphs. The pilot replay file uses the refined screen. Validation JSON includes the forced group under 0_split and the ordinary graphs under agree. The all key combines both. The outcome measures unique dependencies found, not task quality, monetary savings or correctness of code. A live shadow trial should measure verified rework discovered per visit and elapsed time before adoption.

## Reproduction from the Nectere root

```sh
DISAGREEMENT_REPORT=/tmp/validation.json go test -mod=readonly -count=1 -v ./internal/cogitamus -run '^TestReader(DisagreementStudy|RankAudit)$'
DISAGREEMENT_PILOT=1 DISAGREEMENT_REPORT=/tmp/pilot.json go test -mod=readonly -count=1 ./internal/cogitamus -run '^TestReaderDisagreementStudy$'
```
