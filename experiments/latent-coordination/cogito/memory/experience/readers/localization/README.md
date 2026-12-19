# Did a selected check point to an edited line?

In an exploratory replay the old and new readers selected a check on an edited line in **32 and 33 of 50 cases** respectively. Both did so in 30, only the old reader in two, only the new in three and neither in 15. The six-site pairs had identical advice.

| Distinct seeded lines reached | Old | New |
|---|---:|---:|
| Available in the candidate list | 54/99 | 64/99 |
| Selected by the reader | 36/99 | 40/99 |

For comparison, selecting sites uniformly from each reader's eligible pool would reach an expected **28.46 and 28.38 distinct lines** respectively. This calculation exhausts every combination at the actual number of hints per case. It estimates line proximity only. There were no worker assignments with random advice.

[Full counts by graph width](report.json) · [Frozen cases](../../adaptive/cases.json) · [Mutation manifest](../../adaptive/fixtures/manifest.json)

The candidate list sets an upper bound for this line metric. In six cases even the full list lacks a check beginning on either changed line. The selection step misses another 11 cases with a candidate on a changed line. This suggests testing candidate generation alongside ranking on fresh tasks.

The diagnostic computes advice from damaged code and the brief. After selection, it reproduces each mutation separately, formats the result and finds the first line differing from the doubly damaged snippet. This accounts for the extra lines in case 11. The two edits in case 40 share one line. Repeated hits on the same line count once per case. A hint's starting line can coincide with an unrelated expression or miss a relevant multiline check. Workers can also use other clues. These counts measure proximity only. They cannot show who understood a defect or why a patch passed.

Run offline from the readers directory. Keep reference code and mutation data out of worker inputs. The second command checks the advice digests and exposure flags of all 100 assignments. Omit `rows.json` for replay without trial evidence.

```sh
go test -count=1 ./localization
go run ./localization rows.json | diff -u localization/report.json -
```
