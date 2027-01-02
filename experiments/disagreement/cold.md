# Advisory review coverage

Run `sh experiments/disagreement/cold.sh` from the Nectere root with the sibling Cogitamus checkout at eb76eff. The temporary module and test overlays leave the release pins intact.

On 300 seeded synthetic DAGs per size, each task has zero through six distinct earlier inputs, limited by available predecessors. Branch order is shuffled. Current signed ReviewFocus starts with empty memory. The comparison uses three slots, checking that filling unused slots leaves baseline coverage unchanged. A separate string-set verifier scores the selected tasks and every possible triple.

| Tasks | Improved | Current inputs | Candidate inputs | Mean comparison time |
|---|---:|---:|---:|---:|
| 8 | 2 | 1772 | 1774 | 0.33 µs |
| 16 | 61 | 3209 | 3272 | 2.17 µs |
| 24 | 72 | 4015 | 4097 | 8.13 µs |

All 900 candidate triples matched the exhaustive optimum. The solver optimizes this exact objective by construction. Timings exclude input preparation, inference and verification. The 147 additional distinct inputs measure coverage only. Preserve the original review on ties. Before changing recommendations, measure whether alternatives discover independently confirmed rework on real plans. Keep model tapering and worker authority separate.
