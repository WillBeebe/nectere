# Can a frozen operator follow a new relation?

This synthetic challenge was written independently of the learner. Freeze weights and thresholds before running it. Keep the seed, domain, variant, case ordinal and expected result outside the model. The only inputs are the unordered table of unsigned 16-bit triples, one starting key and an ordered list of requested relation IDs. Each lookup must match both relation and key. Stop on the first missing edge and return `None`. Zero and 65,535 are valid IDs.

[challenge.py](challenge.py) generates 5,120 cases. There are 64 independent graphs for each combination of two domains and four path lengths (1, 2, 3 and 5). Each graph has ten paired questions. Every table has 64 rows. The project graphs have eight directed dependency rings over eight packages. People have eight kinds of paired relationships, each a perfect matching. A package can revisit a previous package, and a person can be their partner's partner. The operation stops after exactly the requested hops. The generator assigns opaque numbers to the roles and objects. No names reach the operator.

## Paired comparisons

Each contiguous batch of 64 has the same `(domain, kind)`, where kind starts with the depth, e.g. `h3_relation`. Pair the same zero-based ordinal within all ten batches for a given domain and depth.

| Variant | Intervention | Required behavior |
|---|---|---|
| base | Original graph and query | Return the reached object |
| shuffled | Shuffle the table | Same answer |
| renamed | Replace all symbols with disjoint fresh IDs | Return the renamed answer |
| alias | Give relations and objects the same numeric vocabulary. The first relation ID equals the starting key, either 0 or 65,535 | Preserve the answer under the object mapping |
| key | Flip one bit of the starting key | Different reachable answer |
| relation | Flip one bit of one requested relation | Different reachable answer |
| edit | Flip one bit of an intermediate or terminal target | Different reachable answer |
| reverse | Reverse a multi-hop request | Different reachable answer |
| unknown | For single hops only, replace reverse with an absent relation | Abstain |
| missing_start | Flip one bit of the first required row's key to an outsider | Abstain immediately |
| missing_end | Flip one bit of the final required row's relation to an outsider | Abstain only at the final step |

The generator selects paths for which the relevant counterfactuals change the correct answer. These are deliberate stress cases. The proportions do not estimate typical production frequencies. There are 3,968 reachable and 1,152 missing queries. Report exact answers and correct abstention separately, paired correctness under each intervention and the number of complete ten-question families solved. Count families as the independent units. A constant abstainer gets zero complete families. The dictionary oracle is the exact control. If an external loop invokes the model once per hop, a pass supports transfer of the lookup operation. The loop itself supplies composition.

## Run and audit

From this folder run `python3 -B -m unittest -v test_challenge.py`. Only the Python standard library is required. The [tests](test_challenge.py) independently scan rows for each hop, check the position of every miss, check paired one-bit changes and renamings, and verify the deterministic corpus fingerprint. All three tests passed on Python 3.15.2.

The seed is `0xE27B062D`. The SHA-256 digest is `10b2501305931b24973e1a7e2d1a3c8c5fc15be1885a5dd213f623c27e36e8fb` over the stream of compact sorted-key JSON records, including expected answers, with a newline after each. This checksum detects fixture drift. No test labels need to enter a model input.
