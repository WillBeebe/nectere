# Additional test with a hard total limit

We added this check after seeing that the first learned player played more turns than the original uniform player. For each panel, split the original 430,847,247 node visits equally across 256 games and discard the indivisible remainder. Never move credit between games. Use exactly the same frozen model and decision rule in both panels. No budget depends on the baseline's game length or outcome for that opening.

Issue up to 32,768 nodes a turn. Once fewer than ten normal credits remain unissued, taper new credit to one tenth of the remaining pool, rounded down, with a 1,024-node floor. Always keep at least 256 nodes unissued for every possible subsequent turn through ply 512. Any nodes already banked remain available under the usual 196,608 cap. A game can end with unused credits. Report observed spending alongside results. This is a follow-up to the original per-turn test, with no retuning for the fresh panel.
