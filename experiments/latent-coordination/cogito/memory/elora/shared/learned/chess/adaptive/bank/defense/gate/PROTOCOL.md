# Switching between pacing and the defender

Target all 38 original winning game identities, 20 or more draws and the identities of the original 20 uncapped draws. Record those outcomes separately. Every budgeted player can visit at most 1,682,997 nodes per game, earn at most 32,768 per decision and bank at most 196,608. Reserve 256 per possible later turn. The uncapped reference has no lifetime limit.

Use the first three historical panels plus 128 new openings with both colors. Compare simple pacing, always consulting the defender, the old hard taper, the uncapped bank, a random switch and the 149-parameter learned switch. The test environment uses the same selective search and opponent as before. No test outcome enters training or calibration.

Use paired continuations from training openings 193–400 and calibrate the wake threshold to the highest-scoring quarter on openings 401–448. The random player uses the corresponding calibration frequency. Freeze before the first test match. At the first decision after 42 player moves, and each later turn with a three-ply probe, select the schedule once. Never run both alternatives at test time. The defender receives no calls on sleeping turns.

Use paired game identities, opening-level uncertainty intervals and scores with draws worth half. Report real invocation counts, movement of draws and total nodes. Three historical sets informed development. Only opening IDs 833–960 are new.
