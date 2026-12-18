# Follow-up · One question after a lesson

This is a separate exploratory experiment chosen after the first run. Keep its weights separate from the original listeners.

Three worlds share exactly the same teacher observations and the same four messages. When both conditions fire, the correct route receives an additional 0, 1 or 2 modulo 3. None of the observations on either axis can expose this interaction. With that information alone, even a perfect classifier can get only one of the three identical inputs right on the affected queries.

Offer one fixed calibration question to a third source that can observe the joint outcome at (7,7). The source returns the literal route. Withhold (7,7) from scoring. Evaluate all other 48 queries per world. Train a small additional neural decoder on the old 30 training threshold combinations with all three possible interaction offsets. Freeze it and the original listener before scoring the six held-out threshold pairs. Compare no calibration, a real answer, a counterfactual answer from the next indistinguishable world, and exact reconstruction. Report affected and unaffected cases separately.

The probe location and the decision to ask once are programmed. The original listener does not learn to ask. The decoder can learn to apply that single observation to future inputs. A useful pilot gains at least 10 points on affected inputs for all seeds with under one point of loss elsewhere. The analytic reconstruction is the baseline to keep if it wins or ties.
