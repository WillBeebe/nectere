# Pilot 01 · Two teachers, one listener

Written before the first pilot fit. This is an exhaustive small synthetic family with a fixed compositional rule. It is a feasibility test for temporary state. Keep it separate from the future sealed software study.

A routing convention has two thresholds a,b in 2…7, an initial route c in 0…2 and two nonzero changes u,v in 1…2. The correct route for (x,y) is (c + u·[x ≥ a] + v·[y ≥ b]) modulo 3. Teacher A has only seven literal observations along (1…7,0), teacher B only (0,1…7). Neither sees a test query. Each independently learns to locate the change and selects the two real observations around it. A fixed boundary finder can solve this exactly. Include it as a control.

Train listeners on 30 threshold pairs. Reserve all six pairs with a+b=9, varying all twelve choices of (c,u,v) for 72 test worlds. One new listener per seed 109, 263, 587. Teach through two signed Fari v1 streams, four triples total. Draw 16 distinct queries with both fields positive per world after messages are fixed, with a second diagnostic covering all 49 non-axis points. Never update the weights during evaluation. No teacher sees any combination of two positive coordinates.

Compare aligned lessons with silence, shuffled worlds, each teacher alone, random literal examples, the fixed teacher and an exact rule. Mask missing lessons. Check reset to silence, weights before/after, agreement on decoded bytes, and the number of distinct conventions tested. Report every seed and the separate six held-out threshold pairs. Treat 72 worlds as related combinations. There is no claim of statistical independence across 1,152 answers.

A screening signal requires a gain of 10 percentage points over both silence and shuffle on the 16-query split for all three listeners. Any mismatch in bytes, frozen weights or reset is a stop. A tie with fixed instruction earns no claim for learning the teacher. The analytic rule knows the hypothesis class. No human-language understanding, independent invention of a concept or deployment is tested.
