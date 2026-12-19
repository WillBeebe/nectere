# Can a well-equipped recipient benefit too?

Planned while the original self-play training was still in progress. The primary no-teaching arm only has a one-move fallback outside its specialty. To check that dependency, replace the fallback outside each specialty with the exact previous policy that scored 55.74%. Evaluate both with and without the same frozen message. When a message rule matches, apply its explicit choice relative to the one-move check, including a recommendation to keep that move. Unmatched cases retain the previous stronger policy.

Use the same ten test batches to compare fairly with each original recipient. This is a sensitivity analysis on the same games, not another independent test. No new training or rule tuning. Also reproduce the original taught arm for the first batch in a process with only its own head and the peer packet supplied. Verify identical records without giving that process the sender's weights.
