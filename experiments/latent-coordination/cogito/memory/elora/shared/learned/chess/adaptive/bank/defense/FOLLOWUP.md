# Learning from completed defenses

The initial comparison showed that trading away draws could persist even if the local reference evaluation was near zero in both continuations. A player can sometimes defend for fifty moves against this particular limited opponent even from a theoretically lost position.

This exploratory model uses a separate 512-game dataset on earlier openings. It forecasts the chances of winning and drawing and the number of decisions remaining. The teacher has the previous per-turn allowance and bank with no lifetime limit. The student has the same 1,682,997 hard lifetime limit as the first defense experiment. The model sets a time horizon rather than choosing the chess move. A forecast of a long defensive game lowers the current target. When the leading move is stable we save, while checks and large evaluation swings allow more spending. This player can start conserving after decision 26 when both the search score and predicted chance of winning are low.

Use all three panels and report the original, second and new openings separately, even if they disagree. The original and second panels informed this follow-up. The new opening results have not been used to set the policy. Report the previous guard, pacing and strict players alongside the follow-up. Select no moves or schedules using opening or game identity.
