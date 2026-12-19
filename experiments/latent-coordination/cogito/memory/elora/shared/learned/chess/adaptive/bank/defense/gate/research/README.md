# Can a small chess player test its own research idea?

**A human asked the question and supplied the alternatives.** A Python controller chose which direction to pursue, selected a duration, challenged its pick on new games and recorded a verdict and a follow-up question. The trained chess models stayed frozen. The controller can repeat this kind of experiment without someone choosing the next setting after each result. It cannot yet invent a research question, write an experiment or choose a sound measure on its own.

[Decision rules](PROTOCOL.md) · [Locked choice](lock.json) · [Results](results.json) · [FARI record](memory/teachers.ftm)

## First, test the opposite

The prior [learned switch](../README.md) reconsiders the defender on every eligible turn. A call could signal sustained danger, or one call could buy enough time to resume simple pacing. We ran both possibilities. Each window starts with a call by the learned switch. During the rest of that window, **hold** always consults the defender and **rest** always uses simple pacing. Forced moves and incomplete probes do not advance the clock. A window never resets until it ends.

The [first round](direction.json) used 128 earlier openings in both colors. Holding for four eligible turns and resting for three turns after the initial call each produced 31 wins and 13 draws. Both trailed the incumbent by one draw. With the outcomes tied, the controller advanced the policy with fewer defender calls, 490 against 1,936. That tie rule chose the next experiment. It gave no evidence that taking a break improved play.

## Then, test the duration

On another 256 earlier openings with both colors, the controller compared pauses of one, three and seven eligible turns. It ranked settings by how many incumbent wins they lost, then game points, then calls, then shorter duration. Each draw earned half a point.

| Policy | Wins | Draws | Losses | Points | Calls / opportunities |
|---|---:|---:|---:|---:|---:|
| Previous switch | 76 | 24 | 412 | 88 | 2,349 / 8,722 |
| Skip one | 77 | 22 | 413 | 88 | 1,537 / 8,469 |
| Skip three | 77 | 18 | 417 | 86 | 973 / 8,505 |
| **Skip seven** | **77** | **26** | **409** | **90** | **637 / 8,991** |

The controller locked the seven-turn pause before playing any fresh games. This win in tuning is vulnerable to selection bias. The other direction was screened out after one duration, so this procedure cannot identify a global optimum.

## Challenge on new games

**The seven-turn pause retained all 71 wins and added ten draws over the incumbent.** Twelve losses became draws and two draws became losses. This cleared the promotion rule. The controller selected this setting for replication. The experiment leaves the deployed player unchanged.

| Policy | Wins | Draws | Losses | Points | Calls / opportunities |
|---|---:|---:|---:|---:|---:|
| Previous switch | 71 | 15 | 426 | 78.5 | 2,413 / 8,683 |
| **Skip seven** | **71** | **25** | **416** | **83.5** | **698 / 9,170** |
| Hold for eight | 71 | 20 | 421 | 81 | 4,647 / 8,669 |
| Random calls | 72 | 22 | 418 | 83 | 605 / 8,782 |

The pause gained **0.98 percentage points** over the incumbent in game score (paired 95% interval +0.26 to +1.69). It made 71.1% fewer defender calls. Board search used 587,881,283 visits against 586,490,629 for the incumbent, an increase of 0.24%. Fewer calls did not reduce total search.

The random control finished only half a game point behind across 512 games and won one more game. The descriptive score difference between the pause and random timing was +0.10 percentage points (paired interval −0.75 to +0.94). The experiment leaves open whether a lower call frequency explains the benefit. The recorded follow-up asks whether the result replicates on a new opening distribution. Multiple random seeds at matched call rates would help distinguish timing from frequency.

## Original 38 wins and 20 draws

On the original 256 games, each method retained the same 38 winning identities. The pause drew 12 games, including eight of the 20 specific uncapped draws. Holding drew 15 games, including seven of those 20. The previous switch drew 11 and held seven. These familiar games favored holding on total draws. They were excluded from both selection and promotion.

## How the controller decides

The controller only adopts a change that improves tuning points without dropping an incumbent win, preserves every incumbent win on the fresh test, and puts the lower end of its paired 95% score interval above zero. A score difference of one percentage point is one extra game point per 100 games. The interval uses the difference in mean score over both colors for each opening, then a Student t margin over those 256 opening differences. Only the frozen candidate against the incumbent feeds the final test. The alternative and the seeded random switch are descriptive controls. Randomization uses the tuning probability of 7.08% independently on each eligible decision. Its realized call rate can differ.

The [verdict](study.py) selects a follow-up from four predefined questions. The [record](memory.py) stores 16 versioned integers in FARI, including the direction, duration, counts, promotion decision and question identifier. A separate process can read the packet without loading chess or the models. The full evidence stays in the study files.

## Cost and validation

Each player has a hard ceiling of 1,682,997 search visits per game, including unfinished work. Both models and the selective search are unchanged. Stockfish 19 used one thread, a 16 MiB hash and a 1,024-node target per move. The opponent began each played game with a fresh game identifier. We used six-ply openings from the fixed generator and rejected repeated starting boards. These are results for one opening distribution and one limited opponent. The budget counts search visits separately from neural calls.

The [independent check](check.json) replayed 532,372 half-moves in 4,608 records. We played 2,811 games and reused 1,797 historical traces where the calls agreed for the entire game. All 2,048 fresh games were played from scratch. The audit checked legality, results, budgets, model calls recorded in the traces and the move history up to each first disagreement. The maximum for the chosen setting on fresh games was 1,667,594 visits.

| Stage | Opening IDs | Records |
|---|---|---|
| Direction | 577–704 | [Two opposite rules](screen.jsonl) |
| Duration | 705–960 | [Three pauses](tune.jsonl) |
| Fresh challenge | 961–1216 | [All four players](fresh.jsonl) · [Openings](openings.json) |
| Historical comparison | 449–576 | [Both directions](target.jsonl) |

## Reproduce

Follow the [parent setup](../README.md#reproduction) for CHESS_PYTHON, WIRE, INCLUDE_DIR and STOCKFISH. Run `shasum -a 256 -c evidence.sha256` here to check the recorded evidence. Run `sh rerun.sh --verify` to reconstruct the selections, replay saved games, and compare the scores and FARI record in an isolated directory. Run `sh rerun.sh --play` for a new cycle using the frozen models and earlier controls. WORKERS and AUDIT_WORKERS set local process counts. The Mac CPU ran this cycle without paid compute.
