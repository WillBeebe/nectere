# Cogito and Cogitamus experiments

Start with the [shared libraries and study lookup](../../../cogitamus/README.md). When adding or revising a registered study, update the matching Memoria lesson with its primary evidence, scope, counterexample and implementation. With all three checkouts available, run `./cogitamus/verify.sh --full` from the Nectere root to check the registers and replay the shared policies.

Follow the [repository defaults for new experiments](../../../AGENTS.md#new-experiments). Use Go and Fari by default, including for training where practical. For examples, see the [Go trainer and Fari 4 labels](lessons/start/README.md) and the [graph reader refit](lessons/README.md#refit-graph-readers-with-go-and-fari).

See [the experiment register](PROMOTIONS.md) for reusable code, baselines and failed replications. For each new protocol, record the decision and link the evidence, any pinned Memoria version and the shared implementation or regression test when applicable. Keep measured outcomes separate from advice, pin Memoria versions before evaluation and preserve old results for replay. A stronger game player is evidence for its game. Changes to swarm behavior need a corresponding runtime test.

Use `go run ./promotions` in this directory to check the register and replay the branch study. Run `./verify.sh --native` for Go and Fari training, replay and tests. The [full local verification](verify.sh) with no arguments also reruns the original frozen-listener and patch pilots using their historical toolchain. The [planner refinement guide](memory/refinements/README.md) describes the separate population for observed task outcomes.
