# Invalid run, excluded from all scores

Two preliminary 14B files are retained only to document a failed inference check on Elora. The build with Flash Attention enabled and microbatch 512 gave H on 160/160 long prompts, G on 154/160 short prompts, and copied only one of eight literal letters correctly. Do not pool these records with the validated results in the parent directory.

With Flash Attention disabled at the same diagnostic microbatch size, GPU and zero-offloaded-layer runs each reproduced A, B, C, D, E, F, G, H and correctly chose A for the smaller number and C for the successor of B. The complete rerun reduced the microbatch to 128 for memory headroom. See [inference validation](../METHODS.md#inference-validation).
