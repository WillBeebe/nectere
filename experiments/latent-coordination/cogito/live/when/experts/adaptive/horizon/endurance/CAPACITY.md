# Supplemental capacity experiment

Added after the first 8K training aggregates and before any test results. Keep the original history and streaming policies frozen. Test whether additional capacity helps predict which solver to use for the same 4,096-token fixed-quota comparison. Use the same 23 history features, fit/calibration/test split, and 30 specialist calls. The reference readout is the original history ridge at 4K.

Compare two networks with the same training method. The small one uses 24 and 16 tanh units (1,010 parameters). The large one uses 1,028 and 946 (exactly 1,000,000 parameters). Two sigmoid outputs estimate whether 8B and 14B will be right at their respective terminal checks. Send the largest differences in favor of 14B. Train in float32 with full-batch Adam for up to 120 steps, fitting on the same 160 examples. Choose the checkpoint by lowest mean binary cross-entropy on 40 calibration cases. Use seed 44 for the saved models and four additional fixed seeds 45 to 48 to show variation. No seed selection or tuning on the test set.

Report accuracy, gains, losses, calibration and test log loss, paired differences against the reference and the smaller network, weight memory at common precisions, and measured CPU forward-pass timing separately from solver cost. This is a capacity stress test on very little data. Even a positive result needs replication.

Also report dense cache arithmetic from the two checkpoints. A hypothetical million tokens in one sequence is a separate question from a million trainable weights. No test beyond the configured positional limit is implied.
