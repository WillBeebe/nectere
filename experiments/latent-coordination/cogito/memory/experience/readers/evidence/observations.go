// Package evidence holds the public stage measurements. IDs, model labels,
// messages, authentication details and submitted code stay with the operator.
package evidence

// Detail records independent review, timing and reported model usage per root.
type Detail struct {
	Pair                                            int
	Dissent                                         []bool
	Arm                                             string
	Considered, Rounds, Divided, Priorities, Checks int
	ReaderMicros                                    int64
	RepairRetries, UpstreamRetries, FailedGrades    int
	RepairSeconds                                   float64
	FirstGradePassed, UsagePartial                  bool
	Conversations, DirectSeeds                      int
	ModelCalls, Input, Cached, Output, UsageRows    int64
}

// Probes records test outcomes in submission order, including rejected patches.
type Probes struct {
	Pair              int
	Arm               string
	Primary, Extended []bool
}
