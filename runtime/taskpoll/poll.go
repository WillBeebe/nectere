// Package taskpoll tracks silence and live progress in an asynchronous task.
// Limits belong to the caller. Neither a clock nor a session is shared across tasks.
// Mater owns both the polling types and the generated Fari policy.
package taskpoll

import matertaskpoll "github.com/WillBeebe/mater/taskpoll"

type Progress = matertaskpoll.Progress

type Limits = matertaskpoll.Limits

type Clock = matertaskpoll.Clock

// DecideProgressLiveInput preserves the generated runtime API for callers.
type DecideProgressLiveInput = matertaskpoll.DecideProgressLiveInput

func DefaultDecideProgressLiveInput() DecideProgressLiveInput {
	return matertaskpoll.DefaultDecideProgressLiveInput()
}

func DecideProgressLive(in DecideProgressLiveInput) (string, error) {
	return matertaskpoll.DecideProgressLive(in)
}
