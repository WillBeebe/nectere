// Package taskpoll tracks silence and live progress in an asynchronous task.
// Limits belong to the caller. Neither a clock nor a session is shared across tasks.
// It delegates core polling types to github.com/WillBeebe/mater/taskpoll while
// preserving the Nectere v2.0.0 runtime API and generated Fari policy pin.
package taskpoll

import matertaskpoll "github.com/WillBeebe/mater/taskpoll"

type Progress = matertaskpoll.Progress

type Limits = matertaskpoll.Limits

type Clock = matertaskpoll.Clock
