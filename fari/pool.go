package fari

import (
	"context"

	"github.com/WillBeebe/nectere/v2/internal/faricore/threadpool"
)

// Pool and Future share the same scheduler as Fari actor programs.
type Pool = threadpool.Pool
type Future = threadpool.Future

const (
	MaxPoolWorkers = threadpool.MaxPoolWorkers
	MaxPoolQueue   = threadpool.MaxPoolQueue
)

var (
	ErrPoolClosed   = threadpool.ErrPoolClosed
	ErrPoolFull     = threadpool.ErrPoolFull
	ErrTaskPanicked = threadpool.ErrTaskPanicked
)

// NewPool starts a bounded executor. SubmitKey serializes each conversation.
func NewPool(ctx context.Context, workers, queueSize int) (*Pool, error) {
	return threadpool.NewPool(ctx, workers, queueSize)
}
