//go:build google3

package comlinkbridge

import (
	"context"
	"errors"
)

// ConnectInProcess is unavailable in google3 builds so github.com/WillBeebe/comlink/handset
// and github.com/modelcontextprotocol/go-sdk stay outside the google3 dependency graph.
func ConnectInProcess(context.Context, Config, ClientOptions) (Carrier, error) {
	err := errors.New("in-process Comlink handset carrier is disabled in google3 builds; use subprocess mode")
	return nil, &HandsetError{
		Code:      HandsetErrInvalidConfig,
		Message:   err.Error(),
		Retryable: false,
		Phase:     "config",
		err:       err,
	}
}

func isNilInProcCarrier(Carrier) bool { return false }
