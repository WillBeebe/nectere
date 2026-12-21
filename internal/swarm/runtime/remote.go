package runtime

import (
	"context"
	"github.com/WillBeebe/nectere/v2/internal/swarm/model"
)

type RemoteTaskCancelRequest struct {
	SwarmID    string `json:"swarm_id"`
	Peer       string `json:"peer,omitempty"`
	MemberName string `json:"member_name"`
	TaskName   string `json:"task_name"`
	Generation uint64 `json:"generation"`
	ConvID     string `json:"conv_id,omitempty"`
	Dissenter  string `json:"dissenter,omitempty"`
	Reason     string `json:"reason"`
}
type FederationDispatcher interface {
	RegisterRemoteMember(ctx context.Context, swarmID string, mem *model.MemberRecord) (callID string, err error)
	DispatchRemoteTask(ctx context.Context, swarmID string, mem *model.MemberRecord, task *model.TaskRecord, witnessNames []string) error
	DispatchRemoteReview(ctx context.Context, swarmID string, mem *model.MemberRecord, task *model.TaskRecord, artifactDigest string, artifactBytes []byte) error
	CloseRemoteMember(ctx context.Context, swarmID string, mem *model.MemberRecord) error
}
type RemoteTaskCanceler interface {
	CancelRemoteTask(context.Context, RemoteTaskCancelRequest) error
}
