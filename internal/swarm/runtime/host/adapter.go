// Package host adapts the supported host conversation RPCs without owning swarm state.
package host

import (
	"context"
	"github.com/WillBeebe/nectere/v2/internal/lsclient"
)

// Delivery and Observation are separate capabilities so a wake queue cannot start
// conversations or change membership. DTOs preserve the host protocol unchanged.
type Delivery interface {
	SendUserCascadeMessage(context.Context, lsclient.SendMessageParams) error
}
type Observation interface {
	GetAllCascadeTrajectories(context.Context) (map[string]lsclient.TrajectorySummary, error)
	GetAllCascadeTrajectoriesFresh(context.Context) (map[string]lsclient.TrajectorySummary, error)
}
type WakeHost interface {
	Delivery
	Observation
}
type Supervision interface {
	WakeHost
	ResolveModel(context.Context, string) (lsclient.ResolvedModel, error)
	StartCascade(context.Context, lsclient.StartCascadeParams) (string, error)
	WaitForConversationFullyIdle(context.Context, string, bool) (bool, error)
	GetCascadeTrajectory(context.Context, string) (*lsclient.TrajectorySnapshot, error)
	HandleAskQuestion(context.Context, string, string, uint32, []lsclient.AskQuestionEntry) error
	HandlePermission(context.Context, string, string, uint32, bool, string, string) error
}

// Adapter owns the host RPC handle. Start preserves fork fields; Continue sends
// into the existing conversation. Neither operation manufactures capabilities.
type Adapter struct{ client lsclient.API }

func New(client lsclient.API) *Adapter {
	if client == nil {
		return nil
	}
	return &Adapter{client: client}
}
func (a *Adapter) StartCascade(ctx context.Context, p lsclient.StartCascadeParams) (string, error) {
	return a.client.StartCascade(ctx, p)
}
func (a *Adapter) SendUserCascadeMessage(ctx context.Context, p lsclient.SendMessageParams) error {
	return a.client.SendUserCascadeMessage(ctx, p)
}
func (a *Adapter) Continue(ctx context.Context, p lsclient.SendMessageParams) error {
	return a.SendUserCascadeMessage(ctx, p)
}
func (a *Adapter) CancelCascadeInvocation(ctx context.Context, id string, background bool) error {
	return a.client.CancelCascadeInvocation(ctx, id, background)
}
func (a *Adapter) GetAllCascadeTrajectories(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	return a.client.GetAllCascadeTrajectories(ctx)
}
func (a *Adapter) GetAllCascadeTrajectoriesFresh(ctx context.Context) (map[string]lsclient.TrajectorySummary, error) {
	if p, ok := a.client.(lsclient.FreshTrajectoriesProvider); ok {
		return p.GetAllCascadeTrajectoriesFresh(ctx)
	}
	return a.client.GetAllCascadeTrajectories(ctx)
}
func (a *Adapter) ResolveModel(ctx context.Context, q string) (lsclient.ResolvedModel, error) {
	return a.client.ResolveModel(ctx, q)
}
func (a *Adapter) WaitForConversationFullyIdle(ctx context.Context, id string, onError bool) (bool, error) {
	return a.client.WaitForConversationFullyIdle(ctx, id, onError)
}
func (a *Adapter) GetCascadeTrajectory(ctx context.Context, id string) (*lsclient.TrajectorySnapshot, error) {
	return a.client.GetCascadeTrajectory(ctx, id)
}
func (a *Adapter) HandleAskQuestion(ctx context.Context, cid, tid string, step uint32, answers []lsclient.AskQuestionEntry) error {
	return a.client.HandleAskQuestion(ctx, cid, tid, step, answers)
}
func (a *Adapter) HandlePermission(ctx context.Context, cid, tid string, step uint32, allow bool, scope, instruction string) error {
	return a.client.HandlePermission(ctx, cid, tid, step, allow, scope, instruction)
}
