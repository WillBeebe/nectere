package brokeradapter

import (
	"context"
	"errors"

	"github.com/WillBeebe/nectere/v2/internal/buildbroker"
	"github.com/WillBeebe/nectere/v2/internal/turnloop/admission"
)

type brokerLegacyGate struct {
	broker *buildbroker.Broker
}

// NewLegacyGate wraps an existing legacy *buildbroker.Broker as an
// admission.LegacyGateController for Revision 5 §8.4 single-gate cutover and
// rollback (pausing legacy hostSemaphore starts, draining in-flight legacy runs,
// and restoring only after proven Commons rollback).
func NewLegacyGate(broker *buildbroker.Broker) admission.LegacyGateController {
	return &brokerLegacyGate{broker: broker}
}

func (g *brokerLegacyGate) PauseLegacyStarts(_ context.Context) error {
	if g == nil || g.broker == nil {
		return nil
	}
	g.broker.PauseLegacyStarts()
	return nil
}

func (g *brokerLegacyGate) DrainAndVerifyEmpty(ctx context.Context) error {
	if g == nil || g.broker == nil {
		return nil
	}
	return g.broker.WaitLegacyDrained(ctx)
}

func (g *brokerLegacyGate) RestoreLegacyGate(_ context.Context) error {
	if g == nil || g.broker == nil {
		return nil
	}
	g.broker.ResumeLegacyStarts()
	return nil
}

type compositeLegacyGate struct {
	gates []admission.LegacyGateController
}

// NewCompositeLegacyGate coordinates multiple legacy gates (e.g. BuildBroker +
// legacy fabricaadmit) atomically during admission.OpenAndCutover and Rollback.
func NewCompositeLegacyGate(gates ...admission.LegacyGateController) admission.LegacyGateController {
	var clean []admission.LegacyGateController
	for _, g := range gates {
		if g != nil {
			clean = append(clean, g)
		}
	}
	return &compositeLegacyGate{gates: clean}
}

func (c *compositeLegacyGate) PauseLegacyStarts(ctx context.Context) error {
	for _, g := range c.gates {
		if err := g.PauseLegacyStarts(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (c *compositeLegacyGate) DrainAndVerifyEmpty(ctx context.Context) error {
	for _, g := range c.gates {
		if err := g.DrainAndVerifyEmpty(ctx); err != nil {
			return err
		}
	}
	return nil
}

func (c *compositeLegacyGate) RestoreLegacyGate(ctx context.Context) error {
	var errs []error
	for i := len(c.gates) - 1; i >= 0; i-- {
		if err := c.gates[i].RestoreLegacyGate(ctx); err != nil {
			errs = append(errs, err)
		}
	}
	return errors.Join(errs...)
}
