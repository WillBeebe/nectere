package exttest

import (
	"github.com/WillBeebe/nectere-extensions/helpers"
	"github.com/WillBeebe/nectere/v2/exthelper"
)

// Signed helpers are rebased onto github.com/WillBeebe/nectere/v2/exthelper
// and implement exthelper.Engine directly.
func NewPacerEngine() exthelper.Engine       { return helpers.NewPacerEngine() }
func NewGateWitnessEngine() exthelper.Engine { return helpers.NewGateWitnessEngine() }
