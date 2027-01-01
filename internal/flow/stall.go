package flow

import (
	"context"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// Situation is a situation of a stalled run that reconcile or intake
// proposes, one per row of the table of design-flow "提出停住的运行".
type Situation string

// The situations. reconcile proposes SituationNoOutput and
// SituationNotStopping, whose texts equal those of reconcile's situations;
// intake proposes SituationAssistantInvalid when an assistant session has
// returned no valid result as many times in a row as its limit allows.
const (
	SituationNoOutput         Situation = "no-output"
	SituationNotStopping      Situation = "not-stopping"
	SituationAssistantInvalid Situation = "assistant-invalid"
)

var situations = []Situation{SituationNoOutput, SituationNotStopping, SituationAssistantInvalid}

// Valid reports whether s is one of the constants.
func (s Situation) Valid() bool { return slices.Contains(situations, s) }

// String returns the text of s.
func (s Situation) String() string { return string(s) }

// ParseSituation accepts exactly the texts of the constants; any other text is
// ErrInvalidRequest.
func ParseSituation(s string) (Situation, error) { return parseEnum("situation", situations, s) }

// StalledRuns takes the stalled runs that reconcile and intake propose and
// their notices that a situation has passed (design-flow "提出停住的运行").
//
// Each method records flow's own input and returns; the stall record appears
// or goes when the engine handles that input. Repeating a proposal or a
// clearing changes nothing. SituationAssistantInvalid has one stall record per
// session, which a clearing with any run of that session clears. A malformed
// run or an unknown situation is ErrInvalidRequest.
type StalledRuns interface {
	// ProposeStall proposes that run is stalled in situation s.
	ProposeStall(ctx context.Context, run ids.RunID, s Situation) error
	// ClearStall says that situation s of run has passed.
	ClearStall(ctx context.Context, run ids.RunID, s Situation) error
}
