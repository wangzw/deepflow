package service

import (
	"context"
	"errors"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/dbtx"
	"github.com/wangzw/deepflow/internal/base/errclass"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

var (
	proposalKinds = map[flow.Situation]core.InputKind{
		flow.SituationNoOutput:         core.InputSituationNoOutput,
		flow.SituationNotStopping:      core.InputSituationNotStopping,
		flow.SituationAssistantInvalid: core.InputSituationAssistantInvalid,
	}
	clearingKinds = map[flow.Situation]core.InputKind{
		flow.SituationNoOutput:         core.InputSituationNoOutputPassed,
		flow.SituationNotStopping:      core.InputSituationNotStoppingPassed,
		flow.SituationAssistantInvalid: core.InputSituationAssistantInvalidPassed,
	}
)

// ProposeStall adds the input that run is stalled in situation sit
// (design-flow "提出停住的运行"). See stallInput.
func (s *Service) ProposeStall(ctx context.Context, run ids.RunID, sit flow.Situation) error {
	return s.stallInput(ctx, run, sit, proposalKinds)
}

// ClearStall adds the input that situation sit of run has passed. See
// stallInput.
func (s *Service) ClearStall(ctx context.Context, run ids.RunID, sit flow.Situation) error {
	return s.stallInput(ctx, run, sit, clearingKinds)
}

// stallInput adds the situation input of kinds[sit] about run, on the line of
// the project that owns the run, or on the service-level line for the run of
// an assistant session. A malformed run, an unknown situation and a run agent
// does not know are flow.ErrInvalidRequest. An input already added for the run
// and kind changes nothing and wakes no line. Any other error wraps its cause
// and names only the cause's class.
func (s *Service) stallInput(ctx context.Context, run ids.RunID, sit flow.Situation, kinds map[flow.Situation]core.InputKind) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	if _, err := ids.Parse[ids.RunID](string(run)); err != nil {
		return fmt.Errorf("%w: run: %w", flow.ErrInvalidRequest, err)
	}
	kind, ok := kinds[sit]
	if !ok {
		return fmt.Errorf("%w: situation: unknown %q", flow.ErrInvalidRequest, sit)
	}
	var info port.RunInfo
	err := dbtx.ReadOnly(ctx, s.db, nil, func(tx *gorm.DB) (err error) {
		info, err = s.agent.Run(ctx, tx, run)
		return err
	})
	if errors.Is(err, port.ErrUnknownRun) {
		return fmt.Errorf("%w: run %s does not exist", flow.ErrInvalidRequest, run)
	}
	if err != nil {
		return stallFailure(run, "reading it", err)
	}
	in := core.Input{
		Kind: kind, Identity: string(run), Project: lineOf(info.Kind, info.Owner), At: s.clock.Now(),
		Payload: core.SituationInput{Run: run, Session: info.Session},
	}
	err = s.store.Transact(ctx, func(ctx context.Context, tx *gorm.DB) error {
		_, _, addErr := s.journal.Add(ctx, tx, in)
		return addErr
	})
	if err != nil {
		return stallFailure(run, "recording it", err)
	}
	return nil
}

// stallFailure wraps err, keeping it for errors.Is, in an error whose text
// names the run and the class of err, never err's text.
func stallFailure(run ids.RunID, what string, err error) error {
	return &callError{
		text:  fmt.Sprintf("flow: stalled run %q: %s failed: %s", run, what, errclass.Of(err, callClasses...)),
		cause: err,
	}
}
