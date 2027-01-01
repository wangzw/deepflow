package line

import (
	"context"
	"fmt"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// agentSource converts agent's changes of project's runs, or of the
// assistant's runs when project is empty.
type agentSource struct {
	agent   port.Agent
	project ids.ProjectID
	stream  port.ChangeStream
}

func newAgentSource(a port.Agent, project ids.ProjectID) changeSource[port.RunChange] {
	s := agentSource{agent: a, project: project, stream: port.AssistantStream}
	if project != "" {
		s.stream = port.ProjectStream(project)
	}
	return changeSource[port.RunChange]{
		source:   flow.SourceAgent,
		read:     s.read,
		position: func(c port.RunChange) (int64, error) { return agentPosition(c.Seq) },
		convert:  s.convert,
	}
}

func (s agentSource) read(ctx context.Context, tx *gorm.DB, after int64) ([]port.RunChange, error) {
	seq, err := agentSeq(after)
	if err != nil {
		return nil, err
	}
	return s.agent.RunChanges(ctx, tx, s.stream, seq, 1)
}

// convert gives the service line only a run's end (design-flow
// "提出停住的运行"); a confirmed message and a session's end are no input of
// design-flow "输入的清单".
func (s agentSource) convert(ctx context.Context, tx *gorm.DB, c port.RunChange) (*core.Input, error) {
	switch {
	case !c.Kind.Valid():
		return nil, fmt.Errorf("%w: run change %d of kind %q", core.ErrInvalid, c.Seq, c.Kind)
	case c.Kind == port.RunChangeOutcome && s.project == "":
		return newInput(core.InputAssistantRunEnded, "", c.At, core.AssistantInput{Run: c.Run, Session: c.Session})
	case c.Kind == port.RunChangeOutcome:
		return s.outcome(ctx, tx, c)
	case s.project != "" && (c.Kind == port.RunChangeQuestionAsked || c.Kind == port.RunChangeQuestionAnswered):
		return s.question(ctx, tx, c)
	}
	return nil, nil
}

func (s agentSource) outcome(ctx context.Context, tx *gorm.DB, c port.RunChange) (*core.Input, error) {
	if c.Outcome == nil {
		return nil, fmt.Errorf("%w: run change %d carries no outcome", core.ErrInvalid, c.Seq)
	}
	info, err := s.agent.Run(ctx, tx, c.Run)
	if err != nil {
		return nil, fmt.Errorf("run of change %d: %w", c.Seq, err)
	}
	p := core.RunInput{Run: c.Run, Session: c.Session, Submission: info.Owner.Submission, Outcome: *c.Outcome}
	if r := c.Outcome.Result; r != nil {
		if p.Result, err = kinds.Decode(r.Raw); err != nil {
			return nil, fmt.Errorf("%w: result of run change %d: %w", core.ErrInvalid, c.Seq, err)
		}
	}
	return newInput(core.InputRunOutcome, s.project, c.At, p)
}

func (s agentSource) question(ctx context.Context, tx *gorm.DB, c port.RunChange) (*core.Input, error) {
	q, err := s.agent.Question(ctx, tx, c.Question)
	if err != nil {
		return nil, fmt.Errorf("question of change %d: %w", c.Seq, err)
	}
	kind := core.InputQuestionAnswered
	if c.Kind == port.RunChangeQuestionAsked {
		// The record is read now: an answer given since the question was
		// asked is not part of the asking.
		kind, q.Answer = core.InputQuestionAsked, nil
	}
	return newInput(kind, s.project, c.At, core.QuestionInput{Question: q})
}
