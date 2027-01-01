package porttest

import (
	"context"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Agent is a programmable port.Agent.
type Agent struct {
	ChangeSeqFunc      func() uint64
	WaitChangeFunc     func(ctx context.Context, seen uint64) (uint64, error)
	StartFunc          func(ctx context.Context, req port.StartSession) (port.SessionStarted, error)
	ResumeFunc         func(ctx context.Context, req port.ResumeSession) (port.SessionStarted, error)
	SendFunc           func(ctx context.Context, run ids.RunID, msg port.MessageID, text string) (port.Delivery, error)
	RequestStopFunc    func(ctx context.Context, run ids.RunID) error
	InterruptFunc      func(ctx context.Context, run ids.RunID) (*port.Outcome, error)
	TerminateFunc      func(ctx context.Context, run ids.RunID) (*port.Outcome, error)
	EndFunc            func(ctx context.Context, session ids.SessionID) error
	AnswerQuestionFunc func(ctx context.Context, q port.QuestionID, text string, source port.AnswerSource) (port.Answer, error)
	RunChangesFunc     func(ctx context.Context, tx *gorm.DB, stream port.ChangeStream, after uint64, limit int) ([]port.RunChange, error)
	RunFunc            func(ctx context.Context, tx *gorm.DB, id ids.RunID) (port.RunInfo, error)
	RunsFunc           func(ctx context.Context, tx *gorm.DB, q port.RunQuery) ([]port.RunInfo, error)
	SessionFunc        func(ctx context.Context, tx *gorm.DB, id ids.SessionID) (port.SessionInfo, error)
	QuestionFunc       func(ctx context.Context, tx *gorm.DB, id port.QuestionID) (port.QuestionRecord, error)

	rec recorder
}

var _ port.Agent = (*Agent)(nil)

// Calls returns every call so far in order, failed ones included.
func (a *Agent) Calls() []Call { return a.rec.snapshot() }

// ChangeSeq implements port.Agent.
func (a *Agent) ChangeSeq() uint64 { return changeSeq(&a.rec, a.ChangeSeqFunc) }

// WaitChange implements port.Agent.
func (a *Agent) WaitChange(ctx context.Context, seen uint64) (uint64, error) {
	return waitChange(ctx, &a.rec, a.WaitChangeFunc, seen)
}

// Start implements port.Agent.
func (a *Agent) Start(ctx context.Context, req port.StartSession) (port.SessionStarted, error) {
	f := a.StartFunc
	if err := a.rec.enter(ctx, "Start", nil, f != nil, req); err != nil {
		return port.SessionStarted{}, err
	}
	return f(ctx, req)
}

// Resume implements port.Agent.
func (a *Agent) Resume(ctx context.Context, req port.ResumeSession) (port.SessionStarted, error) {
	f := a.ResumeFunc
	if err := a.rec.enter(ctx, "Resume", nil, f != nil, req); err != nil {
		return port.SessionStarted{}, err
	}
	return f(ctx, req)
}

// Send implements port.Agent.
func (a *Agent) Send(ctx context.Context, run ids.RunID, msg port.MessageID, text string) (port.Delivery, error) {
	f := a.SendFunc
	if err := a.rec.enter(ctx, "Send", nil, f != nil, run, msg, text); err != nil {
		return "", err
	}
	return f(ctx, run, msg, text)
}

// RequestStop implements port.Agent.
func (a *Agent) RequestStop(ctx context.Context, run ids.RunID) error {
	f := a.RequestStopFunc
	if err := a.rec.enter(ctx, "RequestStop", nil, f != nil, run); err != nil {
		return err
	}
	return f(ctx, run)
}

// Interrupt implements port.Agent.
func (a *Agent) Interrupt(ctx context.Context, run ids.RunID) (*port.Outcome, error) {
	f := a.InterruptFunc
	if err := a.rec.enter(ctx, "Interrupt", nil, f != nil, run); err != nil {
		return nil, err
	}
	return f(ctx, run)
}

// Terminate implements port.Agent.
func (a *Agent) Terminate(ctx context.Context, run ids.RunID) (*port.Outcome, error) {
	f := a.TerminateFunc
	if err := a.rec.enter(ctx, "Terminate", nil, f != nil, run); err != nil {
		return nil, err
	}
	return f(ctx, run)
}

// End implements port.Agent.
func (a *Agent) End(ctx context.Context, session ids.SessionID) error {
	f := a.EndFunc
	if err := a.rec.enter(ctx, "End", nil, f != nil, session); err != nil {
		return err
	}
	return f(ctx, session)
}

// AnswerQuestion implements port.Agent.
func (a *Agent) AnswerQuestion(ctx context.Context, q port.QuestionID, text string, source port.AnswerSource) (port.Answer, error) {
	f := a.AnswerQuestionFunc
	if err := a.rec.enter(ctx, "AnswerQuestion", nil, f != nil, q, text, source); err != nil {
		return port.Answer{}, err
	}
	return f(ctx, q, text, source)
}

// RunChanges implements port.Agent.
func (a *Agent) RunChanges(ctx context.Context, tx *gorm.DB, stream port.ChangeStream, after uint64, limit int) ([]port.RunChange, error) {
	f := a.RunChangesFunc
	if err := a.rec.enter(ctx, "RunChanges", tx, f != nil, stream, after, limit); err != nil {
		return nil, err
	}
	return f(ctx, tx, stream, after, limit)
}

// Run implements port.Agent.
func (a *Agent) Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (port.RunInfo, error) {
	f := a.RunFunc
	if err := a.rec.enter(ctx, "Run", tx, f != nil, id); err != nil {
		return port.RunInfo{}, err
	}
	return f(ctx, tx, id)
}

// Runs implements port.Agent.
func (a *Agent) Runs(ctx context.Context, tx *gorm.DB, q port.RunQuery) ([]port.RunInfo, error) {
	f := a.RunsFunc
	if err := a.rec.enter(ctx, "Runs", tx, f != nil, q); err != nil {
		return nil, err
	}
	return f(ctx, tx, q)
}

// Session implements port.Agent.
func (a *Agent) Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (port.SessionInfo, error) {
	f := a.SessionFunc
	if err := a.rec.enter(ctx, "Session", tx, f != nil, id); err != nil {
		return port.SessionInfo{}, err
	}
	return f(ctx, tx, id)
}

// Question implements port.Agent.
func (a *Agent) Question(ctx context.Context, tx *gorm.DB, id port.QuestionID) (port.QuestionRecord, error) {
	f := a.QuestionFunc
	if err := a.rec.enter(ctx, "Question", tx, f != nil, id); err != nil {
		return port.QuestionRecord{}, err
	}
	return f(ctx, tx, id)
}
