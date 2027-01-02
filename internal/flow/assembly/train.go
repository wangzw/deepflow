package assembly

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/train"
)

type trainEnum[P, T ~string] struct {
	name    string
	toTrain map[P]T
	toPort  map[T]P
}

func newTrainEnum[P, T ~string](name string, m map[P]T) trainEnum[P, T] {
	e := trainEnum[P, T]{name: name, toTrain: m, toPort: make(map[T]P, len(m))}
	for p, t := range m {
		e.toPort[t] = p
	}
	return e
}

var (
	trainPriorities = newTrainEnum("priority", map[port.Priority]train.Priority{
		port.PriorityHigh:   train.PriorityHigh,
		port.PriorityNormal: train.PriorityNormal,
	})
	trainSteps = newTrainEnum("train step", map[port.TrainStep]train.Step{
		port.TrainStepBoarded: train.StepBoarded,
		port.TrainStepLanded:  train.StepLanded,
	})
	trainOutcomes = newTrainEnum("train outcome", map[port.TrainOutcome]train.Outcome{
		port.TrainOutcomeApplied:   train.OutcomeApplied,
		port.TrainOutcomeUnchanged: train.OutcomeUnchanged,
		port.TrainOutcomeLanded:    train.OutcomeLanded,
		port.TrainOutcomeAlighted:  train.OutcomeAlighted,
		port.TrainOutcomeAsRebuild: train.OutcomeAsRebuild,
	})
	trainNotApplicableReasons = newTrainEnum("not-applicable reason", map[port.NotApplicableReason]train.NotApplicableReason{
		port.NotApplicableReasonNotAcceptedForReason: train.NotAcceptedForReason,
		port.NotApplicableReasonNotRetryable:         train.NotRetryable,
		port.NotApplicableReasonWaiveIncomplete:      train.WaiveIncomplete,
		port.NotApplicableReasonWaiveRefused:         train.WaiveRefused,
	})
	trainAnswerKinds = newTrainEnum("answer kind", map[port.AnswerKind]train.AnswerKind{
		port.AnswerKindFix:          train.AnswerFix,
		port.AnswerKindRetry:        train.AnswerRetry,
		port.AnswerKindWaive:        train.AnswerWaive,
		port.AnswerKindWaitAhead:    train.AnswerWaitAhead,
		port.AnswerKindRebuild:      train.AnswerRebuild,
		port.AnswerKindLandAsLanded: train.AnswerLandAsLanded,
	})
)

func toTrainValue[P, T ~string](e trainEnum[P, T], p P) (T, error) {
	t, ok := e.toTrain[p]
	if !ok {
		return "", fmt.Errorf("%w: %s", port.ErrInvalidRequest, e.name)
	}
	return t, nil
}

// trainConv converts train's values to the port's and keeps the first value
// the port has no counterpart for.
type trainConv struct{ err error }

func (c *trainConv) fail(name string) {
	if c.err == nil {
		c.err = errors.New("flow train adapter: train returned an unknown " + name)
	}
}

func toPortTrainValue[P, T ~string](c *trainConv, e trainEnum[P, T], t T) P {
	p, ok := e.toPort[t]
	if !ok {
		c.fail(e.name)
	}
	return p
}

func trainResult[V any](c *trainConv, v V) (V, error) {
	if c.err != nil {
		var zero V
		return zero, c.err
	}
	return v, nil
}

var trainErrors = []struct{ train, port error }{
	{train.ErrInvalidRequest, port.ErrInvalidRequest},
	{train.ErrProjectUnknown, port.ErrProjectUnknown},
	{train.ErrEmptyRange, port.ErrEmptyRange},
	{train.ErrUnitNotSubmitted, port.ErrUnitNotSubmitted},
	{train.ErrOtherActiveEntry, port.ErrOtherActiveEntry},
	{train.ErrNotYielded, port.ErrNotYielded},
	{train.ErrReportUnknown, port.ErrReportUnknown},
	{train.ErrReportAnsweredDifferently, port.ErrReportAnsweredDifferently},
	{train.ErrAnswerNotApplicable, port.ErrAnswerNotApplicable},
	{train.ErrLanding, port.ErrLanding},
}

// trainError has a text of its own, none of train's, and matches each of errs
// with errors.Is and errors.As.
type trainError struct {
	text string
	errs []error
}

func (e *trainError) Error() string { return e.text }

func (e *trainError) Unwrap() []error { return e.errs }

// trainErr returns the error err of train's operation op as the port's error
// of the same meaning, or as a failure of op; err stays in the chain.
func trainErr(op string, err error) error {
	if err == nil {
		return nil
	}
	var notApplicable *train.NotApplicableError
	if errors.As(err, &notApplicable) {
		if reason, ok := trainNotApplicableReasons.toPort[notApplicable.Reason]; ok {
			e := &port.NotApplicableError{Reason: reason}
			return &trainError{text: e.Error(), errs: []error{e, err}}
		}
	}
	for _, m := range trainErrors {
		if errors.Is(err, m.train) {
			return &trainError{text: "train " + op + ": " + m.port.Error(), errs: []error{m.port, err}}
		}
	}
	return &trainError{text: "train " + op + " failed", errs: []error{err}}
}

// trainOutcome returns the outcome o of train's operation op, or its error
// err, as the port's.
func trainOutcome(op string, o train.Outcome, err error) (port.TrainOutcome, error) {
	if err != nil {
		return "", trainErr(op, err)
	}
	var c trainConv
	return trainResult(&c, toPortTrainValue(&c, trainOutcomes, o))
}

type trainAdapter struct {
	changeseq.Waiter
	ops   train.Operations
	reads train.Reader
}

var _ port.Train = (*trainAdapter)(nil)

// NewTrain returns flow's train port over train's Operations and Reader, with
// the change sequence of r. Each error of train comes back as the port's error
// of the same meaning, with a text that keeps none of train's and train's error
// kept for errors.Is; a request value outside train's vocabulary is
// port.ErrInvalidRequest without a call to train, and a value train returns
// outside the port's fails the call.
func NewTrain(o train.Operations, r train.Reader) port.Train {
	return &trainAdapter{Waiter: r, ops: o, reads: r}
}

func trainParams(p port.TrainParams) train.Params {
	return train.Params{
		BasicCheckCommand: p.BasicCheckCommand, BuildCredentials: slices.Clone(p.BuildCredentials),
		MaxSegments: p.MaxSegments, CheckPollInterval: p.CheckPollInterval, MaxCheckRetries: p.MaxCheckRetries,
		MaxLocalFailures: p.MaxLocalFailures, StepTimeout: p.StepTimeout, FailureDeadline: p.FailureDeadline,
	}
}

func (t *trainAdapter) SetParams(ctx context.Context, project ids.ProjectID, p port.TrainParams) error {
	return trainErr("set params", t.ops.SetParams(ctx, project, trainParams(p)))
}

// ValidateParams judges p with train's own validation. Its error keeps train's
// list of the refused fields, which names fields and credential names and
// never the basic check command.
func (t *trainAdapter) ValidateParams(p port.TrainParams) error {
	err := trainParams(p).Validate()
	if err == nil {
		return nil
	}
	fields, ok := strings.CutPrefix(err.Error(), train.ErrInvalidRequest.Error()+": ")
	if !ok || !errors.Is(err, train.ErrInvalidRequest) {
		return trainErr("validate params", err)
	}
	return &trainError{
		text: "train validate params: " + port.ErrInvalidRequest.Error() + ": " + fields,
		errs: []error{port.ErrInvalidRequest, err},
	}
}

func (t *trainAdapter) Submit(ctx context.Context, req port.SubmitRequest) (port.SubmitResult, error) {
	priority, err := toTrainValue(trainPriorities, req.Priority)
	if err != nil {
		return port.SubmitResult{}, err
	}
	deps, err := trainDependencies(req.Dependencies)
	if err != nil {
		return port.SubmitResult{}, err
	}
	res, err := t.ops.Submit(ctx, train.SubmitRequest{
		Project: req.Project, Unit: req.Unit, Approval: req.Approval, Target: req.Target, Urgent: req.Urgent,
		Priority: priority, Range: train.CommitRange{From: train.Commit(req.Range.Base), To: train.Commit(req.Range.Tip)},
		Dependencies: deps, BuildLocation: req.BuildLocation,
	})
	if err != nil {
		return port.SubmitResult{}, trainErr("submit", err)
	}
	var c trainConv
	return trainResult(&c, port.SubmitResult{Outcome: toPortTrainValue(&c, trainOutcomes, res.Outcome), Seq: res.Seq})
}

func (t *trainAdapter) Update(ctx context.Context, req port.UpdateRequest) (port.TrainOutcome, error) {
	priority, err := toTrainValue(trainPriorities, req.Priority)
	if err != nil {
		return "", err
	}
	deps, err := trainDependencies(req.Dependencies)
	if err != nil {
		return "", err
	}
	o, err := t.ops.Update(ctx, train.UpdateRequest{
		Project: req.Project, Unit: req.Unit, Urgent: req.Urgent, Priority: priority, Dependencies: deps,
	})
	return trainOutcome("update", o, err)
}

func (t *trainAdapter) Answer(ctx context.Context, req port.AnswerRequest) (port.TrainOutcome, error) {
	a, err := trainAnswer(req.Answer)
	if err != nil {
		return "", err
	}
	o, err := t.ops.Answer(ctx, train.AnswerRequest{Project: req.Project, Report: train.ReportNumber(req.Report), Answer: a})
	return trainOutcome("answer", o, err)
}

func (t *trainAdapter) Alight(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error) {
	o, err := t.ops.Alight(ctx, project, unit)
	return trainOutcome("alight", o, err)
}

func (t *trainAdapter) Hold(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error) {
	o, err := t.ops.Hold(ctx, project, unit)
	return trainOutcome("hold", o, err)
}

func (t *trainAdapter) Release(ctx context.Context, project ids.ProjectID, unit ids.ItemID) (port.TrainOutcome, error) {
	o, err := t.ops.Release(ctx, project, unit)
	return trainOutcome("release", o, err)
}

func (t *trainAdapter) Pause(ctx context.Context, project ids.ProjectID) error {
	return trainErr("pause", t.ops.Pause(ctx, project))
}

func (t *trainAdapter) Resume(ctx context.Context, project ids.ProjectID) error {
	return trainErr("resume", t.ops.Resume(ctx, project))
}

func trainDependencies(deps []port.TrainDependency) ([]train.Dependency, error) {
	if deps == nil {
		return nil, nil
	}
	out := make([]train.Dependency, 0, len(deps))
	for _, d := range deps {
		until, err := toTrainValue(trainSteps, d.Until)
		if err != nil {
			return nil, err
		}
		out = append(out, train.Dependency{Unit: d.Unit, Until: until})
	}
	return out, nil
}

// trainAnswer converts one of the port's six answer types to train's answer of
// the kind trainAnswerKinds gives; any other value, nil included, is
// port.ErrInvalidRequest.
func trainAnswer(a port.TrainAnswer) (train.Answer, error) {
	var out train.Answer
	switch a := a.(type) {
	case port.FixAnswer:
		var fixes []train.Commit
		if a.Fixes != nil {
			fixes = make([]train.Commit, 0, len(a.Fixes))
		}
		for _, c := range a.Fixes {
			fixes = append(fixes, train.Commit(c))
		}
		out = train.FixAnswer{Base: train.Commit(a.Base), Tip: train.Commit(a.Tip), Fixes: fixes}
	case port.RetryAnswer:
		out = train.RetryAnswer{}
	case port.WaiveAnswer:
		out = train.WaiveAnswer{Reason: a.Reason, By: a.By}
	case port.WaitAheadAnswer:
		out = train.WaitAheadAnswer{}
	case port.RebuildAnswer:
		out = train.RebuildAnswer{}
	case port.LandAsLandedAnswer:
		out = train.LandAsLandedAnswer{}
	}
	if out == nil || trainAnswerKinds.toTrain[a.Kind()] != out.Kind() {
		return nil, fmt.Errorf("%w: answer", port.ErrInvalidRequest)
	}
	return out, nil
}
