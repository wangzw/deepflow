package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

var trainPortErrors = []error{
	port.ErrInvalidRequest, port.ErrProjectUnknown, port.ErrEmptyRange, port.ErrUnitNotSubmitted,
	port.ErrOtherActiveEntry, port.ErrNotYielded, port.ErrReportUnknown, port.ErrReportAnsweredDifferently,
	port.ErrAnswerNotApplicable, port.ErrLanding,
}

var (
	trainBase = strings.Repeat("a", 40)
	trainTip  = strings.Repeat("b", 40)
	trainFix  = strings.Repeat("c", 64)
)

func checkTrainEnum[P, T ~string](t *testing.T, e trainEnum[P, T], ports []P, trains []T) {
	t.Helper()
	if len(ports) != len(trains) || len(e.toTrain) != len(ports) || len(e.toPort) != len(trains) {
		t.Errorf("%s: %d port values, %d train values, table %d and %d entries",
			e.name, len(ports), len(trains), len(e.toTrain), len(e.toPort))
	}
	for _, p := range ports {
		if v, ok := e.toTrain[p]; !ok || string(v) != string(p) {
			t.Errorf("%s: port %q maps to train %q (%v), want the same text", e.name, p, v, ok)
		}
	}
	for _, v := range trains {
		if p, ok := e.toPort[v]; !ok || string(p) != string(v) {
			t.Errorf("%s: train %q maps to port %q (%v), want the same text", e.name, v, p, ok)
		}
	}
}

// checkTrainErr checks that err matches exactly the port errors want matches,
// and that it is a rejection exactly when want is one.
func checkTrainErr(t *testing.T, what string, err, want error) {
	t.Helper()
	for _, e := range trainPortErrors {
		if errors.Is(err, e) != errors.Is(e, want) {
			t.Errorf("%s: error %v: errors.Is(%v) = %v", what, err, e, errors.Is(err, e))
		}
	}
	if port.IsRejection(err) != port.IsRejection(want) {
		t.Errorf("%s: error %v: port.IsRejection = %v", what, err, port.IsRejection(err))
	}
}

func checkTrainCalls(t *testing.T, fake *traintest.Fake, want ...traintest.Call) {
	t.Helper()
	if got := fake.Calls(); !reflect.DeepEqual(got, want) {
		t.Errorf("train calls:\n got %+v\nwant %+v", got, want)
	}
}

// TestTrainEnumsTotal checks that every enumeration the train operations
// convert maps both ways with equal texts, every port and every train constant
// included.
func TestTrainEnumsTotal(t *testing.T) {
	t.Parallel()
	t.Run("priority", func(t *testing.T) {
		checkTrainEnum(t, trainPriorities, port.Priority("").Values(),
			[]train.Priority{train.PriorityHigh, train.PriorityNormal})
	})
	t.Run("train step", func(t *testing.T) {
		checkTrainEnum(t, trainSteps, port.TrainStep("").Values(), []train.Step{train.StepBoarded, train.StepLanded})
	})
	t.Run("train outcome", func(t *testing.T) {
		checkTrainEnum(t, trainOutcomes, port.TrainOutcome("").Values(), []train.Outcome{
			train.OutcomeApplied, train.OutcomeUnchanged, train.OutcomeLanded, train.OutcomeAlighted, train.OutcomeAsRebuild,
		})
	})
	t.Run("not-applicable reason", func(t *testing.T) {
		checkTrainEnum(t, trainNotApplicableReasons, port.NotApplicableReason("").Values(), []train.NotApplicableReason{
			train.NotAcceptedForReason, train.NotRetryable, train.WaiveIncomplete, train.WaiveRefused,
		})
	})
	t.Run("answer kind", func(t *testing.T) {
		checkTrainEnum(t, trainAnswerKinds, port.AnswerKind("").Values(), []train.AnswerKind{
			train.AnswerFix, train.AnswerRetry, train.AnswerWaive, train.AnswerWaitAhead, train.AnswerRebuild,
			train.AnswerLandAsLanded,
		})
	})
}

// TestTrainSetParams checks that SetParams hands train every parameter, the
// credential names copied.
func TestTrainSetParams(t *testing.T) {
	t.Parallel()
	fake := &traintest.Fake{SetParamsFunc: func(context.Context, ids.ProjectID, train.Params) error { return nil }}
	tr := NewTrain(fake, fake)
	project := ids.New[ids.ProjectID]()
	params := port.TrainParams{
		BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_TOKEN", "PIP_INDEX"}, MaxSegments: 4,
		CheckPollInterval: 30 * time.Second, MaxCheckRetries: 1, MaxLocalFailures: 2, StepTimeout: 10 * time.Minute,
		FailureDeadline: 20 * time.Minute,
	}
	checkAgentFieldsSet(t, params)
	if err := tr.SetParams(t.Context(), project, params); err != nil {
		t.Fatalf("SetParams: %v", err)
	}
	params.BuildCredentials[0] = "OTHER"
	checkTrainCalls(t, fake, traintest.Call{Method: "SetParams", Args: []any{project, train.Params{
		BasicCheckCommand: "make check", BuildCredentials: []string{"NPM_TOKEN", "PIP_INDEX"}, MaxSegments: 4,
		CheckPollInterval: 30 * time.Second, MaxCheckRetries: 1, MaxLocalFailures: 2, StepTimeout: 10 * time.Minute,
		FailureDeadline: 20 * time.Minute,
	}}})
}

// TestTrainValidateParams checks that train's validation judges the
// parameters without a call to train, and that a refusal is the port's
// ErrInvalidRequest naming each refused field and no part of the command.
func TestTrainValidateParams(t *testing.T) {
	t.Parallel()
	fake := &traintest.Fake{}
	tr := NewTrain(fake, fake)
	valid := port.TrainParams{
		BuildCredentials: []string{"NPM_TOKEN"}, MaxSegments: 8, CheckPollInterval: time.Second, MaxLocalFailures: 1,
		StepTimeout: time.Minute, FailureDeadline: time.Minute,
	}
	if err := tr.ValidateParams(valid); err != nil {
		t.Errorf("ValidateParams(valid) = %v", err)
	}
	invalid := valid
	invalid.BasicCheckCommand = "make check \x00 hidden-part"
	invalid.BuildCredentials = []string{"NPM_TOKEN", "NPM_TOKEN"}
	invalid.MaxSegments = 0
	err := tr.ValidateParams(invalid)
	checkTrainErr(t, "ValidateParams(invalid)", err, port.ErrInvalidRequest)
	if err == nil {
		t.Fatal("ValidateParams(invalid) = nil")
	}
	for _, field := range []string{"BasicCheckCommand", `"NPM_TOKEN" appears more than once`, "MaxSegments"} {
		if !strings.Contains(err.Error(), field) {
			t.Errorf("error %q does not name %s", err, field)
		}
	}
	if strings.Contains(err.Error(), "hidden-part") || strings.Contains(err.Error(), train.ErrInvalidRequest.Error()) {
		t.Errorf("error %q keeps the command or train's own text", err)
	}
	checkTrainCalls(t, fake)
}

// TestTrainSubmitAndUpdate checks that Submit and Update hand train every field
// of the request and return what train did.
func TestTrainSubmitAndUpdate(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	project, unit, approval := ids.New[ids.ProjectID](), ids.New[ids.ItemID](), ids.New[ids.ApprovalID]()
	first, second := ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	submits := []train.SubmitResult{
		{Outcome: train.OutcomeApplied, Entry: "entry-1", Seq: 12},
		{Outcome: train.OutcomeLanded},
	}
	updates := []train.Outcome{train.OutcomeApplied, train.OutcomeUnchanged}
	fake := &traintest.Fake{
		SubmitFunc: func(context.Context, train.SubmitRequest) (train.SubmitResult, error) {
			r := submits[0]
			submits = submits[1:]
			return r, nil
		},
		UpdateFunc: func(context.Context, train.UpdateRequest) (train.Outcome, error) {
			o := updates[0]
			updates = updates[1:]
			return o, nil
		},
	}
	tr := NewTrain(fake, fake)

	submit := port.SubmitRequest{
		Project: project, Unit: unit, Approval: approval, Target: "main", Urgent: true, Priority: port.PriorityHigh,
		Range: port.CommitRange{Base: port.Commit(trainBase), Tip: port.Commit(trainTip)},
		Dependencies: []port.TrainDependency{
			{Unit: first, Until: port.TrainStepBoarded}, {Unit: second, Until: port.TrainStepLanded},
		},
		BuildLocation: "/srv/deepflow/worktrees/unit",
	}
	checkAgentFieldsSet(t, submit)
	checkAgentFieldsSet(t, submit.Range)
	checkAgentFieldsSet(t, submit.Dependencies[0])
	want := port.SubmitResult{Outcome: port.TrainOutcomeApplied, Seq: 12}
	checkAgentFieldsSet(t, want)
	if got, err := tr.Submit(ctx, submit); err != nil || got != want {
		t.Errorf("Submit = %+v, %v; want %+v", got, err, want)
	}
	submitLanded := port.SubmitRequest{
		Project: project, Unit: second, Approval: approval, Target: "main", Priority: port.PriorityNormal,
		Range: port.CommitRange{Base: port.Commit(trainBase), Tip: port.Commit(trainTip)}, BuildLocation: "/srv/w",
	}
	if got, err := tr.Submit(ctx, submitLanded); err != nil || got != (port.SubmitResult{Outcome: port.TrainOutcomeLanded}) {
		t.Errorf("Submit of a landed unit = %+v, %v; want landed", got, err)
	}

	update := port.UpdateRequest{
		Project: project, Unit: unit, Urgent: true, Priority: port.PriorityNormal,
		Dependencies: []port.TrainDependency{{Unit: first, Until: port.TrainStepLanded}},
	}
	checkAgentFieldsSet(t, update)
	if got, err := tr.Update(ctx, update); err != nil || got != port.TrainOutcomeApplied {
		t.Errorf("Update = %q, %v; want applied", got, err)
	}
	if got, err := tr.Update(ctx, port.UpdateRequest{Project: project, Unit: unit, Priority: port.PriorityHigh}); err != nil ||
		got != port.TrainOutcomeUnchanged {
		t.Errorf("Update without dependencies = %q, %v; want unchanged", got, err)
	}
	checkTrainCalls(t, fake,
		traintest.Call{Method: "Submit", Args: []any{train.SubmitRequest{
			Project: project, Unit: unit, Approval: approval, Target: "main", Urgent: true, Priority: train.PriorityHigh,
			Range: train.CommitRange{From: train.Commit(trainBase), To: train.Commit(trainTip)},
			Dependencies: []train.Dependency{
				{Unit: first, Until: train.StepBoarded}, {Unit: second, Until: train.StepLanded},
			},
			BuildLocation: "/srv/deepflow/worktrees/unit",
		}}},
		traintest.Call{Method: "Submit", Args: []any{train.SubmitRequest{
			Project: project, Unit: second, Approval: approval, Target: "main", Priority: train.PriorityNormal,
			Range: train.CommitRange{From: train.Commit(trainBase), To: train.Commit(trainTip)}, BuildLocation: "/srv/w",
		}}},
		traintest.Call{Method: "Update", Args: []any{train.UpdateRequest{
			Project: project, Unit: unit, Urgent: true, Priority: train.PriorityNormal,
			Dependencies: []train.Dependency{{Unit: first, Until: train.StepLanded}},
		}}},
		traintest.Call{Method: "Update", Args: []any{train.UpdateRequest{
			Project: project, Unit: unit, Priority: train.PriorityHigh,
		}}},
	)
}

// TestTrainAnswer checks that each of the six answers reaches train as the
// answer of the same kind with every field, and that the six cover every
// answer kind of the port and of train.
func TestTrainAnswer(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	project, by := ids.New[ids.ProjectID](), ids.New[ids.RunID]()
	fix := port.FixAnswer{
		Base: port.Commit(trainBase), Tip: port.Commit(trainTip), Fixes: []port.Commit{port.Commit(trainFix)},
	}
	waive := port.WaiveAnswer{Reason: "the failure is in a flaky test outside the unit", By: by}
	checkAgentFieldsSet(t, fix)
	checkAgentFieldsSet(t, waive)
	answers := []port.TrainAnswer{
		fix, port.RetryAnswer{}, waive, port.WaitAheadAnswer{}, port.RebuildAnswer{}, port.LandAsLandedAnswer{},
	}
	wantAnswers := []train.Answer{
		train.FixAnswer{Base: train.Commit(trainBase), Tip: train.Commit(trainTip), Fixes: []train.Commit{train.Commit(trainFix)}},
		train.RetryAnswer{},
		train.WaiveAnswer{Reason: "the failure is in a flaky test outside the unit", By: by},
		train.WaitAheadAnswer{},
		train.RebuildAnswer{},
		train.LandAsLandedAnswer{},
	}
	outcomes := []train.Outcome{
		train.OutcomeApplied, train.OutcomeAsRebuild, train.OutcomeUnchanged, train.OutcomeAsRebuild,
		train.OutcomeApplied, train.OutcomeApplied,
	}
	fake := &traintest.Fake{AnswerFunc: func(_ context.Context, req train.AnswerRequest) (train.Outcome, error) {
		return outcomes[req.Report-1], nil
	}}
	tr := NewTrain(fake, fake)
	var want []traintest.Call
	var portKinds []port.AnswerKind
	var trainKinds []train.AnswerKind
	for i, a := range answers {
		req := port.AnswerRequest{Project: project, Report: int64(i + 1), Answer: a}
		checkAgentFieldsSet(t, req)
		got, err := tr.Answer(ctx, req)
		if err != nil || string(got) != string(outcomes[i]) {
			t.Errorf("Answer %s = %q, %v; want %q", a.Kind(), got, err, outcomes[i])
		}
		if trainAnswerKinds.toTrain[a.Kind()] != wantAnswers[i].Kind() {
			t.Errorf("answer %d: port kind %q, train kind %q", i, a.Kind(), wantAnswers[i].Kind())
		}
		want = append(want, traintest.Call{Method: "Answer", Args: []any{train.AnswerRequest{
			Project: project, Report: train.ReportNumber(i + 1), Answer: wantAnswers[i],
		}}})
		portKinds = append(portKinds, a.Kind())
		trainKinds = append(trainKinds, wantAnswers[i].Kind())
	}
	checkTrainCalls(t, fake, want...)
	if !slices.Equal(portKinds, port.AnswerKind("").Values()) {
		t.Errorf("answers cover port kinds %v, want %v", portKinds, port.AnswerKind("").Values())
	}
	if allTrain := []train.AnswerKind{
		train.AnswerFix, train.AnswerRetry, train.AnswerWaive, train.AnswerWaitAhead, train.AnswerRebuild,
		train.AnswerLandAsLanded,
	}; !slices.Equal(trainKinds, allTrain) {
		t.Errorf("answers cover train kinds %v, want %v", trainKinds, allTrain)
	}
}

// TestTrainKeepsEmptyLists checks that an empty list of dependencies or fixes
// reaches train empty and an absent one absent, so a repeated call hands train
// the same request.
func TestTrainKeepsEmptyLists(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := &traintest.Fake{
		UpdateFunc: func(context.Context, train.UpdateRequest) (train.Outcome, error) { return train.OutcomeUnchanged, nil },
		AnswerFunc: func(context.Context, train.AnswerRequest) (train.Outcome, error) { return train.OutcomeApplied, nil },
	}
	tr := NewTrain(fake, fake)
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	_, err := tr.Update(ctx, port.UpdateRequest{
		Project: project, Unit: unit, Priority: port.PriorityNormal, Dependencies: []port.TrainDependency{},
	})
	if err != nil {
		t.Fatalf("Update: %v", err)
	}
	empty := port.FixAnswer{Base: port.Commit(trainBase), Tip: port.Commit(trainTip), Fixes: []port.Commit{}}
	if _, err = tr.Answer(ctx, port.AnswerRequest{Project: project, Report: 2, Answer: empty}); err != nil {
		t.Fatalf("Answer with no fixes: %v", err)
	}
	absent := port.FixAnswer{Base: port.Commit(trainBase), Tip: port.Commit(trainTip)}
	if _, err = tr.Answer(ctx, port.AnswerRequest{Project: project, Report: 3, Answer: absent}); err != nil {
		t.Fatalf("Answer without fixes: %v", err)
	}
	checkTrainCalls(t, fake,
		traintest.Call{Method: "Update", Args: []any{train.UpdateRequest{
			Project: project, Unit: unit, Priority: train.PriorityNormal, Dependencies: []train.Dependency{},
		}}},
		traintest.Call{Method: "Answer", Args: []any{train.AnswerRequest{Project: project, Report: 2, Answer: train.FixAnswer{
			Base: train.Commit(trainBase), Tip: train.Commit(trainTip), Fixes: []train.Commit{},
		}}}},
		traintest.Call{Method: "Answer", Args: []any{train.AnswerRequest{Project: project, Report: 3, Answer: train.FixAnswer{
			Base: train.Commit(trainBase), Tip: train.Commit(trainTip),
		}}}},
	)
}

// TestTrainUnitOperations checks Alight, Hold, Release, Pause and Resume: the
// arguments train receives and the outcome it returns.
func TestTrainUnitOperations(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := &traintest.Fake{
		AlightFunc: func(context.Context, ids.ProjectID, ids.ItemID) (train.Outcome, error) {
			return train.OutcomeAlighted, nil
		},
		HoldFunc: func(context.Context, ids.ProjectID, ids.ItemID) (train.Outcome, error) {
			return train.OutcomeApplied, nil
		},
		ReleaseFunc: func(context.Context, ids.ProjectID, ids.ItemID) (train.Outcome, error) {
			return train.OutcomeUnchanged, nil
		},
		PauseFunc:  func(context.Context, ids.ProjectID) error { return nil },
		ResumeFunc: func(context.Context, ids.ProjectID) error { return nil },
	}
	tr := NewTrain(fake, fake)
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	if got, err := tr.Alight(ctx, project, unit); err != nil || got != port.TrainOutcomeAlighted {
		t.Errorf("Alight = %q, %v; want alighted", got, err)
	}
	if got, err := tr.Hold(ctx, project, unit); err != nil || got != port.TrainOutcomeApplied {
		t.Errorf("Hold = %q, %v; want applied", got, err)
	}
	if got, err := tr.Release(ctx, project, unit); err != nil || got != port.TrainOutcomeUnchanged {
		t.Errorf("Release = %q, %v; want unchanged", got, err)
	}
	if err := tr.Pause(ctx, project); err != nil {
		t.Errorf("Pause: %v", err)
	}
	if err := tr.Resume(ctx, project); err != nil {
		t.Errorf("Resume: %v", err)
	}
	checkTrainCalls(t, fake,
		traintest.Call{Method: "Alight", Args: []any{project, unit}},
		traintest.Call{Method: "Hold", Args: []any{project, unit}},
		traintest.Call{Method: "Release", Args: []any{project, unit}},
		traintest.Call{Method: "Pause", Args: []any{project}},
		traintest.Call{Method: "Resume", Args: []any{project}},
	)
}

// TestTrainWaiter checks that the port's change sequence is the Reader's.
func TestTrainWaiter(t *testing.T) {
	t.Parallel()
	ops := &traintest.Fake{
		ChangeSeqFunc:  func() uint64 { return 1 },
		WaitChangeFunc: func(context.Context, uint64) (uint64, error) { return 0, errors.New("the operations' waiter") },
	}
	reads := &traintest.Fake{
		ChangeSeqFunc:  func() uint64 { return 7 },
		WaitChangeFunc: func(_ context.Context, seen uint64) (uint64, error) { return seen + 2, nil },
	}
	tr := NewTrain(ops, reads)
	if got := tr.ChangeSeq(); got != 7 {
		t.Errorf("ChangeSeq = %d, want 7", got)
	}
	if got, err := tr.WaitChange(t.Context(), 7); got != 9 || err != nil {
		t.Errorf("WaitChange(7) = %d, %v; want 9", got, err)
	}
	checkTrainCalls(t, ops)
	checkTrainCalls(t, reads, traintest.Call{Method: "ChangeSeq"}, traintest.Call{Method: "WaitChange", Args: []any{uint64(7)}})
}

// TestTrainInvalidRequests checks that a request value outside train's
// vocabulary is port.ErrInvalidRequest without a call to train.
func TestTrainInvalidRequests(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := &traintest.Fake{}
	tr := NewTrain(fake, fake)
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	submit := port.SubmitRequest{
		Project: project, Unit: unit, Approval: ids.New[ids.ApprovalID](), Target: "main", Priority: port.PriorityNormal,
		Range: port.CommitRange{Base: port.Commit(trainBase), Tip: port.Commit(trainTip)}, BuildLocation: "/srv/w",
	}
	for name, mutate := range map[string]func(*port.SubmitRequest){
		"without a priority":       func(r *port.SubmitRequest) { r.Priority = "" },
		"with an unknown priority": func(r *port.SubmitRequest) { r.Priority = "urgent" },
		"with an unknown step": func(r *port.SubmitRequest) {
			r.Dependencies = []port.TrainDependency{{Unit: ids.New[ids.ItemID](), Until: "started"}}
		},
	} {
		req := submit
		mutate(&req)
		got, err := tr.Submit(ctx, req)
		checkTrainErr(t, "Submit "+name, err, port.ErrInvalidRequest)
		if got != (port.SubmitResult{}) {
			t.Errorf("Submit %s = %+v, want no result", name, got)
		}
	}
	_, err := tr.Update(ctx, port.UpdateRequest{Project: project, Unit: unit, Priority: "bogus"})
	checkTrainErr(t, "Update with an unknown priority", err, port.ErrInvalidRequest)
	_, err = tr.Update(ctx, port.UpdateRequest{
		Project: project, Unit: unit, Priority: port.PriorityHigh,
		Dependencies: []port.TrainDependency{{Unit: ids.New[ids.ItemID]()}},
	})
	checkTrainErr(t, "Update with a dependency without a step", err, port.ErrInvalidRequest)
	_, err = tr.Answer(ctx, port.AnswerRequest{Project: project, Report: 1})
	checkTrainErr(t, "Answer without an answer", err, port.ErrInvalidRequest)
	_, err = tr.Answer(ctx, port.AnswerRequest{Project: project, Report: 1, Answer: &port.RetryAnswer{}})
	checkTrainErr(t, "Answer with a pointer to an answer", err, port.ErrInvalidRequest)
	checkTrainCalls(t, fake)
}

// TestTrainErrorsMap checks that each of train's errors comes back as the
// port's error, the cause kept for errors.Is and no text of train's kept,
// both through the operations and for every error train declares.
func TestTrainErrorsMap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("calls", func(t *testing.T) {
		fake := &traintest.Fake{
			SetParamsFunc: func(context.Context, ids.ProjectID, train.Params) error {
				return fmt.Errorf("%w: params: MaxSegments must be at least 1", train.ErrInvalidRequest)
			},
			SubmitFunc: func(context.Context, train.SubmitRequest) (train.SubmitResult, error) {
				return train.SubmitResult{Outcome: train.OutcomeApplied, Seq: 3}, train.ErrEmptyRange
			},
			UpdateFunc: func(context.Context, train.UpdateRequest) (train.Outcome, error) {
				return train.OutcomeApplied, train.ErrUnitNotSubmitted
			},
			AnswerFunc: func(context.Context, train.AnswerRequest) (train.Outcome, error) {
				return "", &train.NotApplicableError{Reason: train.WaiveRefused}
			},
			AlightFunc: func(context.Context, ids.ProjectID, ids.ItemID) (train.Outcome, error) { return "", train.ErrLanding },
			HoldFunc: func(context.Context, ids.ProjectID, ids.ItemID) (train.Outcome, error) {
				return "", train.ErrOtherActiveEntry
			},
			ReleaseFunc: func(context.Context, ids.ProjectID, ids.ItemID) (train.Outcome, error) {
				return "", train.ErrNotYielded
			},
			PauseFunc:  func(context.Context, ids.ProjectID) error { return train.ErrProjectUnknown },
			ResumeFunc: func(context.Context, ids.ProjectID) error { return fmt.Errorf("resume: %w", context.DeadlineExceeded) },
		}
		tr := NewTrain(fake, fake)
		project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
		err := tr.SetParams(ctx, project, port.TrainParams{})
		checkTrainErr(t, "SetParams refused", err, port.ErrInvalidRequest)
		res, err := tr.Submit(ctx, port.SubmitRequest{Project: project, Unit: unit, Priority: port.PriorityNormal})
		checkTrainErr(t, "Submit of an empty range", err, port.ErrEmptyRange)
		if res != (port.SubmitResult{}) {
			t.Errorf("Submit of an empty range = %+v, want no result", res)
		}
		out, err := tr.Update(ctx, port.UpdateRequest{Project: project, Unit: unit, Priority: port.PriorityNormal})
		checkTrainErr(t, "Update of a unit not submitted", err, port.ErrUnitNotSubmitted)
		if out != "" {
			t.Errorf("Update of a unit not submitted = %q, want no outcome", out)
		}
		_, err = tr.Answer(ctx, port.AnswerRequest{Project: project, Report: 4, Answer: port.WaiveAnswer{Reason: "r"}})
		checkTrainErr(t, "Answer refused", err, port.ErrAnswerNotApplicable)
		var na *port.NotApplicableError
		if !errors.As(err, &na) || na.Reason != port.NotApplicableReasonWaiveRefused {
			t.Errorf("Answer refused: errors.As = %+v", na)
		}
		_, err = tr.Alight(ctx, project, unit)
		checkTrainErr(t, "Alight while landing", err, port.ErrLanding)
		_, err = tr.Hold(ctx, project, unit)
		checkTrainErr(t, "Hold of another entry", err, port.ErrOtherActiveEntry)
		_, err = tr.Release(ctx, project, unit)
		checkTrainErr(t, "Release not yielded", err, port.ErrNotYielded)
		err = tr.Pause(ctx, project)
		checkTrainErr(t, "Pause of an unknown project", err, port.ErrProjectUnknown)
		err = tr.Resume(ctx, project)
		checkTrainErr(t, "Resume timed out", err, nil)
		if !errors.Is(err, context.DeadlineExceeded) {
			t.Errorf("Resume timed out = %v, want context.DeadlineExceeded kept", err)
		}
	})

	t.Run("declared", func(t *testing.T) {
		for _, c := range []struct {
			in   error
			want error
		}{
			{fmt.Errorf("%w: submit: BuildLocation /home/someone is not clean", train.ErrInvalidRequest), port.ErrInvalidRequest},
			{fmt.Errorf("read /var/lib/x: %w", train.ErrProjectUnknown), port.ErrProjectUnknown},
			{train.ErrEmptyRange, port.ErrEmptyRange},
			{train.ErrUnitNotSubmitted, port.ErrUnitNotSubmitted},
			{train.ErrOtherActiveEntry, port.ErrOtherActiveEntry},
			{train.ErrNotYielded, port.ErrNotYielded},
			{train.ErrReportUnknown, port.ErrReportUnknown},
			{train.ErrReportAnsweredDifferently, port.ErrReportAnsweredDifferently},
			{train.ErrAnswerNotApplicable, port.ErrAnswerNotApplicable},
			{train.ErrLanding, port.ErrLanding},
			{&train.NotApplicableError{Reason: train.NotRetryable}, port.ErrAnswerNotApplicable},
			{&train.NotApplicableError{Reason: "unheard-of"}, port.ErrAnswerNotApplicable},
			{errors.New("database is locked: /var/lib/deepflow.db"), nil},
			{fmt.Errorf("query: %w", context.Canceled), nil},
		} {
			got := trainErr("answer", c.in)
			checkTrainErr(t, c.in.Error(), got, c.want)
			if !errors.Is(got, c.in) {
				t.Errorf("%v: the cause is not kept: %v", c.in, got)
			}
			if text := got.Error(); strings.Contains(text, "/home") || strings.Contains(text, "/var") ||
				strings.Contains(text, "train: ") || strings.Contains(text, "unheard-of") {
				t.Errorf("%v: text %q keeps train's text", c.in, text)
			}
		}
		for _, r := range []train.NotApplicableReason{
			train.NotAcceptedForReason, train.NotRetryable, train.WaiveIncomplete, train.WaiveRefused,
		} {
			var pe *port.NotApplicableError
			if err := trainErr("answer", &train.NotApplicableError{Reason: r}); !errors.As(err, &pe) ||
				string(pe.Reason) != string(r) {
				t.Errorf("not applicable for %s: errors.As = %+v", r, pe)
			}
		}
		var pe *port.NotApplicableError
		if err := trainErr("answer", &train.NotApplicableError{Reason: "unheard-of"}); errors.As(err, &pe) {
			t.Errorf("not applicable for an unknown reason: errors.As = %+v, want only the sentinel", pe)
		}
		if err := trainErr("answer", nil); err != nil {
			t.Errorf("trainErr(nil) = %v", err)
		}
	})
}

// TestTrainUnknownOutcome checks that an outcome train returns outside the
// port's vocabulary fails the call, naming only the category, with no result
// and neither a rejection nor an invalid request.
func TestTrainUnknownOutcome(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := &traintest.Fake{
		SubmitFunc: func(context.Context, train.SubmitRequest) (train.SubmitResult, error) {
			return train.SubmitResult{Outcome: "queued", Entry: "entry-1", Seq: 3}, nil
		},
		HoldFunc: func(context.Context, ids.ProjectID, ids.ItemID) (train.Outcome, error) { return "deferred", nil },
	}
	tr := NewTrain(fake, fake)
	project, unit := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	res, err := tr.Submit(ctx, port.SubmitRequest{Project: project, Unit: unit, Priority: port.PriorityNormal})
	checkTrainErr(t, "Submit answered queued", err, nil)
	const want = "flow train adapter: train returned an unknown train outcome"
	if res != (port.SubmitResult{}) || err == nil || err.Error() != want {
		t.Errorf("Submit answered queued = %+v, %v; want no result and %q", res, err, want)
	}
	out, err := tr.Hold(ctx, project, unit)
	checkTrainErr(t, "Hold answered deferred", err, nil)
	if out != "" || err == nil || err.Error() != want {
		t.Errorf("Hold answered deferred = %q, %v; want no outcome and %q", out, err, want)
	}
}
