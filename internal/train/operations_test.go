package train

import (
	"errors"
	"strings"
	"testing"
)

const (
	testProject  = "11111111-1111-4111-8111-111111111111"
	testUnit     = "22222222-2222-4222-8222-222222222222"
	testOther    = "33333333-3333-4333-8333-333333333333"
	testApproval = "44444444-4444-4444-8444-444444444444"
	testRun      = "55555555-5555-4555-8555-555555555555"
	commitA      = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	commitB      = "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb"
	commitC      = "cccccccccccccccccccccccccccccccccccccccc"
)

func validSubmit() SubmitRequest {
	return SubmitRequest{
		Project:       testProject,
		Unit:          testUnit,
		Approval:      testApproval,
		Target:        "main",
		Priority:      PriorityNormal,
		Range:         CommitRange{From: commitA, To: commitB},
		Dependencies:  []Dependency{{Unit: testOther, Until: StepLanded}},
		BuildLocation: "/work/tree",
	}
}

func TestRejectionsAreDistinct(t *testing.T) {
	rejections := []error{
		ErrProjectUnknown, ErrEmptyRange, ErrUnitNotSubmitted, ErrOtherActiveEntry,
		ErrNotYielded, ErrReportUnknown, ErrReportAnsweredDifferently,
		ErrAnswerNotApplicable, ErrLanding,
	}
	for i, a := range rejections {
		for j, b := range rejections {
			if got := errors.Is(a, b); got != (i == j) {
				t.Errorf("errors.Is(%v, %v) = %v", a, b, got)
			}
		}
		if !IsRejection(a) {
			t.Errorf("IsRejection(%v) = false", a)
		}
	}
	for _, err := range []error{
		ErrInvalidRequest,
		errors.Join(errors.New("x"), ErrInvalidRequest),
		errors.New("unrelated"),
		nil,
	} {
		if IsRejection(err) {
			t.Errorf("IsRejection(%v) = true", err)
		}
	}
	if !IsRejection(&NotApplicableError{Reason: WaiveRefused}) {
		t.Error("a NotApplicableError is a rejection")
	}

	err := &NotApplicableError{Reason: NotRetryable}
	if !errors.Is(err, ErrAnswerNotApplicable) {
		t.Error("NotApplicableError does not unwrap to ErrAnswerNotApplicable")
	}
	if !strings.Contains(err.Error(), string(NotRetryable)) {
		t.Errorf("message %q does not name the reason", err.Error())
	}
	want := map[NotApplicableReason]string{
		NotAcceptedForReason: "not-accepted-for-reason",
		NotRetryable:         "not-retryable",
		WaiveIncomplete:      "waive-incomplete",
		WaiveRefused:         "waive-refused",
	}
	for r, s := range want {
		if string(r) != s {
			t.Errorf("reason %q, want %q", r, s)
		}
	}
}

func TestSubmitRequestValidate(t *testing.T) {
	if err := validSubmit().Validate(); err != nil {
		t.Fatalf("valid request: %v", err)
	}
	sha256 := strings.Repeat("a", 64)
	ok := validSubmit()
	ok.Range.To = Commit(sha256)
	ok.Dependencies = nil
	if err := ok.Validate(); err != nil {
		t.Fatalf("64-character commit: %v", err)
	}

	tests := []struct {
		name   string
		mutate func(*SubmitRequest)
		field  string
	}{
		{"project", func(r *SubmitRequest) { r.Project = "p" }, "Project"},
		{"unit", func(r *SubmitRequest) { r.Unit = "" }, "Unit"},
		{"approval", func(r *SubmitRequest) { r.Approval = "A" }, "Approval"},
		{"empty target", func(r *SubmitRequest) { r.Target = "" }, "Target"},
		{"target space", func(r *SubmitRequest) { r.Target = "a b" }, "Target"},
		{"target control", func(r *SubmitRequest) { r.Target = "a\nb" }, "Target"},
		{"priority", func(r *SubmitRequest) { r.Priority = "" }, "Priority"},
		{"from short", func(r *SubmitRequest) { r.Range.From = "abc" }, "Range.From"},
		{"to upper case", func(r *SubmitRequest) { r.Range.To = Commit(strings.Repeat("A", 40)) }, "Range.To"},
		{"dependency unit", func(r *SubmitRequest) { r.Dependencies[0].Unit = "x" }, "Dependencies[0].Unit"},
		{"dependency step", func(r *SubmitRequest) { r.Dependencies[0].Until = "approved" }, "Dependencies[0].Until"},
		{"dependency on itself", func(r *SubmitRequest) { r.Dependencies[0].Unit = testUnit }, "depends on the unit itself"},
		{"dependency twice", func(r *SubmitRequest) {
			r.Dependencies = append(r.Dependencies, Dependency{Unit: testOther, Until: StepBoarded})
		}, "Dependencies[1] repeats"},
		{"relative location", func(r *SubmitRequest) { r.BuildLocation = "work/tree" }, "BuildLocation"},
		{"unclean location", func(r *SubmitRequest) { r.BuildLocation = "/work/../tree" }, "BuildLocation"},
		{"empty location", func(r *SubmitRequest) { r.BuildLocation = "" }, "BuildLocation"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := validSubmit()
			r.Dependencies = append([]Dependency(nil), r.Dependencies...)
			tc.mutate(&r)
			err := r.Validate()
			if !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err %q does not name %q", err, tc.field)
			}
		})
	}

	t.Run("names every offending field", func(t *testing.T) {
		r := validSubmit()
		r.Project, r.Target, r.BuildLocation = "", "", "rel"
		err := r.Validate()
		for _, f := range []string{"Project", "Target", "BuildLocation"} {
			if !strings.Contains(err.Error(), f) {
				t.Errorf("err %q does not name %s", err, f)
			}
		}
	})
	t.Run("empty range", func(t *testing.T) {
		r := validSubmit()
		r.Range.To = r.Range.From
		if err := r.Validate(); !errors.Is(err, ErrEmptyRange) || errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("err = %v, want ErrEmptyRange", err)
		}
	})
	t.Run("malformed commit comes before empty range", func(t *testing.T) {
		r := validSubmit()
		r.Range = CommitRange{From: "x", To: "x"}
		if err := r.Validate(); !errors.Is(err, ErrInvalidRequest) {
			t.Fatalf("err = %v, want ErrInvalidRequest", err)
		}
	})
}

func TestUpdateRequestValidate(t *testing.T) {
	valid := func() UpdateRequest {
		return UpdateRequest{
			Project:      testProject,
			Unit:         testUnit,
			Priority:     PriorityHigh,
			Dependencies: []Dependency{{Unit: testOther, Until: StepBoarded}},
		}
	}
	if err := valid().Validate(); err != nil {
		t.Fatalf("valid request: %v", err)
	}
	tests := []struct {
		name   string
		mutate func(*UpdateRequest)
		field  string
	}{
		{"project", func(r *UpdateRequest) { r.Project = "p" }, "Project"},
		{"unit", func(r *UpdateRequest) { r.Unit = "" }, "Unit"},
		{"priority", func(r *UpdateRequest) { r.Priority = "low" }, "Priority"},
		{"dependency step", func(r *UpdateRequest) { r.Dependencies[0].Until = "" }, "Dependencies[0].Until"},
		{"dependency on itself", func(r *UpdateRequest) { r.Dependencies[0].Unit = testUnit }, "depends on the unit itself"},
		{"dependency twice", func(r *UpdateRequest) {
			r.Dependencies = append(r.Dependencies, r.Dependencies[0])
		}, "repeats"},
	}
	for _, tc := range tests {
		t.Run(tc.name, func(t *testing.T) {
			r := valid()
			tc.mutate(&r)
			err := r.Validate()
			if !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err %q does not name %q", err, tc.field)
			}
		})
	}
}

func TestAnswerRequestValidate(t *testing.T) {
	req := func(a Answer) AnswerRequest {
		return AnswerRequest{Project: testProject, Report: 1, Answer: a}
	}
	for _, a := range []Answer{
		FixAnswer{Base: commitA, Tip: commitB, Fixes: []Commit{commitB, commitC}},
		FixAnswer{Base: commitA, Tip: commitB},
		RetryAnswer{},
		WaiveAnswer{Reason: "accepted risk", By: testRun},
		WaitAheadAnswer{},
		RebuildAnswer{},
		LandAsLandedAnswer{},
	} {
		if err := req(a).Validate(); err != nil {
			t.Errorf("%s: %v", a.Kind(), err)
		}
	}
	kinds := map[Answer]AnswerKind{
		RetryAnswer{}: AnswerRetry, WaitAheadAnswer{}: AnswerWaitAhead,
		RebuildAnswer{}: AnswerRebuild, LandAsLandedAnswer{}: AnswerLandAsLanded,
		WaiveAnswer{}: AnswerWaive,
	}
	for a, k := range kinds {
		if a.Kind() != k {
			t.Errorf("%T.Kind() = %q, want %q", a, a.Kind(), k)
		}
	}
	if (FixAnswer{}).Kind() != AnswerFix {
		t.Error("FixAnswer kind")
	}

	invalid := []struct {
		name  string
		r     AnswerRequest
		field string
	}{
		{"project", AnswerRequest{Project: "p", Report: 1, Answer: RetryAnswer{}}, "Project"},
		{"nil answer", req(nil), "Answer is nil"},
		{"pointer answer", req(&RetryAnswer{}), "unsupported type"},
		{"fix base", req(FixAnswer{Base: "a", Tip: commitB}), "Answer.Base"},
		{"fix tip", req(FixAnswer{Base: commitA, Tip: "b"}), "Answer.Tip"},
		{"fix tip equals base", req(FixAnswer{Base: commitA, Tip: commitA}), "equals"},
		{"fix commit", req(FixAnswer{Base: commitA, Tip: commitB, Fixes: []Commit{"z"}}), "Fixes[0]"},
		{"fix repeated", req(FixAnswer{Base: commitA, Tip: commitB, Fixes: []Commit{commitC, commitC}}), "Fixes[1] repeats"},
		{"waive by", req(WaiveAnswer{Reason: "r", By: "run"}), "Answer.By"},
	}
	for _, tc := range invalid {
		t.Run(tc.name, func(t *testing.T) {
			err := tc.r.Validate()
			if !errors.Is(err, ErrInvalidRequest) {
				t.Fatalf("err = %v, want ErrInvalidRequest", err)
			}
			if !strings.Contains(err.Error(), tc.field) {
				t.Errorf("err %q does not name %q", err, tc.field)
			}
		})
	}

	for name, a := range map[string]WaiveAnswer{
		"blank reason": {Reason: "  \t", By: testRun},
		"empty by":     {Reason: "r"},
	} {
		t.Run(name, func(t *testing.T) {
			err := req(a).Validate()
			var na *NotApplicableError
			if !errors.As(err, &na) || na.Reason != WaiveIncomplete {
				t.Fatalf("err = %v, want WaiveIncomplete", err)
			}
			if errors.Is(err, ErrInvalidRequest) {
				t.Error("an incomplete waive is not ErrInvalidRequest")
			}
		})
	}
}
