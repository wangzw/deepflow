package port

import (
	"errors"
	"fmt"
	"testing"
)

// The texts are those of IF-0187-6, which repeats IF-0057-1, IF-0057-2 and IF-0057-5.
func TestTrainEnumTexts(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("TrainStep", ParseTrainStep, "boarded", "landed"))
	checkEnum(t, enumOf("TrainOutcome", ParseTrainOutcome, "applied", "unchanged", "landed", "alighted", "as-rebuild"))
	checkEnum(t, enumOf("ReportKind", ParseReportKind, "needs-author", "needs-judgement"))
	checkEnum(t, enumOf("ReportReason", ParseReportReason,
		"replay-conflict", "basic-check-failed", "check-failed-related", "check-failed-unrelated",
		"check-not-retryable", "retry-limit", "landing-rejected", "content-on-base",
		"local-step-failures", "check-request-closed", "target-missing"))
	checkEnum(t, enumOf("VoidReason", ParseVoidReason,
		"cascaded", "displaced-by-urgent", "yielded-to-priority", "target-changed", "branch-changed",
		"waived-landing-rejected", "dependency-unmet", "urgent-rebuild", "answered", "failure-deadline",
		"check-request-closed", "target-missing", "alighted"))
	checkEnum(t, enumOf("FailureClass", ParseFailureClass, "test-or-code", "cancelled", "timeout", "not-started"))
	checkEnum(t, enumOf("AnswerKind", ParseAnswerKind,
		"fix", "retry", "waive", "wait-ahead", "rebuild", "land-as-landed"))
	checkEnum(t, enumOf("TrainEventKind", ParseTrainEventKind,
		"boarded", "voided", "landed", "needs-author", "needs-judgement", "yielded", "target-broken",
		"target-recovered", "landed-content-gone", "sandbox-unusable"))
	checkEnum(t, enumOf("EntryNext", ParseEntryNext, "queued", "awaiting-answer", "ended"))
	checkEnum(t, enumOf("YieldCause", ParseYieldCause, "hold", "alight"))
	checkEnum(t, enumOf("SandboxCause", ParseSandboxCause, "mount-rejected", "credentials-missing"))
	checkEnum(t, enumOf("EntryState", ParseEntryState,
		"queued", "building", "on-train", "awaiting-answer", "landed", "alighted"))
	checkEnum(t, enumOf("NotApplicableReason", ParseNotApplicableReason,
		"not-accepted-for-reason", "not-retryable", "waive-incomplete", "waive-refused"))
}

func TestTrainPayloadKinds(t *testing.T) {
	t.Parallel()
	byKind := map[TrainEventKind]TrainPayload{
		TrainEventBoarded:           BoardedPayload{},
		TrainEventVoided:            VoidedPayload{},
		TrainEventLanded:            LandedPayload{},
		TrainEventYielded:           YieldedPayload{},
		TrainEventTargetBroken:      TargetBrokenPayload{},
		TrainEventTargetRecovered:   TargetRecoveredPayload{},
		TrainEventLandedContentGone: LandedContentGonePayload{},
		TrainEventSandboxUnusable:   SandboxUnusablePayload{},
		TrainEventNeedsAuthor:       ReportPayload{ReportKind: ReportKindNeedsAuthor},
		TrainEventNeedsJudgement:    ReportPayload{ReportKind: ReportKindNeedsJudgement},
	}
	for _, k := range TrainEventKind("").Values() {
		p, ok := byKind[k]
		if !ok {
			t.Errorf("no payload type for %q", k)
			continue
		}
		if p.Kind() != k {
			t.Errorf("payload %T has Kind %q, want %q", p, p.Kind(), k)
		}
	}
	if len(byKind) != len(TrainEventKind("").Values()) {
		t.Errorf("%d payload rows for %d event kinds", len(byKind), len(TrainEventKind("").Values()))
	}
}

func TestTrainAnswerKinds(t *testing.T) {
	t.Parallel()
	answers := map[AnswerKind]TrainAnswer{
		AnswerKindFix:          FixAnswer{},
		AnswerKindRetry:        RetryAnswer{},
		AnswerKindWaive:        WaiveAnswer{},
		AnswerKindWaitAhead:    WaitAheadAnswer{},
		AnswerKindRebuild:      RebuildAnswer{},
		AnswerKindLandAsLanded: LandAsLandedAnswer{},
	}
	for _, k := range AnswerKind("").Values() {
		a, ok := answers[k]
		if !ok {
			t.Errorf("no answer type for %q", k)
			continue
		}
		if a.Kind() != k {
			t.Errorf("answer %T has Kind %q, want %q", a, a.Kind(), k)
		}
	}
	if len(answers) != len(AnswerKind("").Values()) {
		t.Errorf("%d answer rows for %d kinds", len(answers), len(AnswerKind("").Values()))
	}
}

func TestTrainRejections(t *testing.T) {
	t.Parallel()
	rejections := map[string]error{
		"ErrProjectUnknown":            ErrProjectUnknown,
		"ErrEmptyRange":                ErrEmptyRange,
		"ErrUnitNotSubmitted":          ErrUnitNotSubmitted,
		"ErrOtherActiveEntry":          ErrOtherActiveEntry,
		"ErrNotYielded":                ErrNotYielded,
		"ErrReportUnknown":             ErrReportUnknown,
		"ErrReportAnsweredDifferently": ErrReportAnsweredDifferently,
		"ErrAnswerNotApplicable":       ErrAnswerNotApplicable,
		"ErrLanding":                   ErrLanding,
	}
	for name, err := range rejections {
		if !IsRejection(err) {
			t.Errorf("IsRejection(%s) = false", name)
		}
		if !IsRejection(fmt.Errorf("call: %w", err)) {
			t.Errorf("IsRejection(wrapped %s) = false", name)
		}
	}
	for name, err := range map[string]error{
		"ErrInvalidRequest": ErrInvalidRequest,
		"ErrInvalid":        ErrInvalid,
		"ErrNotStarted":     ErrNotStarted,
		"other":             errors.New("connection lost"),
	} {
		if IsRejection(err) {
			t.Errorf("IsRejection(%s) = true", name)
		}
	}
	if IsRejection(nil) {
		t.Error("IsRejection(nil) = true")
	}

	err := fmt.Errorf("answer: %w", &NotApplicableError{Reason: NotApplicableReasonNotRetryable})
	if !errors.Is(err, ErrAnswerNotApplicable) || !IsRejection(err) {
		t.Errorf("NotApplicableError is not a rejection: %v", err)
	}
	var na *NotApplicableError
	if !errors.As(err, &na) || na.Reason != NotApplicableReasonNotRetryable {
		t.Errorf("errors.As = %v, %v", na, errors.As(err, &na))
	}
	if got := na.Error(); got != "port: answer does not apply to the train report: not-retryable" {
		t.Errorf("Error() = %q", got)
	}
}

// TestTrainNotRestored checks that the two values that tell a hand-over
// without the restore it needs carry the flag.
func TestTrainNotRestored(t *testing.T) {
	t.Parallel()
	if !(YieldedPayload{Cause: YieldCauseHold, NotRestored: true}).NotRestored {
		t.Error("YieldedPayload.NotRestored is not kept")
	}
	if !(Evidence{NotRestored: true}).NotRestored {
		t.Error("Evidence.NotRestored is not kept")
	}
}
