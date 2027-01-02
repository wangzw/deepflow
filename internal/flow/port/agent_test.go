package port

import (
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// The texts are those of IF-0187-4, which repeats IF-0070-1.
func TestAgentEnumTexts(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("SessionKind", ParseSessionKind,
		"architect", "engineer", "reviewer", "triager", "dispatcher", "assistant"))
	checkEnum(t, enumOf("SessionState", ParseSessionState, "idle", "running", "ended"))
	checkEnum(t, enumOf("OutcomeKind", ParseOutcomeKind,
		"not_started", "stopped", "lost", "login_expired", "rate_limited", "server_error",
		"no_result", "invalid_result", "valid_result"))
	checkEnum(t, enumOf("NotStartedReason", ParseNotStartedReason,
		"credentials_missing", "no_capacity", "backend_unreachable", "image_unusable", "sandbox_unavailable"))
	checkEnum(t, enumOf("EndedArchitectMode", ParseEndedArchitectMode, "reply_only", "reopen"))
	checkEnum(t, enumOf("Delivery", ParseDelivery, "written", "unknown", "confirmed", "not_delivered"))
	checkEnum(t, enumOf("AnswerSource", ParseAnswerSource, "run", "engine", "user"))
	checkEnum(t, enumOf("RunChangeKind", ParseRunChangeKind,
		"outcome", "question_asked", "question_answered", "message_confirmed", "session_ended"))

	if _, err := ParseMessageID(""); !errors.Is(err, ErrInvalid) {
		t.Errorf("ParseMessageID(empty) error = %v, want ErrInvalid", err)
	}
	if _, err := ParseQuestionID("a b"); !errors.Is(err, ErrInvalid) {
		t.Errorf("ParseQuestionID(blank) error = %v, want ErrInvalid", err)
	}
	if m, err := ParseMessageID("m-1"); err != nil || m != "m-1" {
		t.Errorf("ParseMessageID(m-1) = %q, %v", m, err)
	}
	if q, err := ParseQuestionID("q-1"); err != nil || q != "q-1" {
		t.Errorf("ParseQuestionID(q-1) = %q, %v", q, err)
	}
}

func TestChangeStream(t *testing.T) {
	t.Parallel()
	s := ProjectStream("p1")
	if s != "project:p1" {
		t.Fatalf("ProjectStream(p1) = %q, want project:p1", s)
	}
	if p, ok := s.Project(); !ok || p != ids.ProjectID("p1") {
		t.Errorf("Project() = %q, %v, want p1, true", p, ok)
	}
	for _, bad := range []ChangeStream{AssistantStream, "project:", "", "other:p1"} {
		if p, ok := bad.Project(); ok {
			t.Errorf("%q.Project() = %q, true, want false", bad, p)
		}
	}
	if AssistantStream != "assistant" {
		t.Errorf("AssistantStream = %q", AssistantStream)
	}
	for s, want := range map[ChangeStream]bool{s: true, AssistantStream: true, "project:": false, "": false} {
		if s.Valid() != want {
			t.Errorf("%q.Valid() = %v, want %v", s, s.Valid(), want)
		}
	}
}

func TestNotStartedError(t *testing.T) {
	t.Parallel()
	err := &NotStartedError{
		Session: "s1", Run: "r1", Reason: NotStartedCredentialsMissing,
		MissingCredentials: []string{"github"}, Detail: "no token",
	}
	wrapped := fmt.Errorf("start: %w", err)
	if !errors.Is(wrapped, ErrNotStarted) {
		t.Error("wrapped *NotStartedError is not ErrNotStarted")
	}
	var got *NotStartedError
	if !errors.As(wrapped, &got) || got.Reason != NotStartedCredentialsMissing || got.Run != "r1" {
		t.Errorf("errors.As = %+v", got)
	}
	for _, other := range []error{
		ErrInvalidRequest, ErrUnknownSession, ErrUnknownRun, ErrUnknownQuestion,
		ErrSessionRunning, ErrSessionEnded, ErrKindNotAllowed, ErrKeyConflict, ErrNotDelivered,
	} {
		if errors.Is(wrapped, other) {
			t.Errorf("*NotStartedError is also %v", other)
		}
	}
	for _, want := range []string{"credentials_missing", "s1", "r1", "github", "no token"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("Error() = %q, missing %q", err.Error(), want)
		}
	}
}

// The texts are those of IF-0187-5, which repeats IF-0082-2.
func TestTelemetryEnumTexts(t *testing.T) {
	t.Parallel()
	checkEnum(t, enumOf("CompletionState", ParseCompletionState, "pending", "intact", "filled", "incomplete"))
	checkEnum(t, enumOf("CommandResult", ParseCommandResult, "success", "failure", "unknown"))
	checkEnum(t, enumOf("CommandSource", ParseCommandSource, "telemetry", "transcript"))
	for s, want := range map[CompletionState]bool{
		CompletionPending: false, CompletionIntact: true, CompletionFilled: true,
		CompletionIncomplete: true, "": false, "bogus": false,
	} {
		if s.Final() != want {
			t.Errorf("%q.Final() = %v, want %v", s, s.Final(), want)
		}
	}
}
