package agent

import (
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
)

type enum interface {
	~string
	Valid() bool
}

func checkEnum[T enum](t *testing.T, name string, parse func(string) (T, error), all ...T) {
	t.Helper()
	for _, v := range all {
		if !v.Valid() {
			t.Errorf("%s %q: Valid is false", name, v)
		}
		got, err := parse(string(v))
		if err != nil || got != v {
			t.Errorf("%s %q: Parse = %q, %v", name, v, got, err)
		}
		for _, bad := range []string{"", "no-such-value", strings.ToUpper(string(v)), " " + string(v)} {
			if _, err := parse(bad); !errors.Is(err, ErrInvalidRequest) {
				t.Errorf("%s: Parse(%q) error = %v, want ErrInvalidRequest", name, bad, err)
			}
		}
	}
	var zero T
	if zero.Valid() {
		t.Errorf("%s: zero value is valid", name)
	}
}

func TestEnumTextRoundTrip(t *testing.T) {
	checkEnum(t, "SessionKind", ParseSessionKind, KindArchitect, KindEngineer, KindReviewer, KindTriager, KindDispatcher, KindAssistant)
	checkEnum(t, "SessionState", ParseSessionState, SessionIdle, SessionRunning, SessionEnded)
	checkEnum(t, "Layer", ParseLayer, LayerUnit, LayerTask, LayerProject, LayerService)
	checkEnum(t, "EndedArchitectMode", ParseEndedArchitectMode, EndedReplyOnly, EndedReopen)
	checkEnum(t, "OutcomeKind", ParseOutcomeKind, OutcomeNotStarted, OutcomeStopped, OutcomeLost, OutcomeLoginExpired,
		OutcomeRateLimited, OutcomeServerError, OutcomeNoResult, OutcomeInvalidResult, OutcomeValidResult)
	checkEnum(t, "NotStartedReason", ParseNotStartedReason, NotStartedCredentialsMissing, NotStartedNoCapacity,
		NotStartedBackendUnreachable, NotStartedImageUnusable, NotStartedSandboxUnavailable)
	checkEnum(t, "UsageSource", ParseUsageSource, UsageSourceTotal, UsageSourceBackfill)
	checkEnum(t, "AnswerSource", ParseAnswerSource, AnswerFromRun, AnswerFromEngine, AnswerFromUser)
	checkEnum(t, "MessagePurpose", ParseMessagePurpose, PurposeFirstInput, PurposeUser, PurposeStop)
	checkEnum(t, "Delivery", ParseDelivery, DeliveryWritten, DeliveryUnknown, DeliveryConfirmed, DeliveryNotDelivered)
	checkEnum(t, "ChangeKind", ParseChangeKind, ChangeOutcome, ChangeQuestionAsked, ChangeQuestionAnswered,
		ChangeMessageConfirmed, ChangeSessionEnded)
	checkEnum(t, "OutputStream", ParseOutputStream, OutputStdout, OutputStderr)
	checkEnum(t, "LiveItemKind", ParseLiveItemKind, LiveText, LiveToolCall)
	checkEnum(t, "CommandResult", ParseCommandResult, CommandSuccess, CommandFailure, CommandUnknown)
}

func TestOwnerValidFor(t *testing.T) {
	p := ids.New[ids.ProjectID]()
	item := ids.New[ids.ItemID]()
	sub := ids.New[ids.SubmissionID]()
	rep := ids.New[ids.ReportID]()
	conv := ids.New[ids.ConversationID]()

	valid := []struct {
		kind  SessionKind
		owner Owner
	}{
		{KindArchitect, Owner{Project: p, Item: item}},
		{KindEngineer, Owner{Project: p, Item: item}},
		{KindReviewer, Owner{Project: p, Item: item, Submission: sub}},
		{KindTriager, Owner{Project: p, Report: rep}},
		{KindDispatcher, Owner{Project: p}},
		{KindAssistant, Owner{Conversation: conv, Project: p}},
		{KindAssistant, Owner{Conversation: conv}},
	}
	for _, c := range valid {
		if err := c.owner.ValidFor(c.kind); err != nil {
			t.Errorf("%s %+v: %v", c.kind, c.owner, err)
		}
	}

	invalidCases := []struct {
		name  string
		kind  SessionKind
		owner Owner
		field string
	}{
		{"architect without project", KindArchitect, Owner{Item: item}, "Project"},
		{"architect without item", KindArchitect, Owner{Project: p}, "Item"},
		{"architect with report", KindArchitect, Owner{Project: p, Item: item, Report: rep}, "Report"},
		{"engineer with submission", KindEngineer, Owner{Project: p, Item: item, Submission: sub}, "Submission"},
		{"reviewer without submission", KindReviewer, Owner{Project: p, Item: item}, "Submission"},
		{"reviewer without item", KindReviewer, Owner{Project: p, Submission: sub}, "Item"},
		{"triager without report", KindTriager, Owner{Project: p}, "Report"},
		{"triager with item", KindTriager, Owner{Project: p, Report: rep, Item: item}, "Item"},
		{"dispatcher without project", KindDispatcher, Owner{}, "Project"},
		{"dispatcher with conversation", KindDispatcher, Owner{Project: p, Conversation: conv}, "Conversation"},
		{"assistant without conversation", KindAssistant, Owner{Project: p}, "Conversation"},
		{"assistant with item", KindAssistant, Owner{Conversation: conv, Item: item}, "Item"},
		{"assistant with report", KindAssistant, Owner{Conversation: conv, Report: rep}, "Report"},
		{"invalid kind", "", Owner{Project: p}, "kind"},
	}
	for _, c := range invalidCases {
		err := c.owner.ValidFor(c.kind)
		if !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("%s: error = %v, want ErrInvalidRequest", c.name, err)
			continue
		}
		if !strings.Contains(err.Error(), c.field) {
			t.Errorf("%s: error %q does not name %s", c.name, err, c.field)
		}
	}
}

func TestLayerOf(t *testing.T) {
	p := ids.New[ids.ProjectID]()
	cases := []struct {
		kind  SessionKind
		owner Owner
		want  Layer
	}{
		{KindEngineer, Owner{}, LayerUnit},
		{KindReviewer, Owner{}, LayerUnit},
		{KindArchitect, Owner{}, LayerTask},
		{KindTriager, Owner{}, LayerProject},
		{KindDispatcher, Owner{}, LayerProject},
		{KindAssistant, Owner{Project: p}, LayerProject},
		{KindAssistant, Owner{}, LayerService},
		{"", Owner{}, ""},
	}
	for _, c := range cases {
		if got := LayerOf(c.kind, c.owner); got != c.want {
			t.Errorf("LayerOf(%q, %+v) = %q, want %q", c.kind, c.owner, got, c.want)
		}
	}
}

func TestChangeStreamText(t *testing.T) {
	p := ids.New[ids.ProjectID]()
	s := ProjectStream(p)
	if string(s) != "project:"+string(p) {
		t.Fatalf("ProjectStream text = %q", s)
	}
	for _, in := range []ChangeStream{s, AssistantStream} {
		got, err := ParseChangeStream(string(in))
		if err != nil || got != in {
			t.Errorf("ParseChangeStream(%q) = %q, %v", in, got, err)
		}
	}
	if got, ok := s.Project(); !ok || got != p {
		t.Errorf("Project() = %q, %v", got, ok)
	}
	if _, ok := AssistantStream.Project(); ok {
		t.Error("assistant stream has a project")
	}
	for _, bad := range []string{"", "project:", "project:abc", "project:" + strings.ToUpper(string(p)), "Assistant", "assistant:x", string(p)} {
		if _, err := ParseChangeStream(bad); !errors.Is(err, ErrInvalidRequest) {
			t.Errorf("ParseChangeStream(%q) error = %v", bad, err)
		}
	}
}

func TestAgentIdentifiersParse(t *testing.T) {
	parsers := map[string]func(string) error{
		"message":  func(s string) error { _, err := ParseMessageID(s); return err },
		"question": func(s string) error { _, err := ParseQuestionID(s); return err },
	}
	for name, parse := range parsers {
		for _, ok := range []string{"m-1", strings.Repeat("a", 255), "héllo"} {
			if err := parse(ok); err != nil {
				t.Errorf("%s %q: %v", name, ok, err)
			}
		}
		for _, bad := range []string{"", strings.Repeat("a", 256), " ", "a b", "a\tb", "a\x00b", "a\xffb"} {
			err := parse(bad)
			if !errors.Is(err, ErrInvalidRequest) || !errors.Is(err, ids.ErrInvalid) {
				t.Errorf("%s %q: error = %v", name, bad, err)
			}
		}
	}
	if m, _ := ParseMessageID("m-1"); m != "m-1" {
		t.Errorf("ParseMessageID = %q", m)
	}
}

func TestEnumValuesListEveryConstant(t *testing.T) {
	checkValues(t, "SessionKinds", SessionKinds, KindArchitect, KindEngineer, KindReviewer, KindTriager, KindDispatcher, KindAssistant)
	checkValues(t, "SessionStates", SessionStates, SessionIdle, SessionRunning, SessionEnded)
	checkValues(t, "OutcomeKinds", OutcomeKinds, OutcomeNotStarted, OutcomeStopped, OutcomeLost, OutcomeLoginExpired,
		OutcomeRateLimited, OutcomeServerError, OutcomeNoResult, OutcomeInvalidResult, OutcomeValidResult)
	checkValues(t, "MessagePurposes", MessagePurposes, PurposeFirstInput, PurposeUser, PurposeStop)
	checkValues(t, "ChangeKinds", ChangeKinds, ChangeOutcome, ChangeQuestionAsked, ChangeQuestionAnswered,
		ChangeMessageConfirmed, ChangeSessionEnded)
}

func checkValues[T enum](t *testing.T, name string, values func() []T, want ...T) {
	t.Helper()
	got := values()
	if !slices.Equal(got, want) {
		t.Errorf("%s = %q, want %q", name, got, want)
	}
	got[0] = "mutated"
	if again := values(); !slices.Equal(again, want) {
		t.Errorf("%s after the caller changed a result = %q, want %q", name, again, want)
	}
}
