package assembly

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/agenttest"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// agentCallerTx stands for a caller's transaction; the doubles never use it.
var agentCallerTx = &gorm.DB{}

var agentPortErrors = []error{
	port.ErrInvalidRequest, port.ErrUnknownSession, port.ErrUnknownRun, port.ErrUnknownQuestion,
	port.ErrSessionRunning, port.ErrSessionEnded, port.ErrKindNotAllowed, port.ErrKeyConflict,
	port.ErrNotStarted, port.ErrNotDelivered,
}

func checkAgentEnum[P, A ~string](t *testing.T, e agentEnum[P, A], ports []P, agents []A) {
	t.Helper()
	if len(ports) != len(agents) || len(e.toAgent) != len(ports) || len(e.toPort) != len(agents) {
		t.Errorf("%s: %d port values, %d agent values, table %d and %d entries",
			e.name, len(ports), len(agents), len(e.toAgent), len(e.toPort))
	}
	for _, p := range ports {
		if a, ok := e.toAgent[p]; !ok || string(a) != string(p) {
			t.Errorf("%s: port %q maps to agent %q (%v), want the same text", e.name, p, a, ok)
		}
	}
	for _, a := range agents {
		if p, ok := e.toPort[a]; !ok || string(p) != string(a) {
			t.Errorf("%s: agent %q maps to port %q (%v), want the same text", e.name, a, p, ok)
		}
	}
}

// checkAgentFieldsSet fails for every field that is zero in each of vs, values
// of one struct type, so a field added to a port type fails until a case sets
// and maps it.
func checkAgentFieldsSet(t *testing.T, vs ...any) {
	t.Helper()
	typ := reflect.TypeOf(vs[0])
	for i := range typ.NumField() {
		set := false
		for _, v := range vs {
			set = set || !reflect.ValueOf(v).Field(i).IsZero()
		}
		if !set {
			t.Errorf("%s.%s is not set by any case", typ.Name(), typ.Field(i).Name)
		}
	}
}

func checkAgentErr(t *testing.T, what string, err, want error) {
	t.Helper()
	for _, e := range agentPortErrors {
		if errors.Is(err, e) != errors.Is(e, want) {
			t.Errorf("%s: error %v: errors.Is(%v) = %v", what, err, e, errors.Is(err, e))
		}
	}
}

func agentMust(t *testing.T, err error) {
	t.Helper()
	if err != nil {
		t.Fatal(err)
	}
}

func checkAgentCalls(t *testing.T, fake *agenttest.Fake, want ...agenttest.Call) {
	t.Helper()
	if got := fake.Calls(); !reflect.DeepEqual(got, want) {
		t.Errorf("agent calls:\n got %+v\nwant %+v", got, want)
	}
}

// agentRecordingTx records the transaction each read receives.
type agentRecordingTx struct {
	*agenttest.Fake
	txs []*gorm.DB
}

func (r *agentRecordingTx) RunChanges(ctx context.Context, tx *gorm.DB, s agent.ChangeStream, after uint64, limit int) ([]agent.RunChange, error) {
	r.txs = append(r.txs, tx)
	return r.Fake.RunChanges(ctx, tx, s, after, limit)
}

func (r *agentRecordingTx) Run(ctx context.Context, tx *gorm.DB, id ids.RunID) (agent.RunRecord, error) {
	r.txs = append(r.txs, tx)
	return r.Fake.Run(ctx, tx, id)
}

func (r *agentRecordingTx) Runs(ctx context.Context, tx *gorm.DB, q agent.RunQuery) ([]agent.RunRecord, error) {
	r.txs = append(r.txs, tx)
	return r.Fake.Runs(ctx, tx, q)
}

func (r *agentRecordingTx) Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (agent.SessionRecord, error) {
	r.txs = append(r.txs, tx)
	return r.Fake.Session(ctx, tx, id)
}

func (r *agentRecordingTx) Question(ctx context.Context, tx *gorm.DB, id agent.QuestionID) (agent.QuestionRecord, error) {
	r.txs = append(r.txs, tx)
	return r.Fake.Question(ctx, tx, id)
}

// agentUndelivered refuses every interrupt as not written.
type agentUndelivered struct{ *agenttest.Fake }

func (agentUndelivered) Interrupt(context.Context, ids.RunID) (*agent.Outcome, error) {
	return nil, agent.ErrNotDelivered
}

var agentResetAt = time.Date(2027, 1, 2, 3, 4, 5, 0, time.UTC)

// agentFullOutcome sets every field of an outcome; fake runs accept it.
func agentFullOutcome() agent.Outcome {
	return agent.Outcome{
		Kind: agent.OutcomeStopped,
		Result: &agent.Result{
			Kind: "engineer_result", Raw: json.RawMessage(`{"done":true}`),
			Replies: []agent.Reply{{To: "q-1", Text: "the first"}},
		},
		Problems: []string{"result file was late"}, ResetAt: agentResetAt,
		NeverConfirmedStarted: true, SessionNotBegun: true, UnconfirmedMessages: []agent.MessageID{"m-1"},
		NotStartedReason: agent.NotStartedNoCapacity, MissingCredentials: []string{"github"},
	}
}

func portFullOutcome() *port.Outcome {
	return &port.Outcome{
		Kind: port.OutcomeStopped,
		Result: &port.Result{
			Kind: "engineer_result", Raw: json.RawMessage(`{"done":true}`),
			Replies: []port.Reply{{To: "q-1", Text: "the first"}},
		},
		Problems: []string{"result file was late"}, ResetAt: agentResetAt,
		NeverConfirmedStarted: true, SessionNotBegun: true, UnconfirmedMessages: []port.MessageID{"m-1"},
		NotStartedReason: port.NotStartedNoCapacity, MissingCredentials: []string{"github"},
	}
}

// TestOutcomeEnumMatchesAgent checks that the outcome kinds convert both ways
// with equal texts, every port and every agent constant included.
func TestOutcomeEnumMatchesAgent(t *testing.T) {
	t.Parallel()
	checkAgentEnum(t, agentOutcomeKinds, port.OutcomeKind("").Values(), agent.OutcomeKinds())
}

// TestAgentEnumsTotal checks that every other agent enumeration converts both
// ways with equal texts.
func TestAgentEnumsTotal(t *testing.T) {
	t.Parallel()
	t.Run("session kind", func(t *testing.T) {
		checkAgentEnum(t, agentSessionKinds, port.SessionKind("").Values(), agent.SessionKinds())
	})
	t.Run("session state", func(t *testing.T) {
		checkAgentEnum(t, agentSessionStates, port.SessionState("").Values(), agent.SessionStates())
	})
	t.Run("not-started reason", func(t *testing.T) {
		checkAgentEnum(t, agentNotStartedReasons, port.NotStartedReason("").Values(), []agent.NotStartedReason{
			agent.NotStartedCredentialsMissing, agent.NotStartedNoCapacity, agent.NotStartedBackendUnreachable,
			agent.NotStartedImageUnusable, agent.NotStartedSandboxUnavailable,
		})
	})
	t.Run("ended architect mode", func(t *testing.T) {
		checkAgentEnum(t, agentEndedModes, port.EndedArchitectMode("").Values(),
			[]agent.EndedArchitectMode{agent.EndedReplyOnly, agent.EndedReopen})
	})
	t.Run("delivery", func(t *testing.T) {
		checkAgentEnum(t, agentDeliveries, port.Delivery("").Values(), []agent.Delivery{
			agent.DeliveryWritten, agent.DeliveryUnknown, agent.DeliveryConfirmed, agent.DeliveryNotDelivered,
		})
	})
	t.Run("answer source", func(t *testing.T) {
		checkAgentEnum(t, agentAnswerSources, port.AnswerSource("").Values(),
			[]agent.AnswerSource{agent.AnswerFromRun, agent.AnswerFromEngine, agent.AnswerFromUser})
	})
	t.Run("run change kind", func(t *testing.T) {
		checkAgentEnum(t, agentChangeKinds, port.RunChangeKind("").Values(), agent.ChangeKinds())
	})
}

// TestAgentStartAndResume checks that Start and Resume hand agent every field
// of the request and return what agent started.
func TestAgentStartAndResume(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := agenttest.New()
	a := NewAgent(fake, fake)
	project, item := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
	startEngineer := port.StartSession{
		Key: "start-engineer", Kind: port.SessionKindEngineer, Owner: port.Owner{Project: project, Item: item},
		Image: "image:1", Message: "build it", AllowedKinds: []string{"engineer_result"}, Credentials: []string{"github"},
	}
	checkAgentFieldsSet(t, startEngineer)
	engineer, err := a.Start(ctx, startEngineer)
	if err != nil || engineer.Session == "" || engineer.Run == "" || engineer.Unknown {
		t.Fatalf("Start engineer = %+v, %v", engineer, err)
	}
	agentMust(t, fake.FinishRun(engineer.Run, agent.Outcome{Kind: agent.OutcomeNoResult}, nil))
	resumeEngineer := port.ResumeSession{
		Key: "resume-engineer", Session: engineer.Session, Message: "go on", AllowedKinds: []string{"engineer_result"},
		Credentials: []string{"github"},
	}
	engineerAgain, err := a.Resume(ctx, resumeEngineer)
	if err != nil || engineerAgain.Session != engineer.Session || engineerAgain.Run == "" || engineerAgain.Run == engineer.Run {
		t.Fatalf("Resume engineer = %+v, %v", engineerAgain, err)
	}
	architect, err := a.Start(ctx, port.StartSession{
		Key: "start-architect", Kind: port.SessionKindArchitect, Owner: port.Owner{Project: project, Item: item},
		Message: "plan it", AllowedKinds: []string{"plan"},
	})
	if err != nil {
		t.Fatalf("Start architect: %v", err)
	}
	agentMust(t, fake.FinishRun(architect.Run, agent.Outcome{Kind: agent.OutcomeValidResult}, nil))
	agentMust(t, a.End(ctx, architect.Session))
	fake.ScriptUnknownStart("exec gave no answer")
	resumeArchitect := port.ResumeSession{
		Key: "resume-architect", Session: architect.Session, Message: "answer it", AllowedKinds: []string{"reply"},
		EndedArchitect: port.EndedArchitectReplyOnly,
	}
	checkAgentFieldsSet(t, resumeEngineer, resumeArchitect)
	resumed, err := a.Resume(ctx, resumeArchitect)
	want := port.SessionStarted{Session: architect.Session, Run: resumed.Run, Unknown: true, UnknownReason: "exec gave no answer"}
	checkAgentFieldsSet(t, want)
	if err != nil || resumed != want || resumed.Run == "" || resumed.Run == architect.Run {
		t.Fatalf("Resume = %+v, %v; want %+v", resumed, err, want)
	}
	checkAgentCalls(t, fake,
		agenttest.Call{Method: "Start", Args: []any{agent.StartRequest{
			Key: "start-engineer", Kind: agent.KindEngineer, Owner: agent.Owner{Project: project, Item: item},
			Image: "image:1", Message: "build it", AllowedKinds: []string{"engineer_result"}, Credentials: []string{"github"},
		}}},
		agenttest.Call{Method: "Resume", Args: []any{agent.ResumeRequest{
			Key: "resume-engineer", Session: engineer.Session, Message: "go on", AllowedKinds: []string{"engineer_result"},
			Credentials: []string{"github"},
		}}},
		agenttest.Call{Method: "Start", Args: []any{agent.StartRequest{
			Key: "start-architect", Kind: agent.KindArchitect, Owner: agent.Owner{Project: project, Item: item},
			Message: "plan it", AllowedKinds: []string{"plan"},
		}}},
		agenttest.Call{Method: "End", Args: []any{architect.Session}},
		agenttest.Call{Method: "Resume", Args: []any{agent.ResumeRequest{
			Key: "resume-architect", Session: architect.Session, Message: "answer it", AllowedKinds: []string{"reply"},
			EndedArchitect: agent.EndedReplyOnly,
		}}},
	)
}

// TestAgentRunControls checks Send, RequestStop, Interrupt and Terminate: the
// arguments agent receives, the delivery, and the outcome of a run that has
// ended.
func TestAgentRunControls(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := agenttest.New()
	a := NewAgent(fake, fake)
	project := ids.New[ids.ProjectID]()
	started, err := a.Start(ctx, port.StartSession{
		Key: "start-1", Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: project},
		Message: "dispatch", AllowedKinds: []string{"dispatch"},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := fake.SetSendResult(agent.DeliveryUnknown); err != nil {
		t.Fatal(err)
	}
	if d, err := a.Send(ctx, started.Run, "m-1", "hello"); d != port.DeliveryUnknown || err != nil {
		t.Errorf("Send = %q, %v; want unknown", d, err)
	}
	if err := a.RequestStop(ctx, started.Run); err != nil {
		t.Errorf("RequestStop: %v", err)
	}
	if o, err := a.Interrupt(ctx, started.Run); o != nil || err != nil {
		t.Errorf("Interrupt of a running run = %+v, %v; want nil, nil", o, err)
	}
	if err := fake.FinishRun(started.Run, agentFullOutcome(), nil); err != nil {
		t.Fatal(err)
	}
	if o, err := a.Terminate(ctx, started.Run); err != nil || !reflect.DeepEqual(o, portFullOutcome()) {
		t.Errorf("Terminate of an ended run = %+v, %v; want %+v", o, err, portFullOutcome())
	}
	if o, err := a.Interrupt(ctx, started.Run); err != nil || !reflect.DeepEqual(o, portFullOutcome()) {
		t.Errorf("Interrupt of an ended run = %+v, %v; want %+v", o, err, portFullOutcome())
	}
	if d, err := a.Send(ctx, started.Run, "m-2", "late"); d != port.DeliveryNotDelivered || err != nil {
		t.Errorf("Send after the end = %q, %v; want not_delivered", d, err)
	}
	checkAgentFieldsSet(t, *portFullOutcome())
	checkAgentCalls(t, fake,
		agenttest.Call{Method: "Start", Args: []any{agent.StartRequest{
			Key: "start-1", Kind: agent.KindDispatcher, Owner: agent.Owner{Project: project},
			Message: "dispatch", AllowedKinds: []string{"dispatch"},
		}}},
		agenttest.Call{Method: "Send", Args: []any{started.Run, agent.MessageID("m-1"), "hello"}},
		agenttest.Call{Method: "RequestStop", Args: []any{started.Run}},
		agenttest.Call{Method: "Interrupt", Args: []any{started.Run}},
		agenttest.Call{Method: "Terminate", Args: []any{started.Run}},
		agenttest.Call{Method: "Interrupt", Args: []any{started.Run}},
		agenttest.Call{Method: "Send", Args: []any{started.Run, agent.MessageID("m-2"), "late"}},
	)
}

// agentRecords is the state TestAgentReads reads: an engineer session with an
// ended and a running run and two answered questions, and an ended assistant
// session.
type agentRecords struct {
	project                   ids.ProjectID
	item, target              ids.ItemID
	engineer, assistant       ids.SessionID
	first, second, assistantR ids.RunID
}

func seedAgentRecords(t *testing.T, fake *agenttest.Fake, a port.Agent) agentRecords {
	t.Helper()
	ctx := t.Context()
	r := agentRecords{project: ids.New[ids.ProjectID](), item: ids.New[ids.ItemID](), target: ids.New[ids.ItemID]()}
	s, err := a.Start(ctx, port.StartSession{
		Key: "start-1", Kind: port.SessionKindEngineer, Owner: port.Owner{Project: r.project, Item: r.item},
		Message: "build", AllowedKinds: []string{"engineer_result"},
	})
	agentMust(t, err)
	r.engineer, r.first = s.Session, s.Run
	agentMust(t, fake.AskQuestion(r.first, agenttest.Question{ID: "q-1", Target: r.target, Text: "which one?"}))
	_, err = a.Interrupt(ctx, r.first)
	agentMust(t, err)
	_, err = a.Terminate(ctx, r.first)
	agentMust(t, err)
	agentMust(t, fake.FinishRun(r.first, agentFullOutcome(), nil))
	s, err = a.Resume(ctx, port.ResumeSession{Key: "resume-1", Session: r.engineer, Message: "go on", AllowedKinds: []string{"engineer_result"}})
	agentMust(t, err)
	r.second = s.Run
	agentMust(t, fake.AskQuestion(r.second, agenttest.Question{ID: "q-2", Target: r.target, Text: "and now?"}))
	answer, err := a.AnswerQuestion(ctx, "q-2", "the second", port.AnswerSourceEngine)
	agentMust(t, err)
	if answer.Text != "the second" || answer.Source != port.AnswerSourceEngine || answer.Run != "" || answer.At.IsZero() {
		t.Errorf("AnswerQuestion = %+v", answer)
	}
	s, err = a.Start(ctx, port.StartSession{
		Key: "start-assistant", Kind: port.SessionKindAssistant, Owner: port.Owner{Conversation: ids.New[ids.ConversationID]()},
		Message: "hello", AllowedKinds: []string{"assistant_reply"},
	})
	agentMust(t, err)
	r.assistant, r.assistantR = s.Session, s.Run
	agentMust(t, fake.ConfirmMessage(r.assistantR, agenttest.FirstInput))
	agentMust(t, fake.FinishRun(r.assistantR, agent.Outcome{Kind: agent.OutcomeValidResult}, nil))
	agentMust(t, fake.EndAssistantSession(r.assistant))
	return r
}

// TestAgentReads checks RunChanges, Run, Runs, Session, Question and the
// change sequence: every field mapped, the stream conversion, and the
// caller's transaction passed as it is, nil included.
func TestAgentReads(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := &agentRecordingTx{Fake: agenttest.New()}
	a := NewAgent(fake, fake)
	r := seedAgentRecords(t, fake.Fake, a)

	raw, err := fake.Fake.RunChanges(ctx, nil, agent.ProjectStream(r.project), 0, 100)
	if err != nil {
		t.Fatal(err)
	}
	changes, err := a.RunChanges(ctx, agentCallerTx, port.ProjectStream(r.project), 0, 100)
	if err != nil {
		t.Fatalf("RunChanges: %v", err)
	}
	want := make([]port.RunChange, 0, len(raw))
	for _, c := range raw {
		want = append(want, port.RunChange{
			Stream: port.ProjectStream(r.project), Seq: c.Seq, Kind: port.RunChangeKind(c.Kind), At: c.At,
			Run: c.Run, Session: c.Session, Question: port.QuestionID(c.Question),
		})
	}
	if len(want) == 5 {
		want[1].Outcome = portFullOutcome()
	}
	if !reflect.DeepEqual(changes, want) {
		t.Errorf("RunChanges(project):\n got %+v\nwant %+v", changes, want)
	}
	var kinds []port.RunChangeKind
	for _, c := range changes {
		kinds = append(kinds, c.Kind)
	}
	wantKinds := []port.RunChangeKind{
		port.RunChangeQuestionAsked, port.RunChangeOutcome, port.RunChangeQuestionAnswered,
		port.RunChangeQuestionAsked, port.RunChangeQuestionAnswered,
	}
	if !reflect.DeepEqual(kinds, wantKinds) {
		t.Errorf("project change kinds = %v, want %v", kinds, wantKinds)
	}
	if len(changes) == 5 {
		checkAgentFieldsSet(t, changes[0], changes[1])
	}

	assistant, err := a.RunChanges(ctx, nil, port.AssistantStream, 1, 100)
	if err != nil {
		t.Fatalf("RunChanges(assistant): %v", err)
	}
	if len(assistant) != 2 || assistant[0].Stream != port.AssistantStream || assistant[0].Seq != 2 ||
		assistant[0].Kind != port.RunChangeOutcome || assistant[1].Kind != port.RunChangeSessionEnded ||
		assistant[1].Session != r.assistant {
		t.Errorf("RunChanges(assistant, after 1) = %+v", assistant)
	}
	confirmed, err := a.RunChanges(ctx, nil, port.AssistantStream, 0, 1)
	wantConfirmed := []port.RunChange{{
		Stream: port.AssistantStream, Seq: 1, Kind: port.RunChangeMessageConfirmed, Run: r.assistantR, Session: r.assistant,
	}}
	if err != nil || len(confirmed) != 1 || confirmed[0].At.IsZero() {
		t.Fatalf("RunChanges(assistant, limit 1) = %+v, %v", confirmed, err)
	}
	confirmed[0].At = time.Time{}
	if !reflect.DeepEqual(confirmed, wantConfirmed) {
		t.Errorf("message_confirmed change = %+v, want %+v", confirmed, wantConfirmed)
	}

	rawFirst, err := fake.Fake.Run(ctx, nil, r.first)
	if err != nil {
		t.Fatal(err)
	}
	wantFirst := port.RunInfo{
		ID: r.first, Session: r.engineer, Kind: port.SessionKindEngineer, Owner: port.Owner{Project: r.project, Item: r.item},
		AllowedKinds: []string{"engineer_result"}, StartedAt: rawFirst.StartedAt, EndedAt: rawFirst.EndedAt,
		Outcome: portFullOutcome(), Interrupted: true, TerminatedByUser: true,
	}
	checkAgentFieldsSet(t, wantFirst)
	gotFirst, err := a.Run(ctx, agentCallerTx, r.first)
	if err != nil || !reflect.DeepEqual(gotFirst, wantFirst) {
		t.Errorf("Run = %+v, %v\nwant %+v", gotFirst, err, wantFirst)
	}

	from, to := time.Date(2026, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(2028, 1, 1, 0, 0, 0, 0, time.UTC)
	query := port.RunQuery{
		Sessions: []ids.SessionID{r.engineer}, Items: []ids.ItemID{r.item}, Kinds: []port.SessionKind{port.SessionKindEngineer},
		Running: true, Ended: true, EndedFrom: from, EndedTo: to,
	}
	checkAgentFieldsSet(t, query)
	runs, err := a.Runs(ctx, nil, query)
	if err != nil || len(runs) != 2 || !reflect.DeepEqual(runs[0], wantFirst) || runs[1].ID != r.second ||
		runs[1].Outcome != nil || !runs[1].EndedAt.IsZero() {
		t.Errorf("Runs = %+v, %v", runs, err)
	}

	rawAssistant, err := fake.Fake.Session(ctx, nil, r.assistant)
	if err != nil {
		t.Fatal(err)
	}
	wantSession := port.SessionInfo{
		ID: r.assistant, Kind: port.SessionKindAssistant, Owner: port.Owner{Conversation: rawAssistant.Owner.Conversation},
		State: port.SessionStateEnded, CreatedAt: rawAssistant.CreatedAt, EndedAt: rawAssistant.EndedAt,
		Runs: []ids.RunID{r.assistantR},
	}
	checkAgentFieldsSet(t, wantSession)
	gotSession, err := a.Session(ctx, agentCallerTx, r.assistant)
	if err != nil || !reflect.DeepEqual(gotSession, wantSession) {
		t.Errorf("Session = %+v, %v\nwant %+v", gotSession, err, wantSession)
	}
	gotEngineer, err := a.Session(ctx, nil, r.engineer)
	if err != nil || gotEngineer.State != port.SessionStateRunning ||
		!reflect.DeepEqual(gotEngineer.Runs, []ids.RunID{r.first, r.second}) {
		t.Errorf("Session(engineer) = %+v, %v", gotEngineer, err)
	}

	rawQuestion, err := fake.Fake.Question(ctx, nil, "q-1")
	if err != nil || rawQuestion.Answer == nil {
		t.Fatalf("fake question q-1 = %+v, %v", rawQuestion, err)
	}
	wantQuestion := port.QuestionRecord{
		ID: "q-1", Run: r.first, Session: r.engineer, Target: r.target, TargetProject: r.project, Text: "which one?",
		AskedAt: rawQuestion.AskedAt,
		Answer:  &port.Answer{Text: "the first", Source: port.AnswerSourceRun, Run: r.first, At: rawQuestion.Answer.At},
	}
	checkAgentFieldsSet(t, wantQuestion)
	checkAgentFieldsSet(t, *wantQuestion.Answer)
	if got, err := a.Question(ctx, agentCallerTx, "q-1"); err != nil || !reflect.DeepEqual(got, wantQuestion) {
		t.Errorf("Question = %+v, %v\nwant %+v", got, err, wantQuestion)
	}
	if got, err := a.Question(ctx, nil, "q-2"); err != nil || got.Answer == nil || got.Answer.Source != port.AnswerSourceEngine {
		t.Errorf("Question(q-2) = %+v, %v", got, err)
	}

	wantTx := []*gorm.DB{agentCallerTx, nil, nil, agentCallerTx, nil, agentCallerTx, nil, agentCallerTx, nil}
	if !slices.Equal(fake.txs, wantTx) {
		t.Errorf("transactions passed = %v, want %v", fake.txs, wantTx)
	}
	for i, c := range fake.Calls() {
		if c.Method == "Runs" {
			wantQuery := agent.RunQuery{
				Sessions: []ids.SessionID{r.engineer}, Items: []ids.ItemID{r.item}, Kinds: []agent.SessionKind{agent.KindEngineer},
				Running: true, Ended: true, EndedFrom: from, EndedTo: to,
			}
			if !reflect.DeepEqual(c.Args, []any{wantQuery}) {
				t.Errorf("call %d: Runs query %+v, want %+v", i, c.Args, wantQuery)
			}
		}
	}

	seq := fake.ChangeSeq()
	if got := a.ChangeSeq(); got != seq || seq == 0 {
		t.Errorf("ChangeSeq = %d, want %d", got, seq)
	}
	if got, err := a.WaitChange(ctx, seq-1); got != seq || err != nil {
		t.Errorf("WaitChange(%d) = %d, %v; want %d", seq-1, got, err, seq)
	}
}

// TestAgentInvalidRequests checks that a request the adapter cannot convert
// is port.ErrInvalidRequest without a call to agent, and that agent's own
// refusal of a request is port.ErrInvalidRequest too.
func TestAgentInvalidRequests(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := agenttest.New()
	a := NewAgent(fake, fake)
	_, err := a.Start(ctx, port.StartSession{Key: "k-1", Message: "m", AllowedKinds: []string{"x"}})
	checkAgentErr(t, "Start without a kind", err, port.ErrInvalidRequest)
	_, err = a.Resume(ctx, port.ResumeSession{
		Key: "k-2", Session: ids.New[ids.SessionID](), Message: "m", AllowedKinds: []string{"x"}, EndedArchitect: "bogus",
	})
	checkAgentErr(t, "Resume with an unknown mode", err, port.ErrInvalidRequest)
	_, err = a.AnswerQuestion(ctx, "q-1", "text", "")
	checkAgentErr(t, "AnswerQuestion without a source", err, port.ErrInvalidRequest)
	_, err = a.Runs(ctx, nil, port.RunQuery{Kinds: []port.SessionKind{"bogus"}, Running: true})
	checkAgentErr(t, "Runs with an unknown kind", err, port.ErrInvalidRequest)
	for _, s := range []port.ChangeStream{"project:not-a-uuid", "bogus", ""} {
		_, err = a.RunChanges(ctx, nil, s, 0, 10)
		checkAgentErr(t, fmt.Sprintf("RunChanges(%q)", s), err, port.ErrInvalidRequest)
	}
	checkAgentCalls(t, fake)

	_, err = a.Start(ctx, port.StartSession{
		Key: "k-3", Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: ids.New[ids.ProjectID]()},
		Message: " ", AllowedKinds: []string{"dispatch"},
	})
	checkAgentErr(t, "Start with a blank message", err, port.ErrInvalidRequest)
	_, err = a.RunChanges(ctx, nil, port.AssistantStream, 0, 0)
	checkAgentErr(t, "RunChanges with limit 0", err, port.ErrInvalidRequest)
	_, err = a.AnswerQuestion(ctx, "q-1", "text", port.AnswerSourceRun)
	checkAgentErr(t, "AnswerQuestion from a run", err, port.ErrInvalidRequest)
	if n := len(fake.Calls()); n != 3 {
		t.Errorf("agent calls = %d, want 3", n)
	}
}

// TestAgentErrorsMap checks that each of agent's errors comes back as the
// port's error, the cause kept for errors.Is and no text of agent's kept,
// both for the errors agent's double produces and for every error agent
// declares.
func TestAgentErrorsMap(t *testing.T) {
	t.Parallel()
	ctx := t.Context()

	t.Run("calls", func(t *testing.T) {
		fake := agenttest.New()
		a := NewAgent(fake, fake)
		project, item := ids.New[ids.ProjectID](), ids.New[ids.ItemID]()
		engineer := port.StartSession{
			Key: "start-1", Kind: port.SessionKindEngineer, Owner: port.Owner{Project: project, Item: item},
			Message: "build", AllowedKinds: []string{"engineer_result"},
		}
		s, err := a.Start(ctx, engineer)
		if err != nil {
			t.Fatal(err)
		}
		err = a.End(ctx, s.Session)
		checkAgentErr(t, "End of a running session", err, port.ErrSessionRunning)
		_, err = a.Resume(ctx, port.ResumeSession{Key: "start-1", Session: s.Session, Message: "m", AllowedKinds: []string{"x"}})
		checkAgentErr(t, "Resume with the start's key", err, port.ErrKeyConflict)
		_, err = a.Interrupt(ctx, ids.New[ids.RunID]())
		checkAgentErr(t, "Interrupt of an unknown run", err, port.ErrUnknownRun)
		_, err = a.Run(ctx, nil, ids.New[ids.RunID]())
		checkAgentErr(t, "Run of an unknown run", err, port.ErrUnknownRun)
		err = a.End(ctx, ids.New[ids.SessionID]())
		checkAgentErr(t, "End of an unknown session", err, port.ErrUnknownSession)
		_, err = a.Session(ctx, nil, ids.New[ids.SessionID]())
		checkAgentErr(t, "Session of an unknown session", err, port.ErrUnknownSession)
		_, err = a.AnswerQuestion(ctx, "q-9", "text", port.AnswerSourceUser)
		checkAgentErr(t, "AnswerQuestion of an unknown question", err, port.ErrUnknownQuestion)
		_, err = a.Question(ctx, nil, "q-9")
		checkAgentErr(t, "Question of an unknown question", err, port.ErrUnknownQuestion)
		agentMust(t, fake.FinishRun(s.Run, agent.Outcome{Kind: agent.OutcomeValidResult}, nil))
		agentMust(t, a.End(ctx, s.Session))
		_, err = a.Resume(ctx, port.ResumeSession{Key: "resume-1", Session: s.Session, Message: "m", AllowedKinds: []string{"x"}})
		checkAgentErr(t, "Resume of an ended engineer", err, port.ErrSessionEnded)

		fake.ScriptNotStarted(agent.NotStartedCredentialsMissing, []string{"github"}, "the run's tenant is not served")
		engineer.Key = "start-2"
		_, err = a.Start(ctx, engineer)
		checkAgentErr(t, "Start not started", err, port.ErrNotStarted)
		var notStarted *port.NotStartedError
		if !errors.As(err, &notStarted) || notStarted.Session == "" || notStarted.Run == "" ||
			notStarted.Reason != port.NotStartedCredentialsMissing ||
			!reflect.DeepEqual(notStarted.MissingCredentials, []string{"github"}) ||
			notStarted.Detail != "the run's tenant is not served" {
			t.Errorf("Start not started: errors.As = %+v", notStarted)
		}

		undelivered := agentUndelivered{fake}
		_, err = NewAgent(undelivered, fake).Interrupt(ctx, s.Run)
		checkAgentErr(t, "Interrupt not delivered", err, port.ErrNotDelivered)
		if !errors.Is(err, agent.ErrNotDelivered) {
			t.Errorf("Interrupt not delivered: the cause %v is not kept", err)
		}
	})

	t.Run("declared", func(t *testing.T) {
		notStarted := &agent.NotStartedError{
			Session: "s-1", Run: "r-1", Reason: agent.NotStartedImageUnusable, Detail: "the sandbox's mounts were refused",
		}
		for _, c := range []struct {
			in   error
			want error
		}{
			{fmt.Errorf("%w: Message at /home/someone is blank", agent.ErrInvalidRequest), port.ErrInvalidRequest},
			{fmt.Errorf("read /var/lib/x: %w", agent.ErrUnknownSession), port.ErrUnknownSession},
			{agent.ErrUnknownRun, port.ErrUnknownRun},
			{agent.ErrUnknownQuestion, port.ErrUnknownQuestion},
			{agent.ErrSessionRunning, port.ErrSessionRunning},
			{agent.ErrSessionEnded, port.ErrSessionEnded},
			{agent.ErrKindNotAllowed, port.ErrKindNotAllowed},
			{&agent.KeyConflictError{Key: "k-1", Session: "s-1", Run: "r-1"}, port.ErrKeyConflict},
			{agent.ErrNotDelivered, port.ErrNotDelivered},
			{agent.ErrNotStarted, port.ErrNotStarted},
			{notStarted, port.ErrNotStarted},
			{errors.New("database is locked: /var/lib/deepflow.db"), nil},
			{fmt.Errorf("query: %w", context.Canceled), nil},
		} {
			got := agentErr("read", c.in)
			checkAgentErr(t, c.in.Error(), got, c.want)
			if !errors.Is(got, c.in) {
				t.Errorf("%v: the cause is not kept: %v", c.in, got)
			}
			if strings.Contains(got.Error(), "/home") || strings.Contains(got.Error(), "/var") {
				t.Errorf("%v: text %q keeps agent's text", c.in, got.Error())
			}
		}
		var pe *port.NotStartedError
		if err := agentErr("start", notStarted); !errors.As(err, &pe) || pe.Session != "s-1" || pe.Run != "r-1" ||
			pe.Reason != port.NotStartedImageUnusable || pe.Detail != "the sandbox's mounts were refused" {
			t.Errorf("not started: errors.As = %+v", pe)
		}
		if err := agentErr("read", fmt.Errorf("query: %w", context.Canceled)); !errors.Is(err, context.Canceled) {
			t.Errorf("a cancelled read = %v, want context.Canceled kept", err)
		}
		if err := agentErr("read", nil); err != nil {
			t.Errorf("agentErr(nil) = %v", err)
		}
	})
}

// TestAgentOwners checks that every field of a session's owner reaches agent
// and comes back from its records.
func TestAgentOwners(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	fake := agenttest.New()
	a := NewAgent(fake, fake)
	project := ids.New[ids.ProjectID]()
	owners := map[port.SessionKind]port.Owner{
		port.SessionKindReviewer:  {Project: project, Item: ids.New[ids.ItemID](), Submission: ids.New[ids.SubmissionID]()},
		port.SessionKindTriager:   {Project: project, Report: ids.New[ids.ReportID]()},
		port.SessionKindAssistant: {Project: project, Conversation: ids.New[ids.ConversationID]()},
	}
	checkAgentFieldsSet(t, owners[port.SessionKindReviewer], owners[port.SessionKindTriager], owners[port.SessionKindAssistant])
	for kind, owner := range owners {
		s, err := a.Start(ctx, port.StartSession{
			Key: ids.IdempotencyKey("start-" + kind), Kind: kind, Owner: owner, Message: "go", AllowedKinds: []string{"x"},
		})
		if err != nil {
			t.Fatalf("Start %s: %v", kind, err)
		}
		if got, err := a.Session(ctx, nil, s.Session); err != nil || got.Owner != owner {
			t.Errorf("Session of the %s = %+v, %v; want owner %+v", kind, got, err, owner)
		}
		if got, err := a.Run(ctx, nil, s.Run); err != nil || got.Owner != owner {
			t.Errorf("Run of the %s = %+v, %v; want owner %+v", kind, got, err, owner)
		}
	}
}

// agentOdd answers values outside the port's vocabulary.
type agentOdd struct{ *agenttest.Fake }

func (agentOdd) Send(context.Context, ids.RunID, agent.MessageID, string) (agent.Delivery, error) {
	return "queued", nil
}

func (o agentOdd) Session(ctx context.Context, tx *gorm.DB, id ids.SessionID) (agent.SessionRecord, error) {
	s, err := o.Fake.Session(ctx, tx, id)
	s.State = "paused"
	return s, err
}

// TestAgentUnknownValues checks that a value agent returns outside the
// port's vocabulary fails the call, naming only the category, with no result.
func TestAgentUnknownValues(t *testing.T) {
	t.Parallel()
	ctx := t.Context()
	odd := agentOdd{agenttest.New()}
	a := NewAgent(odd, odd)
	s, err := a.Start(ctx, port.StartSession{
		Key: "start-1", Kind: port.SessionKindDispatcher, Owner: port.Owner{Project: ids.New[ids.ProjectID]()},
		Message: "go", AllowedKinds: []string{"x"},
	})
	if err != nil {
		t.Fatal(err)
	}
	d, err := a.Send(ctx, s.Run, "m-1", "hello")
	checkAgentErr(t, "Send answered queued", err, nil)
	if d != "" || err == nil || err.Error() != "flow agent adapter: agent returned an unknown delivery" {
		t.Errorf("Send answered queued = %q, %v; want no delivery and an error naming only the category", d, err)
	}
	info, err := a.Session(ctx, nil, s.Session)
	checkAgentErr(t, "Session in state paused", err, nil)
	if !reflect.DeepEqual(info, port.SessionInfo{}) || err == nil ||
		err.Error() != "flow agent adapter: agent returned an unknown session state" {
		t.Errorf("Session in state paused = %+v, %v; want no session and an error naming only the category", info, err)
	}
}
