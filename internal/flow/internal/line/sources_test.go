package line_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"reflect"
	"slices"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/changeseq"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/coretest"
	"github.com/wangzw/deepflow/internal/flow/internal/inputs"
	"github.com/wangzw/deepflow/internal/flow/internal/line"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/internal/store/storetest"
	"github.com/wangzw/deepflow/internal/flow/port"
	"github.com/wangzw/deepflow/internal/flow/port/porttest"
)

const (
	project          = ids.ProjectID("0190a0b2-0000-7000-8000-000000000001")
	unit             = ids.ItemID("0190a0b2-0000-7000-8000-000000000003")
	run              = ids.RunID("0190a0b2-0000-7000-8000-000000000005")
	session          = ids.SessionID("0190a0b2-0000-7000-8000-000000000006")
	submission       = ids.SubmissionID("0190a0b2-0000-7000-8000-000000000007")
	assistantRun     = ids.RunID("0190a0b2-0000-7000-8000-000000000008")
	assistantSession = ids.SessionID("0190a0b2-0000-7000-8000-000000000009")
)

func at(s int64) time.Time { return time.Unix(1_800_000_000+s, 0).UTC() }

// rig is the real store on a fresh database and port doubles whose streams
// are empty until a test sets them, in a context of tenant "tenant-one".
type rig struct {
	ctx      context.Context
	store    *store.Store
	ledger   *porttest.Ledger
	external *porttest.External
	train    *porttest.Train
	agent    *porttest.Agent
}

func newRig(t *testing.T) *rig {
	t.Helper()
	s, err := store.New(store.Config{DB: storetest.Open(t), Seq: changeseq.New()})
	if err != nil {
		t.Fatalf("store.New: %v", err)
	}
	r := &rig{
		ctx: tenanttest.Enter(t, t.Context(), "tenant-one"), store: s,
		ledger: &porttest.Ledger{}, external: &porttest.External{}, train: &porttest.Train{}, agent: &porttest.Agent{},
	}
	r.ledger.ChangesFunc = changes(ledgerNumber)
	r.external.ChangesFunc = changes(externalNumber)
	r.train.EventsFunc = changes(trainSeq)
	r.agent.RunChangesFunc = runChanges(nil)
	return r
}

func (r *rig) project() *line.Sources {
	return line.ProjectSources(project, r.store, r.ledger, r.external, r.train, r.agent)
}

func (r *rig) service() *line.Sources { return line.ServiceSources(r.store, r.agent) }

func ledgerNumber(c port.LedgerChange) int64     { return c.Number }
func externalNumber(c port.ExternalChange) int64 { return c.Number }
func trainSeq(e port.TrainEvent) int64           { return e.Seq }

// changes serves cs, the project's changes in position order, the way a
// port's change reader does.
func changes[C any](pos func(C) int64, cs ...C) func(context.Context, *gorm.DB, ids.ProjectID, int64, int) ([]C, error) {
	return func(_ context.Context, _ *gorm.DB, p ids.ProjectID, after int64, limit int) ([]C, error) {
		if p != project {
			return nil, fmt.Errorf("changes of project %q", p)
		}
		var out []C
		for _, c := range cs {
			if pos(c) > after && len(out) < limit {
				out = append(out, c)
			}
		}
		return out, nil
	}
}

// runChanges serves the changes of each stream, in sequence order.
func runChanges(streams map[port.ChangeStream][]port.RunChange) func(context.Context, *gorm.DB, port.ChangeStream, uint64, int) ([]port.RunChange, error) {
	return func(_ context.Context, _ *gorm.DB, s port.ChangeStream, after uint64, limit int) ([]port.RunChange, error) {
		var out []port.RunChange
		for _, c := range streams[s] {
			if c.Seq > after && len(out) < limit {
				out = append(out, c)
			}
		}
		return out, nil
	}
}

// addInputs stores ins as the engine's own inputs; each project numbers its
// inputs from 1.
func (r *rig) addInputs(t *testing.T, ins ...core.Input) {
	t.Helper()
	err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		for _, in := range ins {
			rec, err := inputs.Encode(in)
			if err != nil {
				return err
			}
			if _, _, err = r.store.AddInput(ctx, tx, rec); err != nil {
				return err
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("adding inputs: %v", err)
	}
}

// drain reads every entry of srcs in the order next gives them, moving each
// source's position to the entry it gave.
func drain(ctx context.Context, t *testing.T, tx *gorm.DB, srcs *line.Sources) []line.Entry {
	t.Helper()
	positions := map[flow.InputSource]int64{}
	var got []line.Entry
	for range 100 {
		e, ok, err := srcs.Next(ctx, tx, positions)
		if err != nil {
			t.Fatalf("next at %v: %v", positions, err)
		}
		if !ok {
			return got
		}
		got = append(got, e)
		positions[e.Source] = e.Position
	}
	t.Fatalf("no end after %d entries", len(got))
	return nil
}

func entryOf(in core.Input, src flow.InputSource, position int64) line.Entry {
	return line.Entry{Source: src, Position: position, Input: &in}
}

func show(e line.Entry) string {
	if e.Input == nil {
		return fmt.Sprintf("%s@%d without input", e.Source, e.Position)
	}
	return fmt.Sprintf("%s@%d %+v", e.Source, e.Position, *e.Input)
}

func checkEntries(t *testing.T, got, want []line.Entry) {
	t.Helper()
	for i := range max(len(got), len(want)) {
		switch {
		case i >= len(got):
			t.Errorf("entry %d missing, want %s", i, show(want[i]))
		case i >= len(want):
			t.Errorf("entry %d = %s, want none", i, show(got[i]))
		case !reflect.DeepEqual(got[i], want[i]):
			t.Errorf("entry %d = %s, want %s", i, show(got[i]), show(want[i]))
		}
	}
}

func pauseControl(s int64) core.Input {
	return coretest.Control(project, at(s), ids.IdempotencyKey(fmt.Sprintf("conversation:pause-%d", s)), flow.PauseProject{Project: project})
}

// TestReadersConvertEachSource checks that each source's entry becomes the
// valid input of its kind, read in the caller's transaction: an own input
// decoded, the ledger's, external's and the train's changes, a run's outcome
// with its submission and decoded result, a question asked and answered, and
// the service line's own input and assistant run end.
func TestReadersConvertEachSource(t *testing.T) {
	r := newRig(t)
	control := pauseControl(1)
	situation := coretest.Situation(core.InputSituationNoOutput, "", at(2), run, session)
	r.addInputs(t, control, situation)

	released := port.LedgerChange{Number: 7, Project: project, Item: unit, Kind: port.LedgerChangeHoldReleased, At: at(3)}
	closed := port.ExternalChange{Number: 3, Project: project, Kind: port.ExternalChangeKindIssueClosed, At: at(4)}
	report := port.TrainEvent{
		Project: project, Seq: 40, Kind: port.TrainEventNeedsAuthor, At: at(5),
		Payload: port.ReportPayload{Report: 12, ReportKind: port.ReportKindNeedsAuthor},
	}
	r.ledger.ChangesFunc = changes(ledgerNumber, released)
	r.external.ChangesFunc = changes(externalNumber, closed)
	r.train.EventsFunc = changes(trainSeq, report)

	approve := &kinds.ReviewerApprove{Envelope: kinds.Envelope{Kind: kinds.KindReviewerApprove}, Submission: submission}
	review := coretest.Run(project, at(6), run, session, submission, approve)
	outcome := review.Payload.(core.RunInput).Outcome
	question := port.QuestionRecord{
		ID: "question-1", Run: run, Session: session, Target: unit, Text: "Which date format?", AskedAt: at(7),
		Answer: &port.Answer{Text: "ISO 8601", Source: port.AnswerSourceUser, At: at(8)},
	}
	asked := question
	asked.Answer = nil
	r.agent.RunChangesFunc = runChanges(map[port.ChangeStream][]port.RunChange{
		port.ProjectStream(project): {
			{Seq: 5, Kind: port.RunChangeOutcome, At: at(6), Run: run, Session: session, Outcome: &outcome},
			{Seq: 6, Kind: port.RunChangeQuestionAsked, At: at(7), Run: run, Session: session, Question: question.ID},
			{Seq: 7, Kind: port.RunChangeQuestionAnswered, At: at(8), Run: run, Session: session, Question: question.ID},
		},
		port.AssistantStream: {
			{Seq: 2, Kind: port.RunChangeOutcome, At: at(9), Run: assistantRun, Session: assistantSession, Outcome: &port.Outcome{Kind: port.OutcomeStopped}},
		},
	})
	r.agent.RunFunc = func(_ context.Context, _ *gorm.DB, id ids.RunID) (port.RunInfo, error) {
		return port.RunInfo{ID: id, Session: session, Kind: port.SessionKindReviewer, Owner: port.Owner{Project: project, Item: unit, Submission: submission}}, nil
	}
	r.agent.QuestionFunc = func(context.Context, *gorm.DB, port.QuestionID) (port.QuestionRecord, error) {
		return question, nil
	}

	var got []line.Entry
	var caller *gorm.DB
	err := r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		caller = tx
		got = drain(ctx, t, tx, r.project())
		return nil
	})
	if err != nil {
		t.Fatalf("Transact: %v", err)
	}
	checkEntries(t, got, []line.Entry{
		entryOf(control, flow.SourceOwn, 1),
		entryOf(coretest.Ledger(project, at(3), released), flow.SourceLedger, 7),
		entryOf(coretest.External(project, at(4), closed), flow.SourceExternal, 3),
		entryOf(coretest.Train(project, at(5), report), flow.SourceTrain, 40),
		entryOf(review, flow.SourceAgent, 5),
		entryOf(coretest.Question(project, at(7), asked), flow.SourceAgent, 6),
		entryOf(coretest.Question(project, at(8), question), flow.SourceAgent, 7),
	})
	for _, c := range slices.Concat(r.ledger.Calls(), r.external.Calls(), r.train.Calls(), r.agent.Calls()) {
		if c.Tx != caller {
			t.Errorf("%s%v read outside the caller's transaction", c.Method, c.Args)
		}
	}

	service := drain(r.ctx, t, nil, r.service())
	checkEntries(t, service, []line.Entry{
		entryOf(situation, flow.SourceOwn, 1),
		entryOf(coretest.AssistantRunEnded(at(9), assistantRun, assistantSession), flow.SourceAgent, 2),
	})
	for _, e := range slices.Concat(got, service) {
		if e.Input == nil {
			t.Errorf("%s: no input", show(e))
		} else if err = e.Input.Validate(); err != nil {
			t.Errorf("%s: %v", show(e), err)
		}
	}
}

// TestAgentChangesWithoutInput checks that agent's changes that are no input
// of the line move its position and read nothing more: a confirmed message
// and a session's end on a project's stream, and every change but a run's
// outcome on the assistant's stream.
func TestAgentChangesWithoutInput(t *testing.T) {
	r := newRig(t)
	change := func(seq uint64, k port.RunChangeKind) port.RunChange {
		return port.RunChange{Seq: seq, Kind: k, At: at(int64(seq)), Run: run, Session: session, Question: "question-1"}
	}
	r.agent.RunChangesFunc = runChanges(map[port.ChangeStream][]port.RunChange{
		port.ProjectStream(project): {change(1, port.RunChangeMessageConfirmed), change(2, port.RunChangeSessionEnded)},
		port.AssistantStream: {
			change(1, port.RunChangeQuestionAsked), change(2, port.RunChangeQuestionAnswered),
			change(3, port.RunChangeMessageConfirmed), change(4, port.RunChangeSessionEnded),
		},
	})
	checkEntries(t, drain(r.ctx, t, nil, r.project()), []line.Entry{
		{Source: flow.SourceAgent, Position: 1}, {Source: flow.SourceAgent, Position: 2},
	})
	checkEntries(t, drain(r.ctx, t, nil, r.service()), []line.Entry{
		{Source: flow.SourceAgent, Position: 1},
		{Source: flow.SourceAgent, Position: 2},
		{Source: flow.SourceAgent, Position: 3},
		{Source: flow.SourceAgent, Position: 4},
	})
	for _, c := range r.agent.Calls() {
		if c.Method != "RunChanges" {
			t.Errorf("agent %s%v called for a change that is no input", c.Method, c.Args)
		}
	}
}

// TestReadAtPosition checks reading an entry again by its source and
// position: an own input by number, a change by the one after the position
// before it, and none found for a missing input, a gap, a position past the
// end and a source the line does not read.
func TestReadAtPosition(t *testing.T) {
	r := newRig(t)
	second := pauseControl(2)
	r.addInputs(t, pauseControl(1), second)
	five := port.LedgerChange{Number: 5, Project: project, Item: unit, Kind: port.LedgerChangeHoldReleased, At: at(5)}
	r.ledger.ChangesFunc = changes(ledgerNumber,
		port.LedgerChange{Number: 3, Project: project, Item: unit, Kind: port.LedgerChangeEvent, At: at(3)}, five)
	r.agent.RunChangesFunc = runChanges(map[port.ChangeStream][]port.RunChange{
		port.ProjectStream(project): {{Seq: 2, Kind: port.RunChangeSessionEnded, At: at(6), Run: run, Session: session}},
	})
	srcs := r.project()
	for _, c := range []struct {
		name     string
		src      flow.InputSource
		position int64
		found    bool
		want     line.Entry
	}{
		{"own input", flow.SourceOwn, 2, true, entryOf(second, flow.SourceOwn, 2)},
		{"own input missing", flow.SourceOwn, 3, false, line.Entry{}},
		{"ledger change", flow.SourceLedger, 5, true, entryOf(coretest.Ledger(project, at(5), five), flow.SourceLedger, 5)},
		{"ledger gap", flow.SourceLedger, 4, false, line.Entry{}},
		{"ledger past the end", flow.SourceLedger, 6, false, line.Entry{}},
		{"agent change without input", flow.SourceAgent, 2, true, line.Entry{Source: flow.SourceAgent, Position: 2}},
		{"external empty", flow.SourceExternal, 1, false, line.Entry{}},
	} {
		t.Run(c.name, func(t *testing.T) {
			got, found, err := srcs.At(r.ctx, nil, c.src, c.position)
			switch {
			case err != nil:
				t.Fatalf("at %s %d: %v", c.src, c.position, err)
			case found != c.found:
				t.Fatalf("at %s %d found %v (%s), want %v", c.src, c.position, found, show(got), c.found)
			case found && !reflect.DeepEqual(got, c.want):
				t.Errorf("at %s %d = %s, want %s", c.src, c.position, show(got), show(c.want))
			}
		})
	}
	var reads [][]any
	for _, c := range r.ledger.Calls() {
		reads = append(reads, c.Args[1:])
	}
	if want := [][]any{{int64(4), 1}, {int64(3), 1}, {int64(5), 1}}; !reflect.DeepEqual(reads, want) {
		t.Errorf("ledger reads (after, limit) = %v, want %v", reads, want)
	}

	if _, _, err := r.service().At(r.ctx, nil, flow.SourceLedger, 5); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("service line at ledger 5: %v, want core.ErrInvalid", err)
	}
}

// TestSourcePositions checks the stored positions: rows named by the
// flow.InputSource texts, no row read as 0, the service line's positions
// apart from a project's, and agent's sequence numbers converted to stored
// positions and back, with a number past the largest position refused.
func TestSourcePositions(t *testing.T) {
	r := newRig(t)
	none, err := line.ReadPositions(r.ctx, nil, r.store, project)
	if err != nil || len(none) != 0 {
		t.Fatalf("positions before any: %v, %v; want none", none, err)
	}
	err = r.store.Transact(r.ctx, func(ctx context.Context, tx *gorm.DB) error {
		for _, p := range []store.Position{
			line.StoredPosition(project, line.Entry{Source: flow.SourceOwn, Position: 3}, at(1)),
			line.StoredPosition(project, line.Entry{Source: flow.SourceAgent, Position: 9}, at(1)),
			line.StoredPosition("", line.Entry{Source: flow.SourceAgent, Position: 4}, at(1)),
		} {
			if serr := r.store.SetPosition(ctx, tx, p); serr != nil {
				return serr
			}
		}
		return nil
	})
	if err != nil {
		t.Fatalf("storing positions: %v", err)
	}
	rows, err := r.store.Positions(r.ctx, nil, nil)
	if err != nil {
		t.Fatalf("Positions: %v", err)
	}
	var stored []string
	for _, p := range rows {
		stored = append(stored, fmt.Sprintf("%q %s %d", p.Project, p.Source, p.Position))
	}
	if want := []string{`"" agent 4`, fmt.Sprintf("%q agent 9", project), fmt.Sprintf("%q own 3", project)}; !slices.Equal(stored, want) {
		t.Errorf("stored positions %q, want %q", stored, want)
	}
	for _, c := range []struct {
		project ids.ProjectID
		want    map[flow.InputSource]int64
	}{
		{project, map[flow.InputSource]int64{flow.SourceOwn: 3, flow.SourceAgent: 9}},
		{"", map[flow.InputSource]int64{flow.SourceAgent: 4}},
	} {
		if got, rerr := line.ReadPositions(r.ctx, nil, r.store, c.project); rerr != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("positions of %q = %v, %v; want %v", c.project, got, rerr, c.want)
		}
	}

	if p, perr := line.AgentPosition(math.MaxInt64); perr != nil || p != math.MaxInt64 {
		t.Errorf("AgentPosition(MaxInt64) = %d, %v", p, perr)
	}
	if _, perr := line.AgentPosition(math.MaxInt64 + 1); !errors.Is(perr, core.ErrInvalid) {
		t.Errorf("AgentPosition(MaxInt64+1): %v, want core.ErrInvalid", perr)
	}
	if s, serr := line.AgentSeq(math.MaxInt64); serr != nil || s != math.MaxInt64 {
		t.Errorf("AgentSeq(MaxInt64) = %d, %v", s, serr)
	}
	if _, serr := line.AgentSeq(-1); !errors.Is(serr, core.ErrInvalid) {
		t.Errorf("AgentSeq(-1): %v, want core.ErrInvalid", serr)
	}

	r.agent.RunChangesFunc = runChanges(map[port.ChangeStream][]port.RunChange{
		port.ProjectStream(project): {{Seq: math.MaxInt64 + 1, Kind: port.RunChangeSessionEnded, At: at(2), Run: run, Session: session}},
	})
	positions, err := line.ReadPositions(r.ctx, nil, r.store, project)
	if err != nil {
		t.Fatalf("ReadPositions: %v", err)
	}
	if _, _, err = r.project().Next(r.ctx, nil, positions); !errors.Is(err, core.ErrInvalid) {
		t.Errorf("next past the largest agent position: %v, want core.ErrInvalid", err)
	}
	calls := r.agent.Calls()
	if len(calls) != 1 || !reflect.DeepEqual(calls[0].Args[1:], []any{uint64(9), 1}) {
		t.Errorf("agent calls %v, want one read after 9", calls)
	}
}

// TestSourceRoundRobin checks that a line asks its sources in turn, own first
// and then from the source after the one that gave the last entry, and that
// an entry that does not convert fails only itself while the other sources'
// entries keep coming.
func TestSourceRoundRobin(t *testing.T) {
	r := newRig(t)
	r.addInputs(t, pauseControl(1), pauseControl(2))
	event := func(n int64) port.LedgerChange {
		return port.LedgerChange{Number: n, Project: project, Item: unit, Kind: port.LedgerChangeEvent, At: at(n)}
	}
	r.ledger.ChangesFunc = changes(ledgerNumber, event(1), event(2))
	r.agent.RunChangesFunc = runChanges(map[port.ChangeStream][]port.RunChange{
		port.ProjectStream(project): {{Seq: 1, Kind: port.RunChangeSessionEnded, At: at(3), Run: run, Session: session}},
	})
	var order []string
	for _, e := range drain(r.ctx, t, nil, r.project()) {
		order = append(order, fmt.Sprintf("%s@%d", e.Source, e.Position))
	}
	if want := []string{"own@1", "ledger@1", "agent@1", "own@2", "ledger@2"}; !slices.Equal(order, want) {
		t.Errorf("order %q, want %q", order, want)
	}

	r = newRig(t)
	r.addInputs(t, pauseControl(1), pauseControl(2))
	r.ledger.ChangesFunc = changes(ledgerNumber,
		port.LedgerChange{Number: 1, Project: project, Item: unit, Kind: "no-such-change", At: at(1)}, event(2))
	r.external.ChangesFunc = changes(externalNumber,
		port.ExternalChange{Number: 1, Project: project, Kind: port.ExternalChangeKindIssueClosed, At: at(1)},
		port.ExternalChange{Number: 2, Project: project, Kind: port.ExternalChangeKindIssueReopened, At: at(2)})
	srcs := r.project()
	positions := map[flow.InputSource]int64{}
	order = nil
	for range 7 {
		e, ok, err := srcs.Next(r.ctx, nil, positions)
		switch {
		case errors.Is(err, core.ErrInvalid):
			order = append(order, fmt.Sprintf("%s@%d failed", e.Source, e.Position))
		case err != nil:
			t.Fatalf("next: %v", err)
		case ok:
			order = append(order, fmt.Sprintf("%s@%d", e.Source, e.Position))
			positions[e.Source] = e.Position
		}
	}
	want := []string{"own@1", "ledger@1 failed", "external@1", "own@2", "ledger@1 failed", "external@2", "ledger@1 failed"}
	if !slices.Equal(order, want) {
		t.Errorf("order with a failing change %q, want %q", order, want)
	}
}
