package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strings"
	"testing"

	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/agent"
	"github.com/wangzw/deepflow/internal/agent/port"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertest"
)

func ledgerRig(t *testing.T) (context.Context, *ledgertest.Fake, *ledgerAdapter) {
	t.Helper()
	f := &ledgertest.Fake{}
	return tenanttest.Enter(t, context.Background(), "tenant-a"), f, &ledgerAdapter{writer: f, reader: f}
}

func runBy(run ids.RunID, reason string) ledger.By {
	return ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: run}, Reason: reason}
}

// TestLedgerItem checks the task and unit of each item kind, the nil tx
// passed through and an unknown item.
func TestLedgerItem(t *testing.T) {
	ctx, f, a := ledgerRig(t)
	project, task, unit, work := ids.New[ids.ProjectID](), ids.New[ids.ItemID](), ids.New[ids.ItemID](), ids.New[ids.ItemID]()
	items := map[ids.ItemID]ledger.Item{
		task: {ItemRecord: ledger.ItemRecord{ID: task, Kind: ledger.ItemTask, Project: project}, Task: task},
		unit: {ItemRecord: ledger.ItemRecord{ID: unit, Kind: ledger.ItemUnit, Project: project, Parent: task}, Task: task},
		work: {ItemRecord: ledger.ItemRecord{ID: work, Kind: ledger.ItemWorkItem, Project: project, Parent: unit}, Task: task},
	}
	f.ItemsFunc = func(_ context.Context, _ *gorm.DB, in []ids.ItemID) ([]ledger.Item, error) {
		it, ok := items[in[0]]
		if len(in) != 1 || !ok {
			return nil, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(in[0])}
		}
		return []ledger.Item{it}, nil
	}
	for id, want := range map[ids.ItemID]port.ItemInfo{
		task: {ID: task, Kind: port.ItemTask, Project: project, Task: task},
		unit: {ID: unit, Kind: port.ItemUnit, Project: project, Task: task, Unit: unit},
		work: {ID: work, Kind: port.ItemWorkItem, Project: project, Task: task, Unit: unit},
	} {
		if got, err := a.Item(ctx, nil, id); err != nil || got != want {
			t.Errorf("Item(%s) = %+v, %v; want %+v", want.Kind, got, err, want)
		}
	}
	if _, err := a.Item(ctx, nil, ids.New[ids.ItemID]()); !errors.Is(err, port.ErrUnknownItem) {
		t.Errorf("Item of an unknown item: error = %v", err)
	}
	for _, c := range f.Calls() {
		if c.Tx != nil {
			t.Errorf("%s got tx %p, want the nil tx passed", c.Method, c.Tx)
		}
	}
}

// TestLedgerRecordWorkItem checks the report of both events, duplicates and
// an unknown item.
func TestLedgerRecordWorkItem(t *testing.T) {
	ctx, f, a := ledgerRig(t)
	work, run, tx := ids.New[ids.ItemID](), ids.New[ids.RunID](), &gorm.DB{}
	var got []ledger.WorkItemInput
	f.ReportWorkItemFunc = func(_ context.Context, _ *gorm.DB, in ledger.WorkItemInput) (ledger.EventResult, error) {
		if in.Item != work {
			return ledger.EventResult{}, &ledger.NotFoundError{Kind: ledger.RecordKindItem, ID: string(in.Item)}
		}
		got = append(got, in)
		return ledger.EventResult{Duplicate: in.Kind == ledger.EventCompleted}, nil
	}
	for event, wantDup := range map[port.WorkItemEvent]bool{port.WorkItemStarted: false, port.WorkItemCompleted: true} {
		if dup, err := a.RecordWorkItem(ctx, tx, port.WorkItemReport{Item: work, Event: event, Run: run}); err != nil || dup != wantDup {
			t.Errorf("RecordWorkItem(%s) = %v, %v; want %v", event, dup, err, wantDup)
		}
	}
	for _, in := range got {
		if in.Item != work || in.Run != run || (in.Kind != ledger.EventStarted && in.Kind != ledger.EventCompleted) {
			t.Errorf("ReportWorkItem input = %+v", in)
		}
	}
	if len(got) != 2 || f.Calls()[0].Tx != tx {
		t.Errorf("reports = %d, first tx %p; want 2 in the caller's tx", len(got), f.Calls()[0].Tx)
	}
	if _, err := a.RecordWorkItem(ctx, tx, port.WorkItemReport{Item: ids.New[ids.ItemID](), Event: port.WorkItemStarted, Run: run}); !errors.Is(err, port.ErrUnknownItem) {
		t.Errorf("RecordWorkItem of an unknown item: error = %v", err)
	}
}

// TestLedgerRecordDecision checks the decision input with the run as
// registrant and the mapping of text, form and other errors.
func TestLedgerRecordDecision(t *testing.T) {
	ctx, f, a := ledgerRig(t)
	project, unit, run, earlier := ids.New[ids.ProjectID](), ids.New[ids.ItemID](), ids.New[ids.RunID](), ids.New[ids.RunID]()
	pending, decision := ids.New[ids.PendingID](), ids.New[ids.DecisionID]()
	var got ledger.DecisionInput
	var next error
	f.RecordDecisionFunc = func(_ context.Context, _ *gorm.DB, in ledger.DecisionInput) (ledger.DecisionResult, error) {
		got = in
		return ledger.DecisionResult{Decision: decision, Duplicate: true}, next
	}
	in := port.DecisionInput{
		Project: project, Item: unit, Run: run, SessionRuns: []ids.RunID{earlier, run},
		DecisionContent: port.DecisionContent{
			Question: "Which table?", Options: []string{"a", "b"}, Choice: "a", Rationale: "Smaller.", Undo: "Drop it.",
			Basis: &port.DecisionBasis{Pending: pending}, RejectedIssues: []string{"i1"},
		},
	}
	id, dup, err := a.RecordDecision(ctx, nil, in)
	if err != nil || id != decision || !dup {
		t.Fatalf("RecordDecision = %s, %v, %v", id, dup, err)
	}
	want := ledger.DecisionInput{
		Project: project, Item: unit, Source: ledger.DecisionSourceSession,
		Question: "Which table?", Options: []string{"a", "b"}, Choice: "a", Rationale: "Smaller.", Undo: "Drop it.",
		Basis: &ledger.Basis{Pending: pending}, RejectedIssues: []string{"i1"}, SessionRuns: []ids.RunID{earlier, run},
		By: runBy(run, ""),
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("RecordDecision input = %+v, want %+v", got, want)
	}

	next = &ledger.TextError{Field: "DecisionInput.Rationale", Problem: ledger.TextProblemTooLong, Message: "rationale is too long"}
	_, _, err = a.RecordDecision(ctx, nil, in)
	if text, ok := errors.AsType[*port.TextFormatError](err); !ok || !reflect.DeepEqual(text.Problems, []string{"rationale is too long"}) {
		t.Errorf("text refused: error = %v, want a TextFormatError with the problem", err)
	}
	next = fmt.Errorf("%w: options: empty", ledger.ErrForm)
	if _, _, err := a.RecordDecision(ctx, nil, in); !errors.Is(err, agent.ErrInvalidRequest) || strings.Contains(err.Error(), "ledger:") {
		t.Errorf("form refused: error = %v, want ErrInvalidRequest with a class text", err)
	}
	next = errors.New("sqlite: database is locked")
	if _, _, err := a.RecordDecision(ctx, nil, in); err == nil || strings.Contains(err.Error(), "database is locked") {
		t.Errorf("store failure: error = %v, want a class text", err)
	}
}

// TestLedgerDecisionRecord checks the run and the tool flag of a decision a
// run registered and of one the engine registered for a run.
func TestLedgerDecisionRecord(t *testing.T) {
	ctx, f, a := ledgerRig(t)
	run := ids.New[ids.RunID]()
	byTool, byEngine, missing := ids.New[ids.DecisionID](), ids.New[ids.DecisionID](), ids.New[ids.DecisionID]()
	decisions := map[ids.DecisionID]ledger.DecisionRecord{
		byTool:   {ID: byTool, By: runBy(run, "")},
		byEngine: {ID: byEngine, By: ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindEngine}, Cause: ledger.Cause{Kind: ledger.CauseKindRun, Run: run}}},
	}
	f.DecisionsFunc = func(_ context.Context, _ *gorm.DB, q ledger.DecisionFilter) (ledger.DecisionPage, error) {
		if len(q.IDs) != 1 || q.Limit < 1 {
			return ledger.DecisionPage{}, fmt.Errorf("%w: filter %+v", ledger.ErrInvalidQuery, q)
		}
		if q.IDs[0] == missing {
			return ledger.DecisionPage{}, &ledger.NotFoundError{Kind: ledger.RecordKindDecision, ID: string(missing)}
		}
		d, ok := decisions[q.IDs[0]]
		if !ok {
			return ledger.DecisionPage{}, nil
		}
		return ledger.DecisionPage{Decisions: []ledger.DecisionRecord{d}, Total: 1}, nil
	}
	for id, want := range map[ids.DecisionID]port.DecisionRecord{
		byTool:   {Run: run, RegisteredByTool: true},
		byEngine: {Run: run},
	} {
		if got, err := a.Decision(ctx, nil, id); err != nil || got != want {
			t.Errorf("Decision = %+v, %v; want %+v", got, err, want)
		}
	}
	for _, id := range []ids.DecisionID{missing, ids.New[ids.DecisionID]()} {
		if _, err := a.Decision(ctx, nil, id); !errors.Is(err, port.ErrUnknownDecision) {
			t.Errorf("Decision of an unknown decision: error = %v", err)
		}
	}
}

// TestLedgerCorrectDecision checks that only changed fields are sent and
// that changes ledger cannot correct are refused.
func TestLedgerCorrectDecision(t *testing.T) {
	ctx, f, a := ledgerRig(t)
	run, decision, pending, tx := ids.New[ids.RunID](), ids.New[ids.DecisionID](), ids.New[ids.PendingID](), &gorm.DB{}
	f.DecisionsFunc = func(_ context.Context, _ *gorm.DB, q ledger.DecisionFilter) (ledger.DecisionPage, error) {
		if q.IDs[0] != decision {
			return ledger.DecisionPage{}, nil
		}
		return ledger.DecisionPage{Decisions: []ledger.DecisionRecord{{
			ID: decision, Source: ledger.DecisionSourceSession, Question: "Q", Options: []string{"a", "b"}, Choice: "a",
			Rationale: "R", Undo: "U", Basis: &ledger.Basis{Grant: "g1"}, RejectedIssues: []string{"i1"}, By: runBy(run, ""),
		}}, Total: 1}, nil
	}
	var got []ledger.CorrectionInput
	var next error
	f.CorrectFunc = func(_ context.Context, _ *gorm.DB, in ledger.CorrectionInput) (ledger.Outcome, error) {
		got = append(got, in)
		return ledger.Outcome{Applied: true}, next
	}
	content := port.DecisionContent{
		Question: "Q", Options: []string{"a", "c"}, Choice: "c", Rationale: "R", Undo: "U", Basis: &port.DecisionBasis{Pending: pending},
	}
	correct := func(c port.DecisionContent, d ids.DecisionID) error {
		return a.CorrectDecision(ctx, tx, port.DecisionCorrection{Decision: d, Run: run, Content: c, Reason: "The choice was mistyped."})
	}
	if err := correct(content, decision); err != nil {
		t.Fatalf("CorrectDecision: %v", err)
	}
	choice := "c"
	want := []ledger.CorrectionInput{{
		Decision:    decision,
		DecisionFix: &ledger.DecisionFix{Options: []string{"a", "c"}, Choice: &choice, Basis: &ledger.Basis{Pending: pending}},
		By:          runBy(run, "The choice was mistyped."),
	}}
	if !reflect.DeepEqual(got, want) || f.Calls()[len(f.Calls())-1].Tx != tx {
		t.Errorf("Correct inputs = %+v, want %+v in the caller's tx", got, want)
	}

	rejecting, unbased := content, content
	rejecting.RejectedIssues, unbased.Basis = []string{"i2"}, nil
	for name, c := range map[string]port.DecisionContent{"rejected issues": rejecting, "basis removed": unbased} {
		if err := correct(c, decision); !errors.Is(err, agent.ErrInvalidRequest) {
			t.Errorf("%s: error = %v, want ErrInvalidRequest", name, err)
		}
	}
	if err := correct(content, ids.New[ids.DecisionID]()); !errors.Is(err, port.ErrUnknownDecision) {
		t.Errorf("unknown decision: error = %v", err)
	}
	next = &ledger.TextError{Field: "By.Reason", Problem: ledger.TextProblemNotOneLine}
	if _, ok := errors.AsType[*port.TextFormatError](correct(content, decision)); !ok {
		t.Error("text refused: want a TextFormatError")
	}
	if len(got) != 2 {
		t.Errorf("Correct called %d times, want 2", len(got))
	}
}

// TestLedgerRequestCausedErrors checks that the ledger errors a request
// causes, an ended item and a basis or cause naming a record that does not
// exist, are invalid requests with a fixed text that names only the kind of
// object.
func TestLedgerRequestCausedErrors(t *testing.T) {
	ctx, f, a := ledgerRig(t)
	run, tx := ids.New[ids.RunID](), &gorm.DB{}
	lower := string(ids.New[ids.PendingID]())
	var next error
	f.ReportWorkItemFunc = func(context.Context, *gorm.DB, ledger.WorkItemInput) (ledger.EventResult, error) {
		return ledger.EventResult{}, next
	}
	f.RecordDecisionFunc = func(context.Context, *gorm.DB, ledger.DecisionInput) (ledger.DecisionResult, error) {
		return ledger.DecisionResult{}, next
	}
	calls := map[string]func() error{
		"report work item": func() error {
			_, err := a.RecordWorkItem(ctx, tx, port.WorkItemReport{Item: ids.New[ids.ItemID](), Event: port.WorkItemStarted, Run: run})
			return err
		},
		"record decision": func() error {
			_, _, err := a.RecordDecision(ctx, tx, port.DecisionInput{Item: ids.New[ids.ItemID](), Run: run})
			return err
		},
	}
	cases := []struct {
		name string
		err  error
		want string
	}{
		{"ended", fmt.Errorf("lower %s: %w", lower, ledger.ErrEnded), "the item has ended"},
		{
			"basis not found",
			&ledger.TargetNotFoundError{Role: ledger.TargetRoleBasis, Kind: ledger.RecordKindPending, ID: lower},
			"the referenced pending does not exist",
		},
		{
			"cause not found",
			fmt.Errorf("lower: %w", &ledger.TargetNotFoundError{Role: ledger.TargetRoleCause, Kind: ledger.RecordKindItem, ID: lower}),
			"the referenced item does not exist",
		},
	}
	for op, call := range calls {
		for _, c := range cases {
			next = c.err
			err := call()
			want := agent.ErrInvalidRequest.Error() + ": " + op + ": " + c.want
			if !errors.Is(err, agent.ErrInvalidRequest) || err.Error() != want {
				t.Errorf("%s, %s: error = %v, want an invalid request %q", op, c.name, err, want)
			}
			if err != nil && (strings.Contains(err.Error(), lower) || strings.Contains(err.Error(), "ledger")) {
				t.Errorf("%s, %s: error text %q carries the lower text", op, c.name, err)
			}
		}
		next = &ledger.CycleError{Items: []ids.ItemID{ids.New[ids.ItemID]()}}
		if err := call(); err == nil || errors.Is(err, agent.ErrInvalidRequest) || err.Error() != op+": cycle" {
			t.Errorf("%s, cycle: error = %v, want the class text only", op, err)
		}
	}
}
