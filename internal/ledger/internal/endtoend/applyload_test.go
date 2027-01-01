package endtoend

import (
	"cmp"
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/derive"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

var (
	applyTimeType       = reflect.TypeFor[time.Time]()
	applyCorrectionType = reflect.TypeFor[ledger.CorrectionRecord]()
	applyDecisionType   = reflect.TypeFor[ledger.DecisionRecord]()

	applyRunBy     = ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindRun, Run: "run-5"}}
	applyControlBy = ledger.By{Registrant: ledger.Registrant{Kind: ledger.RegistrantKindControl, Control: "pause-2"}}
)

// applyNormalise returns a copy of v in which an empty list or map is nil and
// a time is its UTC instant. Inside a CorrectionRecord (the replaced values)
// and in DecisionRecord.Options, nil and empty stay as they are.
func applyNormalise(v reflect.Value, keep bool) reflect.Value {
	typ := v.Type()
	if typ == applyTimeType {
		return reflect.ValueOf(v.Interface().(time.Time).UTC())
	}
	switch v.Kind() {
	case reflect.Struct:
		out := reflect.New(typ).Elem()
		keepAll := keep || typ == applyCorrectionType
		for i := range v.NumField() {
			fieldKeep := keepAll || (typ == applyDecisionType && typ.Field(i).Name == "Options")
			out.Field(i).Set(applyNormalise(v.Field(i), fieldKeep))
		}
		return out
	case reflect.Slice:
		if v.IsNil() || (v.Len() == 0 && !keep) {
			return reflect.Zero(typ)
		}
		out := reflect.MakeSlice(typ, v.Len(), v.Len())
		for i := range v.Len() {
			out.Index(i).Set(applyNormalise(v.Index(i), keep))
		}
		return out
	case reflect.Map:
		if v.IsNil() || (v.Len() == 0 && !keep) {
			return reflect.Zero(typ)
		}
		out := reflect.MakeMapWithSize(typ, v.Len())
		for it := v.MapRange(); it.Next(); {
			out.SetMapIndex(it.Key(), applyNormalise(it.Value(), keep))
		}
		return out
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		out := reflect.New(typ.Elem())
		out.Elem().Set(applyNormalise(v.Elem(), keep))
		return out
	case reflect.Interface:
		if v.IsNil() {
			return v
		}
		out := reflect.New(typ).Elem()
		out.Set(applyNormalise(v.Elem(), keep))
		return out
	}
	return v
}

// applyDiffs appends to out where a and b, both normalised, differ, naming
// the path of each difference; it stops after 12.
func applyDiffs(path string, a, b reflect.Value, out *[]string) {
	if len(*out) >= 12 || reflect.DeepEqual(a.Interface(), b.Interface()) {
		return
	}
	add := func(format string, args ...any) { *out = append(*out, path+": "+fmt.Sprintf(format, args...)) }
	switch {
	case a.Type() == applyTimeType:
		add("%v != %v", a.Interface(), b.Interface())
	case a.Kind() == reflect.Struct:
		for i := range a.NumField() {
			applyDiffs(path+"."+a.Type().Field(i).Name, a.Field(i), b.Field(i), out)
		}
	case a.Kind() == reflect.Map:
		keys := map[string]reflect.Value{}
		for _, m := range []reflect.Value{a, b} {
			for it := m.MapRange(); it.Next(); {
				keys[fmt.Sprint(it.Key().Interface())] = it.Key()
			}
		}
		for _, name := range slices.Sorted(func(yield func(string) bool) {
			for k := range keys {
				if !yield(k) {
					return
				}
			}
		}) {
			k := keys[name]
			av, bv := a.MapIndex(k), b.MapIndex(k)
			switch {
			case !av.IsValid():
				add("[%s] only after the load: %+v", name, bv.Interface())
			case !bv.IsValid():
				add("[%s] only in the applied book: %+v", name, av.Interface())
			default:
				applyDiffs(path+"["+name+"]", av, bv, out)
			}
		}
	case a.Kind() == reflect.Slice && a.Len() == b.Len() && a.Len() > 0:
		for i := range a.Len() {
			applyDiffs(fmt.Sprintf("%s[%d]", path, i), a.Index(i), b.Index(i), out)
		}
	case a.Kind() == reflect.Pointer && !a.IsNil() && !b.IsNil():
		applyDiffs(path, a.Elem(), b.Elem(), out)
	case a.Kind() == reflect.Interface && !a.IsNil() && !b.IsNil() && a.Elem().Type() == b.Elem().Type():
		applyDiffs(path, a.Elem(), b.Elem(), out)
	default:
		add("%#v != %#v", a.Interface(), b.Interface())
	}
}

// applyCompareBooks fails the test, naming label, for each place where the
// Book of derive.Apply (applied) and the Book the store loaded (loaded)
// differ, after the one normalisation of applyNormalise.
func applyCompareBooks(t *testing.T, label string, applied, loaded *model.Book) {
	t.Helper()
	a, l := applyNormalise(reflect.ValueOf(applied), false), applyNormalise(reflect.ValueOf(loaded), false)
	var diffs []string
	applyDiffs("Book", a.Elem(), l.Elem(), &diffs)
	if len(diffs) > 0 {
		t.Errorf("%s: derive.Apply differs from the reload (left: applied, right: loaded):\n  %s", label, strings.Join(diffs, "\n  "))
	}
}

// applyResult is one derive function's result on one Book, normalised as
// applyNormalise does, with its error text.
type applyResult struct {
	Value any
	Err   string
}

func applyCall(v any, err error) applyResult {
	r := applyResult{Value: applyNormalise(reflect.ValueOf(v), false).Interface()}
	if err != nil {
		r.Err = err.Error()
	}
	return r
}

// applyDerived returns, keyed by function and argument, what the derive
// functions that read a Book after write w give on b; before is the Book
// before w.
func applyDerived(b, before *model.Book, w model.Writes) map[string]applyResult {
	out := map[string]applyResult{}
	for id, rec := range b.Items {
		out["Status "+string(id)] = applyCall(derive.Status(b, id))
		e, found, err := derive.StatusEvent(b, id)
		out["StatusEvent "+string(id)] = applyCall(struct {
			Event ledger.EventRecord
			Found bool
		}{e, found}, err)
		out["ItemView "+string(id)] = applyCall(derive.ItemView(b, id))
		out["Attributes "+string(id)] = applyCall(derive.Attributes(b, id))
		out["Plans "+string(id)] = applyCall(derive.Plans(b, id))
		switch rec.Kind {
		case ledger.ItemTask:
			out["Verdict "+string(id)] = applyCall(derive.Verdict(b, id))
		case ledger.ItemUnit:
			at, ok, err := derive.StartableAt(b, id)
			out["StartableAt "+string(id)] = applyCall(struct {
				At time.Time
				OK bool
			}{at, ok}, err)
		}
	}
	for _, c := range b.Constraints {
		k := c.Key
		name := fmt.Sprintf("Value %s %s %s %s %s %d", k.Kind, k.Waiting, k.Counterpart, k.Until, k.Blocks, c.RegisteredAt.UnixNano())
		out[name] = applyCall(derive.Value(b, c))
	}
	out["Compare"] = applyCall(derive.Compare(before, b, w))
	out["ChangedItems"] = applyCall(derive.ChangedItems(b, w))
	return out
}

func applyShow(r applyResult, ok bool) string {
	if !ok {
		return "absent"
	}
	if js, err := json.Marshal(r); err == nil {
		return string(js)
	}
	return fmt.Sprintf("%+v", r)
}

// applyCompareDerived fails the test, naming label, for each derive function
// whose result on applied differs from its result on loaded.
func applyCompareDerived(t *testing.T, label string, before *model.Book, w model.Writes, applied, loaded *model.Book) {
	t.Helper()
	a, l := applyDerived(applied, before, w), applyDerived(loaded, before, w)
	names := map[string]bool{}
	for name := range a {
		names[name] = true
	}
	for name := range l {
		names[name] = true
	}
	for _, name := range slices.Sorted(maps.Keys(names)) {
		ar, aok := a[name]
		lr, lok := l[name]
		if !aok || !lok || !reflect.DeepEqual(ar, lr) {
			t.Errorf("%s: %s differs:\n  applied: %s\n  loaded:  %s", label, name, applyShow(ar, aok), applyShow(lr, lok))
		}
	}
}

// applyLoadOrder returns a copy of b whose constraints are in store.Load's
// order: by waiting item, counterpart, kind, until, blocks and registration
// time. Load breaks a remaining tie by row, which a record does not carry;
// the stable sort keeps Apply's order there, which is the rows' order.
func applyLoadOrder(b *model.Book) *model.Book {
	out := *b
	out.Constraints = slices.Clone(b.Constraints)
	slices.SortStableFunc(out.Constraints, func(x, y ledger.ConstraintRecord) int {
		return cmp.Or(
			cmp.Compare(x.Key.Waiting, y.Key.Waiting),
			cmp.Compare(x.Key.Counterpart, y.Key.Counterpart),
			cmp.Compare(x.Key.Kind, y.Key.Kind),
			cmp.Compare(x.Key.Until, y.Key.Until),
			cmp.Compare(x.Key.Blocks, y.Key.Blocks),
			x.RegisteredAt.Compare(y.RegisteredAt),
		)
	})
	return &out
}

// applyCompare fails the test, naming label, where applied, the Book of
// derive.Apply of w on before, disagrees with loaded, the Book loaded after
// w: first in the result of a derive function, then in the Books themselves
// with applied's constraints in Load's order.
func applyCompare(t *testing.T, label string, before *model.Book, w model.Writes, applied, loaded *model.Book) {
	t.Helper()
	applyCompareDerived(t, label, before, w, applied, loaded)
	applyCompareBooks(t, label, applyLoadOrder(applied), loaded)
}

// applyTapCalls returns how many calls went through the tap.
func applyTapCalls(r *rig) int {
	r.tap.mu.Lock()
	defer r.tap.mu.Unlock()
	return len(r.tap.calls)
}

// applyScript runs writes one per transaction and checks each against the
// reload, keeping which slice fields of model.Writes were non-empty.
type applyScript struct {
	t       *testing.T
	r       *rig
	ctx     context.Context
	covered map[string]bool
}

// applyDo runs call in one transaction, expects exactly one write through the
// tap, and compares derive.Apply of the whole ledger loaded before it with
// the whole ledger loaded after it.
func applyDo[T any](s *applyScript, name string, call func(ctx context.Context, tx *gorm.DB) (T, error)) T {
	s.t.Helper()
	var res T
	err := db.Transact(s.ctx, s.r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
		before := s.r.whole(s.t, ctx, tx)
		calls := applyTapCalls(s.r)
		var err error
		if res, err = call(ctx, tx); err != nil {
			return fmt.Errorf("%s: %w", name, err)
		}
		if got := applyTapCalls(s.r); got != calls+1 {
			return fmt.Errorf("%s: %d calls went through the tap, want 1", name, got-calls)
		}
		writes := s.r.tap.last(s.t).Applied.Writes
		applied, err := derive.Apply(before, writes)
		if err != nil {
			return fmt.Errorf("%s: derive.Apply: %w", name, err)
		}
		applyCompare(s.t, name, before, writes, applied, s.r.whole(s.t, ctx, tx))
		v := reflect.ValueOf(writes)
		for i := range v.NumField() {
			if f := v.Type().Field(i); f.Type.Kind() == reflect.Slice && v.Field(i).Len() > 0 {
				s.covered[f.Name] = true
			}
		}
		return nil
	})
	if err != nil {
		s.t.Fatalf("transaction: %v", err)
	}
	return res
}

func applyEngineAt(reason string, cause ledger.Cause) ledger.By {
	return ledger.By{Registrant: engine.Registrant, Cause: cause, Reason: reason}
}

func applyReasoned(by ledger.By, reason string) ledger.By {
	by.Reason = reason
	return by
}

// TestApplyMatchesLoad checks, for each write of a fixed script that fills
// every slice field of model.Writes, that the whole ledger loaded before the
// write with derive.Apply of the write's rows agrees with the whole ledger
// loaded after it. First every derive function that reads the Book after a
// write gives the same result on both: Status, StatusEvent, ItemView,
// Attributes and Plans of every item, Verdict of every task, StartableAt of
// every unit, Value of every constraint, Compare and ChangedItems (Apply and
// Step read only the Book before the write). Then the two Books are equal
// after one normalisation: an empty list or map is nil except in a
// CorrectionRecord and in DecisionRecord.Options, times compare as instants,
// and the applied Book's constraints are put in the order Load returns them.
// The derive results compare under the same normalisation without that order.
func TestApplyMatchesLoad(t *testing.T) {
	applyRunScript(t, false)
}

// applyRunScript runs the script of TestApplyMatchesLoad. Without full it
// leaves out the writes that repeat kinds of rows the rest of the script
// fills: the second project, cancelling the wait, activating and starting,
// the run's reports, the return, resubmission, approval and correction of an
// issue text, the hold on the task and its update, and the last correction
// of options.
func applyRunScript(t *testing.T, full bool) {
	r := newRig(t)
	s := &applyScript{t: t, r: r, ctx: tenanttest.Enter(t, context.Background(), tenantA), covered: map[string]bool{}}
	w := r.w

	created := applyDo(s, "create project-p", func(ctx context.Context, tx *gorm.DB) (ledger.CreateResult, error) {
		return w.CreateItems(ctx, tx, ledger.CreateInput{
			Project: projectP,
			Tasks: []ledger.NewTask{
				{
					Ref: "t1", Title: "Deliver the ledger", Origin: ledger.Origin{Requirement: "requirement-r"},
					Scope: "the ledger tables", DoneCriteria: "every property holds", TargetBranch: "main", Interfaces: "none",
				},
				{Ref: "t2", Title: "Deliver the queries", Origin: ledger.Origin{Report: "report-1"}, TargetBranch: "main"},
			},
			Units: []ledger.NewUnit{
				{Ref: "u1", Task: ledger.ItemRef{Ref: "t1"}, Title: "Write the rules"},
				{
					Ref: "u2", Task: ledger.ItemRef{Ref: "t1"}, Title: "Repair the rules", Fix: true,
					IntroducedBy: &ledger.IntroducedBy{Unknown: "not found yet"},
				},
				{Ref: "u3", Task: ledger.ItemRef{Ref: "t1"}, Title: "Write the tests"},
				{Ref: "ux", Task: ledger.ItemRef{Ref: "t2"}, Title: "Write the queries", Urgent: true, Theme: true},
			},
			WorkItems: []ledger.NewWorkItem{{Ref: "w1", Unit: ledger.ItemRef{Ref: "u1"}, Number: "1", Title: "Write the store"}},
			Dependencies: []ledger.NewDependency{{
				Waiting: ledger.ItemRef{Ref: "u2"}, On: ledger.ItemRef{Ref: "u1"},
				Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "the repair needs the rules",
			}},
			By: engine,
		})
	})
	t1, u1, u2, u3, w1 := created.Items["t1"], created.Items["u1"], created.Items["u2"], created.Items["u3"], created.Items["w1"]

	if full {
		applyDo(s, "create project-q", func(ctx context.Context, tx *gorm.DB) (ledger.CreateResult, error) {
			return w.CreateItems(ctx, tx, ledger.CreateInput{
				Project: projectQ,
				Tasks:   []ledger.NewTask{{Ref: "tq", Title: "Use the ledger", Origin: ledger.Origin{Requirement: "requirement-q"}, TargetBranch: "main"}},
				Units:   []ledger.NewUnit{{Ref: "q1", Task: ledger.ItemRef{Ref: "tq"}, Title: "Read the rules", Priority: ledger.PriorityHigh}},
				Dependencies: []ledger.NewDependency{{
					Waiting: ledger.ItemRef{Ref: "q1"}, On: ledger.ItemRef{ID: u1},
					Until: ledger.UntilApproved, Blocks: ledger.BlocksStart, Reason: "needs the approved rules",
				}},
				By: engine,
			})
		})
	}

	update := func(name string, in ledger.UpdateInput) {
		in.By = applyReasoned(engine, "update "+name)
		applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) { return w.UpdateItem(ctx, tx, in) })
	}
	update("u1 attributes", ledger.UpdateInput{
		Item: u1, Title: new("Write the rules again"), Priority: new(ledger.PriorityHigh), Urgent: new(true), Theme: new(true),
	})
	update("u2 introduced by", ledger.UpdateInput{Item: u2, IntroducedBy: &ledger.IntroducedBy{Units: []ids.ItemID{u1}}})
	update("t1 scope", ledger.UpdateInput{
		Item: t1, Title: new("Deliver the whole ledger"), Scope: new("the ledger tables and rules"), DoneCriteria: new("all properties hold"),
	})
	dep := ledger.DependencySpec{On: u1, Until: ledger.UntilSubmitted, Blocks: ledger.BlocksPlan, Reason: "tests follow the rules"}
	update("u3 adds a dependency", ledger.UpdateInput{Item: u3, AddDependencies: []ledger.DependencySpec{dep}})
	dep.Reason = "tests follow the submitted rules"
	update("u3 adds it again", ledger.UpdateInput{Item: u3, AddDependencies: []ledger.DependencySpec{dep}})
	dep.Reason = "no longer needed"
	update("u3 removes it", ledger.UpdateInput{Item: u3, RemoveDependencies: []ledger.DependencySpec{dep}})

	wait := func(name string, call func(context.Context, *gorm.DB, ledger.WaitInput) (ledger.Outcome, error), reason string) {
		in := ledger.WaitInput{Unit: u3, On: u2, By: applyReasoned(engine, reason)}
		applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) { return call(ctx, tx, in) })
	}
	wait("start the wait", w.StartWait, "the tests need the repair")
	wait("start the wait again", w.StartWait, "the tests need the finished repair")
	if full {
		wait("cancel the wait", w.CancelWait, "the repair is no longer needed")
	}

	plan := func(name string, in ledger.PlanVersionInput) ledger.PlanVersionResult {
		in.Item, in.By = u1, applyReasoned(engine, name)
		return applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.PlanVersionResult, error) {
			return w.RegisterPlanVersion(ctx, tx, in)
		})
	}
	plan("register version 1", ledger.PlanVersionInput{CopyPath: "plans/u1-v1.md", Digest: "sha256:aa01"})
	plan("register version 2", ledger.PlanVersionInput{
		CopyPath: "plans/u1-v2.md", Digest: "sha256:aa02", NeedsWorktree: true, ChangesCode: true, Credentials: []string{"registry-token", "deploy-key"},
	})
	event := func(name string, item ids.ItemID, p ledger.Payload, by ledger.By) ledger.EventResult {
		return applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.EventResult, error) {
			return w.RecordEvent(ctx, tx, ledger.EventInput{Item: item, Payload: p, By: by})
		})
	}
	if full {
		event("activate version 2", u1, ledger.PlanActivated{Version: 2}, engine)
		event("start u1", u1, ledger.Started{}, engine)

		report := func(name string, kind ledger.EventKind) {
			applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.EventResult, error) {
				return w.ReportWorkItem(ctx, tx, ledger.WorkItemInput{Item: w1, Kind: kind, Run: "run-5"})
			})
		}
		report("the run starts the work item", ledger.EventStarted)
		report("the run reports the start again", ledger.EventStarted)
		report("the run completes the work item", ledger.EventCompleted)
	}

	submit := func(name string, in ledger.SubmissionInput) ledger.SubmissionResult {
		in.Unit, in.By = u1, applyReasoned(engine, name)
		return applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.SubmissionResult, error) {
			return w.RegisterSubmission(ctx, tx, in)
		})
	}
	submit("submit with commits", ledger.SubmissionInput{
		PlanVersion: 2, Commits: &ledger.CommitRange{Base: "base-1", Tip: "tip-1"},
		Evidence: &ledger.Artifact{Path: "evidence/e1.md", Digest: "sha256:e1"}, Report: &ledger.Artifact{Path: "reports/r1.md", Digest: "sha256:r1"},
		Size: &ledger.ChangeSize{Files: 3, CodeAdded: 10, CodeDeleted: 2, TestAdded: 5, DocAdded: 1, GeneratedAdded: 7},
	})
	second := submit("submit without commits", ledger.SubmissionInput{PlanVersion: 1})
	applyDo(s, "repoint the second submission", func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
		return w.RepointSubmission(ctx, tx, ledger.RepointInput{
			Submission: second.Submission, PlanVersion: 2, By: applyReasoned(engine, "the version 2 plan was the one submitted"),
		})
	})
	correct := func(name string, in ledger.CorrectionInput) {
		in.By = applyReasoned(applyControlBy, name)
		applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) { return w.Correct(ctx, tx, in) })
	}
	if full {
		returned := event("return the second submission", u1, ledger.Returned{
			Submission: second.Submission, ReturnKind: ledger.ReturnKindReview,
			Issues: []ledger.ReviewIssue{{ID: "i1", Owner: ledger.IssueOwnerImplementation, Text: "the store drops a time"}},
		}, engine)
		third := submit("submit again", ledger.SubmissionInput{PlanVersion: 2})
		event("approve the third submission", u1, ledger.Approved{Submission: third.Submission}, engine)
		correct("correct an issue text", ledger.CorrectionInput{
			Event: returned.Event, EventFix: &ledger.EventFix{IssueTexts: map[string]string{"i1": "the store drops the nanoseconds of a time"}},
		})
	}

	linked := event("link an issue to u3", u3, ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "#12", Link: "https://example.com/issues/12"}}, engine)
	caused := event("link an issue caused by the first", u1, ledger.IssueLinked{Issue: ledger.IssueRef{Ref: "#13"}},
		applyEngineAt("the second issue follows the first", ledger.Cause{Kind: ledger.CauseKindEvent, Event: linked.Event}))
	correct("correct the reason of an event", ledger.CorrectionInput{
		Event: caused.Event, EventFix: &ledger.EventFix{Reason: new("the second issue follows the first one")},
	})
	applyDo(s, "delete the cause", func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
		return w.DeleteEvent(ctx, tx, ledger.DeleteInput{Event: linked.Event, By: applyReasoned(applyControlBy, "linked by mistake")})
	})

	raise := func(name string, in ledger.PendingInput) ledger.PendingResult {
		in.By = applyReasoned(engine, name)
		return applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.PendingResult, error) {
			return w.RaisePending(ctx, tx, in)
		})
	}
	p1 := raise("raise a decision on u3", ledger.PendingInput{
		Subject: ledger.PendingSubject{Item: u3}, Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsItem,
		Question: "Which order do the tests run in?", Background: "The tests can run by seed or by write.", Options: []string{"by seed", "by write"},
		Recommendation: "by seed",
	})
	p2 := raise("raise a blocker on a credential", ledger.PendingInput{
		Subject: ledger.PendingSubject{Project: projectP, Credential: "registry-token"}, Kind: ledger.PendingKindBlocker,
		Stops: ledger.PendingStopsAction, Raiser: "run-5", Question: "Who renews the credential?", Background: "It expires tomorrow.",
		Options: []string{"the user"},
	})
	p3 := raise("raise a pending item to withdraw", ledger.PendingInput{
		Subject: ledger.PendingSubject{Project: projectQ}, Kind: ledger.PendingKindDecision, Stops: ledger.PendingStopsAction,
		Question: "Which branch does the project target?", Background: "Two branches are open.", Options: []string{"main", "next"},
	})
	applyDo(s, "note the first pending item", func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
		return w.NotePending(ctx, tx, ledger.PendingNoteInput{Pending: p1.Pending, Text: "The tests were split by seed.", By: engine})
	})
	applyDo(s, "answer the first pending item", func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
		return w.AnswerPending(ctx, tx, ledger.PendingAnswerInput{Pending: p1.Pending, Text: "by seed", By: applyControlBy})
	})
	applyDo(s, "withdraw the third pending item", func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
		return w.WithdrawPending(ctx, tx, ledger.PendingWithdrawInput{Pending: p3.Pending, By: applyReasoned(engine, "the branch is settled")})
	})

	hold := func(name string, in ledger.HoldInput) ledger.HoldResult {
		in.By = applyReasoned(engine, name)
		return applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.HoldResult, error) { return w.PlaceHold(ctx, tx, in) })
	}
	hold("hold u2 for u1", ledger.HoldInput{Item: u2, Reason: "waits-for-unit", Detail: "u1 has to land first", Counterpart: u1})
	h2 := hold("hold u3 for a pending item", ledger.HoldInput{Item: u3, Reason: "waits-for-answer", Awaiting: ledger.HoldAwaiting{Pending: p1.Pending}})
	type holdUpdate struct {
		name     string
		hold     ids.HoldID
		awaiting ledger.HoldAwaiting
	}
	updates := []holdUpdate{{"the hold on u3 awaits another pending item", h2.Hold, ledger.HoldAwaiting{Pending: p2.Pending}}}
	if full {
		h3 := hold("hold t1 for a change", ledger.HoldInput{Item: t1, Reason: "waits-for-change", Awaiting: ledger.HoldAwaiting{Change: "flow-change-1"}})
		updates = append(updates, holdUpdate{"the hold on t1 awaits a pending item", h3.Hold, ledger.HoldAwaiting{Pending: p1.Pending}})
	}
	for _, u := range updates {
		applyDo(s, u.name, func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
			return w.UpdateHold(ctx, tx, ledger.HoldUpdateInput{Hold: u.hold, Awaiting: u.awaiting, By: applyReasoned(engine, u.name)})
		})
	}
	applyDo(s, "release the hold on u3", func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
		return w.ReleaseHold(ctx, tx, ledger.HoldReleaseInput{Hold: h2.Hold, By: applyReasoned(engine, "the answer arrived")})
	})

	decide := func(name string, in ledger.DecisionInput) ledger.DecisionResult {
		return applyDo(s, name, func(ctx context.Context, tx *gorm.DB) (ledger.DecisionResult, error) {
			return w.RecordDecision(ctx, tx, in)
		})
	}
	decide("a session decides on u2", ledger.DecisionInput{
		Project: projectP, Item: u2, Source: ledger.DecisionSourceSession, Question: "How is the repair checked?",
		Options: []string{"by test", "by hand"}, Choice: "by test", Rationale: "A test keeps it fixed.", Undo: "Check by hand.",
		Basis: &ledger.Basis{Grant: "grant-1"}, RejectedIssues: []string{"i1"}, SessionRuns: []ids.RunID{"run-5"},
		By: applyReasoned(applyRunBy, "the session chose"),
	})
	d1 := decide("a user decides without options", ledger.DecisionInput{
		Project: projectP, Source: ledger.DecisionSourceUser, Question: "Is the ledger ready?", Choice: "yes",
		By: applyReasoned(applyControlBy, "the user answered"),
	})
	d2 := decide("a user decides with options", ledger.DecisionInput{
		Project: projectP, Item: u3, Source: ledger.DecisionSourceUser, Question: "Which tests run first?", Options: []string{"a", "b"}, Choice: "a",
		Basis: &ledger.Basis{Pending: p2.Pending}, By: applyReasoned(applyControlBy, "the user answered"),
	})
	d3 := decide("a user decides on another question", ledger.DecisionInput{
		Project: projectQ, Source: ledger.DecisionSourceUser, Question: "Is the branch right?", Choice: "yes",
		By: applyReasoned(applyControlBy, "the user answered"),
	})
	correct("empty the options of a decision", ledger.CorrectionInput{Decision: d2.Decision, DecisionFix: &ledger.DecisionFix{Options: []string{}}})
	correct("correct one option", ledger.CorrectionInput{Decision: d2.Decision, DecisionFix: &ledger.DecisionFix{Options: []string{"a"}}})
	correct("correct a choice and keep nil options", ledger.CorrectionInput{Decision: d3.Decision, DecisionFix: &ledger.DecisionFix{Choice: new("no")}})
	if full {
		correct("set empty options beside a choice", ledger.CorrectionInput{
			Decision: d1.Decision, DecisionFix: &ledger.DecisionFix{Options: []string{}, Choice: new("no")},
		})
	}

	landed := event("land u3", u3, ledger.Landed{Base: "base-3", Tip: "tip-3"}, engine)
	applyDo(s, "record the size of the landing", func(ctx context.Context, tx *gorm.DB) (ledger.Outcome, error) {
		return w.RecordSize(ctx, tx, ledger.SizeInput{
			Event: landed.Event, Size: ledger.ChangeSize{Files: 2, CodeAdded: 4, TestAdded: 9}, By: applyReasoned(engine, "the size was measured after landing"),
		})
	})

	v := reflect.ValueOf(model.Writes{})
	for i := range v.NumField() {
		if f := v.Type().Field(i); f.Type.Kind() == reflect.Slice && !s.covered[f.Name] {
			t.Errorf("no write of the script fills model.Writes.%s", f.Name)
		}
	}
}
