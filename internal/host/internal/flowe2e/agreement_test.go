package flowe2e_test

import (
	"context"
	"encoding/json"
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
	"github.com/wangzw/deepflow/internal/flow/assembly"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/ledgermodel"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// TestLedgerAdapterAgreesWithModel applies fixed write sequences to the real
// ledger behind flow's adapter and to the abstract ledger ledgermodel, with
// the same time for both, and after every write compares the values of
// every unit and task the sequence created, the pending items about project
// P itself and the items the write changed. The ids each ledger assigns
// differ; both sides are compared with every id replaced by the name of the
// item or of the write that returned it. What the port leaves in no
// particular order (TaskValues.Units, UnitValues.OpenWorkItems,
// Dependencies, Waits and WorkItemDependencies, the Holds and Pendings of
// both, and the project's pending items) is compared without regard to
// order, every other field by position.
//
// design-flow "算法保持的性质和验证" lists four differences between the two
// ledgers. None of them is reached here: every write passes the ledger's
// checks of form, which the abstract ledger does not make (the first); every
// write has an instant of its own (the second, same-instant order); no
// sequence adds a constraint the two cycle checks judge differently (the
// third); and no sequence starts from a snapshot, so Seed is not used (the
// fourth).
//
// The dependency sequence is compared only after the writes dependencyGate
// names, to keep the package within its time;
// TestLedgerAdapterAgreesWithModelEveryWrite, under the build tag flowagree,
// compares it after every write.
func TestLedgerAdapterAgreesWithModel(t *testing.T) {
	for _, seq := range agreementSequences {
		t.Run(seq.name, func(t *testing.T) {
			t.Parallel()
			runSequence(t, seq.steps, seq.gate, false)
		})
	}
}

// agreementStart is the time of the first write of a sequence; each write is
// a minute after the one before it.
var agreementStart = rigStart.Add(time.Hour)

// step is one write of a sequence. name labels the write's result, so later
// steps can use the ids it returned; write builds the write with the ids of
// the side it is applied to.
type step struct {
	name  string
	write func(s *side) port.LedgerWrite
}

// side is one of the two ledgers a sequence is applied to, with the ids its
// writes returned.
type side struct {
	t *testing.T
	// items holds the items the sequence created, by Ref.
	items map[string]ids.ItemID
	// results holds the result of each write, by step name.
	results   map[string]port.WriteResult
	apply     func(w port.LedgerWrite, now time.Time) (port.WriteResult, error)
	values    func(units, tasks []ids.ItemID) ([]port.UnitValues, []port.TaskValues, error)
	decisions func(items []ids.ItemID) ([]port.DecisionValue, error)
	// pendings reads the pending items about project P itself.
	pendings func() ([]port.PendingValue, error)
}

func newSide(t *testing.T) *side {
	return &side{t: t, items: map[string]ids.ItemID{}, results: map[string]port.WriteResult{}}
}

// realSide is the real ledger of r behind flow's adapter.
func realSide(t *testing.T, r rig) *side {
	ctx := tenanttest.Enter(t, t.Context(), tenantID)
	l := assembly.NewLedger(r.DB, r.Ledger)
	s := newSide(t)
	s.apply = func(w port.LedgerWrite, now time.Time) (port.WriteResult, error) {
		r.Clock.Set(now)
		var res port.WriteResult
		err := db.Transact(ctx, r.DB, func(ctx context.Context, tx *gorm.DB) error {
			var err error
			res, err = l.Write(ctx, tx, w)
			return err
		})
		return res, err
	}
	s.values = func(units, tasks []ids.ItemID) ([]port.UnitValues, []port.TaskValues, error) {
		u, err := l.Units(ctx, nil, units)
		if err != nil {
			return nil, nil, err
		}
		tv, err := l.Tasks(ctx, nil, tasks)
		return u, tv, err
	}
	s.pendings = func() ([]port.PendingValue, error) { return l.ProjectPendings(ctx, nil, projectP) }
	s.decisions = func(items []ids.ItemID) ([]port.DecisionValue, error) {
		return l.Decisions(ctx, nil, items)
	}
	return s
}

// modelSide is a new abstract ledger. The abstract ledger gives a decision
// without its time, which its side takes from the change that recorded it.
func modelSide(t *testing.T) *side {
	m := ledgermodel.New()
	s := newSide(t)
	recordedAt := map[ids.DecisionID]time.Time{}
	s.apply = func(w port.LedgerWrite, now time.Time) (port.WriteResult, error) {
		res, changes, err := m.Apply(w, now)
		for _, c := range changes {
			for _, r := range c.Records {
				if c.Kind == port.LedgerChangeDecisionRecorded && r.Kind == port.RecordKindDecision {
					recordedAt[ids.DecisionID(r.ID)] = c.At
				}
			}
		}
		return res, err
	}
	s.decisions = func(items []ids.ItemID) ([]port.DecisionValue, error) {
		ds := m.Decisions(items)
		for i := range ds {
			ds[i].At = recordedAt[ds[i].ID]
		}
		return ds, nil
	}
	s.values = func(units, tasks []ids.ItemID) ([]port.UnitValues, []port.TaskValues, error) {
		var snap core.Snapshot
		if err := m.Fill(&snap); err != nil {
			return nil, nil, err
		}
		u := make([]port.UnitValues, 0, len(units))
		for _, id := range units {
			u = append(u, snap.Units[id].Ledger)
		}
		tv := make([]port.TaskValues, 0, len(tasks))
		for _, id := range tasks {
			tv = append(tv, snap.Tasks[id].Ledger)
		}
		return u, tv, nil
	}
	s.pendings = func() ([]port.PendingValue, error) {
		snap := core.Snapshot{Project: projectP}
		if err := m.Fill(&snap); err != nil {
			return nil, err
		}
		return snap.ProjectView.Pendings, nil
	}
	return s
}

// item returns the id of the item the sequence created as ref.
func (s *side) item(ref string) ids.ItemID {
	s.t.Helper()
	id, ok := s.items[ref]
	if !ok {
		s.t.Fatalf("the sequence created no item %q", ref)
	}
	return id
}

// result returns the result of the step name.
func (s *side) result(name string) port.WriteResult {
	s.t.Helper()
	res, ok := s.results[name]
	if !ok {
		s.t.Fatalf("the sequence has no step %q before this one", name)
	}
	return res
}

// names maps every id the side's writes returned to its name: an item's
// Ref, or the step's name followed by the kind of id.
func (s *side) names() map[string]string {
	n := map[string]string{}
	for ref, id := range s.items {
		n[string(id)] = ref
	}
	for name, r := range s.results {
		for kind, id := range map[string]string{
			"event": string(r.Event), "approval": string(r.Approval), "hold": string(r.Hold),
			"submission": string(r.Submission), "decision": string(r.Decision), "pending": string(r.Pending),
		} {
			if id != "" {
				n[id] = name + "." + kind
			}
		}
	}
	return n
}

// runSequence applies steps to a new real ledger and a new abstract ledger.
// After every step it compares the items the step changed and, when gate is
// nil or names the step, the values of every unit and task created so far,
// the pending items about project P and, when decisions is set, the
// decisions about every item created so far, in any order.
func runSequence(t *testing.T, steps []step, gate []string, decisions bool) {
	for _, name := range gate {
		if !slices.ContainsFunc(steps, func(st step) bool { return st.name == name }) {
			t.Fatalf("the gate names %q, which is no step of the sequence", name)
		}
	}
	real, model := realSide(t, newRig(t)), modelSide(t)
	var units, tasks []string
	for i, st := range steps {
		now := agreementStart.Add(time.Duration(i) * time.Minute)
		rw, mw := st.write(real), st.write(model)
		rr, rerr := real.apply(rw, now)
		mr, merr := model.apply(mw, now)
		if rerr != nil || merr != nil {
			t.Fatalf("step %s: the real ledger gives error %v, the model %v", st.name, rerr, merr)
		}
		real.record(st.name, rr)
		model.record(st.name, mr)
		if c, ok := rw.(port.CreateItems); ok {
			for _, nt := range c.Tasks {
				tasks = append(tasks, nt.Ref)
			}
			for _, nu := range c.Units {
				units = append(units, nu.Ref)
			}
		}
		rn, mn := real.names(), model.names()
		if rc, mc := changedNames(rr.Changed, rn), changedNames(mr.Changed, mn); !slices.Equal(rc, mc) {
			t.Errorf("step %s changed items: real ledger %v, model %v", st.name, rc, mc)
		}
		if gate == nil || slices.Contains(gate, st.name) {
			ru, rt := real.valuesOf(units, tasks)
			mu, mt := model.valuesOf(units, tasks)
			for j, ref := range units {
				compareFields(t, st.name, ref, symbolic(ru[j], rn), symbolic(mu[j], mn))
			}
			for j, ref := range tasks {
				compareFields(t, st.name, ref, symbolic(rt[j], rn), symbolic(mt[j], mn))
			}
			rp, mp := symbolic(real.projectPendings(), rn), symbolic(model.projectPendings(), mn)
			if r, m := inAnyOrder(reflect.ValueOf(rp)), inAnyOrder(reflect.ValueOf(mp)); !reflect.DeepEqual(r, m) {
				t.Errorf("after step %s, the pending items about %s: real ledger %s, model %s", st.name, projectP, show(r), show(m))
			}
			if decisions {
				refs := slices.Sorted(maps.Keys(real.items))
				rd := inAnyOrder(reflect.ValueOf(symbolic(real.decisionsOf(refs), rn)))
				md := inAnyOrder(reflect.ValueOf(symbolic(model.decisionsOf(refs), mn)))
				if !reflect.DeepEqual(rd, md) {
					t.Errorf("after step %s, decisions: real ledger %s, model %s", st.name, show(rd), show(md))
				}
			}
		}
		if t.Failed() {
			t.FailNow()
		}
	}
}

func (s *side) record(name string, res port.WriteResult) {
	s.results[name] = res
	for ref, id := range res.Items {
		s.items[ref] = id
	}
}

// projectPendings returns the pending items about project P itself, nil for
// none: the adapter gives an empty slice, the abstract ledger nil.
func (s *side) projectPendings() []port.PendingValue {
	s.t.Helper()
	p, err := s.pendings()
	if err != nil {
		s.t.Fatalf("reading the pending items about %s: %v", projectP, err)
	}
	if len(p) == 0 {
		return nil
	}
	return p
}

func (s *side) valuesOf(units, tasks []string) ([]port.UnitValues, []port.TaskValues) {
	s.t.Helper()
	u, tv, err := s.values(itemIDs(s, units), itemIDs(s, tasks))
	if err != nil {
		s.t.Fatalf("reading the values of units %v and tasks %v: %v", units, tasks, err)
	}
	return u, tv
}

func (s *side) decisionsOf(refs []string) []port.DecisionValue {
	s.t.Helper()
	ds, err := s.decisions(itemIDs(s, refs))
	if err != nil {
		s.t.Fatalf("reading the decisions about %v: %v", refs, err)
	}
	return ds
}

func itemIDs(s *side, refs []string) []ids.ItemID {
	out := make([]ids.ItemID, 0, len(refs))
	for _, ref := range refs {
		out = append(out, s.item(ref))
	}
	return out
}

// changedNames returns the names of changed, sorted: the real ledger lists
// them in the order it found them, the abstract ledger in the order of its
// own ids.
func changedNames(changed []ids.ItemID, names map[string]string) []string {
	out := make([]string, 0, len(changed))
	for _, id := range changed {
		out = append(out, nameOf(string(id), names))
	}
	slices.Sort(out)
	return out
}

func nameOf(id string, names map[string]string) string {
	if name, ok := names[id]; ok || id == "" {
		return name
	}
	return "unnamed " + id
}

// unordered names the fields of port.UnitValues and port.TaskValues that the
// port leaves in no particular order.
var unordered = map[string]bool{
	"Units": true, "OpenWorkItems": true, "Dependencies": true, "Waits": true, "WorkItemDependencies": true,
	"Holds": true, "Pendings": true,
}

// compareFields reports each field of the values of item that differs
// between the two ledgers, with both values. A field in unordered is
// compared without regard to the order of its elements, every other field
// by position.
func compareFields[V any](t *testing.T, step, item string, real, model V) {
	t.Helper()
	rv, mv := reflect.ValueOf(real), reflect.ValueOf(model)
	for i := range rv.NumField() {
		name := rv.Type().Field(i).Name
		rf, mf := rv.Field(i).Interface(), mv.Field(i).Interface()
		if unordered[name] {
			rf, mf = inAnyOrder(rv.Field(i)), inAnyOrder(mv.Field(i))
		}
		if !reflect.DeepEqual(rf, mf) {
			t.Errorf("after step %s, %s of %s: real ledger %s, model %s", step, name, item, show(rf), show(mf))
		}
	}
}

// inAnyOrder returns a copy of the slice v sorted by the JSON text of its
// elements, so that two slices holding the same elements are equal.
func inAnyOrder(v reflect.Value) any {
	if v.IsNil() {
		return v.Interface()
	}
	keys := make([]string, v.Len())
	order := make([]int, v.Len())
	for i := range v.Len() {
		keys[i], order[i] = show(v.Index(i).Interface()), i
	}
	slices.SortStableFunc(order, func(a, b int) int { return strings.Compare(keys[a], keys[b]) })
	out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
	for i, j := range order {
		out.Index(i).Set(v.Index(j))
	}
	return out.Interface()
}

func show(v any) string {
	raw, err := json.Marshal(v)
	if err != nil {
		return err.Error()
	}
	return string(raw)
}

// generatedIDs are the types of the ids a ledger assigns.
var generatedIDs = map[reflect.Type]bool{
	reflect.TypeFor[ids.ItemID]():       true,
	reflect.TypeFor[ids.EventID]():      true,
	reflect.TypeFor[ids.SubmissionID](): true,
	reflect.TypeFor[ids.ApprovalID]():   true,
	reflect.TypeFor[ids.PendingID]():    true,
	reflect.TypeFor[ids.DecisionID]():   true,
	reflect.TypeFor[port.HoldID]():      true,
}

// symbolic returns a copy of v with every id a ledger assigns replaced by its
// name and every time in UTC.
func symbolic[V any](v V, names map[string]string) V {
	return rename(reflect.ValueOf(v), names).Interface().(V)
}

func rename(v reflect.Value, names map[string]string) reflect.Value {
	switch t := v.Type(); {
	case t == reflect.TypeFor[time.Time]():
		return reflect.ValueOf(v.Interface().(time.Time).UTC())
	case generatedIDs[t]:
		out := reflect.New(t).Elem()
		out.SetString(nameOf(v.String(), names))
		return out
	}
	switch v.Kind() {
	case reflect.Pointer:
		if v.IsNil() {
			return v
		}
		out := reflect.New(v.Type().Elem())
		out.Elem().Set(rename(v.Elem(), names))
		return out
	case reflect.Slice:
		if v.IsNil() {
			return v
		}
		out := reflect.MakeSlice(v.Type(), v.Len(), v.Len())
		for i := range v.Len() {
			out.Index(i).Set(rename(v.Index(i), names))
		}
		return out
	case reflect.Map:
		if v.IsNil() {
			return v
		}
		out := reflect.MakeMapWithSize(v.Type(), v.Len())
		for it := v.MapRange(); it.Next(); {
			out.SetMapIndex(rename(it.Key(), names), rename(it.Value(), names))
		}
		return out
	case reflect.Struct:
		out := reflect.New(v.Type()).Elem()
		for i := range v.NumField() {
			out.Field(i).Set(rename(v.Field(i), names))
		}
		return out
	default:
		return v
	}
}

// The sequences and the helpers that write their steps.

const (
	projectP ids.ProjectID = "project-p"
	projectQ ids.ProjectID = "project-q"
)

// sequence is a fixed series of writes. gate names the steps after which
// TestLedgerAdapterAgreesWithModel compares the values, nil for every step.
type sequence struct {
	name  string
	steps []step
	gate  []string
}

var agreementSequences = []sequence{
	{name: "walkthrough", steps: walkthroughSteps()},
	{name: "dependencies", steps: dependencySteps(), gate: dependencyGate},
	{name: "work-item-dependencies", steps: workItemDependencySteps()},
	{name: "waits", steps: waitSteps()},
	{name: "holds", steps: holdSteps()},
	{name: "pendings", steps: pendingSteps()},
	{name: "review", steps: reviewSteps()},
	{name: "plan-versions", steps: planSteps()},
	{name: "deletion", steps: deletionSteps()},
	{name: "task", steps: taskSteps()},
}

var engine = port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}}

// because is the engine writing with reason.
func because(reason string) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: reason}
}

// byRun is the run writing.
func byRun(run ids.RunID) port.By {
	return port.By{Registrant: port.Registrant{Kind: port.RegistrantKindRun, Run: run}}
}

func ptr[T any](v T) *T { return &v }

func ref(r string) port.ItemRef { return port.ItemRef{Ref: r} }

func existing(s *side, r string) port.ItemRef { return port.ItemRef{ID: s.item(r)} }

func task(r string, requirement ids.RequirementID) port.NewTask {
	return port.NewTask{
		Ref: r, Title: "Task " + r, Origin: port.Origin{Requirement: requirement},
		Scope: "the scope of " + r, DoneCriteria: r + " is delivered", TargetBranch: "main",
	}
}

func unit(r, task string) port.NewUnit {
	return port.NewUnit{Ref: r, Task: ref(task), Title: "Unit " + r, Priority: port.PriorityNormal}
}

func workItem(r, unit string) port.NewWorkItem {
	return port.NewWorkItem{Ref: r, Unit: ref(unit), Number: "W-" + r, Title: "Work item " + r}
}

func dep(waiting, on port.ItemRef, until port.Until, blocks port.Blocks) port.NewDependency {
	return port.NewDependency{
		Waiting: waiting, On: on, Until: until, Blocks: blocks, Reason: "waits until " + string(until),
	}
}

func size(n int) port.ChangeSize {
	return port.ChangeSize{Files: n, CodeAdded: 10 * n, CodeDeleted: n, TestAdded: 5 * n, DocAdded: n}
}

func artifact(kind, name string) *port.Artifact {
	return &port.Artifact{Path: ".workflow/" + kind + "/" + name + ".md", Digest: "digest-" + kind + "-" + name}
}

func create(name string, build func(s *side) port.CreateItems) step {
	return step{name: name, write: func(s *side) port.LedgerWrite { return build(s) }}
}

func event(name, item string, p port.EventPayload) step {
	return eventBy(name, item, p, engine)
}

func eventBy(name, item string, p port.EventPayload, by port.By) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.RecordEvent{Item: s.item(item), Payload: p, By: by}
	}}
}

func planVersion(name, item string, needsWorktree, changesCode bool, credentials ...string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.RegisterPlanVersion{
			Item: s.item(item), CopyPath: ".workflow/plans/" + name + ".md", Digest: "digest-" + name,
			NeedsWorktree: needsWorktree, ChangesCode: changesCode, Credentials: credentials, By: engine,
		}
	}}
}

// submit registers a submission of unit for version, with commits and their
// size or without commits and with a report.
func submit(name, unit string, version int, commits bool) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		w := port.RegisterSubmission{
			Unit: s.item(unit), PlanVersion: version, Evidence: artifact("evidence", name), By: engine,
		}
		if commits {
			w.Commits = &port.CommitRange{Base: port.Commit("base-" + name), Tip: port.Commit("tip-" + name)}
			w.Size = ptr(size(2))
			w.Export = artifact("export", name)
		} else {
			w.Report = artifact("report", name)
		}
		return w
	}}
}

// approve approves the submission the step submission registered.
func approve(name, unit, submission string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.RecordEvent{
			Item: s.item(unit), Payload: port.Approved{Submission: s.result(submission).Submission}, By: engine,
		}
	}}
}

// returned returns the submission the step submission registered, with one
// issue per id.
func returned(name, unit, submission string, kind port.ReturnKind, issues ...string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		p := port.Returned{Submission: s.result(submission).Submission, ReturnKind: kind}
		for _, id := range issues {
			p.Issues = append(p.Issues, port.ReviewIssue{
				ID: id, Owner: port.IssueOwnerImplementation, Text: "Issue " + id + " needs a change.",
			})
		}
		return port.RecordEvent{Item: s.item(unit), Payload: p, By: engine}
	}}
}

func boarded(segment string) port.Boarded {
	return port.Boarded{
		TargetBranch: "main", Segment: segment, Base: port.Commit("base-" + segment), Tip: port.Commit("tip-" + segment),
	}
}

func deleteEvent(name, of, reason string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.DeleteEvent{Event: s.result(of).Event, By: because(reason)}
	}}
}

// walkthroughSteps are the ledger writes of both tables of design-flow
// "走查". The second table's unit D is created before U lands, in a task of
// its own, so that its dependency on U is first not met.
func walkthroughSteps() []step {
	return []step{
		create("create-t", func(*side) port.CreateItems {
			return port.CreateItems{Project: projectP, Tasks: []port.NewTask{task("T", "REQ-walk-001")}, By: engine}
		}),
		create("create-u", func(s *side) port.CreateItems {
			u := unit("U", "")
			u.Task, u.Theme = existing(s, "T"), true
			return port.CreateItems{
				Project: projectP, Units: []port.NewUnit{u}, WorkItems: []port.NewWorkItem{workItem("U-1", "U")}, By: engine,
			}
		}),
		event("t-no-more-units", "T", port.NoMoreUnits{}),
		planVersion("u-plan-1", "U", true, true),
		event("u-plan-1-current", "U", port.PlanActivated{Version: 1}),
		event("u-issue", "U", port.IssueLinked{Issue: port.IssueRef{Ref: "issue-11", URL: "https://example.com/issues/11"}}),
		event("u-started", "U", port.Started{}),
		create("create-d", func(s *side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("T2", "REQ-walk-002")}, Units: []port.NewUnit{unit("D", "T2")},
				Dependencies: []port.NewDependency{dep(ref("D"), existing(s, "U"), port.UntilLanded, port.BlocksStart)},
				By:           engine,
			}
		}),
		planVersion("d-plan-1", "D", false, false, "K"),
		event("d-plan-1-current", "D", port.PlanActivated{Version: 1}),
		event("u1-started", "U-1", port.Started{}),
		event("u1-completed", "U-1", port.Completed{}),
		submit("u-submitted", "U", 1, true),
		approve("u-approved", "U", "u-submitted"),
		event("u-boarded", "U", boarded("segment-u")),
		event("u-landed", "U", port.Landed{Base: "base-segment-u", Tip: "tip-segment-u"}),
		event("t-completed", "T", port.Completed{}),
		{name: "u-size", write: func(s *side) port.LedgerWrite {
			return port.RecordSize{Event: s.result("u-landed").Event, Size: size(3), By: engine}
		}},
		event("d-started", "D", port.Started{}),
		{name: "d-decision", write: func(s *side) port.LedgerWrite {
			return port.RecordDecision{
				Project: projectP, Item: s.item("D"), Source: port.DecisionSourceSession,
				Question: "Deploy U to the staging environment?", Options: []string{"deploy", "wait"}, Choice: "deploy",
				Rationale: "Grant G covers the deployment.", Undo: "It cannot be undone.", Basis: &port.Basis{Grant: "G"},
				By: byRun("run-d-1"),
			}
		}},
		submit("d-submitted", "D", 1, false),
		approve("d-approved", "D", "d-submitted"),
		event("d-completed", "D", port.Completed{}),
	}
}

// dependencyGate names the steps of dependencySteps after which
// TestLedgerAdapterAgreesWithModel compares the values: the registration of
// the dependencies, the first time each counterpart reaches each step a
// dependency waits for, the first return, voided segment, rework and
// reopening, the cancelled counterpart, the arranged time and both updates
// of B. The steps left out create the counterparts, register and activate
// plans, or reach or undo again a step already compared.
var dependencyGate = []string{
	"create-b", "a-started", "a1-started", "a-submitted-1", "a-returned-1", "a-approved-2", "a-boarded-1",
	"a-voided", "a-reworked", "a1-completed", "a-landed", "tc-completed", "tc-reopened", "x-cancelled",
	"b-arranged", "q-landed", "b-updated", "b-unconstrained",
}

// dependencySteps give unit B and its work item B-1 dependencies with every
// until step and every blocks step, on a unit, a work item, a task, a unit of
// another project and a unit that is cancelled, and move the counterparts
// so that each dependency is met, unmet again and never met.
func dependencySteps() []step {
	return []step{
		create("create-counterparts", func(*side) port.CreateItems {
			return port.CreateItems{
				Project:   projectP,
				Tasks:     []port.NewTask{task("TA", "REQ-dep-001"), task("TC", "REQ-dep-002")},
				Units:     []port.NewUnit{unit("A", "TA"), unit("X", "TA"), unit("C", "TC")},
				WorkItems: []port.NewWorkItem{workItem("A-1", "A")},
				By:        engine,
			}
		}),
		create("create-q", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectQ, Tasks: []port.NewTask{task("TQ", "REQ-dep-003")}, Units: []port.NewUnit{unit("Q", "TQ")},
				By: engine,
			}
		}),
		create("create-b", func(s *side) port.CreateItems {
			b, b1, a := ref("B"), ref("B-1"), existing(s, "A")
			return port.CreateItems{
				Project:   projectP,
				Tasks:     []port.NewTask{task("TB", "REQ-dep-004")},
				Units:     []port.NewUnit{unit("B", "TB")},
				WorkItems: []port.NewWorkItem{workItem("B-1", "B")},
				Dependencies: []port.NewDependency{
					dep(b, a, port.UntilStarted, port.BlocksPlan),
					dep(b, a, port.UntilSubmitted, port.BlocksStart),
					dep(b, a, port.UntilApproved, port.BlocksStart),
					dep(b, a, port.UntilBoarded, port.BlocksBoard),
					dep(b, a, port.UntilLanded, port.BlocksBoard),
					dep(b, existing(s, "A-1"), port.UntilStarted, port.BlocksStart),
					dep(b, existing(s, "A-1"), port.UntilCompleted, port.BlocksBoard),
					dep(b, existing(s, "TC"), port.UntilCompleted, port.BlocksStart),
					dep(b, existing(s, "X"), port.UntilCompleted, port.BlocksStart),
					dep(b, existing(s, "Q"), port.UntilLanded, port.BlocksBoard),
					dep(b1, a, port.UntilApproved, port.BlocksStart),
				},
				By: engine,
			}
		}),
		planVersion("b-plan-1", "B", true, true),
		event("b-plan-1-current", "B", port.PlanActivated{Version: 1}),
		planVersion("a-plan-1", "A", true, true),
		event("a-plan-1-current", "A", port.PlanActivated{Version: 1}),
		event("a-started", "A", port.Started{}),
		event("a1-started", "A-1", port.Started{}),
		submit("a-submitted-1", "A", 1, true),
		returned("a-returned-1", "A", "a-submitted-1", port.ReturnKindReview, "a-issue-1"),
		submit("a-submitted-2", "A", 1, true),
		approve("a-approved-2", "A", "a-submitted-2"),
		event("a-boarded-1", "A", boarded("segment-a-1")),
		event("a-voided", "A", port.Voided{Segment: "segment-a-1", Reason: "The segment before it failed."}),
		event("a-boarded-2", "A", boarded("segment-a-2")),
		event("a-unboarded", "A", port.Unboarded{Reason: port.UnboardReasonRework}),
		eventBy("a-reworked", "A", port.Reworked{}, because("The train found a conflict.")),
		submit("a-submitted-3", "A", 1, true),
		approve("a-approved-3", "A", "a-submitted-3"),
		event("a-boarded-3", "A", boarded("segment-a-3")),
		event("a1-completed", "A-1", port.Completed{}),
		event("a-landed", "A", port.Landed{Base: "base-segment-a-3", Tip: "tip-segment-a-3", Size: ptr(size(4))}),
		event("tc-completed", "TC", port.Completed{}),
		eventBy("tc-reopened", "TC", port.Reopened{}, because("The verification failed.")),
		event("tc-completed-again", "TC", port.Completed{}),
		eventBy("x-cancelled", "X", port.Cancelled{}, because("X is not needed any more.")),
		{name: "b-arranged", write: func(s *side) port.LedgerWrite {
			return port.RecordEvent{Item: s.item("B"), Payload: port.DependencyArranged{Dependency: port.Dependency{
				Kind: port.ConstraintKindDependency, Waiting: s.item("B"), Counterpart: s.item("Q"),
				Until: port.UntilLanded, Blocks: port.BlocksBoard,
			}}, By: engine}
		}},
		event("q-landed", "Q", port.Landed{Base: "base-q", Tip: "tip-q"}),
		{name: "b-updated", write: func(s *side) port.LedgerWrite {
			return port.UpdateItem{
				Item: s.item("B"), Title: ptr("Unit B, renamed"), Priority: ptr(port.PriorityHigh), Urgent: ptr(true),
				AddDependencies: []port.DependencySpec{{
					On: s.item("A"), Until: port.UntilCompleted, Blocks: port.BlocksStart, Reason: "B needs A done without commits",
				}},
				RemoveDependencies: []port.DependencySpec{{
					On: s.item("X"), Until: port.UntilCompleted, Blocks: port.BlocksStart, Reason: "X was cancelled",
				}},
				By: engine,
			}
		}},
		{name: "b-unconstrained", write: func(s *side) port.LedgerWrite {
			return port.UpdateItem{
				Item: s.item("B"),
				RemoveDependencies: []port.DependencySpec{{
					On: s.item("A"), Until: port.UntilCompleted, Blocks: port.BlocksStart, Reason: "A landed with commits",
				}},
				By: engine,
			}
		}},
	}
}

// workItemDependencySteps create, in one write, unit D's work items D-1 and
// D-2, both with dependencies and D-1 with two, on units E and F that one
// earlier write created; then E and F move so that the dependencies are met,
// and D-1 ends.
func workItemDependencySteps() []step {
	return []step{
		create("create-counterparts", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TE", "REQ-wid-001")},
				Units: []port.NewUnit{unit("E", "TE"), unit("F", "TE")}, By: engine,
			}
		}),
		create("create-d", func(s *side) port.CreateItems {
			d1, d2, e, f := ref("D-1"), ref("D-2"), existing(s, "E"), existing(s, "F")
			return port.CreateItems{
				Project:   projectP,
				Tasks:     []port.NewTask{task("TD", "REQ-wid-002")},
				Units:     []port.NewUnit{unit("D", "TD")},
				WorkItems: []port.NewWorkItem{workItem("D-1", "D"), workItem("D-2", "D")},
				Dependencies: []port.NewDependency{
					dep(d1, e, port.UntilStarted, port.BlocksStart),
					dep(d1, f, port.UntilStarted, port.BlocksStart),
					dep(d2, e, port.UntilApproved, port.BlocksStart),
				},
				By: engine,
			}
		}),
		planVersion("e-plan-1", "E", true, true),
		event("e-plan-1-current", "E", port.PlanActivated{Version: 1}),
		event("e-started", "E", port.Started{}),
		planVersion("f-plan-1", "F", true, true),
		event("f-plan-1-current", "F", port.PlanActivated{Version: 1}),
		event("f-started", "F", port.Started{}),
		submit("e-submitted-1", "E", 1, true),
		approve("e-approved-1", "E", "e-submitted-1"),
		event("d1-completed", "D-1", port.Completed{}),
	}
}

func wait(name, unit, on, reason string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.StartWait{Unit: s.item(unit), On: s.item(on), By: because(reason)}
	}}
}

func cancelWait(name, unit, on, reason string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.CancelWait{Unit: s.item(unit), On: s.item(on), By: because(reason)}
	}}
}

// waitSteps give unit W waits on a unit that completes, one that is
// cancelled and one whose wait is cancelled first.
func waitSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TW", "REQ-wait-001")},
				Units: []port.NewUnit{unit("W", "TW"), unit("V1", "TW"), unit("V2", "TW"), unit("V3", "TW")}, By: engine,
			}
		}),
		planVersion("w-plan-1", "W", true, true),
		event("w-plan-1-current", "W", port.PlanActivated{Version: 1}),
		wait("w-waits-v1", "W", "V1", "W follows V1"),
		wait("w-waits-v2", "W", "V2", "W follows V2"),
		wait("w-waits-v3", "W", "V3", "W follows V3"),
		wait("w-waits-v1-again", "W", "V1", "W deploys after V1"),
		cancelWait("w-cancels-v3", "W", "V3", "V3 no longer matters"),
		event("v1-completed", "V1", port.Completed{}),
		eventBy("v2-cancelled", "V2", port.Cancelled{}, because("V2 is not needed any more.")),
		cancelWait("w-cancels-v2", "W", "V2", "V2 was cancelled"),
		cancelWait("w-cancels-v2-again", "W", "V2", "V2 was cancelled"),
	}
}

func raise(name, subject string, kind port.PendingKind, stops port.PendingStops, raiser ids.RunID) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.RaisePending{
			Subject: port.PendingSubject{Project: projectP, Item: s.item(subject)}, Kind: kind, Raiser: raiser, Stops: stops,
			Question: "How should " + subject + " go on?", Background: "The plan of " + subject + " leaves it open.",
			Options: []string{"go on", "stop"}, Recommendation: "Go on.", By: engine,
		}
	}}
}

func answer(name, pending, text string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.AnswerPending{Pending: s.result(pending).Pending, Text: text, By: engine}
	}}
}

func releaseHold(name, hold, reason string) step {
	return step{name: name, write: func(s *side) port.LedgerWrite {
		return port.ReleaseHold{Hold: s.result(hold).Hold, By: because(reason)}
	}}
}

// holdSteps place holds on unit H, one waiting for a pending item and one
// naming a counterpart that is cancelled, and on its task, update one and
// release them.
func holdSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TH", "REQ-hold-001")},
				Units: []port.NewUnit{unit("H", "TH"), unit("K", "TH")}, By: engine,
			}
		}),
		planVersion("h-plan-1", "H", true, true),
		event("h-plan-1-current", "H", port.PlanActivated{Version: 1}),
		raise("h-question", "H", port.PendingKindDecision, port.PendingStopsItem, ""),
		{name: "h-hold-1", write: func(s *side) port.LedgerWrite {
			return port.PlaceHold{
				Item: s.item("H"), Reason: "awaits-answer", Detail: "The user decides how H goes on.",
				Awaiting: port.HoldAwaiting{Pending: s.result("h-question").Pending}, By: engine,
			}
		}},
		{name: "h-hold-2", write: func(s *side) port.LedgerWrite {
			return port.PlaceHold{
				Item: s.item("H"), Reason: "counterpart-open", Detail: "K must end first.", Counterpart: s.item("K"),
				By: engine,
			}
		}},
		{name: "th-hold", write: func(s *side) port.LedgerWrite {
			return port.PlaceHold{Item: s.item("TH"), Reason: "paused", Detail: "The user paused TH.", By: engine}
		}},
		{name: "h-hold-1-updated", write: func(s *side) port.LedgerWrite {
			return port.UpdateHold{
				Hold: s.result("h-hold-1").Hold, Awaiting: port.HoldAwaiting{Change: "the plan of K"}, By: engine,
			}
		}},
		eventBy("k-cancelled", "K", port.Cancelled{}, because("K is not needed any more.")),
		releaseHold("h-hold-2-released", "h-hold-2", "K ended"),
		releaseHold("h-hold-1-released", "h-hold-1", "The plan of K is known"),
		releaseHold("h-hold-1-released-again", "h-hold-1", "The plan of K is known"),
		releaseHold("th-hold-released", "th-hold", "The user resumed TH"),
	}
}

// pendingSteps raise a pending item about a unit that is noted and answered
// twice, one about a task that is withdrawn and then answered, and two
// about the project itself, one answered and one withdrawn.
func pendingSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TP", "REQ-pending-001")}, Units: []port.NewUnit{unit("P", "TP")},
				By: engine,
			}
		}),
		raise("p-decision", "P", port.PendingKindDecision, port.PendingStopsAction, "run-p-1"),
		{name: "p-decision-noted", write: func(s *side) port.LedgerWrite {
			return port.NotePending{Pending: s.result("p-decision").Pending, Text: "Tried again; still open.", By: engine}
		}},
		answer("p-decision-answered", "p-decision", "go on"),
		answer("p-decision-answered-again", "p-decision", "go on"),
		raise("tp-blocker", "TP", port.PendingKindBlocker, port.PendingStopsItem, ""),
		{name: "tp-blocker-withdrawn", write: func(s *side) port.LedgerWrite {
			return port.WithdrawPending{Pending: s.result("tp-blocker").Pending, By: because("TP no longer needs it")}
		}},
		answer("tp-blocker-answered", "tp-blocker", "stop"),
		raiseAbout("p-credential", port.PendingSubject{Project: projectP, Credential: "deploy-key"}, port.PendingKindBlocker),
		raiseAbout("p-branch", port.PendingSubject{Project: projectP, TargetBranch: "release/1"}, port.PendingKindDecision),
		answer("p-credential-answered", "p-credential", "placed"),
		{name: "p-branch-withdrawn", write: func(s *side) port.LedgerWrite {
			return port.WithdrawPending{Pending: s.result("p-branch").Pending, By: because("release/1 is not needed any more")}
		}},
	}
}

// raiseAbout raises a pending item whose subject is the project itself.
func raiseAbout(name string, subject port.PendingSubject, kind port.PendingKind) step {
	return step{name: name, write: func(*side) port.LedgerWrite {
		return port.RaisePending{
			Subject: subject, Kind: kind, Stops: port.PendingStopsAction,
			Question: "How should " + name + " be settled?", Background: "The project needs it settled.",
			Options: []string{"settled", "not yet"}, Recommendation: "Settle it.", By: engine,
		}
	}}
}

// reviewSteps return a submission with issues, reject one of them by a
// decision, correct another's text, submit again, approve, return by
// re-review, rework and submit a third time.
func reviewSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TR", "REQ-review-001")}, Units: []port.NewUnit{unit("R", "TR")},
				By: engine,
			}
		}),
		planVersion("r-plan-1", "R", true, true),
		event("r-plan-1-current", "R", port.PlanActivated{Version: 1}),
		event("r-started", "R", port.Started{}),
		submit("r-submitted-1", "R", 1, true),
		returned("r-returned-1", "R", "r-submitted-1", port.ReturnKindReview, "r-1", "r-2"),
		{name: "r-2-rejected", write: func(s *side) port.LedgerWrite {
			return port.RecordDecision{
				Project: projectP, Item: s.item("R"), Source: port.DecisionSourceSession, Question: "Adopt issue r-2?",
				Options: []string{"adopt", "reject"}, Choice: "reject", Rationale: "The plan excludes it.",
				Undo: "Record another decision.", RejectedIssues: []string{"r-2"}, By: byRun("run-r-1"),
			}
		}},
		{name: "r-1-corrected", write: func(s *side) port.LedgerWrite {
			return port.Correct{
				Event:    s.result("r-returned-1").Event,
				EventFix: &port.EventFix{IssueTexts: map[string]string{"r-1": "The test misses the empty input."}},
				By:       because("The issue text was unclear"),
			}
		}},
		submit("r-submitted-2", "R", 1, true),
		approve("r-approved-2", "R", "r-submitted-2"),
		returned("r-returned-2", "R", "r-submitted-2", port.ReturnKindReReview, "r-3"),
		eventBy("r-reworked", "R", port.Reworked{}, because("The re-review found an issue.")),
		submit("r-submitted-3", "R", 1, true),
		approve("r-approved-3", "R", "r-submitted-3"),
	}
}

// planSteps register plan versions of a unit that become current, fail and
// are invalidated, move a submission to a newer version, and register a
// version of a task's interface list.
func planSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TV", "REQ-plan-001")}, Units: []port.NewUnit{unit("V", "TV")},
				By: engine,
			}
		}),
		planVersion("v-plan-1", "V", true, true, "deploy-key"),
		event("v-plan-1-current", "V", port.PlanActivated{Version: 1}),
		event("v-started", "V", port.Started{}),
		submit("v-submitted", "V", 1, true),
		planVersion("v-plan-2", "V", true, true),
		event("v-plan-2-failed", "V", port.PlanFailed{
			Version: 2, Failure: port.PlanFailureValidation, Reason: "The plan names no work items.",
		}),
		planVersion("v-plan-3", "V", false, true),
		event("v-plan-3-current", "V", port.PlanActivated{Version: 3}),
		{name: "v-submission-moved", write: func(s *side) port.LedgerWrite {
			return port.RepointSubmission{
				Submission: s.result("v-submitted").Submission, PlanVersion: 3, By: because("The plan changed after the submission"),
			}
		}},
		planVersion("v-plan-4", "V", false, true),
		event("v-plan-4-continued", "V", port.PlanInvalidated{Version: 4, Invalidation: port.PlanInvalidationContinueAsPlanned}),
		event("v-plan-3-withdrawn", "V", port.PlanInvalidated{Version: 3, Invalidation: port.PlanInvalidationWithdrawn}),
		planVersion("tv-interfaces-1", "TV", false, false),
		event("tv-interfaces-1-current", "TV", port.PlanActivated{Version: 1}),
	}
}

// deletionSteps delete an approval, a submission, a return, a plan
// activation and a task's completion, and one of them a second time.
func deletionSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TE", "REQ-delete-001")}, Units: []port.NewUnit{unit("E", "TE")},
				By: engine,
			}
		}),
		planVersion("e-plan-1", "E", true, true),
		event("e-plan-1-current", "E", port.PlanActivated{Version: 1}),
		event("e-started", "E", port.Started{}),
		submit("e-submitted-1", "E", 1, true),
		approve("e-approved-1", "E", "e-submitted-1"),
		deleteEvent("e-approval-deleted", "e-approved-1", "Approved by mistake"),
		deleteEvent("e-submission-deleted", "e-submitted-1", "Submitted by mistake"),
		submit("e-submitted-2", "E", 1, true),
		returned("e-returned-2", "E", "e-submitted-2", port.ReturnKindReview, "e-1"),
		deleteEvent("e-return-deleted", "e-returned-2", "Returned by mistake"),
		deleteEvent("e-activation-deleted", "e-plan-1-current", "Activated by mistake"),
		event("te-completed", "TE", port.Completed{}),
		deleteEvent("te-completion-deleted", "te-completed", "Completed by mistake"),
		deleteEvent("te-completion-deleted-again", "te-completed", "Completed by mistake"),
	}
}

// taskSteps declare no more units for task TK, add units after the
// declaration, a fix unit naming what introduced its defect, end every unit,
// complete, fail and reopen the task, and complete it again with a passed
// verification.
func taskSteps() []step {
	return []step{
		create("create", func(*side) port.CreateItems {
			return port.CreateItems{
				Project: projectP, Tasks: []port.NewTask{task("TK", "REQ-task-001")}, Units: []port.NewUnit{unit("K1", "TK")},
				By: engine,
			}
		}),
		event("tk-no-more-units", "TK", port.NoMoreUnits{}),
		create("create-k2", func(s *side) port.CreateItems {
			k2 := unit("K2", "")
			k2.Task = existing(s, "TK")
			return port.CreateItems{Project: projectP, Units: []port.NewUnit{k2}, By: engine}
		}),
		create("create-k3", func(s *side) port.CreateItems {
			k3 := port.NewUnit{
				Ref: "K3", Task: existing(s, "TK"), Title: "Fix the defect of K1", Priority: port.PriorityHigh,
				Urgent: true, Fix: true, IntroducedBy: &port.IntroducedBy{Units: []ids.ItemID{s.item("K1")}},
			}
			return port.CreateItems{Project: projectP, Units: []port.NewUnit{k3}, By: engine}
		}),
		{name: "k3-updated", write: func(s *side) port.LedgerWrite {
			return port.UpdateItem{
				Item: s.item("K3"), Theme: ptr(true), IntroducedBy: &port.IntroducedBy{Unknown: "The defect predates the ledger."},
				By: engine,
			}
		}},
		event("tk-no-more-units-again", "TK", port.NoMoreUnits{}),
		event("tk-issue", "TK", port.IssueLinked{Issue: port.IssueRef{Ref: "issue-21"}}),
		{name: "tk-updated", write: func(s *side) port.LedgerWrite {
			return port.UpdateItem{
				Item: s.item("TK"), Title: ptr("Task TK, renamed"), Scope: ptr("a narrower scope"),
				DoneCriteria: ptr("TK is delivered and verified"), By: engine,
			}
		}},
		event("k1-completed", "K1", port.Completed{}),
		eventBy("k2-cancelled", "K2", port.Cancelled{}, because("K2 is not needed any more.")),
		event("k3-completed", "K3", port.Completed{}),
		event("tk-verification-failed", "TK", port.VerificationFailed{Grounds: "The report lacks the deployment."}),
		event("tk-completed", "TK", port.Completed{}),
		eventBy("tk-reopened", "TK", port.Reopened{}, because("The deployment is missing.")),
		event("tk-no-more-units-3", "TK", port.NoMoreUnits{}),
		event("tk-verification-passed", "TK", port.VerificationPassed{Grounds: "The deployment is in the report."}),
		event("tk-completed-again", "TK", port.Completed{}),
	}
}
