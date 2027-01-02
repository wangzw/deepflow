package dashboard

import (
	"cmp"
	"context"
	"maps"
	"slices"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// UnitsQuery says which units UnitsFlow.Units returns: those of Project, all
// projects when it is empty, that have not ended or ended at or after
// EndedSince.
type UnitsQuery struct {
	Project    ids.ProjectID
	EndedSince time.Time
}

// UnitState is what flow knows of a unit. Behind lists the units it is queued
// behind, the first being the one it waits for first. Rework says that the unit
// is being reworked after a return. Demand labels the requirement or report of
// the unit's task, nil when it has none.
type UnitState struct {
	ID      ids.ItemID
	Project ids.ProjectID
	Status  UnitStatus
	Since   time.Time
	Behind  []ids.ItemID
	Rework  bool
	Demand  *DemandLabel
}

// UnitDependencyFact is a dependency or wait of a unit on the item On, with the
// step of On it needs, what it holds back while unmet and whether it is met.
type UnitDependencyFact struct {
	Kind  DependencyKind
	On    ids.ItemID
	Step  string
	Limit DependencyLimit
	Met   bool
}

// UnitRecord is what the ledger knows of a unit: its task, priority, how and
// when it ended (nil while it has not), how many of its work items were not
// cancelled (WorkItems) and how many of those completed or landed
// (WorkItemsDone), its dependencies and waits, the unfinished units that an
// unmet dependency or wait of theirs holds behind it (Blocks), and its holds.
type UnitRecord struct {
	ID            ids.ItemID
	Task          ids.ItemID
	Priority      Priority
	Ended         *EndKind
	EndedAt       *time.Time
	WorkItemsDone int
	WorkItems     int
	Dependencies  []UnitDependencyFact
	Blocks        []ids.ItemID
	Holds         []WorkHoldFact
}

// UnitWaitFacts is what reconcile found for a unit that waits: the facts it
// waits on directly, the ends reached by following them, and the units passed
// on the way.
type UnitWaitFacts struct {
	Unit   ids.ItemID
	Direct []WorkWaitFact
	Ends   []WorkWaitFact
	Via    []ids.ItemID
}

// UnitQuestionFact is a question that a session asked about a unit and that
// has no answer yet: who asked it and when. Text is empty: agent gives no
// question's text.
type UnitQuestionFact struct {
	Text    string
	AskedAt time.Time
	By      *WorkSessionRef
}

// UnitActivity is what agent knows of a unit: whether a session of it runs,
// the tokens of its runs that have a total, nil when none has, and its
// unanswered questions.
type UnitActivity struct {
	Unit      ids.ItemID
	Running   bool
	Tokens    *TokenCounts
	Questions []UnitQuestionFact
}

// UnitsFlow is the source of the units and their statuses. Like every port of
// the units block it takes the tenant from ctx, reads in tx or, when tx is nil,
// in a read-only transaction of its own, keeps no state per connection, is safe
// for concurrent use and answers as of the moment of tx when the others get the
// same tx.
type UnitsFlow interface {
	// Units returns every unit of the query: the unfinished ones and those
	// ended since q.EndedSince.
	Units(ctx context.Context, tx *gorm.DB, q UnitsQuery) ([]UnitState, error)
}

// UnitsLedger is the source of the ledger's facts of units, under the rules of
// UnitsFlow.
type UnitsLedger interface {
	// Records returns the record of each unit in units; a unit the ledger does
	// not know is left out.
	Records(ctx context.Context, tx *gorm.DB, units []ids.ItemID) ([]UnitRecord, error)
}

// UnitsReconcile is the source of what waiting units wait for, under the rules
// of UnitsFlow.
type UnitsReconcile interface {
	// Waiting returns the facts of every waiting unit of project, of all
	// projects when project is empty, and of no other unit.
	Waiting(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]UnitWaitFacts, error)
}

// UnitsAgent is the source of what sessions do for units, under the rules of
// UnitsFlow.
type UnitsAgent interface {
	// Activity returns the activity of each unit of project, of all projects
	// when project is empty, that has any; a unit without a fact is idle.
	Activity(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]UnitActivity, error)
}

// UnitsOptions holds what NewUnitsReader needs; every member but Location is
// required. DB is the handle a read opens its transaction on when it gets none.
// Location is the zone of the days in the block, time.Local when nil. Items and
// Sessions label items and sessions.
type UnitsOptions struct {
	DB        *gorm.DB
	Location  *time.Location
	Markdown  Markdown
	Flow      UnitsFlow
	Ledger    UnitsLedger
	Reconcile UnitsReconcile
	Agent     UnitsAgent
	Items     ItemLookup
	Sessions  SessionLabels
}

type unitsReader struct {
	opts UnitsOptions
}

// NewUnitsReader returns the reader of the units block, or an error naming
// every missing member of opts.
func NewUnitsReader(opts UnitsOptions) (BlockReader, error) {
	var problems []string
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"DB", opts.DB == nil},
		{"Markdown", opts.Markdown == nil},
		{"Flow", opts.Flow == nil},
		{"Ledger", opts.Ledger == nil},
		{"Reconcile", opts.Reconcile == nil},
		{"Agent", opts.Agent == nil},
		{"Items", opts.Items == nil},
		{"Sessions", opts.Sessions == nil},
	} {
		if m.missing {
			problems = append(problems, "nil "+m.name)
		}
	}
	if err := joinProblems("dashboard: units reader", problems); err != nil {
		return nil, err
	}
	if opts.Location == nil {
		opts.Location = time.Local
	}
	return &unitsReader{opts: opts}, nil
}

func (*unitsReader) Name() BlockName { return BlockUnits }

// Read builds the units block of design-dashboard "块": the unfinished units of
// the request's project and those ended in the window of the last 7 local days
// that ends on the day of r.Now, in the order of unitCompare. Steps to start
// count only the units of the block, so a chain through another project's unit
// is undercounted when the request narrows to one project. A unit of flow
// without a record of the ledger, an unknown status, an ended unit without an
// end or an unfinished one with an end is a failure of the read; a label that
// is unknown falls back to what the facts carry.
func (r *unitsReader) Read(ctx context.Context, tx *gorm.DB, req ReadRequest) (BlockValue, error) {
	o := r.opts
	out := UnitsBlock{Units: []Unit{}}
	err := workRead(ctx, BlockUnits, o.DB, tx, func(tx *gorm.DB) error {
		today := workDay(req.Now, o.Location)
		states, err := o.Flow.Units(ctx, tx, UnitsQuery{Project: req.Project, EndedSince: workWindowStart(today, o.Location)})
		if err != nil {
			return err
		}
		states = slices.DeleteFunc(slices.Clone(states), func(s UnitState) bool {
			return req.Project != "" && s.Project != req.Project
		})
		byState, err := unitsIndex(states, func(s UnitState) ids.ItemID { return s.ID }, "flow")
		if err != nil {
			return err
		}
		recs, err := o.Ledger.Records(ctx, tx, slices.SortedFunc(maps.Keys(byState), workItemCompare))
		if err != nil {
			return err
		}
		byRec, err := unitsIndex(recs, func(u UnitRecord) ids.ItemID { return u.ID }, "ledger")
		if err != nil {
			return err
		}
		kept := make([]UnitState, 0, len(states))
		for _, s := range states {
			if _, ok := StageOf(s.Status); !ok {
				return faultf("unit %s has an unknown status", s.ID)
			}
			rec, ok := byRec[s.ID]
			if !ok {
				return faultf("unit %s has no ledger record", s.ID)
			}
			if ended := s.Status == StatusEnded; ended != (rec.Ended != nil) || ended != (rec.EndedAt != nil) {
				return faultf("unit %s has a status and an end that do not agree", s.ID)
			}
			if rec.EndedAt != nil && !workInWindow(workDay(*rec.EndedAt, o.Location), today) {
				continue
			}
			kept = append(kept, s)
		}
		inBlock := make(map[ids.ItemID]bool, len(kept))
		for _, s := range kept {
			inBlock[s.ID] = true
		}

		waits, err := o.Reconcile.Waiting(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		byWait, err := unitsIndex(waits, func(w UnitWaitFacts) ids.ItemID { return w.Unit }, "reconcile")
		if err != nil {
			return err
		}
		acts, err := o.Agent.Activity(ctx, tx, req.Project)
		if err != nil {
			return err
		}
		byAct, err := unitsIndex(acts, func(a UnitActivity) ids.ItemID { return a.Unit }, "agent")
		if err != nil {
			return err
		}

		var need workNeed
		for _, s := range kept {
			unitsNeed(&need, s, byRec[s.ID], byWait[s.ID], byAct[s.ID])
		}
		labels, err := workLabeler{items: o.Items, sessions: o.Sessions}.resolve(ctx, tx, &need)
		if err != nil {
			return err
		}
		for _, s := range kept {
			out.Units = append(out.Units, r.unit(s, byRec[s.ID], byWait, byAct[s.ID], labels))
		}
		slices.SortFunc(out.Units, unitCompare)
		steps := stepsToStart(out.Units)
		for i := range out.Units {
			if n, ok := steps[out.Units[i].ID]; ok {
				out.Units[i].StepsToStart = &n
			}
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return out, nil
}

// unitsIndex keys facts by unit; two facts of one unit are an error.
func unitsIndex[T any](facts []T, id func(T) ids.ItemID, what string) (map[ids.ItemID]T, error) {
	out := make(map[ids.ItemID]T, len(facts))
	for _, f := range facts {
		if _, dup := out[id(f)]; dup {
			return nil, faultf("two %s facts for unit %s", what, id(f))
		}
		out[id(f)] = f
	}
	return out, nil
}

// unitsNeed adds to need every item and session the facts of one unit name.
func unitsNeed(need *workNeed, s UnitState, rec UnitRecord, wf UnitWaitFacts, act UnitActivity) {
	need.item(s.ID)
	need.item(rec.Task)
	for _, d := range rec.Dependencies {
		need.item(d.On)
	}
	for _, id := range rec.Blocks {
		need.item(id)
	}
	if len(s.Behind) > 0 {
		need.item(s.Behind[0])
	}
	for _, id := range wf.Via {
		need.item(id)
	}
	for _, w := range wf.Direct {
		need.wait(w)
	}
	for _, w := range wf.Ends {
		need.wait(w)
	}
	for _, q := range act.Questions {
		need.session(q.By)
	}
}

func (r *unitsReader) unit(s UnitState, rec UnitRecord, waits map[ids.ItemID]UnitWaitFacts, act UnitActivity, labels *workLabels) Unit {
	stage, _ := StageOf(s.Status)
	self := labels.item(ItemLabel{ID: s.ID, Kind: ItemUnit, Project: s.Project})
	holds := r.holds(rec.Holds)
	u := Unit{
		ID:          s.ID,
		Project:     s.Project,
		Issue:       self.Issue,
		Title:       self.Title,
		Task:        labels.item(ItemLabel{ID: rec.Task, Kind: ItemTask, Project: s.Project}),
		Status:      s.Status,
		Stage:       stage,
		StatusSince: utc(s.Since),
		EndedAt:     utcPtr(rec.EndedAt),
		Priority:    rec.Priority,
		Running:     act.Running,
		Attention:   attentionOf(s.Status, holds, s.Rework),
		Holds:       holds,
		WorkItems:   WorkItemCounts{Done: rec.WorkItemsDone, Total: rec.WorkItems},
		Questions:   r.questions(act.Questions, labels),
		Blocks:      unitsLabels(rec.Blocks, s.Project, labels),
	}
	if s.Demand != nil {
		d := *s.Demand
		u.Demand = &d
	}
	if rec.Ended != nil {
		e := *rec.Ended
		u.Ended = &e
		day := workDay(*rec.EndedAt, r.opts.Location)
		u.EndedDay = &day
	}
	if act.Tokens != nil {
		t := *act.Tokens
		u.Tokens = &t
	}
	u.Dependencies = make([]Dependency, 0, len(rec.Dependencies))
	for _, d := range rec.Dependencies {
		u.Dependencies = append(u.Dependencies, Dependency{
			Kind: d.Kind, On: labels.item(ItemLabel{ID: d.On, Kind: ItemUnit, Project: s.Project}),
			Step: d.Step, Limits: d.Limit, Met: d.Met,
		})
	}
	slices.SortFunc(u.Dependencies, func(a, b Dependency) int {
		return cmp.Or(strings.Compare(string(a.Kind), string(b.Kind)), workItemCompare(a.On.ID, b.On.ID),
			strings.Compare(a.Step, b.Step), strings.Compare(string(a.Limits), string(b.Limits)), unitsBool(a.Met, b.Met))
	})
	if wf, ok := waits[s.ID]; ok {
		u.Waiting = r.waiting(s, wf, labels)
	}
	return u
}

func (r *unitsReader) waiting(s UnitState, wf UnitWaitFacts, labels *workLabels) *UnitWaiting {
	w := &UnitWaiting{Facts: unitsWaits(wf.Direct, labels), Via: unitsLabels(wf.Via, s.Project, labels)}
	since := utc(s.Since)
	for _, f := range w.Facts {
		if f.Since != nil && (w.Since == nil || f.Since.Before(*w.Since)) {
			w.Since = f.Since
		}
	}
	if w.Since == nil {
		w.Since = &since
	}
	if len(s.Behind) > 0 {
		b := labels.item(ItemLabel{ID: s.Behind[0], Kind: ItemUnit, Project: s.Project})
		w.Behind = &b
	}
	w.End = waitingEnd(unitsWaits(wf.Ends, labels))
	return w
}

func (r *unitsReader) holds(facts []WorkHoldFact) []Hold {
	sorted := slices.Clone(facts)
	slices.SortFunc(sorted, func(a, b WorkHoldFact) int {
		return cmp.Or(a.Since.Compare(b.Since), strings.Compare(string(a.Kind), string(b.Kind)),
			strings.Compare(a.Reason, b.Reason), unitsBool(a.ByUser, b.ByUser))
	})
	out := make([]Hold, 0, len(sorted))
	for _, h := range sorted {
		out = append(out, workHold(r.opts.Markdown, h))
	}
	return out
}

func (r *unitsReader) questions(facts []UnitQuestionFact, labels *workLabels) []Question {
	sorted := slices.Clone(facts)
	slices.SortFunc(sorted, func(a, b UnitQuestionFact) int {
		return cmp.Or(a.AskedAt.Compare(b.AskedAt), strings.Compare(a.Text, b.Text))
	})
	out := make([]Question, 0, len(sorted))
	for _, q := range sorted {
		out = append(out, Question{HTML: r.opts.Markdown.Block(q.Text), AskedAt: utc(q.AskedAt), By: labels.session(q.By)})
	}
	return out
}

// unitsWaits returns facts as Waits, ordered as waitEndCompare orders them and
// by step and detail among equals.
func unitsWaits(facts []WorkWaitFact, labels *workLabels) []Wait {
	out := make([]Wait, 0, len(facts))
	for _, f := range facts {
		out = append(out, labels.wait(f))
	}
	slices.SortFunc(out, func(a, b Wait) int {
		return cmp.Or(waitEndCompare(&a, &b), strings.Compare(a.Step, b.Step), strings.Compare(a.Detail, b.Detail))
	})
	return out
}

// unitsLabels returns the labels of the distinct units among items, in item id
// order, with a fallback of project and kind unit for an unknown one.
func unitsLabels(items []ids.ItemID, project ids.ProjectID, labels *workLabels) []ItemLabel {
	sorted := slices.Clone(items)
	slices.SortFunc(sorted, workItemCompare)
	sorted = slices.Compact(sorted)
	out := make([]ItemLabel, 0, len(sorted))
	for _, id := range sorted {
		out = append(out, labels.item(ItemLabel{ID: id, Kind: ItemUnit, Project: project}))
	}
	return out
}

func unitsBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case b:
		return -1
	}
	return 1
}
