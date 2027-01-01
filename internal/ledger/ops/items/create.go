package items

import (
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// createItems is the mutation of CreateItems.
type createItems struct {
	in         ledger.CreateInput
	derivation Derivation
	cycles     Cycles
	// refs maps the Ref of each new item to the identifier Apply gave it. It
	// is set when Apply succeeds.
	refs map[string]ids.ItemID
}

// newItem is an item the call creates. record holds the fields of its kind;
// parent is zero for a task.
type newItem struct {
	field       string
	ref         string
	parent      ledger.ItemRef
	parentField string
	record      ledger.ItemRecord
}

// creation is one Apply of createItems.
type creation struct {
	*createItems
	b     *model.Book
	items []newItem
	byRef map[string]newItem
}

// Scope names the existing items the call refers to, its project and the
// cause's record, with the closure; and the open graph when the call creates a
// unit or a work item or adds a dependency.
func (m *createItems) Scope() model.Scope {
	in := m.in
	var items []ids.ItemID
	for _, u := range in.Units {
		items = append(items, u.Task.ID)
		if u.IntroducedBy != nil {
			items = append(items, u.IntroducedBy.Units...)
		}
	}
	for _, w := range in.WorkItems {
		items = append(items, w.Unit.ID)
	}
	for _, d := range in.Dependencies {
		items = append(items, d.Waiting.ID, d.On.ID)
	}
	s := model.Scope{
		Items:   slices.DeleteFunc(items, func(id ids.ItemID) bool { return id == "" }),
		Closure: true, OpenGraph: m.graphed(), Projects: []ids.ProjectID{in.Project},
	}
	return unionScope(s, causeScope(in.By.Cause))
}

// graphed reports whether the call can change the graph of steps: it creates a
// unit or a work item or adds a dependency.
func (m *createItems) graphed() bool {
	return len(m.in.Units)+len(m.in.WorkItems)+len(m.in.Dependencies) > 0
}

// Apply checks the call and returns the new items with their created events
// and the new dependencies, or the reasons of live ones given again with
// another reason.
func (m *createItems) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	c := &creation{createItems: m, b: b, items: newItems(m.in), byRef: map[string]newItem{}}
	for _, check := range []func() error{
		c.checkCall, c.checkHierarchy, c.checkContent, c.checkDependencies, c.checkReferences, c.checkTexts,
	} {
		if err := check(); err != nil {
			return model.Writes{}, err
		}
	}
	w, refs := c.writes(env)
	if m.graphed() {
		var added []ledger.ConstraintKey
		for _, r := range w.Constraints {
			added = append(added, r.Key)
		}
		if err := m.cycles.CheckCycle(b, w.Items, added, nil); err != nil {
			return model.Writes{}, namedCycle(err, refs)
		}
	}
	m.refs = refs
	return w, nil
}

// newItems returns the items of in in the order tasks, units, work items, a
// unit with its priority defaulted: high for a fix unit, normal otherwise.
func newItems(in ledger.CreateInput) []newItem {
	var out []newItem
	for i, t := range in.Tasks {
		out = append(out, newItem{field: fmt.Sprintf("CreateInput.Tasks[%d]", i), ref: t.Ref, record: ledger.ItemRecord{
			Kind: ledger.ItemTask, Title: t.Title, Task: &ledger.TaskFields{
				Origin: t.Origin, Scope: t.Scope, DoneCriteria: t.DoneCriteria, TargetBranch: t.TargetBranch, Interfaces: t.Interfaces,
			},
		}})
	}
	for i, u := range in.Units {
		priority := u.Priority
		if priority == "" {
			priority = ledger.PriorityNormal
			if u.Fix {
				priority = ledger.PriorityHigh
			}
		}
		f := fmt.Sprintf("CreateInput.Units[%d]", i)
		out = append(out, newItem{field: f, ref: u.Ref, parent: u.Task, parentField: f + ".Task", record: ledger.ItemRecord{
			Kind: ledger.ItemUnit, Title: u.Title, Unit: &ledger.UnitFields{
				Priority: priority, Urgent: u.Urgent, Theme: u.Theme, Fix: u.Fix, IntroducedBy: u.IntroducedBy,
			},
		}})
	}
	for i, w := range in.WorkItems {
		f := fmt.Sprintf("CreateInput.WorkItems[%d]", i)
		out = append(out, newItem{field: f, ref: w.Ref, parent: w.Unit, parentField: f + ".Unit", record: ledger.ItemRecord{
			Kind: ledger.ItemWorkItem, Title: w.Title, WorkItem: &ledger.WorkItemFields{Number: w.Number},
		}})
	}
	return out
}

// checkCall checks By, the project, that the call creates an item, that every
// new item has a Ref of its own and that every ItemRef sets one field.
func (c *creation) checkCall() error {
	if err := checkByForm(c.in.By); err != nil {
		return err
	}
	if !c.b.Projects[c.in.Project] {
		return notFound(ledger.RecordKindProject, c.in.Project)
	}
	if len(c.items) == 0 {
		return formError("CreateInput", "creates no item")
	}
	for _, n := range c.items {
		if err := requireText(n.field+".Ref", n.ref); err != nil {
			return err
		}
		if other, ok := c.byRef[n.ref]; ok {
			return formError(n.field+".Ref", "%q is the Ref of %s too", n.ref, other.field)
		}
		c.byRef[n.ref] = n
	}
	type namedRef struct {
		field string
		ref   ledger.ItemRef
	}
	var refs []namedRef
	for _, n := range c.items[len(c.in.Tasks):] {
		refs = append(refs, namedRef{n.parentField, n.parent})
	}
	for i, d := range c.in.Dependencies {
		f := dependencyField(i)
		refs = append(refs, namedRef{f + ".Waiting", d.Waiting}, namedRef{f + ".On", d.On})
	}
	for _, r := range refs {
		if (r.ref.ID == "") == (r.ref.Ref == "") {
			return formError(r.field, "must set exactly one of ID and Ref")
		}
	}
	return nil
}

// checkHierarchy checks that each new unit is under a task and each new work
// item under a unit: a new one of the call, or an existing one of the project
// that has not ended.
func (c *creation) checkHierarchy() error {
	for _, n := range c.items[len(c.in.Tasks):] {
		want := ledger.ItemTask
		if n.record.Kind == ledger.ItemWorkItem {
			want = ledger.ItemUnit
		}
		kind, err := c.kindOf(n.parent, n.parentField)
		if err != nil {
			return err
		}
		if kind != want {
			return formError(n.parentField, "names a %s, not a %s", kind, want)
		}
		if n.parent.ID == "" {
			continue
		}
		if p := c.b.Items[n.parent.ID].Project; p != c.in.Project {
			return formError(n.parentField, "%s is in project %s", n.parent.ID, p)
		}
		ended, err := c.derivation.Ended(c.b, n.parent.ID)
		if err != nil {
			return err
		}
		if ended {
			return formError(n.parentField, "%s has ended", n.parent.ID)
		}
	}
	return nil
}

// checkContent checks what each new item must carry.
func (c *creation) checkContent() error {
	for _, n := range c.items {
		if err := checkItemContent(n.field, n.record); err != nil {
			return err
		}
	}
	return nil
}

// checkItemContent checks a title; a task's origin and target branch; a
// unit's priority and IntroducedBy, which only a fix unit has; a work item's
// number.
func checkItemContent(field string, rec ledger.ItemRecord) error {
	if err := requireText(field+".Title", rec.Title); err != nil {
		return err
	}
	switch {
	case rec.Task != nil:
		if o := rec.Task.Origin; (o.Requirement == "") == (o.Report == "") {
			return formError(field+".Origin", "must set exactly one of Requirement and Report")
		}
		return requireText(field+".TargetBranch", rec.Task.TargetBranch)
	case rec.WorkItem != nil:
		return requireText(field+".Number", rec.WorkItem.Number)
	}
	u := rec.Unit
	if !u.Priority.Valid() {
		return formError(field+".Priority", "%q is not a priority", u.Priority)
	}
	switch ib := u.IntroducedBy; {
	case ib == nil:
		return nil
	case !u.Fix:
		return formError(field+".IntroducedBy", "only a fix unit has one")
	case (len(ib.Units) > 0) == (ib.Unknown != ""):
		return formError(field+".IntroducedBy", "must set exactly one of Units and Unknown")
	case len(ib.Units) == 0:
		return requireText(field+".IntroducedBy.Unknown", ib.Unknown)
	}
	return nil
}

// checkDependencies checks the form of each dependency as far as it needs no
// record the dependency refers to: the waiting item and the step it holds
// back, the step of a new counterpart, and the reason.
func (c *creation) checkDependencies() error {
	for i, d := range c.in.Dependencies {
		f := dependencyField(i)
		waiting, err := c.kindOf(d.Waiting, f+".Waiting")
		switch {
		case err != nil:
			return err
		case waiting == ledger.ItemTask:
			return formError(f+".Waiting", "a task carries no dependency")
		case !ledger.ValidBlocks(waiting, d.Blocks):
			return formError(f+".Blocks", "a %s cannot hold back %q", waiting, d.Blocks)
		}
		if d.On.Ref != "" {
			if err = c.checkUntil(f, d); err != nil {
				return err
			}
		}
		if err = requireText(f+".Reason", d.Reason); err != nil {
			return err
		}
	}
	return nil
}

// checkReferences checks, in input order, the existing counterparts of the
// dependencies with the steps they wait for, the units of each IntroducedBy
// and the cause.
func (c *creation) checkReferences() error {
	for i, d := range c.in.Dependencies {
		if d.On.ID == "" {
			continue
		}
		if _, ok := c.b.Items[d.On.ID]; !ok {
			return targetNotFound(ledger.TargetRoleCounterpart, ledger.RecordKindItem, d.On.ID)
		}
		if err := c.checkUntil(dependencyField(i), d); err != nil {
			return err
		}
	}
	for _, n := range c.items {
		if n.record.Unit == nil || n.record.Unit.IntroducedBy == nil {
			continue
		}
		for j, id := range n.record.Unit.IntroducedBy.Units {
			rec, ok := c.b.Items[id]
			if !ok {
				return targetNotFound(ledger.TargetRoleIntroducedBy, ledger.RecordKindItem, id)
			}
			if rec.Kind != ledger.ItemUnit {
				return formError(fmt.Sprintf("%s.IntroducedBy.Units[%d]", n.field, j), "%s is a %s, not a unit", id, rec.Kind)
			}
		}
	}
	return checkCause(c.b, c.in.By.Cause)
}

// checkTexts checks the titles, the dependency reasons and By.Reason against
// the format of the ledger's texts.
func (c *creation) checkTexts() error {
	for _, n := range c.items {
		if err := checkText(ledgertext.Title, n.field+".Title", n.record.Title); err != nil {
			return err
		}
	}
	for i, d := range c.in.Dependencies {
		if err := checkText(ledgertext.Reason, dependencyField(i)+".Reason", d.Reason); err != nil {
			return err
		}
	}
	return checkText(ledgertext.Reason, "By.Reason", c.in.By.Reason)
}

// checkUntil checks that the counterpart of d, found at f, has the step d
// waits for.
func (c *creation) checkUntil(f string, d ledger.NewDependency) error {
	on, err := c.kindOf(d.On, f+".On")
	if err != nil {
		return err
	}
	if !ledger.ValidUntil(on, d.Until) {
		return formError(f+".Until", "a %s has no step %q to wait for", on, d.Until)
	}
	return nil
}

// kindOf returns the kind of the item r names: a new item of the call by its
// Ref, an error naming field when no new item has it, or an item of the Book
// by its ID.
func (c *creation) kindOf(r ledger.ItemRef, field string) (ledger.ItemKind, error) {
	if r.Ref != "" {
		n, ok := c.byRef[r.Ref]
		if !ok {
			return "", formError(field, "Ref %q names no new item", r.Ref)
		}
		return n.record.Kind, nil
	}
	rec, ok := c.b.Items[r.ID]
	if !ok {
		return "", notFound(ledger.RecordKindItem, r.ID)
	}
	return rec.Kind, nil
}

// writes returns the writes of the checked call, with identifiers from env,
// and the map from Ref to identifier. Dependencies with the same key merge
// into the first, with the last reason.
func (c *creation) writes(env model.Env) (model.Writes, map[string]ids.ItemID) {
	refs := map[string]ids.ItemID{}
	for _, n := range c.items {
		refs[n.ref] = env.IDs.ItemID()
	}
	resolve := func(r ledger.ItemRef) ids.ItemID {
		if r.Ref != "" {
			return refs[r.Ref]
		}
		return r.ID
	}
	by := c.in.By
	w := model.Writes{By: by}
	for _, n := range c.items {
		rec := n.record
		rec.ID, rec.Project, rec.Parent, rec.CreatedAt, rec.CreatedBy = refs[n.ref], c.in.Project, resolve(n.parent), env.Now, by.Registrant
		w.Items = append(w.Items, rec)
	}
	for _, rec := range w.Items {
		w.Events = append(w.Events, newEvent(c.b, env, rec.ID, ledger.Created{}, by))
	}
	var deps []ledger.ConstraintRecord
	at := map[ledger.ConstraintKey]int{}
	for _, d := range c.in.Dependencies {
		key := ledger.ConstraintKey{
			Kind: ledger.ConstraintDependency, Waiting: resolve(d.Waiting), Counterpart: resolve(d.On), Until: d.Until, Blocks: d.Blocks,
		}
		if i, ok := at[key]; ok {
			deps[i].Reason = d.Reason
			continue
		}
		at[key] = len(deps)
		deps = append(deps, ledger.ConstraintRecord{Key: key, Reason: d.Reason, RegisteredAt: env.Now, RegisteredBy: by.Registrant})
	}
	for _, r := range deps {
		live, ok := liveConstraint(c.b, r.Key)
		switch {
		case !ok:
			w.Constraints = append(w.Constraints, r)
		case live.Reason != r.Reason:
			w.ConstraintReasons = append(w.ConstraintReasons, model.ConstraintReason{Key: r.Key, Old: live.Reason, New: r.Reason})
		}
	}
	return w, refs
}

// liveConstraint returns the record of b with key k that is not removed.
func liveConstraint(b *model.Book, k ledger.ConstraintKey) (ledger.ConstraintRecord, bool) {
	i := slices.IndexFunc(b.Constraints, func(r ledger.ConstraintRecord) bool { return r.Key == k && r.Removed == nil })
	if i < 0 {
		return ledger.ConstraintRecord{}, false
	}
	return b.Constraints[i], true
}

// namedCycle adds to a *ledger.CycleError the Refs of the new items on the
// cycle, which were never written; other errors are returned as they are.
func namedCycle(err error, refs map[string]ids.ItemID) error {
	cycle, ok := errors.AsType[*ledger.CycleError](err)
	if !ok {
		return err
	}
	names := map[ids.ItemID]string{}
	for ref, id := range refs {
		names[id] = ref
	}
	var named []string
	for _, id := range cycle.Items {
		if ref, found := names[id]; found {
			named = append(named, fmt.Sprintf("%s is %s", id, ref))
		}
	}
	if len(named) == 0 {
		return err
	}
	return fmt.Errorf("%w; new items: %s", err, strings.Join(named, ", "))
}

// dependencyField returns the input path of the dependency at index i.
func dependencyField(i int) string { return fmt.Sprintf("CreateInput.Dependencies[%d]", i) }
