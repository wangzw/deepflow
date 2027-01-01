package items

import (
	"fmt"
	"slices"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
	"github.com/wangzw/deepflow/internal/ledger/ledgertext"
	"github.com/wangzw/deepflow/internal/ledger/model"
)

// updateItem is the mutation of UpdateItem.
type updateItem struct {
	in     ledger.UpdateInput
	cycles Cycles
}

// update is one Apply of updateItem, with the item's record before and after
// the call.
type update struct {
	*updateItem
	b         *model.Book
	old, next ledger.ItemRecord
}

// The item kinds that have a field of UpdateInput.
var (
	taskKinds       = []ledger.ItemKind{ledger.ItemTask}
	unitKinds       = []ledger.ItemKind{ledger.ItemUnit}
	dependencyKinds = []ledger.ItemKind{ledger.ItemUnit, ledger.ItemWorkItem}
)

// Scope names the item, the units of IntroducedBy, the counterparts of the
// dependencies the call adds or removes and the cause's record, with the
// closure; and the open graph when the call adds a dependency.
func (m *updateItem) Scope() model.Scope {
	in := m.in
	items := []ids.ItemID{in.Item}
	if in.IntroducedBy != nil {
		items = append(items, in.IntroducedBy.Units...)
	}
	for _, d := range slices.Concat(in.AddDependencies, in.RemoveDependencies) {
		items = append(items, d.On)
	}
	s := model.Scope{
		Items:   slices.DeleteFunc(items, func(id ids.ItemID) bool { return id == "" }),
		Closure: true, OpenGraph: len(in.AddDependencies) > 0,
	}
	return unionScope(s, causeScope(in.By.Cause))
}

// Apply checks the call and returns an ItemUpdate when an attribute changes,
// the removals of live dependencies, the reasons of live ones added again with
// another reason and the new dependencies. The cycle check runs when the call
// adds a dependency that is not live.
func (m *updateItem) Apply(b *model.Book, env model.Env) (model.Writes, error) {
	u := &update{updateItem: m, b: b}
	for _, check := range []func() error{u.checkItem, u.checkValues, u.checkRemovals, u.checkReferences, u.checkTexts} {
		if err := check(); err != nil {
			return model.Writes{}, err
		}
	}
	w := u.writes(env)
	if len(w.Constraints) == 0 {
		return w, nil
	}
	var added, removed []ledger.ConstraintKey
	for _, r := range w.Constraints {
		added = append(added, r.Key)
	}
	for _, r := range w.ConstraintRemovals {
		removed = append(removed, r.Key)
	}
	if err := m.cycles.CheckCycle(b, nil, added, removed); err != nil {
		return model.Writes{}, err
	}
	return w, nil
}

// checkItem checks By, that the item exists and that the call gives only
// fields of its kind.
func (u *update) checkItem() error {
	in := u.in
	if err := checkByForm(in.By); err != nil {
		return err
	}
	rec, ok := u.b.Items[in.Item]
	if !ok {
		return notFound(ledger.RecordKindItem, in.Item)
	}
	u.old = rec
	for _, f := range []struct {
		name  string
		given bool
		kinds []ledger.ItemKind
	}{
		{"Scope", in.Scope != nil, taskKinds},
		{"DoneCriteria", in.DoneCriteria != nil, taskKinds},
		{"Priority", in.Priority != nil, unitKinds},
		{"Urgent", in.Urgent != nil, unitKinds},
		{"Theme", in.Theme != nil, unitKinds},
		{"IntroducedBy", in.IntroducedBy != nil, unitKinds},
		{"AddDependencies", len(in.AddDependencies) > 0, dependencyKinds},
		{"RemoveDependencies", len(in.RemoveDependencies) > 0, dependencyKinds},
	} {
		if f.given && !slices.Contains(f.kinds, rec.Kind) {
			return formError("UpdateInput."+f.name, "a %s has none", rec.Kind)
		}
	}
	return nil
}

// checkValues checks the record after the call as CreateItems checks a new
// one, that IntroducedBy does not name the item, and the form of each added
// and removed dependency.
func (u *update) checkValues() error {
	in := u.in
	u.next = updated(u.old, in)
	if err := checkItemContent("UpdateInput", u.next); err != nil {
		return err
	}
	if in.IntroducedBy != nil {
		if i := slices.Index(in.IntroducedBy.Units, in.Item); i >= 0 {
			return formError(fmt.Sprintf("UpdateInput.IntroducedBy.Units[%d]", i), "names the unit itself")
		}
	}
	for i, d := range in.AddDependencies {
		f := listField("AddDependencies", i)
		switch {
		case d.On == "":
			return formError(f+".On", "must be set")
		case !ledger.ValidBlocks(u.old.Kind, d.Blocks):
			return formError(f+".Blocks", "a %s cannot hold back %q", u.old.Kind, d.Blocks)
		}
		if err := requireText(f+".Reason", d.Reason); err != nil {
			return err
		}
	}
	for i, d := range in.RemoveDependencies {
		f := listField("RemoveDependencies", i)
		for _, part := range []struct {
			name string
			set  bool
		}{{"On", d.On != ""}, {"Until", d.Until != ""}, {"Blocks", d.Blocks != ""}} {
			if !part.set {
				return formError(f+"."+part.name, "must be set")
			}
		}
		if err := requireText(f+".Reason", d.Reason); err != nil {
			return err
		}
	}
	return nil
}

// checkRemovals checks that each dependency the call removes was registered,
// whether it is live or removed.
func (u *update) checkRemovals() error {
	for _, d := range u.in.RemoveDependencies {
		k := u.key(d)
		if !slices.ContainsFunc(u.b.Constraints, func(r ledger.ConstraintRecord) bool { return r.Key == k }) {
			return notFound(ledger.RecordKindConstraint, dependencyID(k))
		}
	}
	return nil
}

// checkReferences checks, in input order, the counterparts of the added
// dependencies with the steps they wait for, the units of IntroducedBy and the
// cause.
func (u *update) checkReferences() error {
	for i, d := range u.in.AddDependencies {
		on, ok := u.b.Items[d.On]
		if !ok {
			return targetNotFound(ledger.TargetRoleCounterpart, ledger.RecordKindItem, d.On)
		}
		if !ledger.ValidUntil(on.Kind, d.Until) {
			return formError(listField("AddDependencies", i)+".Until", "a %s has no step %q to wait for", on.Kind, d.Until)
		}
	}
	if ib := u.in.IntroducedBy; ib != nil {
		for i, id := range ib.Units {
			rec, ok := u.b.Items[id]
			if !ok {
				return targetNotFound(ledger.TargetRoleIntroducedBy, ledger.RecordKindItem, id)
			}
			if rec.Kind != ledger.ItemUnit {
				return formError(fmt.Sprintf("UpdateInput.IntroducedBy.Units[%d]", i), "%s is a %s, not a unit", id, rec.Kind)
			}
		}
	}
	return checkCause(u.b, u.in.By.Cause)
}

// checkTexts checks the title, the reasons of the added and removed
// dependencies and By.Reason against the format of the ledger's texts.
func (u *update) checkTexts() error {
	if t := u.in.Title; t != nil {
		if err := checkText(ledgertext.Title, "UpdateInput.Title", *t); err != nil {
			return err
		}
	}
	for _, list := range []struct {
		name string
		deps []ledger.DependencySpec
	}{{"AddDependencies", u.in.AddDependencies}, {"RemoveDependencies", u.in.RemoveDependencies}} {
		for i, d := range list.deps {
			if err := checkText(ledgertext.Reason, listField(list.name, i)+".Reason", d.Reason); err != nil {
				return err
			}
		}
	}
	return checkText(ledgertext.Reason, "By.Reason", u.in.By.Reason)
}

// writes returns the writes of the checked call. Dependencies of one list with
// the same key merge, the last reason winning. A live dependency that the call
// both removes and adds stays, with the reason it is added with.
func (u *update) writes(env model.Env) model.Writes {
	by := u.in.By
	w := model.Writes{By: by}
	if !sameAttributes(u.old, u.next) {
		w.ItemUpdates = []model.ItemUpdate{{Old: u.old, New: u.next}}
	}
	added := u.merged(u.in.AddDependencies)
	for _, r := range u.merged(u.in.RemoveDependencies) {
		_, live := liveConstraint(u.b, r.Key)
		if live && !slices.ContainsFunc(added, func(a ledger.ConstraintRecord) bool { return a.Key == r.Key }) {
			w.ConstraintRemovals = append(w.ConstraintRemovals, model.ConstraintRemoval{
				Key: r.Key, Removal: ledger.Removal{At: env.Now, By: by.Registrant, Reason: r.Reason},
			})
		}
	}
	for _, r := range added {
		live, ok := liveConstraint(u.b, r.Key)
		switch {
		case !ok:
			r.RegisteredAt, r.RegisteredBy = env.Now, by.Registrant
			w.Constraints = append(w.Constraints, r)
		case live.Reason != r.Reason:
			w.ConstraintReasons = append(w.ConstraintReasons, model.ConstraintReason{Key: r.Key, Old: live.Reason, New: r.Reason})
		}
	}
	return w
}

// merged returns the keys of deps in order of first appearance, each with the
// last reason given for it.
func (u *update) merged(deps []ledger.DependencySpec) []ledger.ConstraintRecord {
	var out []ledger.ConstraintRecord
	for _, d := range deps {
		k := u.key(d)
		if i := slices.IndexFunc(out, func(r ledger.ConstraintRecord) bool { return r.Key == k }); i >= 0 {
			out[i].Reason = d.Reason
			continue
		}
		out = append(out, ledger.ConstraintRecord{Key: k, Reason: d.Reason})
	}
	return out
}

// key returns the key of the item's dependency d.
func (u *update) key(d ledger.DependencySpec) ledger.ConstraintKey {
	return ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: u.in.Item, Counterpart: d.On, Until: d.Until, Blocks: d.Blocks}
}

// updated returns rec with the attributes in gives; the parts of rec it
// changes are copies.
func updated(rec ledger.ItemRecord, in ledger.UpdateInput) ledger.ItemRecord {
	set(&rec.Title, in.Title)
	if rec.Task != nil {
		t := *rec.Task
		set(&t.Scope, in.Scope)
		set(&t.DoneCriteria, in.DoneCriteria)
		rec.Task = &t
	}
	if rec.Unit != nil {
		n := *rec.Unit
		set(&n.Priority, in.Priority)
		set(&n.Urgent, in.Urgent)
		set(&n.Theme, in.Theme)
		if in.IntroducedBy != nil {
			n.IntroducedBy = in.IntroducedBy
		}
		rec.Unit = &n
	}
	return rec
}

// set sets *dst to *v when v is not nil.
func set[T any](dst, v *T) {
	if v != nil {
		*dst = *v
	}
}

// sameAttributes reports whether a and b, two records of one item, have the
// same attributes.
func sameAttributes(a, b ledger.ItemRecord) bool {
	if a.Title != b.Title || (a.Task != nil && *a.Task != *b.Task) {
		return false
	}
	if a.Unit == nil {
		return true
	}
	x, y := *a.Unit, *b.Unit
	if !sameIntroducedBy(x.IntroducedBy, y.IntroducedBy) {
		return false
	}
	x.IntroducedBy, y.IntroducedBy = nil, nil
	return x == y
}

// sameIntroducedBy reports whether x and y name the same units in the same
// order, or the same reason.
func sameIntroducedBy(x, y *ledger.IntroducedBy) bool {
	if x == nil || y == nil {
		return x == y
	}
	return x.Unknown == y.Unknown && slices.Equal(x.Units, y.Units)
}

// listField returns the input path of the element at index i of the list name
// of UpdateInput.
func listField(name string, i int) string { return fmt.Sprintf("UpdateInput.%s[%d]", name, i) }
