package dashboard

import (
	"cmp"
	"context"
	"strings"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

const workWindowDays = 7

// WorkSessionRef names a session in a fact of the demands, units, train or
// usage block. The session's kind and the item it works for come from
// SessionLabels.
type WorkSessionRef struct {
	ID ids.SessionID
}

// WorkObjectRef is an object in a fact of the demands, units, train or usage
// block. Item is the unit an action, train entry or segment belongs to, empty
// when unknown. Session is the session a run belongs to, nil when unknown; an
// ObjectSession object is its own session. Title is a name the system already
// has for the object, such as a pending item's question or a project's name,
// and empty otherwise.
type WorkObjectRef struct {
	ObjectRef
	Item    ids.ItemID
	Session *WorkSessionRef
	Title   string
}

// WorkWaitFact is one fact of waiting as a port of the demands, units, train
// or usage block gives it. Its members mean what the members of Wait mean.
type WorkWaitFact struct {
	Kind   WaitKind
	Object *WorkObjectRef
	Step   string
	Since  *time.Time
	Until  *time.Time
	Detail string
}

// WorkHoldFact is a hold on a unit as a port of the units or train block
// gives it. Reason is Markdown; the other members mean what the members of
// Hold mean.
type WorkHoldFact struct {
	Kind   HoldKind
	Reason string
	Since  time.Time
	ByUser bool
}

// workRead returns tenant.ErrNoTenantInContext itself, without running fn,
// when ctx carries no tenant. Otherwise it runs fn as readIn does, in tx or,
// when tx is nil, in one read-only transaction on db, and returns any error
// wrapped by blockError with name.
func workRead(ctx context.Context, name BlockName, db, tx *gorm.DB, fn func(tx *gorm.DB) error) error {
	if err := checkTenant(ctx); err != nil {
		return err
	}
	return blockError(name, readIn(ctx, db, tx, fn))
}

func workDay(t time.Time, loc *time.Location) Date {
	return Date(t.In(loc).Format(time.DateOnly))
}

// workWindowStart returns midnight in loc of the first day of the window of
// design-dashboard "块" that ends on today, or the zero time when today is not
// a Date.
func workWindowStart(today Date, loc *time.Location) time.Time {
	t, err := time.Parse(time.DateOnly, string(today))
	if err != nil {
		return time.Time{}
	}
	y, m, d := t.Date()
	return time.Date(y, m, d-(workWindowDays-1), 0, 0, 0, 0, loc)
}

// workInWindow reports whether day is not before the first day of the window
// that ends on today; a day after today is in it too. It returns false when
// either is not a Date.
func workInWindow(day, today Date) bool {
	first := workWindowStart(today, time.UTC)
	d, err := time.Parse(time.DateOnly, string(day))
	return err == nil && !first.IsZero() && !d.Before(first)
}

// workItemCompare orders item ids as cmp.Compare does: ids made only of
// digits by their number and before every other id, the others as text. Two
// ids with the same number, such as "7" and "07", are ordered as text, so the
// order is total.
func workItemCompare(a, b ids.ItemID) int {
	numA, numB := workDigits(string(a)), workDigits(string(b))
	switch {
	case numA && numB:
		na, nb := strings.TrimLeft(string(a), "0"), strings.TrimLeft(string(b), "0")
		return cmp.Or(cmp.Compare(len(na), len(nb)), strings.Compare(na, nb), strings.Compare(string(a), string(b)))
	case numA:
		return -1
	case numB:
		return 1
	}
	return strings.Compare(string(a), string(b))
}

// workItemLess reports whether a comes before b in workItemCompare's order.
func workItemLess(a, b ids.ItemID) bool { return workItemCompare(a, b) < 0 }

func workDigits(s string) bool {
	if s == "" {
		return false
	}
	for i := range len(s) {
		if s[i] < '0' || s[i] > '9' {
			return false
		}
	}
	return true
}

// workLabeler resolves the item and session labels of one read.
type workLabeler struct {
	items    ItemLookup
	sessions SessionLabels
}

// workNeed collects the items and sessions the facts of one read name, so that
// workLabeler.resolve looks each up once. The zero value is empty and ready to
// use. It is not safe for concurrent use.
type workNeed struct {
	items    labelSet[ids.ItemID]
	sessions labelSet[ids.SessionID]
}

// item adds an item whose label the block needs; an empty id is ignored.
func (n *workNeed) item(id ids.ItemID) {
	if n.items == nil {
		n.items = labelSet[ids.ItemID]{}
	}
	n.items.add(id)
}

// session adds the session ref names; a nil ref is ignored.
func (n *workNeed) session(ref *WorkSessionRef) {
	if ref == nil {
		return
	}
	if n.sessions == nil {
		n.sessions = labelSet[ids.SessionID]{}
	}
	n.sessions.add(ref.ID)
}

// object adds what o names: the item it is, the unit it belongs to and its
// session. A nil o is ignored.
func (n *workNeed) object(o *WorkObjectRef) {
	if o == nil {
		return
	}
	if o.Kind == ObjectItem {
		n.item(ids.ItemID(o.ID))
	}
	n.item(o.Item)
	n.session(workObjectSession(o))
}

// wait adds what w's object names.
func (n *workNeed) wait(w WorkWaitFact) { n.object(w.Object) }

// resolve looks up everything need names and passes tx to each lookup: first
// the sessions, then the items together with the items those sessions work
// for, so that each lookup is called at most once, with every identifier once.
// A lookup's error is returned wrapped, with no labels. A nil or empty need
// gives empty labels without a call.
func (l workLabeler) resolve(ctx context.Context, tx *gorm.DB, need *workNeed) (*workLabels, error) {
	out := &workLabels{}
	if need == nil {
		return out, nil
	}
	items := labelSet[ids.ItemID]{}
	for id := range need.items {
		items.add(id)
	}
	if len(need.sessions) > 0 {
		got, err := l.sessions.Labels(ctx, tx, need.sessions.sorted())
		if err != nil {
			return nil, labelError("session labels", err)
		}
		out.sessions = make(map[ids.SessionID]SessionLabel, len(got))
		for id, s := range got {
			s.ID, s.Kind = id, labelSessionKind(s.Kind)
			out.sessions[id] = s
			if s.Item != nil {
				items.add(s.Item.ID)
			}
		}
	}
	if len(items) > 0 {
		got, err := l.items.Items(ctx, tx, items.sorted())
		if err != nil {
			return nil, labelError("items", err)
		}
		out.items = make(map[ids.ItemID]ItemLabel, len(got))
		for _, it := range got {
			out.items[it.ID] = it
		}
	}
	return out, nil
}

// workLabels holds what one workLabeler.resolve found; anything the need did
// not name counts as unknown. Each call returns new values, which the caller
// may change.
type workLabels struct {
	items    map[ids.ItemID]ItemLabel
	sessions map[ids.SessionID]SessionLabel
}

// item returns the ledger's label of fb.ID, or fb, the label the reader built
// from the fact, when the ledger does not know the item.
func (l *workLabels) item(fb ItemLabel) ItemLabel {
	if it, ok := l.items[fb.ID]; ok {
		fb = it
	}
	return *labelItemCopy(fb)
}

// session returns the label of the session ref names, its item labelled by
// the ledger when the ledger knows it, or nil when ref is nil or the session
// is unknown.
func (l *workLabels) session(ref *WorkSessionRef) *SessionLabel {
	if ref == nil {
		return nil
	}
	s, ok := l.sessions[ref.ID]
	if !ok {
		return nil
	}
	if s.Item != nil {
		it := l.item(*s.Item)
		s.Item = &it
	}
	return &s
}

// object labels o as Labels.Object labels an object, taking the title and the
// owning unit from o; a title the ledger has for an item replaces o's, and a
// sandbox gets an empty identifier and title.
func (l *workLabels) object(o WorkObjectRef) ObjectLabel {
	out := ObjectLabel{Kind: o.Kind, ID: o.ID, Project: o.Project, Title: o.Title}
	if o.Kind == ObjectItem {
		if it, ok := l.items[ids.ItemID(o.ID)]; ok {
			out.Item, out.Title = labelItemCopy(it), it.Title
		}
	} else if it, ok := l.items[o.Item]; ok && o.Item != "" {
		out.Item = labelItemCopy(it)
	}
	if s := l.session(workObjectSession(&o)); s != nil {
		out.Session = s
		if s.Item != nil {
			out.Item = labelItemCopy(*s.Item)
		}
	}
	if o.Kind == ObjectSandbox {
		out.ID, out.Title = "", ""
	}
	return out
}

// wait returns w as a Wait: its object labelled as object does and its times
// in UTC.
func (l *workLabels) wait(w WorkWaitFact) Wait {
	out := Wait{Kind: w.Kind, Step: w.Step, Since: utcPtr(w.Since), Until: utcPtr(w.Until), Detail: w.Detail}
	if w.Object != nil {
		o := l.object(*w.Object)
		out.Object = &o
	}
	return out
}

// workHold returns h as a Hold: its reason rendered with md.Inline and its
// time in UTC.
func workHold(md Markdown, h WorkHoldFact) Hold {
	return Hold{Kind: h.Kind, ReasonHTML: md.Inline(h.Reason), Since: utc(h.Since), ByUser: h.ByUser}
}

// workObjectSession returns the session o names: its Session, or o itself
// when o is an ObjectSession without one.
func workObjectSession(o *WorkObjectRef) *WorkSessionRef {
	if o.Session == nil && o.Kind == ObjectSession {
		return &WorkSessionRef{ID: ids.SessionID(o.ID)}
	}
	return o.Session
}
