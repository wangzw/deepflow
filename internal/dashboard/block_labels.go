package dashboard

import (
	"cmp"
	"context"
	"fmt"
	"maps"
	"slices"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// labelPendingTitleChars is the length a pending item's question is cut to
// when it is the title of a pending object.
const labelPendingTitleChars = 200

// ObjectRef names an object of a lower module as a port gives it: its kind,
// its identifier as text and the project it belongs to, empty for none. It is
// comparable.
type ObjectRef struct {
	Kind    ObjectKind
	ID      string
	Project ids.ProjectID
}

// WaitFact is one fact of waiting as a port gives it. Its members mean what
// the members of Wait mean; Labels.Wait turns it into a Wait.
type WaitFact struct {
	Kind   WaitKind
	Object *ObjectRef
	Step   string
	Since  *time.Time
	Until  *time.Time
	Detail string
}

// ProjectsPort lists the confirmed projects. Like every port of this file, it
// takes the tenant from ctx, reads in tx or, when tx is nil, in a read-only
// transaction of its own, and returns only failures of the lower module as
// errors.
type ProjectsPort interface {
	Projects(ctx context.Context, tx *gorm.DB) ([]Project, error)
}

// ItemLookup returns the labels, with the latest issue link, of the ledger
// items among items that the ledger knows, and leaves the others out.
type ItemLookup interface {
	Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ItemLabel, error)
}

// PendingQuestion is the question of a pending item and the item it concerns,
// empty when it concerns none.
type PendingQuestion struct {
	ID       ids.PendingID
	Item     ids.ItemID
	Question string
}

// PendingLookup returns the questions of the pending items among pendings that
// the ledger knows, and leaves the others out.
type PendingLookup interface {
	PendingQuestions(ctx context.Context, tx *gorm.DB, pendings []ids.PendingID) ([]PendingQuestion, error)
}

// SessionLabels returns, keyed by session, the labels of the sessions among
// sessions that the lower modules know, each with its kind and the label of
// the item it works for; the others are absent.
type SessionLabels interface {
	Labels(ctx context.Context, tx *gorm.DB, sessions []ids.SessionID) (map[ids.SessionID]SessionLabel, error)
}

// RunSessions returns the session each run among runs belongs to; a run agent
// no longer knows is absent.
type RunSessions interface {
	RunSessions(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]ids.SessionID, error)
}

// OwnerFact names the unit that the action, train entry or segment ID belongs
// to.
type OwnerFact struct {
	ID   string
	Item ids.ItemID
}

// ActionOwners returns the owning unit of each engine action among keys that
// flow knows, and leaves the others out.
type ActionOwners interface {
	ActionOwners(ctx context.Context, tx *gorm.DB, keys []string) ([]OwnerFact, error)
}

// TrainOwnerFacts holds the owners of train entries and of segments apart,
// because an entry and a segment can have the same ID.
type TrainOwnerFacts struct {
	Entries  []OwnerFact
	Segments []OwnerFact
}

// TrainOwners returns the owning unit of each train entry among entries and of
// each segment among segments of project that the merge train knows, and
// leaves the others out. Entry and segment identifiers are unique only within
// a project, so the caller asks once per project.
type TrainOwners interface {
	TrainOwners(ctx context.Context, tx *gorm.DB, project ids.ProjectID, entries, segments []string) (TrainOwnerFacts, error)
}

// labelSources holds the ports a Labeler reads; every member is required.
type labelSources struct {
	Items    ItemLookup
	Pendings PendingLookup
	Sessions SessionLabels
	Runs     RunSessions
	Actions  ActionOwners
	Train    TrainOwners
	Projects ProjectsPort
}

// Labeler turns the items, objects, runs and waits that lower modules report
// into the labels the page shows. It holds nothing but its ports and is safe
// for concurrent use.
type Labeler struct {
	src labelSources
}

// newLabeler returns a Labeler over src, or an error naming every nil member
// of src.
func newLabeler(src labelSources) (*Labeler, error) {
	var problems []string
	for _, m := range []struct {
		name    string
		missing bool
	}{
		{"Items", src.Items == nil},
		{"Pendings", src.Pendings == nil},
		{"Sessions", src.Sessions == nil},
		{"Runs", src.Runs == nil},
		{"Actions", src.Actions == nil},
		{"Train", src.Train == nil},
		{"Projects", src.Projects == nil},
	} {
		if m.missing {
			problems = append(problems, "nil "+m.name)
		}
	}
	if err := joinProblems("dashboard: labeler", problems); err != nil {
		return nil, err
	}
	return &Labeler{src: src}, nil
}

// LabelNeed collects the items, objects and runs one block names, so that
// Labeler.Resolve looks them up together. The zero value is empty and ready to
// use. It is not safe for concurrent use.
type LabelNeed struct {
	items   labelSet[ids.ItemID]
	objects map[ObjectRef]struct{}
	runs    labelSet[ids.RunID]
}

// Item adds an item whose label the block needs; an empty id is ignored.
func (n *LabelNeed) Item(id ids.ItemID) {
	if n.items == nil {
		n.items = labelSet[ids.ItemID]{}
	}
	n.items.add(id)
}

// Object adds an object whose label the block needs.
func (n *LabelNeed) Object(ref ObjectRef) {
	if n.objects == nil {
		n.objects = map[ObjectRef]struct{}{}
	}
	n.objects[ref] = struct{}{}
}

// Run adds a run whose session label the block needs; an empty id is ignored.
func (n *LabelNeed) Run(id ids.RunID) {
	if n.runs == nil {
		n.runs = labelSet[ids.RunID]{}
	}
	n.runs.add(id)
}

// Resolve looks up everything need names and returns the labels, passing tx
// to every port call. It calls each port at most once, with every identifier
// once. ItemLookup is asked for every item that need, the pending items, the
// owners and the sessions name, and the label it gives replaces the item
// label SessionLabels gave. A port's error is returned wrapped, with no
// labels. A nil need gives empty labels without a call.
func (l *Labeler) Resolve(ctx context.Context, tx *gorm.DB, need *LabelNeed) (*Labels, error) {
	if need == nil {
		need = &LabelNeed{}
	}
	items := labelSet[ids.ItemID]{}
	for id := range need.items {
		items.add(id)
	}
	runs := labelSet[ids.RunID]{}
	for id := range need.runs {
		runs.add(id)
	}
	sessions := labelSet[ids.SessionID]{}
	pendings := labelSet[ids.PendingID]{}
	actions := labelSet[string]{}
	entries, segments := map[ids.ProjectID]labelSet[string]{}, map[ids.ProjectID]labelSet[string]{}
	wantProjects := false
	for ref := range need.objects {
		switch ref.Kind {
		case ObjectItem:
			items.add(ids.ItemID(ref.ID))
		case ObjectRun:
			runs.add(ids.RunID(ref.ID))
		case ObjectSession:
			sessions.add(ids.SessionID(ref.ID))
		case ObjectAction:
			actions.add(ref.ID)
		case ObjectTrainEntry:
			labelProjectSet(entries, ref.Project).add(ref.ID)
		case ObjectSegment:
			labelProjectSet(segments, ref.Project).add(ref.ID)
		case ObjectPending:
			pendings.add(ids.PendingID(ref.ID))
		case ObjectProject:
			wantProjects = wantProjects || ref.ID != ""
		}
	}

	out := &Labels{}
	if len(runs) > 0 {
		got, err := l.src.Runs.RunSessions(ctx, tx, runs.sorted())
		if err != nil {
			return nil, labelError("run sessions", err)
		}
		out.runs = got
		for _, s := range got {
			sessions.add(s)
		}
	}
	if len(sessions) > 0 {
		got, err := l.src.Sessions.Labels(ctx, tx, sessions.sorted())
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
	if len(pendings) > 0 {
		got, err := l.src.Pendings.PendingQuestions(ctx, tx, pendings.sorted())
		if err != nil {
			return nil, labelError("pending questions", err)
		}
		out.pendings = make(map[ids.PendingID]PendingQuestion, len(got))
		for _, q := range got {
			out.pendings[q.ID] = q
			items.add(q.Item)
		}
	}
	if len(actions) > 0 {
		got, err := l.src.Actions.ActionOwners(ctx, tx, actions.sorted())
		if err != nil {
			return nil, labelError("action owners", err)
		}
		out.actions = labelOwners(got, actions, items)
	}
	if len(entries) > 0 || len(segments) > 0 {
		out.entries, out.segments = map[trainKey]ids.ItemID{}, map[trainKey]ids.ItemID{}
		for _, project := range slices.Sorted(maps.Keys(labelProjects(entries, segments))) {
			got, err := l.src.Train.TrainOwners(ctx, tx, project, entries[project].sorted(), segments[project].sorted())
			if err != nil {
				return nil, labelError("train owners", err)
			}
			labelTrainOwners(out.entries, project, got.Entries, entries[project], items)
			labelTrainOwners(out.segments, project, got.Segments, segments[project], items)
		}
	}
	if wantProjects {
		got, err := l.src.Projects.Projects(ctx, tx)
		if err != nil {
			return nil, labelError("projects", err)
		}
		out.projects = make(map[ids.ProjectID]string, len(got))
		for _, p := range got {
			out.projects[p.ID] = p.Name
		}
	}
	if len(items) > 0 {
		got, err := l.src.Items.Items(ctx, tx, items.sorted())
		if err != nil {
			return nil, labelError("items", err)
		}
		out.items = make(map[ids.ItemID]ItemLabel, len(got))
		for _, it := range got {
			out.items[it.ID] = it
		}
	}
	for id, s := range out.sessions {
		if s.Item == nil {
			continue
		}
		if it, ok := out.items[s.Item.ID]; ok {
			s.Item = &it
			out.sessions[id] = s
		}
	}
	return out, nil
}

// Labels holds what one Labeler.Resolve found. Its methods answer for the
// need given to Resolve; anything else counts as unknown. Each call returns
// new values, which the caller may change. Safe for concurrent use.
type Labels struct {
	items    map[ids.ItemID]ItemLabel
	sessions map[ids.SessionID]SessionLabel
	runs     map[ids.RunID]ids.SessionID
	pendings map[ids.PendingID]PendingQuestion
	actions  map[string]ids.ItemID
	entries  map[trainKey]ids.ItemID
	segments map[trainKey]ids.ItemID
	projects map[ids.ProjectID]string
}

// Item returns the label of item id, or nil when the ledger does not know it.
func (l *Labels) Item(id ids.ItemID) *ItemLabel {
	it, ok := l.items[id]
	if !ok {
		return nil
	}
	return labelItemCopy(it)
}

// Session returns the label of the session run belongs to, with its kind and
// owning item, or nil when agent knows neither the run nor its session.
func (l *Labels) Session(run ids.RunID) *SessionLabel {
	id, ok := l.runs[run]
	if !ok {
		return nil
	}
	return l.session(id)
}

// Object returns the label of ref. It keeps ref's kind, identifier and
// project and adds what the lower modules know: an item's title and label; a
// run's or session's session label and that session's item; the owning unit
// of an action, train entry or segment; a pending item's question, on one
// line and cut to 200 characters, as the title and its item; a project's name
// as the title. A sandbox gets an empty identifier. Architect-queue and
// conversation objects, kinds without a constant and objects no port knows
// keep only kind, identifier and project.
func (l *Labels) Object(ref ObjectRef) ObjectLabel {
	out := ObjectLabel{Kind: ref.Kind, ID: ref.ID, Project: ref.Project}
	var session *SessionLabel
	switch ref.Kind {
	case ObjectItem:
		if out.Item = l.Item(ids.ItemID(ref.ID)); out.Item != nil {
			out.Title = out.Item.Title
		}
	case ObjectRun:
		session = l.Session(ids.RunID(ref.ID))
	case ObjectSession:
		session = l.session(ids.SessionID(ref.ID))
	case ObjectAction:
		out.Item = l.owner(l.actions, ref.ID)
	case ObjectTrainEntry:
		out.Item = l.trainOwner(l.entries, ref)
	case ObjectSegment:
		out.Item = l.trainOwner(l.segments, ref)
	case ObjectPending:
		if q, ok := l.pendings[ids.PendingID(ref.ID)]; ok {
			out.Title = cutText(q.Question, labelPendingTitleChars)
			out.Item = l.Item(q.Item)
		}
	case ObjectProject:
		out.Title = l.projects[ids.ProjectID(ref.ID)]
	case ObjectSandbox:
		out.ID = ""
	}
	if session != nil {
		out.Session = session
		if session.Item != nil {
			out.Item = labelItemCopy(*session.Item)
		}
	}
	return out
}

// Wait returns w as a Wait: its object labelled as Object does and its times
// in UTC.
func (l *Labels) Wait(w WaitFact) Wait {
	out := Wait{Kind: w.Kind, Step: w.Step, Since: utcPtr(w.Since), Until: utcPtr(w.Until), Detail: w.Detail}
	if w.Object != nil {
		o := l.Object(*w.Object)
		out.Object = &o
	}
	return out
}

func (l *Labels) session(id ids.SessionID) *SessionLabel {
	s, ok := l.sessions[id]
	if !ok {
		return nil
	}
	if s.Item != nil {
		s.Item = labelItemCopy(*s.Item)
	}
	return &s
}

func (l *Labels) owner(owners map[string]ids.ItemID, id string) *ItemLabel {
	item, ok := owners[id]
	if !ok {
		return nil
	}
	return l.Item(item)
}

func (l *Labels) trainOwner(owners map[trainKey]ids.ItemID, ref ObjectRef) *ItemLabel {
	item, ok := owners[trainKey{ref.Project, ref.ID}]
	if !ok {
		return nil
	}
	return l.Item(item)
}

// trainKey names a train entry or segment, whose identifier is unique only
// within its project.
type trainKey struct {
	project ids.ProjectID
	id      string
}

// labelProjectSet returns the set of project in sets, adding it when missing;
// a reference without a project has no set and gets a throwaway one.
func labelProjectSet(sets map[ids.ProjectID]labelSet[string], project ids.ProjectID) labelSet[string] {
	if project == "" {
		return labelSet[string]{}
	}
	if sets[project] == nil {
		sets[project] = labelSet[string]{}
	}
	return sets[project]
}

// labelProjects returns the projects that either map names.
func labelProjects(a, b map[ids.ProjectID]labelSet[string]) map[ids.ProjectID]struct{} {
	out := map[ids.ProjectID]struct{}{}
	for _, m := range []map[ids.ProjectID]labelSet[string]{a, b} {
		for project := range m {
			out[project] = struct{}{}
		}
	}
	return out
}

// labelTrainOwners keeps the owner facts of project whose identifier was asked
// for, keyed with the project, and adds their units to items.
func labelTrainOwners(out map[trainKey]ids.ItemID, project ids.ProjectID, facts []OwnerFact, asked labelSet[string], items labelSet[ids.ItemID]) {
	for _, f := range facts {
		if _, ok := asked[f.ID]; ok {
			out[trainKey{project, f.ID}] = f.Item
			items.add(f.Item)
		}
	}
}

// labelSet is a set of identifiers that ignores the empty one.
type labelSet[K cmp.Ordered] map[K]struct{}

func (s labelSet[K]) add(k K) {
	var zero K
	if k != zero {
		s[k] = struct{}{}
	}
}

func (s labelSet[K]) sorted() []K { return slices.Sorted(maps.Keys(s)) }

// labelOwners keeps the owner facts whose identifier was asked for, keyed by
// it, and adds their units to items.
func labelOwners(facts []OwnerFact, asked labelSet[string], items labelSet[ids.ItemID]) map[string]ids.ItemID {
	out := map[string]ids.ItemID{}
	for _, f := range facts {
		if _, ok := asked[f.ID]; ok {
			out[f.ID] = f.Item
			items.add(f.Item)
		}
	}
	return out
}

func labelSessionKind(k SessionKind) SessionKind {
	switch k {
	case SessionArchitect, SessionEngineer, SessionReviewer, SessionTriager,
		SessionDispatcher, SessionAssistant, SessionOther:
		return k
	}
	return SessionOther
}

func labelItemCopy(it ItemLabel) *ItemLabel {
	if it.Issue != nil {
		issue := *it.Issue
		it.Issue = &issue
	}
	return &it
}

func labelError(port string, err error) error {
	return fmt.Errorf("dashboard: resolve labels: %s: %w", port, err)
}
