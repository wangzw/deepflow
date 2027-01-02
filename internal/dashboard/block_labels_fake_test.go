package dashboard

import (
	"context"
	"slices"
	"sync"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var (
	_ ItemLookup    = (*fakeLabelItems)(nil)
	_ PendingLookup = (*fakeLabelPendings)(nil)
	_ SessionLabels = (*fakeLabelSessions)(nil)
	_ RunSessions   = (*fakeLabelRuns)(nil)
	_ ActionOwners  = (*fakeLabelActions)(nil)
	_ TrainOwners   = (*fakeLabelTrain)(nil)
	_ ProjectsPort  = (*fakeLabelProjects)(nil)
)

// fakeLabelCall is one call a label fake received: the tx it was given and
// each identifier argument as given.
type fakeLabelCall struct {
	Tx   *gorm.DB
	Args [][]string
}

// fakeLabelLog records the calls of one label fake. While fail is set every
// call is recorded and returns it.
type fakeLabelLog struct {
	mu   sync.Mutex
	log  []fakeLabelCall
	fail error
}

// begin refuses a call without a tenant, records the call and returns the
// scripted failure; the caller holds mu.
func (f *fakeLabelLog) begin(ctx context.Context, tx *gorm.DB, args ...[]string) error {
	if err := requireTenant(ctx); err != nil {
		return err
	}
	f.log = append(f.log, fakeLabelCall{Tx: tx, Args: args})
	return f.fail
}

func (f *fakeLabelLog) calls() []fakeLabelCall {
	f.mu.Lock()
	defer f.mu.Unlock()
	return slices.Clone(f.log)
}

func fakeLabelStrings[T ~string](xs []T) []string {
	out := make([]string, len(xs))
	for i, x := range xs {
		out[i] = string(x)
	}
	return out
}

func fakeLabelAsked[T comparable](xs []T) map[T]bool {
	out := make(map[T]bool, len(xs))
	for _, x := range xs {
		out[x] = true
	}
	return out
}

// fakeLabelItems is an ItemLookup returning, in its own order, the labels in
// items that were asked for.
type fakeLabelItems struct {
	fakeLabelLog
	items []ItemLabel
}

func (f *fakeLabelItems) Items(ctx context.Context, tx *gorm.DB, items []ids.ItemID) ([]ItemLabel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, fakeLabelStrings(items)); err != nil {
		return nil, err
	}
	asked := fakeLabelAsked(items)
	out := []ItemLabel{}
	for _, it := range f.items {
		if asked[it.ID] {
			out = append(out, it)
		}
	}
	return out, nil
}

// fakeLabelPendings is a PendingLookup returning, in its own order, the
// questions that were asked for.
type fakeLabelPendings struct {
	fakeLabelLog
	questions []PendingQuestion
}

func (f *fakeLabelPendings) PendingQuestions(ctx context.Context, tx *gorm.DB, pendings []ids.PendingID) ([]PendingQuestion, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, fakeLabelStrings(pendings)); err != nil {
		return nil, err
	}
	asked := fakeLabelAsked(pendings)
	out := []PendingQuestion{}
	for _, q := range f.questions {
		if asked[q.ID] {
			out = append(out, q)
		}
	}
	return out, nil
}

// fakeLabelSessions is a SessionLabels returning the labels that were asked
// for, exactly as scripted.
type fakeLabelSessions struct {
	fakeLabelLog
	labels map[ids.SessionID]SessionLabel
}

func (f *fakeLabelSessions) Labels(ctx context.Context, tx *gorm.DB, sessions []ids.SessionID) (map[ids.SessionID]SessionLabel, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, fakeLabelStrings(sessions)); err != nil {
		return nil, err
	}
	out := map[ids.SessionID]SessionLabel{}
	for _, id := range sessions {
		if s, ok := f.labels[id]; ok {
			out[id] = s
		}
	}
	return out, nil
}

// fakeLabelRuns is a RunSessions returning the sessions of the runs that were
// asked for.
type fakeLabelRuns struct {
	fakeLabelLog
	sessions map[ids.RunID]ids.SessionID
}

func (f *fakeLabelRuns) RunSessions(ctx context.Context, tx *gorm.DB, runs []ids.RunID) (map[ids.RunID]ids.SessionID, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, fakeLabelStrings(runs)); err != nil {
		return nil, err
	}
	out := map[ids.RunID]ids.SessionID{}
	for _, id := range runs {
		if s, ok := f.sessions[id]; ok {
			out[id] = s
		}
	}
	return out, nil
}

// fakeLabelActions is an ActionOwners returning, in its own order, the owners
// of the actions that were asked for.
type fakeLabelActions struct {
	fakeLabelLog
	owners []OwnerFact
}

func (f *fakeLabelActions) ActionOwners(ctx context.Context, tx *gorm.DB, keys []string) ([]OwnerFact, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, slices.Clone(keys)); err != nil {
		return nil, err
	}
	return fakeLabelOwners(f.owners, keys), nil
}

// fakeLabelTrain is a TrainOwners returning, in its own order, the owners of
// the entries and then of the segments that were asked for. When byProject
// holds the asked project, its owners answer instead of entries and segments.
type fakeLabelTrain struct {
	fakeLabelLog
	entries   []OwnerFact
	segments  []OwnerFact
	byProject map[ids.ProjectID]TrainOwnerFacts
	projects  []ids.ProjectID
}

func (f *fakeLabelTrain) TrainOwners(ctx context.Context, tx *gorm.DB, project ids.ProjectID, entries, segments []string) (TrainOwnerFacts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx, slices.Clone(entries), slices.Clone(segments)); err != nil {
		return TrainOwnerFacts{}, err
	}
	f.projects = append(f.projects, project)
	have, ok := f.byProject[project]
	if !ok {
		have = TrainOwnerFacts{Entries: f.entries, Segments: f.segments}
	}
	return TrainOwnerFacts{
		Entries:  fakeLabelOwners(have.Entries, entries),
		Segments: fakeLabelOwners(have.Segments, segments),
	}, nil
}

func fakeLabelOwners(owners []OwnerFact, asked []string) []OwnerFact {
	want := fakeLabelAsked(asked)
	out := []OwnerFact{}
	for _, o := range owners {
		if want[o.ID] {
			out = append(out, o)
		}
	}
	return out
}

// fakeLabelProjects is a ProjectsPort returning projects in its own order.
type fakeLabelProjects struct {
	fakeLabelLog
	projects []Project
}

func (f *fakeLabelProjects) Projects(ctx context.Context, tx *gorm.DB) ([]Project, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx); err != nil {
		return nil, err
	}
	return append([]Project{}, f.projects...), nil
}

// fakeLabelPorts holds one fake per port of labelSources. Tests script the
// facts by setting the fakes' fields before the first call.
type fakeLabelPorts struct {
	items    *fakeLabelItems
	pendings *fakeLabelPendings
	sessions *fakeLabelSessions
	runs     *fakeLabelRuns
	actions  *fakeLabelActions
	train    *fakeLabelTrain
	projects *fakeLabelProjects
}

func newFakeLabelPorts() *fakeLabelPorts {
	return &fakeLabelPorts{
		items:    &fakeLabelItems{},
		pendings: &fakeLabelPendings{},
		sessions: &fakeLabelSessions{labels: map[ids.SessionID]SessionLabel{}},
		runs:     &fakeLabelRuns{sessions: map[ids.RunID]ids.SessionID{}},
		actions:  &fakeLabelActions{},
		train:    &fakeLabelTrain{},
		projects: &fakeLabelProjects{},
	}
}

func (p *fakeLabelPorts) sources() labelSources {
	return labelSources{
		Items: p.items, Pendings: p.pendings, Sessions: p.sessions, Runs: p.runs,
		Actions: p.actions, Train: p.train, Projects: p.projects,
	}
}

func (p *fakeLabelPorts) labeler(t *testing.T) *Labeler {
	t.Helper()
	l, err := newLabeler(p.sources())
	if err != nil {
		t.Fatalf("newLabeler: %v", err)
	}
	return l
}

// reverse reverses every list of facts the fakes return.
func (p *fakeLabelPorts) reverse() {
	slices.Reverse(p.items.items)
	slices.Reverse(p.pendings.questions)
	slices.Reverse(p.actions.owners)
	slices.Reverse(p.train.entries)
	slices.Reverse(p.train.segments)
	slices.Reverse(p.projects.projects)
}

// calls returns the calls each fake received, by port name.
func (p *fakeLabelPorts) calls() map[string][]fakeLabelCall {
	return map[string][]fakeLabelCall{
		"Items":    p.items.calls(),
		"Pendings": p.pendings.calls(),
		"Sessions": p.sessions.calls(),
		"Runs":     p.runs.calls(),
		"Actions":  p.actions.calls(),
		"Train":    p.train.calls(),
		"Projects": p.projects.calls(),
	}
}

// txs returns the tx of every call the fakes received.
func (p *fakeLabelPorts) txs() []*gorm.DB {
	var out []*gorm.DB
	for _, calls := range p.calls() {
		for _, c := range calls {
			out = append(out, c.Tx)
		}
	}
	return out
}
