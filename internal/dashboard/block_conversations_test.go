package dashboard

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// listRecorder is a Conversations over a fakeConversations that records the
// tx and project of every List, can hand the list over in reverse order, and
// adds summaries the fake would never return.
type listRecorder struct {
	*fakeConversations

	mu       sync.Mutex
	txs      []*gorm.DB
	projects []ids.ProjectID
	extra    []ConversationSummary
	reverse  bool
}

func (l *listRecorder) List(ctx context.Context, tx *gorm.DB, project ids.ProjectID) ([]ConversationSummary, error) {
	got, err := l.fakeConversations.List(ctx, tx, project)
	if err != nil {
		return nil, err
	}
	l.mu.Lock()
	defer l.mu.Unlock()
	l.txs = append(l.txs, tx)
	l.projects = append(l.projects, project)
	got = append(got, l.extra...)
	if l.reverse {
		slices.Reverse(got)
	}
	return got, nil
}

func (l *listRecorder) seen() []*gorm.DB {
	l.mu.Lock()
	defer l.mu.Unlock()
	return slices.Clone(l.txs)
}

// scriptConversation creates a conversation and sets its last activity.
func scriptConversation(t *testing.T, ctx context.Context, f *fakeConversations, key string, project ids.ProjectID, active time.Time) ids.ConversationID {
	t.Helper()
	id := mustCreate(t, ctx, f, key, project)
	f.must(id).activeAt = active
	return id
}

func TestConversationsReaderFollowsList(t *testing.T) {
	db := sqlitetest.Open(t).DB()
	ctx := inTenant(t)
	f := newFakeConversations()
	zone := time.FixedZone("cst", 8*3600)
	base := time.Date(2026, 5, 1, 12, 0, 0, 0, zone)

	older := scriptConversation(t, ctx, f, "k-older", "p1", base)
	newer := scriptConversation(t, ctx, f, "k-newer", "", base.Add(time.Hour))
	tieB := scriptConversation(t, ctx, f, "k-tie-b", "p1", base.Add(30*time.Minute))
	tieA := scriptConversation(t, ctx, f, "k-tie-a", "p1", base.Add(30*time.Minute))
	other := scriptConversation(t, ctx, f, "k-other", "p2", base.Add(2*time.Hour))
	dying := scriptConversation(t, ctx, f, "k-dying", "p1", base.Add(-time.Hour))
	f.setState(dying, StateDiscarding, "", false)
	stopped := scriptConversation(t, ctx, f, "k-stopped", "p1", base.Add(-2*time.Hour))
	f.setState(stopped, StateStopped, StopLimit, false)

	rec := &listRecorder{fakeConversations: f, extra: []ConversationSummary{
		{ID: "c-discarded", Project: "p1", State: StateDiscarded, CreatedAt: base, ActiveAt: base.Add(10 * time.Hour)},
	}}
	r, err := newConversationsReader(db, rec)
	if err != nil {
		t.Fatalf("newConversationsReader: %v", err)
	}

	read := func(project ids.ProjectID) []ConversationSummary {
		t.Helper()
		v, rerr := r.Read(ctx, nil, ReadRequest{Project: project})
		if rerr != nil {
			t.Fatalf("Read(%q): %v", project, rerr)
		}
		return v.(ConversationsBlock).Conversations
	}
	idsOf := func(cs []ConversationSummary) []ids.ConversationID {
		out := []ids.ConversationID{}
		for _, c := range cs {
			out = append(out, c.ID)
		}
		return out
	}

	tie := []ids.ConversationID{tieA, tieB}
	slices.Sort(tie)
	wantP1 := append([]ids.ConversationID{newer}, tie...)
	wantP1 = append(wantP1, older, dying, stopped)
	got := read("p1")
	if !slices.Equal(idsOf(got), wantP1) {
		t.Errorf("Read(p1) = %v, want %v (no discarded, a discarding one kept)", idsOf(got), wantP1)
	}
	for _, c := range got {
		switch c.ID {
		case dying:
			if c.State != StateDiscarding {
				t.Errorf("discarding conversation has state %q", c.State)
			}
		case stopped:
			if c.Stop == nil || *c.Stop != StopLimit {
				t.Errorf("stopped conversation has stop %v, want %q", c.Stop, StopLimit)
			}
		}
		if c.ActiveAt.Location() != time.UTC || c.CreatedAt.Location() != time.UTC {
			t.Errorf("conversation %s times are not UTC", c.ID)
		}
	}

	if all := read(""); len(all) != 7 || all[0].ID != other {
		t.Errorf("Read with no project = %v, want the seven live conversations, %s first", idsOf(all), other)
	}
	if !slices.Equal(rec.projects, []ids.ProjectID{"p1", ""}) {
		t.Errorf("List got projects %q, want p1 and the empty project", rec.projects)
	}

	for _, c := range f.calls() {
		if c.Method != "List" && c.Method != "Create" {
			t.Errorf("the reader called %s, want only List", c.Method)
		}
	}

	boom := errors.New("boom")
	f.failNext("List", boom)
	if _, rerr := r.Read(ctx, nil, ReadRequest{}); !errors.Is(rerr, boom) || !strings.Contains(rerr.Error(), string(BlockConversations)) {
		t.Errorf("failed List: error %v, want one wrapping boom and naming the block", rerr)
	}

	empty, err := newConversationsReader(db, &listRecorder{fakeConversations: newFakeConversations()})
	if err != nil {
		t.Fatalf("newConversationsReader: %v", err)
	}
	v, err := empty.Read(ctx, nil, ReadRequest{})
	if err != nil {
		t.Fatalf("Read of no conversations: %v", err)
	}
	if got := v.(ConversationsBlock).Conversations; got == nil || len(got) != 0 {
		t.Errorf("no conversations gives %#v, want an empty list", got)
	}

	checkReaderContract(t, BlockConversations, ReadRequest{Project: "p1"},
		func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB) {
			stop := StopByUser
			rec := &listRecorder{fakeConversations: newFakeConversations(), reverse: reversed, extra: []ConversationSummary{
				{ID: "c-a", Project: "p1", State: StateIdle, CreatedAt: base, ActiveAt: base},
				{ID: "c-b", Project: "", State: StateReplying, Starting: true, CreatedAt: base, ActiveAt: base.Add(time.Hour)},
				{ID: "c-c", Project: "p1", State: StateIdle, CreatedAt: base, ActiveAt: base},
				{ID: "c-d", Project: "p1", State: StateStopped, Stop: &stop, CreatedAt: base, ActiveAt: base.Add(time.Minute)},
			}}
			r, err := newConversationsReader(db, rec)
			if err != nil {
				t.Fatalf("newConversationsReader: %v", err)
			}
			return r, rec.seen
		})
}

func TestProjectsAndConversationsReadersRequireParts(t *testing.T) {
	db := sqlitetest.Open(t).DB()
	cases := []struct {
		name  string
		build func() (BlockReader, error)
		want  string
	}{
		{
			"projects without either", func() (BlockReader, error) { return newProjectsReader(nil, nil) },
			"dashboard: projects reader: nil db; nil projects",
		},
		{
			"projects without db", func() (BlockReader, error) { return newProjectsReader(nil, &fakeLabelProjects{}) },
			"dashboard: projects reader: nil db",
		},
		{
			"projects without port", func() (BlockReader, error) { return newProjectsReader(db, nil) },
			"dashboard: projects reader: nil projects",
		},
		{
			"conversations without either", func() (BlockReader, error) { return newConversationsReader(nil, nil) },
			"dashboard: conversations reader: nil db; nil conversations",
		},
		{
			"conversations without port", func() (BlockReader, error) { return newConversationsReader(db, nil) },
			"dashboard: conversations reader: nil conversations",
		},
		{
			"conversations without db", func() (BlockReader, error) { return newConversationsReader(nil, newFakeConversations()) },
			"dashboard: conversations reader: nil db",
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			r, err := c.build()
			if r != nil || err == nil || err.Error() != c.want {
				t.Errorf("got %v, %v; want no reader and error %q", r, err, c.want)
			}
		})
	}
	if _, err := newProjectsReader(db, &fakeLabelProjects{}); err != nil {
		t.Errorf("newProjectsReader with every part: %v", err)
	}
	if _, err := newConversationsReader(db, newFakeConversations()); err != nil {
		t.Errorf("newConversationsReader with every part: %v", err)
	}
}
