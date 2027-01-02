package querykinds_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/querykinds"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

// scriptedView is the view of projectA the fake gives.
func scriptedView() train.TrainView {
	entry := train.EntryView{
		ID: "e5", Unit: itemID(5), Approval: approvalID(5), Target: "main", State: train.EntryBuilding, StateSince: at(20),
		Urgent: true, Priority: train.PriorityHigh, Seq: 5, QueuePosition: 2, BuildLocation: "builds/5",
		Waiting: &train.Waiting{Kind: train.WaitingHead, Behind: itemID(2), Since: at(21)},
		Waits: []train.Wait{
			{On: train.WaitOnUnitAhead, Unit: itemID(2), Since: at(21)},
			{On: train.WaitOnAction, Action: "build/5/basic-check", ActionKind: train.ActionBasicCheck, Since: at(22)},
		},
		Held: true, HeldSince: at(23), BlockingSince: at(24), Segment: "s4", SubmittedAt: at(0),
		OpenReport: &train.ReportView{Number: 3},
	}
	segment := train.SegmentView{
		ID: "s2", Entry: "e2", Unit: itemID(2), Approval: approvalID(2), Target: "main", Position: 1, Base: commit('2'), Tip: commit('3'),
		Branch: "train/main/2", State: train.SegmentChecking, Urgent: true, Retries: 1, WaitingForAhead: true, CheckQueuePosition: 3,
		BuildStartedAt: at(8), Waits: []train.Wait{{On: train.WaitOnCheck, Since: at(10)}},
	}
	return train.TrainView{
		Project: projectA, Paused: true, PausedSince: at(50),
		Sandbox: &train.SandboxCondition{Cause: train.SandboxCredentialsMissing, Directory: "cache", Credentials: []string{"NPM_TOKEN"}},
		Branches: []train.BranchView{
			{
				Target: "main", Tip: commit('2'), Exists: true, Broken: true, FailedCommit: commit('6'), LastPassed: commit('2'),
				BrokenSince: at(20), NextBase: commit('3'), Train: []train.SegmentView{segment}, Entries: []train.EntryView{entry},
				Blockers:    []train.Blocker{{Unit: itemID(2), Place: train.BlockerOnTrain, Since: at(9), SegmentsBehind: 1, EntriesBehind: 2}},
				UrgentWaits: []train.UrgentWait{{Unit: itemID(5), WaitsFor: []ids.ItemID{itemID(7)}}},
				LastLanded:  &train.Landing{Unit: itemID(1), Approval: approvalID(1), Segment: "s1", At: at(5)},
			},
			{Target: "release", Tip: commit('9'), Exists: true},
		},
	}
}

func TestViewKind(t *testing.T) {
	f := newFixture(t)
	a, b := string(projectA), string(projectB)

	t.Run("list", func(t *testing.T) {
		k := querykinds.ViewKind(f.store, &traintest.Fake{})
		if err := querykind.Validate(k.Descriptor()); err != nil {
			t.Fatalf("Validate: %v", err)
		}
		if tables := k.Descriptor().Tables; len(tables) != 0 {
			t.Errorf("tables = %v, want none", tables)
		}
		page, err := list(f.ctx, k, "", "", 1)
		if err != nil {
			t.Fatalf("List: %v", err)
		}
		want := querykind.Summary{ID: a, Title: a, Status: "paused", Time: at(50)}
		if page.Total != 2 || page.Next == "" || len(page.Items) != 1 || page.Items[0] != want {
			t.Fatalf("List = %+v, want %+v first of 2 and a cursor", page, want)
		}
		page, err = list(f.ctx, k, `{"paused": false}`, "", 10)
		if err != nil || !slices.Equal(itemsOf(page), []string{b}) {
			t.Fatalf("List paused=false = %v, %v, want %s", itemsOf(page), err, b)
		}
		foreign := querykinds.EncodeCursor("train.project", store.Position{Project: projectA})
		if _, err := list(f.ctx, k, "", foreign, 10); !errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("List with the project kind's cursor: want ErrInvalidFilter, got %v", err)
		}
	})

	t.Run("get passes the transaction and the project", func(t *testing.T) {
		var seenTx []*gorm.DB
		fake := &traintest.Fake{TrainViewFunc: func(_ context.Context, tx *gorm.DB, p ids.ProjectID) (train.TrainView, error) {
			seenTx = append(seenTx, tx)
			return scriptedView(), nil
		}}
		k := querykinds.ViewKind(f.store, fake)
		var callerTx *gorm.DB
		var rec querykind.Record
		err := f.store.ReadOnly(f.ctx, func(tx *gorm.DB) error {
			callerTx = tx
			var err error
			rec, err = k.Get(f.ctx, tx, a)
			return err
		})
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		if len(seenTx) != 1 || seenTx[0] != callerTx {
			t.Errorf("TrainView got tx %v, want the caller's %p", seenTx, callerTx)
		}
		if calls := fake.Calls(); len(calls) != 1 || calls[0].Method != "TrainView" || calls[0].Args[0] != projectA {
			t.Errorf("calls = %+v, want one TrainView of %s", calls, a)
		}
		wantDeclaredKeys(t, k, rec)
		m := decoded(t, rec)
		wantValue(t, m, a, "project")
		wantValue(t, m, true, "paused")
		wantValue(t, m, timeText(at(50)), "paused_since")
		wantValue(t, m, "NPM_TOKEN", "sandbox", "credentials", 0)
		wantValue(t, m, 2, "branches_total")
		wantValue(t, m, "main", "branches", 0, "target")
		wantValue(t, m, true, "branches", 0, "broken")
		wantValue(t, m, commit('6'), "branches", 0, "failed_commit")
		wantValue(t, m, commit('3'), "branches", 0, "next_base")
		wantValue(t, m, itemID(1), "branches", 0, "last_landed", "unit")
		wantValue(t, m, nil, "branches", 1, "last_landed")
		wantValue(t, m, 1, "train_total")
		wantValue(t, m, "s2", "train", 0, "id")
		wantValue(t, m, "main", "train", 0, "target")
		wantValue(t, m, 3, "train", 0, "check_queue_position")
		wantValue(t, m, "check", "train", 0, "waits", 0, "on")
		wantValue(t, m, 1, "entries_total")
		wantValue(t, m, "e5", "entries", 0, "id")
		wantValue(t, m, "main", "entries", 0, "target")
		wantValue(t, m, 2, "entries", 0, "queue_position")
		wantValue(t, m, "head", "entries", 0, "waiting", "kind")
		wantValue(t, m, itemID(2), "entries", 0, "waiting", "behind")
		wantValue(t, m, 2, "entries", 0, "waits_total")
		wantValue(t, m, "build/5/basic-check", "entries", 0, "waits", 1, "action")
		wantValue(t, m, "basic-check", "entries", 0, "waits", 1, "action_kind")
		wantValue(t, m, 3, "entries", 0, "open_report")
		wantValue(t, m, 1, "blockers_total")
		wantValue(t, m, "on-train", "blockers", 0, "place")
		wantValue(t, m, "main", "blockers", 0, "target")
		wantValue(t, m, 1, "urgent_waits_total")
		wantValue(t, m, itemID(7), "urgent_waits", 0, "waits_for", 0)

		// A nil tx runs the read in one transaction of the store.
		seenTx = nil
		if _, err := k.Get(f.ctx, nil, a); err != nil {
			t.Fatalf("Get with a nil tx: %v", err)
		}
		if len(seenTx) != 1 || seenTx[0] == nil {
			t.Errorf("TrainView got tx %v, want a transaction of the store", seenTx)
		}
	})

	t.Run("lists are cut with totals", func(t *testing.T) {
		view := scriptedView()
		for i := range 300 {
			e := view.Branches[0].Entries[0]
			e.Seq = int64(i + 10)
			e.ID = train.EntryID(fmt.Sprintf("e%d", e.Seq))
			view.Branches[0].Entries = append(view.Branches[0].Entries, e)
		}
		k := querykinds.ViewKind(f.store, &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
			return view, nil
		}})
		rec, err := k.Get(f.ctx, nil, a)
		if err != nil {
			t.Fatalf("Get: %v", err)
		}
		m := decoded(t, rec)
		wantValue(t, m, 301, "entries_total")
		kept := m["entries"].([]any)
		if len(kept) == 0 || len(kept) >= 301 {
			t.Fatalf("%d entries kept, want some but not all", len(kept))
		}
		wantValue(t, m, "e5", "entries", 0, "id")
		if b, _ := json.Marshal(rec); len(b) > 32<<10 {
			t.Errorf("record takes %d bytes, want at most 32 KiB", len(b))
		}
	})

	t.Run("not found and failures", func(t *testing.T) {
		fake := &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
			return train.TrainView{}, nil
		}}
		k := querykinds.ViewKind(f.store, fake)
		for _, c := range []struct {
			ctx context.Context
			id  string
		}{
			{f.ctx, "00000000-0000-4000-8000-0000000000ff"}, {f.ctx, "junk"}, {f.ctx, string(projectC)}, {f.other, a},
		} {
			if _, err := k.Get(c.ctx, nil, c.id); !errors.Is(err, querykind.ErrNotFound) {
				t.Errorf("Get(%q): want ErrNotFound, got %v", c.id, err)
			}
		}
		if calls := fake.Calls(); len(calls) != 0 {
			t.Errorf("the reader was called for projects that do not exist: %+v", calls)
		}

		boom := errors.New("reader failed")
		k = querykinds.ViewKind(f.store, &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
			return train.TrainView{}, boom
		}})
		_, err := k.Get(f.ctx, nil, a)
		if !errors.Is(err, boom) || errors.Is(err, querykind.ErrNotFound) || errors.Is(err, querykind.ErrInvalidFilter) {
			t.Errorf("Get with a failing reader = %v, want a module failure wrapping the reader's error", err)
		}
	})
}

// TestViewBranchCounts checks that each branch of a view carries the whole
// numbers of its lists whatever the cut of the five lists, and that the
// descriptions say how the cut is made.
func TestViewBranchCounts(t *testing.T) {
	f := newFixture(t)
	view := scriptedView()
	for i := range 300 {
		e := view.Branches[0].Entries[0]
		e.Seq = int64(i + 10)
		e.ID = train.EntryID(fmt.Sprintf("e%d", e.Seq))
		view.Branches[0].Entries = append(view.Branches[0].Entries, e)
	}
	release := &view.Branches[1]
	release.Train = view.Branches[0].Train
	release.Entries = view.Branches[0].Entries[:2]
	release.Blockers = append(view.Branches[0].Blockers, view.Branches[0].Blockers...)
	release.UrgentWaits = view.Branches[0].UrgentWaits
	k := querykinds.ViewKind(f.store, &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
		return view, nil
	}})
	rec, err := k.Get(f.ctx, nil, string(projectA))
	if err != nil {
		t.Fatalf("Get: %v", err)
	}
	m := decoded(t, rec)
	if kept := m["entries"].([]any); len(kept) >= 301 {
		t.Fatalf("%d entries kept, want the list cut", len(kept))
	}
	for i, want := range []struct{ train, entries, blockers, urgent int }{{1, 301, 1, 1}, {1, 2, 2, 1}} {
		wantValue(t, m, want.train, "branches", i, "train_count")
		wantValue(t, m, want.entries, "branches", i, "entries_count")
		wantValue(t, m, want.blockers, "branches", i, "blockers_count")
		wantValue(t, m, want.urgent, "branches", i, "urgent_waits_count")
	}
	wantValue(t, m, 303, "entries_total")
	wantValue(t, m, 3, "blockers_total")

	for _, field := range k.Descriptor().Fields {
		switch field.Name {
		case "train", "entries", "blockers", "urgent_waits":
			if !strings.Contains(field.Description, "whole list in target-branch order") {
				t.Errorf("description of %s = %q, want the cut of the whole list in target-branch order", field.Name, field.Description)
			}
		case "branches":
			for _, name := range []string{"train_count", "entries_count", "blockers_count", "urgent_waits_count"} {
				if !strings.Contains(field.Description, name) {
					t.Errorf("description of branches = %q, want it to name %s", field.Description, name)
				}
			}
		}
	}
}
