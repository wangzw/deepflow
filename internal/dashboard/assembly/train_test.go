package assembly

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/dashboard"
	"github.com/wangzw/deepflow/internal/external"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/traintest"
)

func trainTime(n int) time.Time { return time.Date(2026, 4, 1, 0, n, 0, 0, time.UTC) }

func TestTrainViews(t *testing.T) {
	p1, p2 := ids.ProjectID("pr-1"), ids.ProjectID("pr-2")
	views := map[ids.ProjectID]train.TrainView{
		p1: {
			Paused: true, PausedSince: trainTime(1),
			Sandbox: &train.SandboxCondition{Directory: "/host/secret/dir", Credentials: []string{"token-name"}},
			Branches: []train.BranchView{{
				Target: "main", Broken: true, BrokenSince: trainTime(2),
				LastLanded: &train.Landing{Unit: "u-9", At: trainTime(3)},
				Train: []train.SegmentView{{
					ID: "5", Unit: "u-1", State: train.SegmentChecking, Urgent: true,
					CheckRequest: &train.CheckRequestRef{Ref: "#12", Link: "https://example.test/12"},
					States: []train.StateTime{
						{State: train.SegmentAwaitingCheck, At: trainTime(4)},
						{State: train.SegmentChecking, At: trainTime(5)},
					},
				}},
				Entries: []train.EntryView{
					{ID: "1", Unit: "u-1", State: train.EntryOnTrain, StateSince: trainTime(4)},
					{
						ID: "2", Unit: "u-2", State: train.EntryQueued, StateSince: trainTime(6), Urgent: true,
						Waiting: &train.Waiting{Kind: train.WaitingHead, Behind: "u-1", Since: trainTime(7)},
					},
					{ID: "3", Unit: "u-3", State: train.EntryBuilding, StateSince: trainTime(8)},
				},
				Blockers: []train.Blocker{{Unit: "u-1", Since: trainTime(9), SegmentsBehind: 2, EntriesBehind: 3}},
			}},
		},
		p2: {Branches: []train.BranchView{{Target: "dev"}}},
	}
	low := &traintest.Fake{TrainViewFunc: func(_ context.Context, _ *gorm.DB, p ids.ProjectID) (train.TrainView, error) {
		v := views[p]
		v.Project = p
		return v, nil
	}}
	port := newTrainTrain(low, &listingProjects{list: []external.Project{{ID: p1}, {ID: p2}}})

	wantP1 := dashboard.TrainProjectFact{
		Project: p1, Paused: true, PausedSince: &[]time.Time{trainTime(1)}[0],
		Branches: []dashboard.TrainBranchFact{{
			Target: "main", Broken: true, BrokenSince: &[]time.Time{trainTime(2)}[0],
			LastLanded: &dashboard.TrainLandingFact{Unit: "u-9", At: trainTime(3)},
			Segments: []dashboard.TrainItemFact{{
				Unit: "u-1", State: dashboard.TrainChecking, Since: trainTime(5), Urgent: true,
				CheckRequest: &dashboard.Ref{Text: "#12", URL: "https://example.test/12"},
			}},
			Queue: []dashboard.TrainItemFact{
				{
					Unit: "u-2", State: dashboard.TrainQueued, Since: trainTime(6), Urgent: true, Behind: "u-1",
					Waiting: &dashboard.WorkWaitFact{
						Kind: dashboard.WaitItem, Since: &[]time.Time{trainTime(7)}[0],
						Object: &dashboard.WorkObjectRef{ObjectRef: dashboard.ObjectRef{Kind: dashboard.ObjectItem, ID: "u-1", Project: p1}},
					},
				},
				{Unit: "u-3", State: dashboard.TrainBuilding, Since: trainTime(8)},
			},
			Blockers: []dashboard.TrainBlockerFact{{Unit: "u-1", Since: trainTime(9), Segments: 2, Entries: 3}},
		}},
	}
	wantP2 := dashboard.TrainProjectFact{
		Project: p2,
		Branches: []dashboard.TrainBranchFact{{
			Target: "dev", Segments: []dashboard.TrainItemFact{}, Queue: []dashboard.TrainItemFact{}, Blockers: []dashboard.TrainBlockerFact{},
		}},
	}
	tx := &gorm.DB{}
	got, err := port.Views(context.Background(), tx, "")
	if err != nil {
		t.Fatalf("Views: %v", err)
	}
	if len(got) != 2 || !reflect.DeepEqual(got[0], wantP1) || !reflect.DeepEqual(got[1], wantP2) {
		t.Fatalf("Views(all) = %+v\nwant %+v and %+v", got, wantP1, wantP2)
	}
	if got[1].Branches[0].LastLanded != nil || got[1].Branches[0].BrokenSince != nil {
		t.Errorf("a branch without a landing or a breakage has LastLanded %v and BrokenSince %v, want nil", got[1].Branches[0].LastLanded, got[1].Branches[0].BrokenSince)
	}
	if got[0].Paused && got[1].PausedSince != nil {
		t.Errorf("PausedSince of an unpaused project = %v, want nil", got[1].PausedSince)
	}

	one, err := port.Views(context.Background(), tx, p2)
	if err != nil || len(one) != 1 || !reflect.DeepEqual(one[0], wantP2) {
		t.Fatalf("Views(pr-2) = %+v, %v; want only %+v", one, err, wantP2)
	}
	if calls := low.Calls(); len(calls) != 3 {
		t.Errorf("train calls = %+v, want one TrainView per project asked", calls)
	}
}

func TestTrainViewsHideFailures(t *testing.T) {
	cause := errors.New("driver: secret path /data/x")
	low := &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
		return train.TrainView{}, cause
	}}
	_, err := newTrainTrain(low, &listingProjects{}).Views(context.Background(), nil, "pr-1")
	if !errors.Is(err, cause) || strings.Contains(err.Error(), "secret") || err.Error() != "dashboard: train: read train" {
		t.Errorf("view failure = %v, want a fixed text that unwraps to the cause", err)
	}
	_, err = newTrainTrain(low, &listingProjects{err: cause}).Views(context.Background(), nil, "")
	if !errors.Is(err, cause) || strings.Contains(err.Error(), "secret") {
		t.Errorf("project listing failure = %v", err)
	}

	bad := &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
		return train.TrainView{Branches: []train.BranchView{{Target: "main", Train: []train.SegmentView{{State: train.SegmentVoided}}}}}, nil
	}}
	_, err = newTrainTrain(bad, &listingProjects{}).Views(context.Background(), nil, "pr-1")
	if !errors.Is(err, errUnknownValue) || err.Error() != "dashboard: train: map segment state" {
		t.Errorf("unmapped segment state = %v", err)
	}
	bad = &traintest.Fake{TrainViewFunc: func(context.Context, *gorm.DB, ids.ProjectID) (train.TrainView, error) {
		return train.TrainView{Branches: []train.BranchView{{Target: "main", Entries: []train.EntryView{{State: train.EntryLanded}}}}}, nil
	}}
	_, err = newTrainTrain(bad, &listingProjects{}).Views(context.Background(), nil, "pr-1")
	if !errors.Is(err, errUnknownValue) || err.Error() != "dashboard: train: map entry state" {
		t.Errorf("unmapped entry state = %v", err)
	}
}

func TestTrainEnumsMapped(t *testing.T) {
	segments := map[train.SegmentState]dashboard.TrainItemState{
		train.SegmentAwaitingCheck: dashboard.TrainAwaitingCheck,
		train.SegmentChecking:      dashboard.TrainChecking,
		train.SegmentPassed:        dashboard.TrainPassed,
		train.SegmentFailed:        dashboard.TrainFailed,
	}
	for in, want := range segments {
		b, err := trainBranch("pr-1", train.BranchView{Train: []train.SegmentView{{State: in, Unit: "u"}}})
		if err != nil || len(b.Segments) != 1 || b.Segments[0].State != want {
			t.Errorf("segment state %q = %+v, %v; want %q", in, b.Segments, err, want)
		}
	}
	entries := map[train.EntryState]dashboard.TrainItemState{
		train.EntryQueued:         dashboard.TrainQueued,
		train.EntryBuilding:       dashboard.TrainBuilding,
		train.EntryAwaitingAnswer: dashboard.TrainAwaitingAnswer,
	}
	for in, want := range entries {
		b, err := trainBranch("pr-1", train.BranchView{Entries: []train.EntryView{{State: in, Unit: "u"}}})
		if err != nil || len(b.Queue) != 1 || b.Queue[0].State != want {
			t.Errorf("entry state %q = %+v, %v; want %q", in, b.Queue, err, want)
		}
	}
	b, err := trainBranch("pr-1", train.BranchView{Entries: []train.EntryView{{State: train.EntryOnTrain, Unit: "u"}}})
	if err != nil || len(b.Queue) != 0 {
		t.Errorf("an entry on the train is a segment, not a queue entry: %+v, %v", b.Queue, err)
	}

	type wantWait struct {
		kind   dashboard.WaitKind
		detail string
		object string
		step   string
	}
	e := func(kind train.WaitingKind) train.EntryView {
		return train.EntryView{
			State: train.EntryQueued, Unit: "u",
			Waiting:           &train.Waiting{Kind: kind, Behind: "u-ahead", Since: trainTime(1)},
			UnmetDependencies: []train.Dependency{{Unit: "u-dep", Until: train.StepLanded}},
			BaseWait:          &train.BaseWait{HeldUnits: []ids.ItemID{"u-held"}},
		}
	}
	waits := map[train.WaitingKind]wantWait{
		train.WaitingHead:          {kind: dashboard.WaitItem, object: "u-ahead"},
		train.WaitingTrainFull:     {kind: dashboard.WaitSegment},
		train.WaitingFailedSegment: {kind: dashboard.WaitSegment},
		train.WaitingTargetBroken:  {kind: dashboard.WaitTargetBroken},
		train.WaitingTargetMissing: {kind: dashboard.WaitOther, detail: "target branch missing"},
		train.WaitingHeld:          {kind: dashboard.WaitHold},
		train.WaitingPaused:        {kind: dashboard.WaitUserPause},
		train.WaitingDependency:    {kind: dashboard.WaitItem, object: "u-dep", step: "landed"},
		train.WaitingAnswer:        {kind: dashboard.WaitPending},
		train.WaitingBaseLanding:   {kind: dashboard.WaitItem, object: "u-held"},
		train.WaitingProjectSandbox: {
			kind: dashboard.WaitOther, detail: "project unavailable",
		},
		"new-kind": {kind: dashboard.WaitOther, detail: "wait kind unknown"},
	}
	for in, want := range waits {
		got := entryWait("pr-1", e(in))
		object := ""
		if got.Object != nil {
			object = got.Object.ID
		}
		if got.Kind != want.kind || got.Detail != want.detail || object != want.object || got.Step != want.step {
			t.Errorf("waiting %q = %+v (object %q), want %+v", in, got, object, want)
		}
		if got.Since == nil || !got.Since.Equal(trainTime(1)) {
			t.Errorf("waiting %q since = %v, want %v", in, got.Since, trainTime(1))
		}
	}
	if len(waits) != len(trainWaitingKinds)+3 {
		t.Errorf("the table maps %d kinds; the test covers %d, so one kind is untested", len(trainWaitingKinds), len(waits)-3)
	}
}

func TestTrainOwners(t *testing.T) {
	low := &traintest.Fake{
		EntriesByIDFunc: func(_ context.Context, _ *gorm.DB, p ids.ProjectID, list []train.EntryID) ([]train.EntryView, error) {
			var out []train.EntryView
			for _, id := range list {
				if _, err := strconv.Atoi(string(id)); err != nil {
					return nil, fmt.Errorf("%w: %q", train.ErrInvalidRequest, id)
				}
				if id == "7" {
					out = append(out, train.EntryView{ID: id, Unit: "u-entry"})
				}
			}
			return out, nil
		},
		SegmentsFunc: func(_ context.Context, _ *gorm.DB, p ids.ProjectID, list []train.SegmentID) ([]train.SegmentView, error) {
			var out []train.SegmentView
			for _, id := range list {
				if _, err := strconv.Atoi(string(id)); err != nil {
					return nil, fmt.Errorf("%w: %q", train.ErrInvalidRequest, id)
				}
				if id == "7" {
					out = append(out, train.SegmentView{ID: id, Unit: "u-segment"})
				}
			}
			return out, nil
		},
	}
	port := newTrainOwners(low)
	got, err := port.TrainOwners(context.Background(), nil, "pr-1", []string{"7", "8", "bad", "7", ""}, []string{"7", "x-1"})
	if err != nil {
		t.Fatalf("TrainOwners: %v", err)
	}
	want := dashboard.TrainOwnerFacts{
		Entries:  []dashboard.OwnerFact{{ID: "7", Item: "u-entry"}},
		Segments: []dashboard.OwnerFact{{ID: "7", Item: "u-segment"}},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("TrainOwners = %+v, want %+v: the same identifier names an entry and a segment apart", got, want)
	}
	for _, c := range low.Calls() {
		if c.Args[0] != ids.ProjectID("pr-1") {
			t.Errorf("call %s asked for project %v, want pr-1", c.Method, c.Args[0])
		}
	}

	empty, err := port.TrainOwners(context.Background(), nil, "pr-1", nil, nil)
	if err != nil || len(empty.Entries) != 0 || len(empty.Segments) != 0 {
		t.Errorf("nothing asked = %+v, %v", empty, err)
	}
}

func TestTrainOwnersBatches(t *testing.T) {
	var sizes []int
	low := &traintest.Fake{EntriesByIDFunc: func(_ context.Context, _ *gorm.DB, _ ids.ProjectID, list []train.EntryID) ([]train.EntryView, error) {
		sizes = append(sizes, len(list))
		out := make([]train.EntryView, 0, len(list))
		for _, id := range list {
			out = append(out, train.EntryView{ID: id, Unit: "u"})
		}
		return out, nil
	}}
	asked := make([]string, 0, 2500)
	for i := 1; i <= 2500; i++ {
		asked = append(asked, strconv.Itoa(i))
	}
	got, err := newTrainOwners(low).TrainOwners(context.Background(), nil, "pr-1", asked, nil)
	if err != nil || len(got.Entries) != 2500 {
		t.Fatalf("TrainOwners: %d entries, %v; want 2500", len(got.Entries), err)
	}
	if !reflect.DeepEqual(sizes, []int{1000, 1000, 500}) {
		t.Errorf("batch sizes = %v, want [1000 1000 500]", sizes)
	}
	if got.Segments == nil {
		t.Errorf("Segments is nil with none asked, want the empty list of a fact the labeler reads")
	}
}

func TestTrainOwnersHideFailures(t *testing.T) {
	cause := errors.New("driver: secret path /data/x")
	low := &traintest.Fake{
		EntriesByIDFunc: func(context.Context, *gorm.DB, ids.ProjectID, []train.EntryID) ([]train.EntryView, error) {
			return nil, cause
		},
		SegmentsFunc: func(context.Context, *gorm.DB, ids.ProjectID, []train.SegmentID) ([]train.SegmentView, error) {
			return nil, cause
		},
	}
	port := newTrainOwners(low)
	_, err := port.TrainOwners(context.Background(), nil, "pr-1", []string{"1"}, nil)
	if !errors.Is(err, cause) || err.Error() != "dashboard: train: read entries" {
		t.Errorf("entries failure = %v", err)
	}
	_, err = port.TrainOwners(context.Background(), nil, "pr-1", nil, []string{"1"})
	if !errors.Is(err, cause) || err.Error() != "dashboard: train: read segments" {
		t.Errorf("segments failure = %v", err)
	}
}
