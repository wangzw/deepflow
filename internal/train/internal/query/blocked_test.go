package query

import (
	"encoding/json"
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

// TestBlockedActionsView checks that BlockedActions lists the unfinished
// actions that fail consecutively, oldest first failure first, with their
// entry, unit, segment, class, directory, credential names, attempts and
// last error, and the failing call's kind for an observation of a tip;
// finished and never-failed actions are left out.
func TestBlockedActionsView(t *testing.T) {
	f := newFixture(t)
	action := func(key ids.IdempotencyKey, kind train.ActionKind, entry, segment int64, firstFailed int, class train.BlockedClass) store.ActionRecord {
		a := store.ActionRecord{
			Project: projA, Key: key, Kind: kind, Target: "main", Entry: entry, Segment: segment,
			Payload: json.RawMessage(`{}`), Attempts: 2, BlockedClass: class,
			LastError: string(class) + " failure", CreatedAt: minutes(1),
		}
		if firstFailed >= 0 {
			a.FirstFailedAt = minutes(firstFailed)
		}
		return a
	}
	fetch := action("fetch/1", train.ActionFetch, 1, 0, 10, train.BlockedPlatformToken)
	fetch.Attempts = 3
	replay := action("replay/2", train.ActionReplay, 2, 0, 5, train.BlockedProjectSandbox)
	replay.BlockedDirectory = "/cache"
	basic := action("basic-check/3", train.ActionBasicCheck, 3, 0, 10, train.BlockedCredential)
	basic.BlockedCredentials = []string{"NPM_TOKEN", "GH_PAT"}
	observed := action("tip/main", train.ActionReadTip, 0, 0, 20, train.BlockedPlatformRateLimit)
	observed.Step = string(train.ActionReadTipConclusion)
	observing := action("tip/dev", train.ActionReadTip, 0, 0, 21, train.BlockedPlatformUnreadable)
	observing.Target, observing.Step = "dev", "polling"
	check := action("check/4", train.ActionStartCheck, 4, 4, 22, train.BlockedOther)
	check.Step = string(train.ActionCancelCheck)
	finished := action("push/1", train.ActionPush, 1, 0, 3, train.BlockedOther)
	finished.FinishedAt = minutes(4)
	healthy := action("fetch/3", train.ActionFetch, 3, 0, -1, "")

	records := []any{entry(projA, 1), entry(projA, 2), entry(projA, 3), entry(projA, 4), segment(projA, 4, 4)}
	for _, a := range []store.ActionRecord{fetch, replay, basic, observed, observing, check, finished, healthy} {
		records = append(records, a)
	}
	f.put(f.first, records...)
	other := action("fetch/1", train.ActionFetch, 0, 0, 1, train.BlockedOther)
	other.Project = projB
	f.put(f.first, other)

	view := func(a store.ActionRecord, kind train.ActionKind) train.BlockedAction {
		b := train.BlockedAction{
			ID: string(a.Key), Kind: kind, Project: projA, Target: a.Target, Entry: store.EntryIDOf(a.Entry),
			Segment: store.SegmentIDOf(a.Segment), FirstFailedAt: a.FirstFailedAt, Attempts: a.Attempts,
			Class: a.BlockedClass, Directory: a.BlockedDirectory, Credentials: a.BlockedCredentials, LastError: a.LastError,
		}
		if a.Entry != 0 {
			b.Unit = unitOf(a.Entry)
		}
		return b
	}
	got, err := f.queries.BlockedActions(f.first, nil, projA)
	if err != nil {
		t.Fatalf("BlockedActions: %v", err)
	}
	checkEqual(t, "blocked actions", got, []train.BlockedAction{
		view(replay, train.ActionReplay),
		view(fetch, train.ActionFetch),
		view(basic, train.ActionBasicCheck),
		view(observed, train.ActionReadTipConclusion),
		view(observing, train.ActionReadTip),
		view(check, train.ActionStartCheck),
	})
	if got, err := f.queries.BlockedActions(f.second, nil, projA); err != nil || len(got) != 0 {
		t.Errorf("other tenant: BlockedActions = %v, %v; want none", got, err)
	}
}
