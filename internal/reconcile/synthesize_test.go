package reconcile_test

import (
	"cmp"
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/reconcile"
)

func synthAffected(o reconcile.Object, since int) reconcile.Affected {
	return reconcile.Affected{Object: o, Since: onReadAt(since)}
}

func synthAnomaly(key reconcile.CauseKey, since int, affected ...reconcile.Affected) reconcile.Anomaly {
	return reconcile.Anomaly{Key: key, Source: reconcile.SourceReconcile, Since: onReadAt(since), Affected: affected}
}

func synthCheck(t *testing.T, got, want []reconcile.Anomaly) {
	t.Helper()
	if !reflect.DeepEqual(got, want) {
		t.Errorf("Synthesize =\n%+v\nwant\n%+v", got, want)
	}
}

// TestMergeByCauseKey checks that found anomalies with the same key become one
// with the union of their affected objects, the first occurrence of each kept,
// the earliest Since and the fields of a reconcile finding.
func TestMergeByCauseKey(t *testing.T) {
	a1 := onReadObj("p1", reconcile.ObjectAction, "a1")
	a2 := onReadObj("p1", reconcile.ObjectAction, "a2")
	a1p2 := onReadObj("p2", reconcile.ObjectAction, "a1")
	r1 := onReadObj("p1", reconcile.ObjectRun, "r1")
	found := []reconcile.Anomaly{
		{
			Key: reconcile.CauseUsageLimit, Source: reconcile.SourceStallRecord, StopsDispatch: true,
			Known: &reconcile.Known{Reason: "known", At: onReadAt(9)}, Since: onReadAt(5),
			Affected: []reconcile.Affected{{Object: a2, Since: onReadAt(5), LastError: "first"}},
		},
		synthAnomaly("action-pending:a9", 3, synthAffected(r1, 3)),
		{
			Key: reconcile.CauseUsageLimit, Source: reconcile.SourceReconcile, Since: onReadAt(2),
			Affected: []reconcile.Affected{
				{Object: a1p2, Since: onReadAt(4)},
				{Object: a2, Since: onReadAt(2), LastError: "second"},
				{Object: a1, Since: onReadAt(6)},
			},
		},
	}
	want := []reconcile.Anomaly{
		synthAnomaly(reconcile.CauseUsageLimit, 2,
			synthAffected(a1, 6),
			reconcile.Affected{Object: a2, Since: onReadAt(5), LastError: "first"},
			synthAffected(a1p2, 4),
		),
		synthAnomaly("action-pending:a9", 3, synthAffected(r1, 3)),
	}
	synthCheck(t, reconcile.Synthesize(found, nil, nil, nil), want)
}

// TestSynthesizeTakesCandidates checks that a candidate joins the anomaly of a
// shared key that a found anomaly or a stall record of the same check carries,
// and is dropped otherwise.
func TestSynthesizeTakesCandidates(t *testing.T) {
	p1 := onReadObj("p1", reconcile.ObjectProject, "p1")
	a1 := onReadObj("p1", reconcile.ObjectAction, "a1")
	a2 := onReadObj("p1", reconcile.ObjectAction, "a2")
	r1 := onReadObj("p1", reconcile.ObjectRun, "r1")
	unreadable := synthAnomaly(reconcile.CausePlatformUnreadable, 4, synthAffected(p1, 4))
	pending := synthAnomaly("action-pending:a2", 7, synthAffected(a2, 7))

	t.Run("found key", func(t *testing.T) {
		candidates := []reconcile.Anomaly{
			synthAnomaly(reconcile.CausePlatformUnreadable, 6, synthAffected(a1, 6)),
			synthAnomaly(reconcile.CausePlatformUnreadable, 3, synthAffected(a2, 3)),
		}
		want := []reconcile.Anomaly{
			synthAnomaly(reconcile.CausePlatformUnreadable, 3, synthAffected(a1, 6), synthAffected(a2, 3), synthAffected(p1, 4)),
		}
		synthCheck(t, reconcile.Synthesize([]reconcile.Anomaly{unreadable}, candidates, nil, nil), want)
	})

	t.Run("stall key", func(t *testing.T) {
		stalls := []reconcile.StallFact{{
			Key: reconcile.CauseUsageLimit, Object: r1, Since: onReadAt(1), StopsDispatch: true,
			Affected: []reconcile.Affected{synthAffected(r1, 1)},
		}}
		candidates := []reconcile.Anomaly{synthAnomaly(reconcile.CauseUsageLimit, 6, synthAffected(a1, 6))}
		want := []reconcile.Anomaly{synthAnomaly(reconcile.CauseUsageLimit, 6, synthAffected(a1, 6))}
		synthCheck(t, reconcile.Synthesize(nil, candidates, stalls, nil), want)
	})

	t.Run("dropped", func(t *testing.T) {
		stalls := []reconcile.StallFact{{Key: "stall-retry-limit:a2", Object: a2, Since: onReadAt(1)}}
		candidates := []reconcile.Anomaly{
			synthAnomaly("credential:github", 5, synthAffected(a1, 5)),
			synthAnomaly("stall-retry-limit:a2", 5, synthAffected(a1, 5)),
			synthAnomaly("action-pending:a2", 5, synthAffected(a1, 5)),
			synthAnomaly(reconcile.CauseSandboxCapacity, 5, synthAffected(a1, 5)),
		}
		previous := []reconcile.Anomaly{synthAnomaly(reconcile.CauseSandboxCapacity, 2, synthAffected(a2, 2))}
		found := []reconcile.Anomaly{unreadable, pending}
		synthCheck(t, reconcile.Synthesize(found, candidates, stalls, previous), found)
	})
}

// TestSynthesizeKeepsFirstFound checks that a key reported on read keeps the
// earliest Since it had in the previous check and that other keys do not.
func TestSynthesizeKeepsFirstFound(t *testing.T) {
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	u2 := onReadObj("p1", reconcile.ObjectItem, "u2")
	s1 := reconcile.Object{Kind: reconcile.ObjectSandbox, ID: "s1"}
	a1 := onReadObj("p1", reconcile.ObjectAction, "a1")
	found := []reconcile.Anomaly{
		synthAnomaly("item-unexplained:u1", 10, synthAffected(u1, 1)),
		synthAnomaly("sandbox-unrecorded:s1", 10, synthAffected(s1, 10)),
		synthAnomaly("never-met:wait:u2:u3", 10, synthAffected(u2, 2)),
		synthAnomaly("action-pending:a1", 6, synthAffected(a1, 6)),
	}
	previous := []reconcile.Anomaly{
		synthAnomaly("item-unexplained:u1", 8),
		synthAnomaly("item-unexplained:u1", 7),
		{Key: "sandbox-unrecorded:s1"},
		synthAnomaly("never-met:wait:u2:u3", 12),
		synthAnomaly("action-pending:a1", 1),
		synthAnomaly("item-unexplained:u9", 1),
	}
	want := []reconcile.Anomaly{
		synthAnomaly("action-pending:a1", 6, synthAffected(a1, 6)),
		synthAnomaly("item-unexplained:u1", 7, synthAffected(u1, 1)),
		synthAnomaly("never-met:wait:u2:u3", 10, synthAffected(u2, 2)),
		synthAnomaly("sandbox-unrecorded:s1", 10, synthAffected(s1, 10)),
	}
	synthCheck(t, reconcile.Synthesize(found, nil, nil, previous), want)
}

// TestSynthesizeListsEachObjectOnce checks that an object affected several
// times under one key, as an item is when two of its actions share the key,
// is listed once, with its first occurrence, whether the occurrences come from
// found anomalies, from candidates or from one anomaly's own list.
func TestSynthesizeListsEachObjectOnce(t *testing.T) {
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	p1 := onReadObj("p1", reconcile.ObjectProject, "p1")
	r1 := onReadObj("p1", reconcile.ObjectRun, "r1")
	of := func(key reconcile.CauseKey, since int, lastError string) reconcile.Anomaly {
		return reconcile.Anomaly{
			Key: key, Source: reconcile.SourceReconcile, Since: onReadAt(since),
			Affected: []reconcile.Affected{{Object: u1, Since: onReadAt(since), LastError: lastError}},
		}
	}
	found := []reconcile.Anomaly{
		of(reconcile.CauseUsageLimit, 3, "a1"),
		of(reconcile.CauseUsageLimit, 5, "a2"),
		synthAnomaly(reconcile.CausePlatformUnreadable, 2, synthAffected(p1, 2), synthAffected(p1, 2)),
	}
	candidates := []reconcile.Anomaly{
		of(reconcile.CauseModelServerError, 4, "a3"),
		of(reconcile.CauseModelServerError, 6, "a4"),
	}
	stalls := []reconcile.StallFact{{Key: reconcile.CauseModelServerError, Object: r1, Since: onReadAt(1)}}
	want := []reconcile.Anomaly{
		synthAnomaly(reconcile.CausePlatformUnreadable, 2, synthAffected(p1, 2)),
		of(reconcile.CauseUsageLimit, 3, "a1"),
		of(reconcile.CauseModelServerError, 4, "a3"),
	}
	synthCheck(t, reconcile.Synthesize(found, candidates, stalls, nil), want)
}

// TestSynthesizeIgnoresZeroSince checks that a zero Since, an unknown start,
// never wins as the earliest over a known one, whether it comes with a found
// anomaly, a candidate or the anomaly's own Since against previous, and that
// an anomaly keeps a zero Since only when no time is known.
func TestSynthesizeIgnoresZeroSince(t *testing.T) {
	zero := func(key reconcile.CauseKey, affected ...reconcile.Affected) reconcile.Anomaly {
		return reconcile.Anomaly{Key: key, Source: reconcile.SourceReconcile, Affected: affected}
	}
	a1 := onReadObj("p1", reconcile.ObjectAction, "a1")
	a2 := onReadObj("p1", reconcile.ObjectAction, "a2")
	a3 := onReadObj("p1", reconcile.ObjectAction, "a3")
	p1 := onReadObj("p1", reconcile.ObjectProject, "p1")
	r1 := onReadObj("p1", reconcile.ObjectRun, "r1")
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	b9 := reconcile.Object{Kind: reconcile.ObjectSandbox, ID: "b9"}

	found := []reconcile.Anomaly{
		zero("action-pending:a1", synthAffected(a1, 1)),
		synthAnomaly("action-pending:a1", 5, synthAffected(a2, 5)),
		synthAnomaly(reconcile.CausePlatformUnreadable, 4, synthAffected(p1, 4)),
		zero("item-unexplained:u1", synthAffected(u1, 1)),
		zero("sandbox-unrecorded:b9", synthAffected(b9, 1)),
	}
	candidates := []reconcile.Anomaly{
		zero(reconcile.CausePlatformUnreadable, synthAffected(a3, 2)),
		zero(reconcile.CauseUsageLimit, synthAffected(a1, 2)),
		synthAnomaly(reconcile.CauseUsageLimit, 6, synthAffected(a2, 6)),
	}
	stalls := []reconcile.StallFact{{Key: reconcile.CauseUsageLimit, Object: r1, Since: onReadAt(1)}}
	previous := []reconcile.Anomaly{synthAnomaly("item-unexplained:u1", 3)}
	want := []reconcile.Anomaly{
		zero("sandbox-unrecorded:b9", synthAffected(b9, 1)),
		synthAnomaly("item-unexplained:u1", 3, synthAffected(u1, 1)),
		synthAnomaly(reconcile.CausePlatformUnreadable, 4, synthAffected(a3, 2), synthAffected(p1, 4)),
		synthAnomaly("action-pending:a1", 5, synthAffected(a1, 1), synthAffected(a2, 5)),
		synthAnomaly(reconcile.CauseUsageLimit, 6, synthAffected(a1, 2), synthAffected(a2, 6)),
	}
	synthCheck(t, reconcile.Synthesize(found, candidates, stalls, previous), want)
}

// TestSynthesizeResultFitsStore checks that the result has unique valid keys,
// source reconcile, no dispatch stop or mark, the required order, does not
// depend on the order of distinct findings and leaves the inputs unchanged.
func TestSynthesizeResultFitsStore(t *testing.T) {
	a1 := onReadObj("p2", reconcile.ObjectAction, "a1")
	a2 := onReadObj("p1", reconcile.ObjectAction, "a2")
	e1 := onReadObj("p1", reconcile.ObjectTrainEntry, "e1")
	u1 := onReadObj("p1", reconcile.ObjectItem, "u1")
	u2 := onReadObj("p1", reconcile.ObjectItem, "u2")
	r1 := onReadObj("p1", reconcile.ObjectRun, "r1")
	inputs := func() (found, candidates []reconcile.Anomaly, stalls []reconcile.StallFact, previous []reconcile.Anomaly) {
		found = []reconcile.Anomaly{
			synthAnomaly("wait-cycle:0123456789abcdef0123456789abcdef", 3, synthAffected(u2, 1), synthAffected(u1, 2)),
			{
				Key: reconcile.CauseLoginExpired, Source: reconcile.SourceStalledRun, StopsDispatch: true,
				Known: &reconcile.Known{Reason: "known", At: onReadAt(1)}, Since: onReadAt(3),
				Affected: []reconcile.Affected{synthAffected(a1, 3)},
			},
			synthAnomaly(reconcile.CauseLoginExpired, 4, synthAffected(a2, 4), synthAffected(a1, 3)),
			synthAnomaly("item-unexplained:e1", 5, synthAffected(e1, 5)),
		}
		candidates = []reconcile.Anomaly{
			synthAnomaly(reconcile.CauseLoginExpired, 6, synthAffected(r1, 6)),
			synthAnomaly(reconcile.CauseModelServerError, 2, synthAffected(r1, 2)),
		}
		stalls = []reconcile.StallFact{{Key: reconcile.CauseModelServerError, Object: r1, Since: onReadAt(1)}}
		previous = []reconcile.Anomaly{synthAnomaly("item-unexplained:e1", 1)}
		return found, candidates, stalls, previous
	}

	found, candidates, stalls, previous := inputs()
	got := reconcile.Synthesize(found, candidates, stalls, previous)
	if len(got) != 4 {
		t.Fatalf("Synthesize returned %d anomalies, want 4: %+v", len(got), got)
	}
	seen := map[reconcile.CauseKey]bool{}
	for _, a := range got {
		if seen[a.Key] {
			t.Errorf("key %q appears twice", a.Key)
		}
		seen[a.Key] = true
		if k, err := reconcile.ParseCauseKey(string(a.Key)); err != nil || k != a.Key {
			t.Errorf("ParseCauseKey(%q) = %q, %v", a.Key, k, err)
		}
		if a.Source != reconcile.SourceReconcile || a.StopsDispatch || a.Known != nil {
			t.Errorf("%q: source %v, stops dispatch %v, known %v", a.Key, a.Source, a.StopsDispatch, a.Known)
		}
		if !slices.IsSortedFunc(a.Affected, func(x, y reconcile.Affected) int {
			return cmp.Or(cmp.Compare(x.Object.Project, y.Object.Project), cmp.Compare(x.Object.Kind, y.Object.Kind),
				cmp.Compare(x.Object.ID, y.Object.ID))
		}) {
			t.Errorf("%q: affected objects not sorted: %+v", a.Key, a.Affected)
		}
	}
	if !slices.IsSortedFunc(got, func(x, y reconcile.Anomaly) int {
		return cmp.Or(x.Since.Compare(y.Since), cmp.Compare(x.Key, y.Key))
	}) {
		t.Errorf("anomalies not sorted by Since, then key: %v", onReadKeys(got))
	}
	wantKeys := []reconcile.CauseKey{
		"item-unexplained:e1", reconcile.CauseModelServerError,
		reconcile.CauseLoginExpired, "wait-cycle:0123456789abcdef0123456789abcdef",
	}
	if keys := onReadKeys(got); !slices.Equal(keys, wantKeys) {
		t.Errorf("keys = %v, want %v", keys, wantKeys)
	}

	wantFound, wantCandidates, wantStalls, wantPrevious := inputs()
	if !reflect.DeepEqual(found, wantFound) || !reflect.DeepEqual(candidates, wantCandidates) ||
		!reflect.DeepEqual(stalls, wantStalls) || !reflect.DeepEqual(previous, wantPrevious) {
		t.Error("Synthesize modified its inputs")
	}
	slices.Reverse(wantFound)
	slices.Reverse(wantCandidates)
	synthCheck(t, reconcile.Synthesize(wantFound, wantCandidates, wantStalls, wantPrevious), got)
	if empty := reconcile.Synthesize(nil, nil, nil, []reconcile.Anomaly{synthAnomaly("item-unexplained:e1", 1)}); len(empty) != 0 {
		t.Errorf("Synthesize with no findings = %+v, want none", empty)
	}
}
