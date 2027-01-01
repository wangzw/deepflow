package store

import (
	"reflect"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/reconcile"
)

func mustKey(t *testing.T) func(reconcile.CauseKey, error) reconcile.CauseKey {
	return func(k reconcile.CauseKey, err error) reconcile.CauseKey {
		t.Helper()
		if err != nil {
			t.Fatalf("building a cause key: %v", err)
		}
		return k
	}
}

func run(id string) reconcile.Object {
	return reconcile.Object{Project: project, Kind: reconcile.ObjectRun, ID: id}
}

// TestComposeStallSources checks that a stall record becomes an anomaly whose
// source follows its key and that affects its own object when it names no
// affected objects.
func TestComposeStallSources(t *testing.T) {
	key := mustKey(t)
	silent := key(reconcile.RunSilentKey("r1"))
	notStopping := key(reconcile.RunNotStoppingKey("r2"))
	deferred := key(reconcile.StallKey("deferred-input", "i1"))
	deferredAffected := []reconcile.Affected{
		{Object: item("a"), Since: at(1), LastError: "rejected"},
		{Object: item("b"), Since: at(2)},
	}
	stoppingAffected := []reconcile.Affected{{Object: run("r3"), Since: at(5), LastError: "429"}}
	notStoppingAffected := []reconcile.Affected{{Object: run("r2"), Since: at(4), LastError: "still running"}}

	got := compose(nil, []reconcile.StallFact{
		{Key: silent, Object: run("r1"), Since: at(3)},
		{Key: notStopping, Object: run("r2"), Since: at(4), Affected: notStoppingAffected},
		{Key: deferred, Object: item("i1"), Since: at(1), Affected: deferredAffected},
		{Key: reconcile.CauseUsageLimit, Since: at(5), StopsDispatch: true, Affected: stoppingAffected},
	})

	want := []reconcile.Anomaly{
		{Key: deferred, Source: reconcile.SourceStallRecord, Affected: deferredAffected, Since: at(1)},
		{Key: silent, Source: reconcile.SourceStalledRun, Affected: []reconcile.Affected{{Object: run("r1"), Since: at(3)}}, Since: at(3)},
		{Key: notStopping, Source: reconcile.SourceStalledRun, Affected: notStoppingAffected, Since: at(4)},
		{Key: reconcile.CauseUsageLimit, Source: reconcile.SourceStallRecord, StopsDispatch: true, Affected: stoppingAffected, Since: at(5)},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("compose = %#v, want %#v", got, want)
	}
}

// TestComposeMergesSharedKey checks that a shared marker that reconcile found
// and that engine stall records carry is one anomaly: affected objects united
// by object with the finding's entries first, the earliest since, the
// engine's source, and stopping dispatch.
func TestComposeMergesSharedKey(t *testing.T) {
	key := mustKey(t)
	unexplained := key(reconcile.ItemUnexplainedKey("c"))
	projectP2 := reconcile.Object{Project: "p2", Kind: reconcile.ObjectProject}
	found := []reconcile.Anomaly{
		{
			Key:    reconcile.CauseUsageLimit,
			Source: reconcile.SourceReconcile,
			Affected: []reconcile.Affected{
				{Object: item("a"), Since: at(5), LastError: "429"},
				{Object: item("b"), Since: at(6), LastError: "reconcile's view"},
			},
			Since: at(5),
		},
		{Key: unexplained, Source: reconcile.SourceReconcile, Affected: []reconcile.Affected{{Object: item("c"), Since: at(0)}}, Since: at(0)},
	}
	stalls := []reconcile.StallFact{
		{
			Key:           reconcile.CauseUsageLimit,
			Object:        item("b"),
			Since:         at(2),
			StopsDispatch: true,
			Affected: []reconcile.Affected{
				{Object: item("b"), Since: at(2), LastError: "engine's view"},
				{Object: item("d"), Since: at(2)},
			},
		},
		{Key: reconcile.CauseUsageLimit, Object: projectP2, Since: at(3)},
	}

	got := compose(found, stalls)

	want := []reconcile.Anomaly{
		found[1],
		{
			Key:           reconcile.CauseUsageLimit,
			Source:        reconcile.SourceStallRecord,
			StopsDispatch: true,
			Affected: []reconcile.Affected{
				found[0].Affected[0],
				found[0].Affected[1],
				{Object: item("d"), Since: at(2)},
				{Object: projectP2, Since: at(3)},
			},
			Since: at(2),
		},
	}
	if !reflect.DeepEqual(got, want) {
		t.Errorf("compose = %#v, want %#v", got, want)
	}
}

// TestComposeSortedBySinceThenKey checks that the composed anomalies are
// ordered by since and then by key, whatever order they come in.
func TestComposeSortedBySinceThenKey(t *testing.T) {
	key := mustKey(t)
	credB := key(reconcile.CredentialKey("b"))
	credA := key(reconcile.CredentialKey("a"))
	hold := key(reconcile.StallKey("hold", "z"))
	found := []reconcile.Anomaly{
		{Key: credB, Source: reconcile.SourceReconcile, Since: at(1)},
		{Key: credA, Source: reconcile.SourceReconcile, Since: at(1)},
	}
	stalls := []reconcile.StallFact{
		{Key: reconcile.CausePlatformToken, Since: at(1), StopsDispatch: true},
		{Key: hold, Object: item("z"), Since: at(0)},
	}
	want := []reconcile.CauseKey{hold, credA, credB, reconcile.CausePlatformToken}

	keys := func(list []reconcile.Anomaly) []reconcile.CauseKey {
		var out []reconcile.CauseKey
		for _, a := range list {
			out = append(out, a.Key)
		}
		return out
	}
	if got := keys(compose(found, stalls)); !slices.Equal(got, want) {
		t.Errorf("order = %v, want %v", got, want)
	}
	slices.Reverse(found)
	slices.Reverse(stalls)
	if got := keys(compose(found, stalls)); !slices.Equal(got, want) {
		t.Errorf("order of reversed input = %v, want %v", got, want)
	}
}
