package store

import (
	"bytes"
	"encoding/json"
	"fmt"
	"reflect"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/reconcile"
)

var (
	t0      = time.Date(2027, 1, 1, 5, 17, 15, 123456789, time.UTC)
	project = ids.ProjectID("p1")
)

func at(minutes int) time.Time { return t0.Add(time.Duration(minutes) * time.Minute) }

func item(id string) reconcile.Object {
	return reconcile.Object{Project: project, Kind: reconcile.ObjectItem, ID: id}
}

// everyWait returns one wait of each valid WaitTargetKind, each with every
// field of the target set.
func everyWait() []reconcile.WaitFact {
	var waits []reconcile.WaitFact
	for k := reconcile.WaitTargetKind(1); k.Valid(); k++ {
		waits = append(waits, reconcile.WaitFact{
			Target: reconcile.WaitTarget{
				Kind:    k,
				Object:  reconcile.Object{Project: project, Kind: reconcile.ObjectKind(int(k)%9 + 1), ID: fmt.Sprintf("o%d", k)},
				Pending: ids.PendingID(fmt.Sprintf("pending-%d", k)),
				Until:   at(int(k) + 60),
			},
			Since:  at(int(k)),
			Detail: "detail " + k.String(),
		})
	}
	return waits
}

func sampleAffected() []reconcile.Affected {
	return []reconcile.Affected{
		{Object: item("a"), Waiting: everyWait(), Since: at(1), LastError: "push rejected"},
		{Object: reconcile.Object{Project: "p2", Kind: reconcile.ObjectRun, ID: "r1"}, Since: at(2)},
		{Object: reconcile.Object{Kind: reconcile.ObjectSandbox, ID: "s1"}},
	}
}

func cycle(t *testing.T, n int) (reconcile.CauseKey, []reconcile.Affected) {
	t.Helper()
	items := make([]ids.ItemID, n)
	for i := range items {
		items[i] = ids.ItemID(fmt.Sprintf("item-%03d", i))
	}
	key, err := reconcile.WaitCycleKey(items)
	if err != nil {
		t.Fatalf("WaitCycleKey: %v", err)
	}
	list := make([]reconcile.Affected, n)
	for i, id := range items {
		next := items[(i+1)%n]
		list[i] = reconcile.Affected{
			Object: item(string(id)),
			Waiting: []reconcile.WaitFact{{
				Target: reconcile.WaitTarget{Kind: reconcile.WaitDependency, Object: item(string(next))},
				Since:  at(i),
			}},
			Since: at(i),
		}
	}
	return key, list
}

func roundTripAffected(t *testing.T, list []reconcile.Affected) []reconcile.Affected {
	t.Helper()
	s, err := encodeAffected(list)
	if err != nil {
		t.Fatalf("encodeAffected: %v", err)
	}
	got, err := decodeAffected(s)
	if err != nil {
		t.Fatalf("decodeAffected(%s): %v", s, err)
	}
	return got
}

// TestAffectedRoundTrip checks that affected objects, with waits of every
// target kind, pending ids, instants and last errors, read back unchanged
// from the affected column, a finding row and a record row, including the
// 200 items behind one wait-cycle key.
func TestAffectedRoundTrip(t *testing.T) {
	list := sampleAffected()

	t.Run("column", func(t *testing.T) {
		if got := roundTripAffected(t, list); !reflect.DeepEqual(got, list) {
			t.Errorf("round trip = %#v, want %#v", got, list)
		}
		if got := roundTripAffected(t, nil); got != nil {
			t.Errorf("round trip of no affected objects = %#v, want nil", got)
		}
	})

	t.Run("instant in another zone", func(t *testing.T) {
		zone := time.FixedZone("east", 8*3600)
		in := []reconcile.Affected{{Object: item("a"), Since: t0.In(zone)}}
		got := roundTripAffected(t, in)
		if !got[0].Since.Equal(t0) {
			t.Errorf("Since read back as %v, want the instant %v", got[0].Since, t0)
		}
	})

	t.Run("finding", func(t *testing.T) {
		key, err := reconcile.ItemUnexplainedKey("a")
		if err != nil {
			t.Fatalf("ItemUnexplainedKey: %v", err)
		}
		a := reconcile.Anomaly{Key: key, Source: reconcile.SourceReconcile, StopsDispatch: true, Affected: list, Since: at(1)}
		row, err := findingRow(a)
		if err != nil {
			t.Fatalf("findingRow: %v", err)
		}
		if row.Kind != resultKindAnomaly || row.Ref != string(key) || row.Project != "" || !row.Since.Equal(at(1)) {
			t.Errorf("findingRow columns = %q %q %q %v, want %q %q \"\" %v",
				row.Kind, row.Ref, row.Project, row.Since, resultKindAnomaly, key, at(1))
		}
		got, err := row.finding()
		if err != nil {
			t.Fatalf("finding: %v", err)
		}
		if !reflect.DeepEqual(got, a) {
			t.Errorf("finding = %#v, want %#v", got, a)
		}
		if _, err := row.waitingUnit(); err == nil {
			t.Error("waitingUnit of an anomaly row succeeded, want an error")
		}
	})

	t.Run("record", func(t *testing.T) {
		affected, err := encodeAffected(list)
		if err != nil {
			t.Fatalf("encodeAffected: %v", err)
		}
		projects, err := encodeProjects(list)
		if err != nil {
			t.Fatalf("encodeProjects: %v", err)
		}
		if projects != `["p1","p2"]` {
			t.Errorf("encodeProjects = %s, want [\"p1\",\"p2\"]", projects)
		}
		clearedAt, clearedPos, reason, knownAt := at(9), uint64(7), "expected", at(5)
		row := AnomalyRecordRow{
			AppearedPos: 3,
			CauseKey:    "credential",
			Source:      text(reconcile.SourceStallRecord),
			Affected:    affected,
			Projects:    projects,
			Since:       at(1),
			AppearedAt:  at(2),
			LastSeenAt:  at(8),
			ClearedAt:   &clearedAt,
			ClearedPos:  &clearedPos,
			KnownReason: &reason,
			KnownAt:     &knownAt,
		}
		got, err := row.record()
		if err != nil {
			t.Fatalf("record: %v", err)
		}
		want := reconcile.Record{
			Key:         "credential",
			Source:      reconcile.SourceStallRecord,
			Affected:    list,
			Since:       at(1),
			AppearedAt:  at(2),
			LastSeenAt:  at(8),
			ClearedAt:   &clearedAt,
			AppearedPos: 3,
			ClearedPos:  7,
			Known:       &reconcile.Known{Reason: reason, At: knownAt},
		}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("record = %#v, want %#v", got, want)
		}

		row.ClearedAt, row.ClearedPos, row.KnownReason, row.KnownAt = nil, nil, nil, nil
		got, err = row.record()
		if err != nil {
			t.Fatalf("record of a present row: %v", err)
		}
		if got.ClearedAt != nil || got.ClearedPos != 0 || got.Known != nil {
			t.Errorf("present, unknown record = cleared %v at %d, known %v; want none", got.ClearedAt, got.ClearedPos, got.Known)
		}
	})

	t.Run("wait cycle of 200 items", func(t *testing.T) {
		key, items := cycle(t, 200)
		got := roundTripAffected(t, items)
		if len(got) != 200 || !reflect.DeepEqual(got, items) {
			t.Errorf("round trip kept %d of 200 items, or changed them", len(got))
		}
		a := reconcile.Anomaly{Key: key, Source: reconcile.SourceReconcile, Affected: items, Since: at(0)}
		row, err := findingRow(a)
		if err != nil {
			t.Fatalf("findingRow: %v", err)
		}
		if row.Project != string(project) {
			t.Errorf("project of a cycle within one project = %q, want %q", row.Project, project)
		}
		found, err := row.finding()
		if err != nil {
			t.Fatalf("finding: %v", err)
		}
		if !reflect.DeepEqual(found, a) {
			t.Errorf("finding of the cycle kept %d of 200 items, or changed them", len(found.Affected))
		}
	})
}

// TestWaitingUnitRoundTrip checks that a waiting unit, with its direct waits,
// ends of every kind with every field set and the items it passes through,
// reads back unchanged from its check result row, and which columns the row
// carries.
func TestWaitingUnitRoundTrip(t *testing.T) {
	var ends []reconcile.End
	for k := reconcile.EndKind(1); k.Valid(); k++ {
		ends = append(ends, reconcile.End{
			Class:   k.Class(),
			Kind:    k,
			Object:  item(fmt.Sprintf("end-%d", k)),
			Pending: ids.PendingID(fmt.Sprintf("pending-%d", k)),
			Until:   at(int(k) + 60),
			Since:   at(int(k)),
		})
	}
	direct := everyWait()
	direct[3].Since = at(-5)
	units := map[string]reconcile.WaitingUnit{
		"full": {
			Unit:   item("u1"),
			Direct: direct,
			Ends:   ends,
			Via:    []ids.ItemID{"v1", "v2"},
		},
		"bare": {Unit: item("u2")},
	}
	for name, u := range units {
		t.Run(name, func(t *testing.T) {
			row, err := waitingUnitRow(u)
			if err != nil {
				t.Fatalf("waitingUnitRow: %v", err)
			}
			if row.Kind != resultKindWaitingUnit || row.Ref != u.Unit.ID || row.Project != string(project) {
				t.Errorf("row columns = %q %q %q, want %q %q %q", row.Kind, row.Ref, row.Project, resultKindWaitingUnit, u.Unit.ID, project)
			}
			switch {
			case len(u.Direct) == 0 && row.Since != nil:
				t.Errorf("since of a unit without direct waits = %v, want nil", row.Since)
			case len(u.Direct) > 0 && (row.Since == nil || !row.Since.Equal(at(-5))):
				t.Errorf("since = %v, want the earliest direct wait %v", row.Since, at(-5))
			}
			got, err := row.waitingUnit()
			if err != nil {
				t.Fatalf("waitingUnit: %v", err)
			}
			if !reflect.DeepEqual(got, u) {
				t.Errorf("waitingUnit = %#v, want %#v", got, u)
			}
			if _, err := row.finding(); err == nil {
				t.Error("finding of a waiting-unit row succeeded, want an error")
			}
		})
	}
}

// TestPeriodScopeRoundTrip checks that periods of the service, project,
// branch and item scopes read back unchanged from their rows, the service
// scope being three empty scope columns.
func TestPeriodScopeRoundTrip(t *testing.T) {
	end := at(30)
	cases := []struct {
		name   string
		period reconcile.Period
		scope  [3]string
	}{
		{
			name:   "service",
			period: reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(0), End: &end},
			scope:  [3]string{"", "", ""},
		},
		{
			name:   "project",
			period: reconcile.Period{Kind: reconcile.PeriodPlatformUnreadable, Scope: reconcile.Object{Project: project, Kind: reconcile.ObjectProject}, Start: at(1)},
			scope:  [3]string{"p1", "project", ""},
		},
		{
			name:   "branch",
			period: reconcile.Period{Kind: reconcile.PeriodTargetBranchFault, Scope: reconcile.Object{Project: project, Kind: reconcile.ObjectProject, ID: "main"}, Start: at(2)},
			scope:  [3]string{"p1", "project", "main"},
		},
		{
			name:   "item",
			period: reconcile.Period{Kind: reconcile.PeriodHold, Scope: item("i1"), Start: at(3), End: &end},
			scope:  [3]string{"p1", "item", "i1"},
		},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			row := newExcludedPeriodRow(c.period)
			if got := [3]string{row.ScopeProject, row.ScopeKind, row.ScopeID}; got != c.scope {
				t.Errorf("scope columns = %q, want %q", got, c.scope)
			}
			if row.Kind != c.period.Kind.String() {
				t.Errorf("kind column = %q, want %q", row.Kind, c.period.Kind.String())
			}
			if got := row.period(); !reflect.DeepEqual(got, c.period) {
				t.Errorf("period = %#v, want %#v", got, c.period)
			}
		})
	}
}

// TestUnknownEnumTextReadsAsUnknown checks that stored texts the code does
// not know read back as the Unknown value of their type without an error,
// and that the encoder writes every enumeration as text, never as a number.
func TestUnknownEnumTextReadsAsUnknown(t *testing.T) {
	t.Run("affected", func(t *testing.T) {
		got, err := decodeAffected(`[{"object":{"project":"p1","kind":"galaxy","id":"a"},` +
			`"waiting":[{"target":{"kind":"teleport","object":{"kind":"nebula","id":"b"}},"detail":"d"}]}]`)
		if err != nil {
			t.Fatalf("decodeAffected: %v", err)
		}
		want := []reconcile.Affected{{
			Object:  reconcile.Object{Project: project, ID: "a"},
			Waiting: []reconcile.WaitFact{{Target: reconcile.WaitTarget{Object: reconcile.Object{ID: "b"}}, Detail: "d"}},
		}}
		if !reflect.DeepEqual(got, want) {
			t.Errorf("decodeAffected = %#v, want %#v", got, want)
		}
	})

	t.Run("finding", func(t *testing.T) {
		row := CheckResultRow{Kind: resultKindAnomaly, Ref: "credential", Payload: `{"source":"oracle","affected":[{"object":{"kind":"comet"}}]}`}
		got, err := row.finding()
		if err != nil {
			t.Fatalf("finding: %v", err)
		}
		if got.Source != reconcile.SourceUnknown || got.Affected[0].Object.Kind != reconcile.ObjectKindUnknown {
			t.Errorf("finding = %#v, want an Unknown source and object kind", got)
		}
	})

	t.Run("waiting unit", func(t *testing.T) {
		row := CheckResultRow{Kind: resultKindWaitingUnit, Ref: "u1", Payload: `{"unit":{"kind":"item","id":"u1"},"ends":[{"class":"eternal","kind":"black-hole"}]}`}
		got, err := row.waitingUnit()
		if err != nil {
			t.Fatalf("waitingUnit: %v", err)
		}
		if e := got.Ends[0]; e.Class != reconcile.EndClassUnknown || e.Kind != reconcile.EndKindUnknown {
			t.Errorf("end = %#v, want Unknown class and kind", e)
		}
	})

	t.Run("record", func(t *testing.T) {
		row := AnomalyRecordRow{AppearedPos: 1, CauseKey: "credential", Source: "oracle", Affected: "[]", Since: t0, AppearedAt: t0, LastSeenAt: t0}
		got, err := row.record()
		if err != nil {
			t.Fatalf("record: %v", err)
		}
		if got.Source != reconcile.SourceUnknown {
			t.Errorf("source = %v, want Unknown", got.Source)
		}
	})

	t.Run("period", func(t *testing.T) {
		row := ExcludedPeriodRow{Kind: "eclipse", ScopeProject: "p1", ScopeKind: "moon", ScopeID: "x", StartAt: t0}
		got := row.period()
		if got.Kind != reconcile.PeriodKindUnknown || got.Scope.Kind != reconcile.ObjectKindUnknown || got.Scope.ID != "x" {
			t.Errorf("period = %#v, want Unknown kinds and the id kept", got)
		}
	})

	t.Run("encoder writes no number", func(t *testing.T) {
		key, list := cycle(t, 3)
		list = append(list, sampleAffected()...)
		list = append(list, reconcile.Affected{Object: reconcile.Object{Kind: reconcile.ObjectKind(99), ID: "invalid"}})
		finding, err := findingRow(reconcile.Anomaly{Key: key, Source: reconcile.SourceReconcile, Affected: list, Since: t0})
		if err != nil {
			t.Fatalf("findingRow: %v", err)
		}
		var ends []reconcile.End
		for k := reconcile.EndKind(1); k.Valid(); k++ {
			ends = append(ends, reconcile.End{Class: k.Class(), Kind: k})
		}
		unit, err := waitingUnitRow(reconcile.WaitingUnit{Unit: item("u1"), Direct: everyWait(), Ends: ends})
		if err != nil {
			t.Fatalf("waitingUnitRow: %v", err)
		}
		affected, err := encodeAffected(list)
		if err != nil {
			t.Fatalf("encodeAffected: %v", err)
		}
		for name, payload := range map[string]string{"finding": finding.Payload, "waiting unit": unit.Payload, "affected": affected} {
			if path := numberIn(t, payload); path != "" {
				t.Errorf("%s payload holds a number at %s: %s", name, path, payload)
			}
		}
		if !strings.Contains(affected, `"kind":"dependency"`) || !strings.Contains(unit.Payload, `"class":"indefinite"`) {
			t.Errorf("payloads do not carry kinds as their texts: %s %s", affected, unit.Payload)
		}
	})
}

// numberIn returns the path of the first JSON number in s, empty when there
// is none.
func numberIn(t *testing.T, s string) string {
	t.Helper()
	dec := json.NewDecoder(bytes.NewReader([]byte(s)))
	dec.UseNumber()
	var v any
	if err := dec.Decode(&v); err != nil {
		t.Fatalf("decoding %s: %v", s, err)
	}
	var walk func(v any, path string) string
	walk = func(v any, path string) string {
		switch v := v.(type) {
		case json.Number:
			return path
		case map[string]any:
			for k, e := range v {
				if p := walk(e, path+"."+k); p != "" {
					return p
				}
			}
		case []any:
			for i, e := range v {
				if p := walk(e, fmt.Sprintf("%s[%d]", path, i)); p != "" {
					return p
				}
			}
		}
		return ""
	}
	return walk(v, "$")
}
