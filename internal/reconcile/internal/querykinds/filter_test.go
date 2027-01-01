package querykinds

import (
	"context"
	"encoding/json"
	"errors"
	"reflect"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/reconcile"
	"github.com/wangzw/deepflow/internal/reconcile/internal/store"
)

var (
	periodFilters = querykind.Descriptor{Filters: []querykind.Filter{
		{Name: "kind", Type: querykind.FieldString, Values: enumValues[reconcile.PeriodKind](), Multiple: true},
		{Name: "project", Type: querykind.FieldID, Multiple: true},
		{Name: "open", Type: querykind.FieldBoolean},
		{Name: "from", Type: querykind.FieldTime},
		{Name: "to", Type: querykind.FieldTime},
	}}
	periodRules = map[string]filterRule{
		"kind":    anyOf("kind IN ?"),
		"project": anyID[ids.ProjectID]("scope_project IN ?"),
		"open":    whether("end_at IS NULL", "end_at IS NOT NULL"),
		"from":    timeBound("(end_at IS NULL OR end_at > ?)"),
		"to":      timeBound("start_at < ?"),
	}
	recordFilters = querykind.Descriptor{Filters: []querykind.Filter{
		{Name: "project", Type: querykind.FieldID, Multiple: true},
		{Name: "key", Type: querykind.FieldString},
		{Name: "known", Type: querykind.FieldBoolean},
	}}
	recordRules = map[string]filterRule{
		"project": anyID[ids.ProjectID]("EXISTS (SELECT 1 FROM json_each(reconcile_anomaly_records.projects) WHERE json_each.value IN ?)"),
		"key":     anyOf("cause_key IN ?"),
		"known":   whether("known_at IS NOT NULL", "known_at IS NULL"),
	}
)

// decodeFilter returns the filter object of text as intake decodes it.
func decodeFilter(t *testing.T, text string) map[string]any {
	t.Helper()
	var filter map[string]any
	if err := json.Unmarshal([]byte(text), &filter); err != nil {
		t.Fatalf("decoding the filter %s: %v", text, err)
	}
	return filter
}

// selectRows returns the name of every row of type R of the tenant in ctx
// that filter selects under rules, in the order order.
func selectRows[R any](f *fixture, ctx context.Context, rules map[string]filterRule, filter map[string]any, order string, name func(R) string) ([]string, error) {
	var rows []R
	err := f.read(ctx, func(tx *gorm.DB) error {
		q, err := applyFilter(tx.Model(new(R)), filter, rules)
		if err != nil {
			return err
		}
		return q.Order(order).Find(&rows).Error
	})
	if err != nil {
		return nil, err
	}
	names := make([]string, len(rows))
	for i, r := range rows {
		names[i] = name(r)
	}
	return names, nil
}

func periodKind(r store.ExcludedPeriodRow) string { return r.Kind }

func causeKey(r store.AnomalyRecordRow) string { return r.CauseKey }

func stamp(tm time.Time) string { return `"` + tm.Format(time.RFC3339Nano) + `"` }

// TestFilterConditions checks that identifier, enumerated, string, boolean
// and time filters, alone and combined, select the rows they should from
// seeded tables of one tenant, and that enumerated values follow the
// enumeration.
func TestFilterConditions(t *testing.T) {
	if got, want := enumValues[reconcile.Source](), []string{"reconcile", "stall-record", "stalled-run"}; !reflect.DeepEqual(got, want) {
		t.Errorf("enumValues[Source] = %q, want %q", got, want)
	}
	if got, want := enumValues[reconcile.EndClass](), []string{"indefinite", "progressing", "anomaly"}; !reflect.DeepEqual(got, want) {
		t.Errorf("enumValues[EndClass] = %q, want %q", got, want)
	}

	f := newFixture(t)
	key := mustKey(t)
	p1, p2 := projectID(1), projectID(2)
	credA, credB, credC := key(reconcile.CredentialKey("a")), key(reconcile.CredentialKey("b")), key(reconcile.CredentialKey("c"))
	finding := func(k reconcile.CauseKey, objects ...reconcile.Object) reconcile.Anomaly {
		a := reconcile.Anomaly{Key: k, Source: reconcile.SourceReconcile, Since: at(1)}
		for _, o := range objects {
			a.Affected = append(a.Affected, reconcile.Affected{Object: o, Since: at(1)})
		}
		return a
	}
	f.saveCheck(t, f.ctx, store.CheckResult{
		At:    at(40),
		Found: []reconcile.Anomaly{finding(credA, item(p1, 1)), finding(credB, item(p2, 2)), finding(credC, item(p1, 3), item(p2, 4))},
		Opened: []reconcile.Period{
			{Kind: reconcile.PeriodPlatformUnreadable, Scope: reconcile.Object{Project: p2, Kind: reconcile.ObjectProject}, Start: at(5)},
			{Kind: reconcile.PeriodTargetBranchFault, Scope: reconcile.Object{Project: p2, Kind: reconcile.ObjectProject, ID: "main"}, Start: at(30)},
		},
		Closed: []reconcile.Period{
			{Kind: reconcile.PeriodHold, Scope: item(p1, 1), Start: at(0), End: ptr(at(10))},
			{Kind: reconcile.PeriodDispatchStopped, Scope: reconcile.Object{Project: p1, Kind: reconcile.ObjectProject}, Start: at(10), End: ptr(at(20))},
		},
	})
	f.recordAlive(t, f.ctx, at(41), &reconcile.Period{Kind: reconcile.PeriodServiceNotRunning, Start: at(20), End: ptr(at(30))})
	f.markKnown(t, f.ctx, at(45), credA, "rotation planned")
	f.saveCheck(t, f.other, store.CheckResult{At: at(40), Opened: []reconcile.Period{
		{Kind: reconcile.PeriodProjectPaused, Scope: reconcile.Object{Project: p1, Kind: reconcile.ObjectProject}, Start: at(0)},
	}})

	const (
		hold        = "hold"
		unreadable  = "platform-unreadable"
		stopped     = "dispatch-stopped"
		down        = "service-not-running"
		branchFault = "target-branch-fault"
	)
	periodCases := []struct {
		filter string
		want   []string
	}{
		{`{}`, []string{hold, unreadable, stopped, down, branchFault}},
		{`{"kind": "hold"}`, []string{hold}},
		{`{"kind": ["hold", "service-not-running"]}`, []string{hold, down}},
		{`{"kind": []}`, []string{}},
		{`{"project": "` + string(p1) + `"}`, []string{hold, stopped}},
		{`{"project": ["` + string(p1) + `", "` + string(p2) + `"]}`, []string{hold, unreadable, stopped, branchFault}},
		{`{"open": true}`, []string{unreadable, branchFault}},
		{`{"open": false}`, []string{hold, stopped, down}},
		{`{"from": ` + stamp(at(10)) + `, "to": ` + stamp(at(20)) + `}`, []string{unreadable, stopped}},
		{`{"from": ` + stamp(at(10)) + `}`, []string{unreadable, stopped, down, branchFault}},
		{`{"to": ` + stamp(at(5)) + `}`, []string{hold}},
		{`{"to": ` + stamp(at(5).In(time.FixedZone("east", 8*3600))) + `}`, []string{hold}},
		{`{"to": ` + stamp(at(5).Add(time.Nanosecond)) + `}`, []string{hold, unreadable}},
		{`{"open": true, "project": "` + string(p2) + `", "kind": "target-branch-fault"}`, []string{branchFault}},
	}
	for _, c := range periodCases {
		filter := decodeFilter(t, c.filter)
		if err := querykind.CheckFilter(periodFilters, filter); err != nil {
			t.Fatalf("CheckFilter(%s): %v", c.filter, err)
		}
		got, err := selectRows(f, f.ctx, periodRules, filter, "start_at", periodKind)
		if err != nil || !reflect.DeepEqual(got, c.want) {
			t.Errorf("periods matching %s = %q, %v; want %q", c.filter, got, err, c.want)
		}
	}
	if got, err := selectRows(f, f.other, periodRules, decodeFilter(t, `{"project": "`+string(p1)+`"}`), "start_at", periodKind); err != nil || !reflect.DeepEqual(got, []string{"project-paused"}) {
		t.Errorf("periods of the other tenant in project 1 = %q, %v; want only its own", got, err)
	}

	a, b, c := string(credA), string(credB), string(credC)
	recordCases := []struct {
		filter string
		want   []string
	}{
		{`{}`, []string{a, b, c}},
		{`{"known": true}`, []string{a}},
		{`{"known": false}`, []string{b, c}},
		{`{"project": "` + string(p1) + `"}`, []string{a, c}},
		{`{"project": ["` + string(p2) + `"]}`, []string{b, c}},
		{`{"project": ["` + string(p1) + `", "` + string(p2) + `"], "known": false}`, []string{b, c}},
		{`{"key": "` + b + `"}`, []string{b}},
		{`{"key": "x' OR '1'='1"}`, []string{}},
	}
	for _, rc := range recordCases {
		filter := decodeFilter(t, rc.filter)
		if err := querykind.CheckFilter(recordFilters, filter); err != nil {
			t.Fatalf("CheckFilter(%s): %v", rc.filter, err)
		}
		got, err := selectRows(f, f.ctx, recordRules, filter, "appeared_pos", causeKey)
		if err != nil || !reflect.DeepEqual(got, rc.want) {
			t.Errorf("records matching %s = %q, %v; want %q", rc.filter, got, err, rc.want)
		}
	}
}

// TestFilterRejectsBadValues checks that an unknown key, an identifier or
// time that does not parse, or a value of the wrong type is ErrInvalidFilter
// naming the key, and that no query comes of it.
func TestFilterRejectsBadValues(t *testing.T) {
	f := newFixture(t)
	valid := string(projectID(1))
	cases := []struct {
		filter, key string
	}{
		{`{"project": "p1"}`, "project"},
		{`{"project": ["` + valid + `", "A` + valid[1:] + `"]}`, "project"},
		{`{"project": ["` + valid + `", 1]}`, "project"},
		{`{"to": "2027-01-01"}`, "to"},
		{`{"from": 5}`, "from"},
		{`{"open": "true"}`, "open"},
		{`{"kind": 3}`, "kind"},
		{`{"kind": ["hold", 3]}`, "kind"},
		{`{"kind": {"hold": true}}`, "kind"},
		{`{"colour": "red"}`, "colour"},
		{`{"kind": "hold", "to": "later"}`, "to"},
	}
	for _, c := range cases {
		q, err := applyFilter(f.db.WithContext(f.ctx).Model(&store.ExcludedPeriodRow{}), decodeFilter(t, c.filter), periodRules)
		if !errors.Is(err, querykind.ErrInvalidFilter) || !strings.Contains(err.Error(), `"`+c.key+`"`) || q != nil {
			t.Errorf("applyFilter(%s) = %v, %v; want no query and ErrInvalidFilter naming %q", c.filter, q, err, c.key)
		}
	}
}
