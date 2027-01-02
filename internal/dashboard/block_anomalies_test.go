package dashboard

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/vislake/speed/pkg/db/sqlite/sqlitetest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var _ AnomaliesPort = (*fakeAnomalies)(nil)

// fakeAnomalies is an AnomaliesPort returning its facts as they are.
type fakeAnomalies struct {
	fakeLabelLog
	facts AnomalyFacts
}

func (f *fakeAnomalies) CurrentAnomalies(ctx context.Context, tx *gorm.DB) (AnomalyFacts, error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	if err := f.begin(ctx, tx); err != nil {
		return AnomalyFacts{}, err
	}
	out := f.facts
	out.Anomalies = slices.Clone(f.facts.Anomalies)
	for i := range out.Anomalies {
		out.Anomalies[i].Affected = slices.Clone(out.Anomalies[i].Affected)
	}
	return out, nil
}

var anomalyT0 = time.Date(2026, 6, 1, 9, 0, 0, 0, time.UTC)

func anomalyLabelPorts() *fakeLabelPorts {
	p := newFakeLabelPorts()
	p.items.items = []ItemLabel{
		{ID: "i1", Kind: ItemUnit, Project: "p1", Title: "Unit one"},
		{ID: "i2", Kind: ItemUnit, Project: "p2", Title: "Unit two"},
	}
	p.runs.sessions = map[ids.RunID]ids.SessionID{"r1": "s1"}
	p.sessions.labels = map[ids.SessionID]SessionLabel{"s1": {ID: "s1", Kind: SessionEngineer, Item: &ItemLabel{ID: "i1"}}}
	p.actions.owners = []OwnerFact{{ID: "a1", Item: "i1"}}
	p.train.segments = []OwnerFact{{ID: "sg1", Item: "i2"}}
	return p
}

func newAnomalyTestReader(t *testing.T, db *gorm.DB, port *fakeAnomalies, lp *fakeLabelPorts) BlockReader {
	t.Helper()
	r, err := newAnomaliesReader(db, port, lp.labeler(t))
	if err != nil {
		t.Fatalf("newAnomaliesReader: %v", err)
	}
	return r
}

func readAnomalies(t *testing.T, r BlockReader, req ReadRequest) AnomaliesBlock {
	t.Helper()
	v, err := r.Read(inTenant(t), nil, req)
	if err != nil {
		t.Fatalf("Read: %v", err)
	}
	return v.(AnomaliesBlock)
}

func anomalyKeys(b AnomaliesBlock) []string {
	out := []string{}
	for _, a := range b.Anomalies {
		out = append(out, a.Key)
	}
	return out
}

func TestAnomalyBlockCauseSourceAndKnown(t *testing.T) {
	digest := "wait-cycle:0123456789abcdef0123456789abcdef"
	mark := &KnownMark{Reason: "  a *reason*  ", At: anomalyT0.In(time.FixedZone("x", 3600))}
	build := func(reversed bool) (*fakeAnomalies, *fakeLabelPorts) {
		p := &fakeAnomalies{facts: AnomalyFacts{
			CheckedAt: anomalyT0.Add(time.Hour).In(time.FixedZone("x", 3600)),
			Anomalies: []AnomalyFact{
				{Key: "usage-limit:project-a", Source: AnomalyFromEngine, Since: anomalyT0},
				{Key: "platform-token", Source: AnomalyFromReconcile, Since: anomalyT0},
				{Key: digest, Source: AnomalyFromStalledRun, Since: anomalyT0.Add(-time.Hour), Known: mark},
				{Key: "aaa", Source: AnomalyFromReconcile, Since: anomalyT0},
			},
		}}
		lp := anomalyLabelPorts()
		if reversed {
			slices.Reverse(p.facts.Anomalies)
			lp.reverse()
		}
		return p, lp
	}
	port, lp := build(false)
	db := sqlitetest.Open(t).DB()
	r := newAnomalyTestReader(t, db, port, lp)
	got := readAnomalies(t, r, ReadRequest{})

	if want := []string{digest, "aaa", "platform-token", "usage-limit:project-a"}; !slices.Equal(anomalyKeys(got), want) {
		t.Fatalf("order %v, want %v", anomalyKeys(got), want)
	}
	if got.CheckedAt == nil || !got.CheckedAt.Equal(anomalyT0.Add(time.Hour)) || got.CheckedAt.Location() != time.UTC {
		t.Errorf("checked_at = %v, want the fact's time in UTC", got.CheckedAt)
	}
	a := got.Anomalies
	if a[0].Cause != "wait-cycle" || a[0].Argument != "0123456789abcdef0123456789abcdef" || a[0].Source != AnomalyFromStalledRun {
		t.Errorf("digest anomaly = %+v", a[0])
	}
	if a[0].Known == nil || a[0].Known.Reason != mark.Reason || !a[0].Known.At.Equal(mark.At) || a[0].Known.At.Location() != time.UTC {
		t.Errorf("known = %+v, want the user's words and a UTC time", a[0].Known)
	}
	if a[2].Cause != "platform-token" || a[2].Argument != "" || a[2].Source != AnomalyFromReconcile || a[2].Known != nil {
		t.Errorf("anomaly without argument = %+v", a[2])
	}
	if a[3].Cause != "usage-limit" || a[3].Argument != "project-a" || a[3].Source != AnomalyFromEngine {
		t.Errorf("anomaly with argument = %+v", a[3])
	}

	port.facts.CheckedAt = time.Time{}
	if got := readAnomalies(t, r, ReadRequest{}); got.CheckedAt != nil {
		t.Errorf("checked_at = %v before the first check, want null", got.CheckedAt)
	}

	checkReaderContract(t, BlockAnomalies, ReadRequest{Project: "p1"},
		func(t *testing.T, db *gorm.DB, reversed bool) (BlockReader, func() []*gorm.DB) {
			p, lp := build(reversed)
			p.facts.Anomalies[0].Affected = nil
			return newAnomalyTestReader(t, db, p, lp), func() []*gorm.DB {
				txs := lp.txs()
				for _, c := range p.calls() {
					txs = append(txs, c.Tx)
				}
				pendingForget(&lp.items.fakeLabelLog, &lp.pendings.fakeLabelLog, &lp.sessions.fakeLabelLog,
					&lp.runs.fakeLabelLog, &lp.actions.fakeLabelLog, &lp.train.fakeLabelLog,
					&lp.projects.fakeLabelLog, &p.fakeLabelLog)
				return txs
			}
		})
}

func TestAnomalyBlockDispatchStopMarker(t *testing.T) {
	db := sqlitetest.Open(t).DB()
	for _, reason := range []DispatchStopReason{
		DispatchStopPlatformToken, DispatchStopLoginExpired, DispatchStopUsageLimit, DispatchStopSandboxBackend,
	} {
		port := &fakeAnomalies{facts: AnomalyFacts{Anomalies: []AnomalyFact{
			{Key: string(reason) + ":x", StopsDispatch: true, Since: anomalyT0},
			{Key: "other:x", Since: anomalyT0.Add(time.Second)},
			{Key: string(reason), Since: anomalyT0.Add(2 * time.Second)},
		}}}
		got := readAnomalies(t, newAnomalyTestReader(t, db, port, newFakeLabelPorts()), ReadRequest{})
		if got.Anomalies[0].DispatchStop == nil || *got.Anomalies[0].DispatchStop != reason {
			t.Errorf("%s: marker = %v, want the reason", reason, got.Anomalies[0].DispatchStop)
		}
		if got.Anomalies[1].DispatchStop != nil || got.Anomalies[2].DispatchStop != nil {
			t.Errorf("%s: anomalies that do not stop dispatch carry a marker", reason)
		}
	}

	port := &fakeAnomalies{facts: AnomalyFacts{Anomalies: []AnomalyFact{{Key: "wait-cycle:abc", StopsDispatch: true, Since: anomalyT0}}}}
	r := newAnomalyTestReader(t, db, port, newFakeLabelPorts())
	v, err := r.Read(inTenant(t), nil, ReadRequest{})
	if err == nil || v != nil || strings.Contains(err.Error(), "wait-cycle:abc") || !strings.Contains(err.Error(), "anomalies") {
		t.Errorf("stopping anomaly with another cause: value %v, error %v, want an error naming the block and not the key", v, err)
	}
}

func TestAnomalyBlockNarrowsToProject(t *testing.T) {
	obj := func(id string, p ids.ProjectID) AffectedFact {
		return AffectedFact{Object: ObjectRef{Kind: ObjectItem, ID: id, Project: p}}
	}
	port := &fakeAnomalies{facts: AnomalyFacts{Anomalies: []AnomalyFact{
		{Key: "own", Since: anomalyT0, Affected: []AffectedFact{obj("i1", "p1")}},
		{Key: "foreign", Since: anomalyT0.Add(time.Second), Affected: []AffectedFact{obj("i2", "p2")}},
		{Key: "service", Since: anomalyT0.Add(2 * time.Second), Affected: []AffectedFact{
			{Object: ObjectRef{Kind: ObjectSandbox}}, {Object: ObjectRef{Kind: ObjectSession, ID: "s1"}},
		}},
		{Key: "empty", Since: anomalyT0.Add(3 * time.Second)},
		{
			Key: "cross", Since: anomalyT0.Add(4 * time.Second), Known: &KnownMark{Reason: "r", At: anomalyT0},
			Affected: []AffectedFact{obj("i1", "p1"), obj("i2", "p2")},
		},
	}}}
	r := newAnomalyTestReader(t, sqlitetest.Open(t).DB(), port, anomalyLabelPorts())

	got := readAnomalies(t, r, ReadRequest{Project: "p1"})
	if want := []string{"own", "service", "empty", "cross"}; !slices.Equal(anomalyKeys(got), want) {
		t.Fatalf("keys %v, want %v", anomalyKeys(got), want)
	}
	if n := len(got.Anomalies[1].Affected); n != 2 {
		t.Errorf("service-level anomaly lists %d objects, want all 2", n)
	}
	cross := got.Anomalies[3]
	if len(cross.Affected) != 1 || cross.Affected[0].Object.ID != "i1" {
		t.Errorf("cross-project affected = %+v, want only i1", cross.Affected)
	}
	if !cross.Since.Equal(anomalyT0.Add(4*time.Second)) || cross.Known == nil {
		t.Errorf("cross-project anomaly changed: since %v known %v", cross.Since, cross.Known)
	}

	all := readAnomalies(t, r, ReadRequest{})
	if len(all.Anomalies) != 5 || len(all.Anomalies[4].Affected) != 2 {
		t.Errorf("without a project: %d anomalies, cross lists %d objects, want everything", len(all.Anomalies), len(all.Anomalies[4].Affected))
	}
}

func TestAnomalyBlockLabelsObjectsAndWaits(t *testing.T) {
	since := anomalyT0.Add(time.Minute)
	until := anomalyT0.Add(time.Hour)
	ref := func(k ObjectKind, id string) ObjectRef { return ObjectRef{Kind: k, ID: id, Project: "p1"} }
	late := anomalyT0.Add(2 * time.Minute)
	seg := ref(ObjectSegment, "sg1")
	port := &fakeAnomalies{facts: AnomalyFacts{Anomalies: []AnomalyFact{{
		Key: "stall:x", Since: anomalyT0,
		Affected: []AffectedFact{
			{Object: ref(ObjectSession, "s1")},
			{Object: ref(ObjectRun, "r1"), Since: &late},
			{Object: ref(ObjectAction, "a1"), Since: &since, LastError: "boom", Waiting: []WaitFact{
				{Kind: WaitSegment, Object: &seg, Step: "merge", Since: &since, Until: &until, Detail: "d"},
				{Kind: WaitUserPause},
			}},
			{Object: ref(ObjectItem, "i1"), Since: &since},
		},
	}}}}
	lp := anomalyLabelPorts()
	r := newAnomalyTestReader(t, sqlitetest.Open(t).DB(), port, lp)
	got := readAnomalies(t, r, ReadRequest{})

	aff := got.Anomalies[0].Affected
	var order []string
	for _, a := range aff {
		order = append(order, string(a.Object.Kind))
	}
	if want := []string{"action", "item", "run", "session"}; !slices.Equal(order, want) {
		t.Fatalf("affected order %v, want %v (by since, null last, then kind)", order, want)
	}
	if aff[0].Object.Item == nil || aff[0].Object.Item.ID != "i1" || aff[0].LastError != "boom" {
		t.Errorf("action = %+v, want the owning unit and the error", aff[0])
	}
	if aff[1].Object.Title != "Unit one" || aff[1].Object.Item == nil {
		t.Errorf("item = %+v, want its title", aff[1].Object)
	}
	if aff[2].Object.Session == nil || aff[2].Object.Session.ID != "s1" || aff[3].Object.Session == nil {
		t.Errorf("run and session objects = %+v, %+v, want the session label", aff[2].Object, aff[3].Object)
	}
	w := aff[0].Waiting
	if len(w) != 2 || w[0].Kind != WaitSegment || w[1].Kind != WaitUserPause {
		t.Fatalf("waiting = %+v, want the fact's order", w)
	}
	if w[0].Object == nil || w[0].Object.Kind != ObjectSegment || w[0].Object.Item == nil || w[0].Object.Item.ID != "i2" ||
		w[0].Step != "merge" || w[0].Detail != "d" || !w[0].Until.Equal(until) || !w[0].Since.Equal(since) {
		t.Errorf("wait with object = %+v", w[0])
	}
	if w[1].Object != nil || w[1].Until != nil {
		t.Errorf("wait without object = %+v", w[1])
	}
	for name, calls := range lp.calls() {
		if len(calls) > 1 {
			t.Errorf("port %s called %d times, want at most one for the block", name, len(calls))
		}
	}
	if n := len(lp.items.calls()); n != 1 {
		t.Errorf("Items called %d times, want 1", n)
	}
	if n := len(port.calls()); n != 1 {
		t.Errorf("CurrentAnomalies called %d times, want 1", n)
	}
}

func TestAnomalyBlockHidesSandboxIdentifier(t *testing.T) {
	long := strings.Repeat("line one\nline two\t", 100)
	sb := ObjectRef{Kind: ObjectSandbox, ID: "sbx-secret-1", Project: "p1"}
	port := &fakeAnomalies{facts: AnomalyFacts{Anomalies: []AnomalyFact{{
		Key: "sandbox-backend", Since: anomalyT0,
		Affected: []AffectedFact{{Object: sb, LastError: long, Waiting: []WaitFact{{Kind: WaitOther, Object: &sb}}}},
	}}}}
	lp := anomalyLabelPorts()
	r := newAnomalyTestReader(t, sqlitetest.Open(t).DB(), port, lp)
	got := readAnomalies(t, r, ReadRequest{})

	a := got.Anomalies[0].Affected[0]
	if a.Object.ID != "" || a.Object.Title != "" || a.Object.Kind != ObjectSandbox {
		t.Errorf("sandbox object = %+v, want no id and no title", a.Object)
	}
	if a.Waiting[0].Object == nil || a.Waiting[0].Object.ID != "" {
		t.Errorf("sandbox in a wait = %+v, want no id", a.Waiting[0].Object)
	}
	if n := len([]rune(a.LastError)); n > 500 || n < 400 || strings.ContainsAny(a.LastError, "\n\t") {
		t.Errorf("last_error has %d characters and %q, want one line of at most 500", n, a.LastError[:20])
	}
}

func TestAnomaliesReaderRequiresParts(t *testing.T) {
	_, err := newAnomaliesReader(nil, nil, nil)
	if err == nil {
		t.Fatal("newAnomaliesReader with no parts succeeded")
	}
	for _, want := range []string{"nil db", "nil anomalies", "nil labeler"} {
		if !strings.Contains(err.Error(), want) {
			t.Errorf("error %q does not name %q", err, want)
		}
	}
	if _, err := newAnomaliesReader(sqlitetest.Open(t).DB(), &fakeAnomalies{}, newFakeLabelPorts().labeler(t)); err != nil {
		t.Errorf("newAnomaliesReader with parts: %v", err)
	}

	boom := errors.New("boom")
	port := &fakeAnomalies{}
	port.fail = boom
	r := newAnomalyTestReader(t, sqlitetest.Open(t).DB(), port, newFakeLabelPorts())
	if _, err := r.Read(inTenant(t), nil, ReadRequest{}); !errors.Is(err, boom) || !strings.Contains(err.Error(), "anomalies") {
		t.Errorf("failed port: error %v, want one wrapping boom and naming the block", err)
	}
}
