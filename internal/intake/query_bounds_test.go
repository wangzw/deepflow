package intake

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

// queryBoundsLimit is the most bytes of an encoded answer of any query tool.
const queryBoundsLimit = 32 << 10

// queryBoundsBody fails the test unless rec is a 200 answer of at most
// queryBoundsLimit bytes, and returns it decoded.
func queryBoundsBody(t *testing.T, rec *httptest.ResponseRecorder) map[string]any {
	t.Helper()
	if rec.Code != http.StatusOK {
		t.Fatalf("status %d: %.200s", rec.Code, rec.Body)
	}
	raw := bytes.TrimSpace(rec.Body.Bytes())
	if len(raw) > queryBoundsLimit {
		t.Fatalf("answer has %d bytes, limit %d", len(raw), queryBoundsLimit)
	}
	var m map[string]any
	if err := json.Unmarshal(raw, &m); err != nil {
		t.Fatal(err)
	}
	return m
}

// queryBoundsPagedKind lists items in order and honours the limit and an
// offset cursor, like a real kind.
type queryBoundsPagedKind struct {
	desc  querykind.Descriptor
	items []querykind.Summary
}

func (k *queryBoundsPagedKind) Descriptor() querykind.Descriptor { return k.desc }

func (k *queryBoundsPagedKind) List(_ context.Context, _ *gorm.DB, req querykind.ListRequest) (querykind.Page, error) {
	from := 0
	if req.Cursor != "" {
		from, _ = strconv.Atoi(req.Cursor)
	}
	end := min(from+req.Limit, len(k.items))
	p := querykind.Page{Items: k.items[from:end], Total: len(k.items)}
	if end < len(k.items) {
		p.Next = strconv.Itoa(end)
	}
	return p, nil
}

func (k *queryBoundsPagedKind) Get(context.Context, *gorm.DB, string) (querykind.Record, error) {
	return nil, querykind.ErrNotFound
}

func TestQueryKindsReplyIsBounded(t *testing.T) {
	var kinds []querykind.Kind
	const n = 60
	for i := range n {
		d := queryFakeDescriptor("ledger", fmt.Sprintf("k%02d", i))
		for j := range 20 {
			d.Fields = append(d.Fields, querykind.Field{
				Name: fmt.Sprintf("f%02d", j), Type: querykind.FieldString, Description: strings.Repeat("d", 100),
			})
		}
		kinds = append(kinds, &queryDescriptorKind{desc: d})
	}
	reg, err := newQueryKindRegistry(kinds...)
	if err != nil {
		t.Fatal(err)
	}
	m := queryBoundsBody(t, serveTool(newTool(&fakeGuard{}, queryKindsOperation(), AudienceAll, queryKindsHandler(reg))))
	shown, _ := m["kinds"].([]any)
	omitted, _ := m["omitted"].([]any)
	if m["truncated"] != true || len(shown) == 0 || len(shown)+len(omitted) != n {
		t.Fatalf("truncated %v, %d kinds shown, %d omitted", m["truncated"], len(shown), len(omitted))
	}
	if first := omitted[0]; first != fmt.Sprintf("ledger.k%02d", len(shown)) {
		t.Fatalf("first omitted kind %v, want the one after the last shown", first)
	}
}

func TestQueryListReplyIsBounded(t *testing.T) {
	kind := &queryBoundsPagedKind{desc: queryFakeDescriptor("ledger", "items")}
	for i := range 100 {
		kind.items = append(kind.items, querykind.Summary{
			ID: fmt.Sprintf("i%03d", i), Title: strings.Repeat("世", 300), Status: "open", Time: time.Unix(0, 0),
		})
	}
	tl := queryListTool(t, &fakeGuard{}, kind)
	ctx := queryTestContext(t)

	m := queryBoundsBody(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "limit": 100}))
	items, _ := m["items"].([]any)
	if m["truncated"] != true || len(items) == 0 || len(items) >= 100 {
		t.Fatalf("truncated %v with %d items", m["truncated"], len(items))
	}
	if m["next"] != strconv.Itoa(len(items)) {
		t.Fatalf("next %v, want the cursor of the first cut item %d", m["next"], len(items))
	}
	if m["total"] != float64(100) {
		t.Fatalf("total %v", m["total"])
	}

	m2 := queryBoundsBody(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "limit": 100, "cursor": m["next"]}))
	items2, _ := m2["items"].([]any)
	if first := items2[0].(map[string]any)["id"]; first != fmt.Sprintf("i%03d", len(items)) {
		t.Fatalf("second page starts at %v", first)
	}
}

// queryBoundsGetDescriptor has text fields t0 to t4, a string and a number.
func queryBoundsGetDescriptor() querykind.Descriptor {
	d := queryFakeDescriptor("ledger", "items")
	for i := range 5 {
		d.Fields = append(d.Fields, querykind.Field{Name: fmt.Sprintf("t%d", i), Type: querykind.FieldText, Description: "Text."})
	}
	d.Fields = append(d.Fields,
		querykind.Field{Name: "extra", Type: querykind.FieldString, Description: "Big."},
		querykind.Field{Name: "n", Type: querykind.FieldInteger, Description: "Number."})
	return d
}

func TestQueryGetReplyIsBounded(t *testing.T) {
	rec := querykind.Record{"id": "i1", "body": "short", "extra": strings.Repeat("y", 40<<10), "n": 3}
	for i := range 5 {
		rec[fmt.Sprintf("t%d", i)] = strings.Repeat("z", 20<<10)
	}
	fake := &queryFakeKind{desc: queryBoundsGetDescriptor(), record: rec}
	tl := queryGetTool(t, &fakeGuard{}, fake)
	ctx := queryTestContext(t)

	m := queryBoundsBody(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "id": "i1"}))
	record, _ := m["record"].(map[string]any)
	cut, _ := m["truncated"].([]any)
	if len(cut) == 0 || record["id"] != "i1" || record["n"] != float64(3) {
		t.Fatalf("record %v cut %v", record, cut)
	}
	marked := map[string]map[string]any{}
	for _, c := range cut {
		e := c.(map[string]any)
		marked[e["field"].(string)] = e
	}
	if e := marked["extra"]; e == nil || e["omitted"] != true || record["extra"] != nil {
		t.Fatalf("the oversize string field is not marked as left out: %v", e)
	}
	for i := range 5 {
		name := fmt.Sprintf("t%d", i)
		e, s := marked[name], record[name]
		if e == nil || e["size"] != float64(20<<10) {
			t.Fatalf("%s: entry %v", name, e)
		}
		if str, ok := s.(string); ok && e["next"] != float64(len(str)) {
			t.Fatalf("%s: next %v, value has %d bytes", name, e["next"], len(str))
		}
	}

	// Text that JSON escapes to six bytes a character is bounded on reading on.
	fake.record = querykind.Record{"id": "i2", "t0": strings.Repeat("\x00", 20<<10)}
	m = queryBoundsBody(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "id": "i2", "field": "t0", "from": 0}))
	cut, _ = m["truncated"].([]any)
	if len(cut) != 1 || cut[0].(map[string]any)["size"] != float64(20<<10) {
		t.Fatalf("continuation cut %v", cut)
	}
}

func TestQueryOutputReplyIsBounded(t *testing.T) {
	ctx := queryTestContext(t)
	const from = 100
	for name, unit := range map[string]string{"newline": "\n", "quote": `"`, "control": "\x00", "invalid": "\xffa"} {
		t.Run(name, func(t *testing.T) {
			f := &queryOutputFake{chunk: QueryOutputChunk{
				Items: []QueryOutputItem{{Offset: from, Data: bytes.Repeat([]byte(unit), queryMaxOutput/len(unit))}},
				Next:  from + queryMaxOutput,
			}}
			tl := queryOutputTool(t, &fakeGuard{}, f)
			m := queryBoundsBody(t, queryPost(ctx, tl, map[string]any{"command": queryTestCommand, "from": from}))
			text, _ := m["text"].(string)
			consumed := len(text) // one raw byte per character, except an invalid byte, which shows as U+FFFD
			if name == "invalid" {
				consumed = len([]rune(text))
			}
			if m["truncated"] != true || m["ended"] != false || consumed == 0 || m["next"] != float64(from+consumed) {
				t.Fatalf("truncated %v ended %v next %v, text of %d raw bytes", m["truncated"], m["ended"], m["next"], consumed)
			}
		})
	}

	t.Run("gaps", func(t *testing.T) {
		var items []QueryOutputItem
		for i := range 150 {
			items = append(items, QueryOutputItem{Gap: &QueryGap{From: int64(2 * i), To: int64(2*i + 1)}})
		}
		items = append(items, QueryOutputItem{Offset: 300, Data: []byte("x")})
		f := &queryOutputFake{chunk: QueryOutputChunk{Items: items, Next: 301, Ended: true}}
		m := queryBoundsBody(t, queryPost(ctx, queryOutputTool(t, &fakeGuard{}, f), map[string]any{"run": queryTestRun}))
		if gaps, _ := m["gaps"].([]any); len(gaps) != 100 || m["next"] != float64(200) || m["truncated"] != true || m["ended"] != false {
			t.Fatalf("gaps %d next %v truncated %v ended %v", len(gaps), m["next"], m["truncated"], m["ended"])
		}
	})

	t.Run("log", func(t *testing.T) {
		rec := bytes.Repeat([]byte{0}, 3000)
		f := &queryOutputFake{page: QueryLogPage{Items: []QueryLogItem{
			{Position: "p0", Record: rec}, {Position: "p1", Record: rec}, {Position: "p2", Record: rec},
		}, Next: "p3", AtEnd: true}}
		tl := queryOutputTool(t, &fakeGuard{}, f)
		m := queryBoundsBody(t, queryPost(ctx, tl, map[string]any{"log": true}))
		if text, _ := m["text"].(string); len(text) != 3001 || m["next_position"] != "p1" || m["truncated"] != true || m["ended"] != false {
			t.Fatalf("text %d bytes next_position %v truncated %v ended %v", len(text), m["next_position"], m["truncated"], m["ended"])
		}

		f.page = QueryLogPage{Items: []QueryLogItem{{Position: "q0", Record: bytes.Repeat([]byte{0}, 20000)}}, Next: "q1", AtEnd: true}
		m = queryBoundsBody(t, queryPost(ctx, tl, map[string]any{"log": true}))
		if m["truncated"] != true || m["ended"] != false {
			t.Fatalf("one oversize record: truncated %v ended %v", m["truncated"], m["ended"])
		}
	})
}

func TestQueryOverviewCutsTitlesAndSummaries(t *testing.T) {
	long := strings.Repeat("世", 300)
	f := &queryOverviewFake{
		pending:   []QueryPending{{ID: "p1", Title: long}},
		anomalies: []QueryAnomaly{{Key: "a1", Summary: long}},
	}
	tl := queryOverviewTool(t, &fakeGuard{}, f)
	m := queryBoundsBody(t, queryPost(queryTestContext(t), tl, map[string]any{}))
	title := m["pending"].(map[string]any)["items"].([]any)[0].(map[string]any)["title"].(string)
	summary := m["anomalies"].(map[string]any)["items"].([]any)[0].(map[string]any)["summary"].(string)
	for name, s := range map[string]string{"title": title, "summary": summary} {
		if want := queryCut(long, queryMaxTitle); s != want || len([]rune(s)) != queryMaxTitle {
			t.Errorf("%s has %d characters, want %d ending in an ellipsis", name, len([]rune(s)), queryMaxTitle)
		}
	}
}

func TestQueryOverviewMarksCutLists(t *testing.T) {
	f := &queryOverviewFake{
		states:    make([]QueryStateCount, 150),
		dispatch:  make([]QueryDispatch, 150),
		pending:   make([]QueryPending, 150),
		anomalies: make([]QueryAnomaly, 150),
		waiting:   make([]QueryWaitingUnit, 100),
		totals:    map[string]int{"WaitingUnits": 400},
	}
	tl := queryOverviewTool(t, &fakeGuard{}, f)
	m := queryBoundsBody(t, queryPost(queryTestContext(t), tl, map[string]any{}))
	for _, k := range []string{"states", "dispatch"} {
		if l, _ := m[k].([]any); len(l) != 100 || m[k+"_truncated"] != true {
			t.Errorf("%s: %d entries, %s_truncated %v", k, len(l), k, m[k+"_truncated"])
		}
	}
	for _, k := range []string{"pending", "anomalies", "waiting"} {
		l := m[k].(map[string]any)
		if items, _ := l["items"].([]any); len(items) != 100 || l["truncated"] != true {
			t.Errorf("%s: %d items, truncated %v", k, len(items), l["truncated"])
		}
	}

	f = &queryOverviewFake{states: make([]QueryStateCount, 3)}
	m = queryBoundsBody(t, queryPost(queryTestContext(t), queryOverviewTool(t, &fakeGuard{}, f), map[string]any{}))
	if _, ok := m["states_truncated"]; ok || m["truncated"] != nil {
		t.Errorf("an uncut answer carries a marker: %v", m)
	}
}

func TestQueryOverviewReplyIsBounded(t *testing.T) {
	title := strings.Repeat("世", 300)
	f := &queryOverviewFake{
		pending:   make([]QueryPending, 100),
		anomalies: make([]QueryAnomaly, 100),
		waiting:   make([]QueryWaitingUnit, 100),
	}
	for i := range 100 {
		f.pending[i] = QueryPending{ID: fmt.Sprintf("p%d", i), Title: title}
		f.anomalies[i] = QueryAnomaly{Key: fmt.Sprintf("a%d", i), Summary: title}
		f.waiting[i] = QueryWaitingUnit{Waits: []string{title}}
	}
	m := queryBoundsBody(t, queryPost(queryTestContext(t), queryOverviewTool(t, &fakeGuard{}, f), map[string]any{}))
	if m["truncated"] != true {
		t.Fatalf("truncated %v", m["truncated"])
	}
	cut := 0
	for _, k := range []string{"pending", "anomalies", "waiting"} {
		l := m[k].(map[string]any)
		items, _ := l["items"].([]any)
		if l["total"] != float64(100) {
			t.Errorf("%s total %v", k, l["total"])
		}
		if len(items) < 100 {
			cut++
			if l["truncated"] != true {
				t.Errorf("%s lost entries without its marker", k)
			}
		}
	}
	if cut == 0 {
		t.Fatal("no list lost entries")
	}
}

func TestProjectFilesKindHidesPortErrorText(t *testing.T) {
	fake := queryFilesNewFake()
	fake.err = fmt.Errorf("%w: /srv/host/secret/project", ErrQueryPathRefused)
	tl := queryListTool(t, &fakeGuard{}, queryProjectFilesKind(fake))
	rec := queryPost(queryTestContext(t), tl, map[string]any{
		"kind": queryProjectFilesName, "filter": map[string]any{"project": queryFilesProject, "dir": "plans"},
	})
	status, typ, detail := queryProblem(t, rec)
	if status != http.StatusUnprocessableEntity || typ != "intake.invalid-filter" {
		t.Fatalf("got %d %q", status, typ)
	}
	if strings.Contains(detail, "/srv/host") || strings.Contains(detail, "secret") || !strings.Contains(detail, "plans") {
		t.Fatalf("detail %q leaks the port's error or lost the caller's directory", detail)
	}

	k := queryProjectFilesKind(fake)
	_, err := k.List(queryTestContext(t), nil, querykind.ListRequest{Filter: map[string]any{"project": queryFilesProject, "dir": "plans"}, Limit: 5})
	if !errors.Is(err, querykind.ErrInvalidFilter) || !errors.Is(err, ErrQueryPathRefused) {
		t.Fatalf("the error chain lost a cause: %v", err)
	}
}
