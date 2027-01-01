package intake

import (
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/base/querykind"
)

func queryGetTool(t *testing.T, g toolGuard, kinds ...querykind.Kind) tool {
	t.Helper()
	reg, err := newQueryKindRegistry(kinds...)
	if err != nil {
		t.Fatal(err)
	}
	return newTool(g, queryGetOperation(), AudienceAll, queryGetHandler(queryTestDB(t), reg))
}

type queryGetAnswer struct {
	Record    map[string]any   `json:"record"`
	Truncated []queryTruncated `json:"truncated"`
}

func queryGetDecode(t *testing.T, code int, body []byte) queryGetAnswer {
	t.Helper()
	if code != http.StatusOK {
		t.Fatalf("status %d: %s", code, body)
	}
	var a queryGetAnswer
	if err := json.Unmarshal(body, &a); err != nil {
		t.Fatal(err)
	}
	return a
}

func TestQueryGetTruncatesTextFields(t *testing.T) {
	long := strings.Repeat("数据", 10<<10/3) // 3-byte runes, about 20 KiB
	fake := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items"), record: querykind.Record{
		"id": "i1", "body": long,
	}}
	tl := queryGetTool(t, &fakeGuard{}, fake)
	rec := queryPost(queryTestContext(t), tl, map[string]any{"kind": "ledger.items", "id": "i1"})
	a := queryGetDecode(t, rec.Code, rec.Body.Bytes())

	if a.Record["id"] != "i1" {
		t.Fatalf("non-text field changed: %v", a.Record["id"])
	}
	body, _ := a.Record["body"].(string)
	if len(body) == 0 || len(body) > 8<<10 || !utf8.ValidString(body) || !strings.HasPrefix(long, body) {
		t.Fatalf("body has %d bytes, valid=%v", len(body), utf8.ValidString(body))
	}
	if len(a.Truncated) != 1 {
		t.Fatalf("truncated %+v", a.Truncated)
	}
	if got := a.Truncated[0]; got.Field != "body" || got.Size != len(long) || got.Next != len(body) {
		t.Fatalf("truncated entry %+v, want size %d next %d", got, len(long), len(body))
	}

	fake.record = querykind.Record{"id": "i2", "body": "short"}
	rec = queryPost(queryTestContext(t), tl, map[string]any{"kind": "ledger.items", "id": "i2"})
	a = queryGetDecode(t, rec.Code, rec.Body.Bytes())
	if a.Record["body"] != "short" || len(a.Truncated) != 0 || !strings.Contains(rec.Body.String(), `"truncated":[]`) {
		t.Fatalf("short record changed: %s", rec.Body)
	}
}

func TestQueryGetContinuesField(t *testing.T) {
	long := strings.Repeat("a数", 9000) // 36000 bytes
	fake := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items"), record: querykind.Record{"id": "i1", "body": long}}
	tl := queryGetTool(t, &fakeGuard{}, fake)
	ctx := queryTestContext(t)

	rec := queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "id": "i1"})
	a := queryGetDecode(t, rec.Code, rec.Body.Bytes())
	got := a.Record["body"].(string)
	next := a.Truncated[0].Next
	for len(a.Truncated) > 0 {
		rec = queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "id": "i1", "field": "body", "from": next})
		a = queryGetDecode(t, rec.Code, rec.Body.Bytes())
		if len(a.Record) != 1 {
			t.Fatalf("continuation holds %d fields", len(a.Record))
		}
		got += a.Record["body"].(string)
		if len(a.Truncated) > 0 {
			next = a.Truncated[0].Next
		}
	}
	if got != long {
		t.Fatalf("reassembled %d bytes, want %d", len(got), len(long))
	}

	for name, body := range map[string]map[string]any{
		"inside a character": {"field": "body", "from": 2},
		"beyond the value":   {"field": "body", "from": len(long) + 1},
		"negative":           {"field": "body", "from": -1},
		"not a text field":   {"field": "id", "from": 0},
		"unknown field":      {"field": "nope", "from": 0},
		"from without field": {"from": 3},
	} {
		body["kind"], body["id"] = "ledger.items", "i1"
		status, typ, _ := queryProblem(t, queryPost(ctx, tl, body))
		if status != http.StatusUnprocessableEntity || typ != "intake.invalid-request" {
			t.Errorf("%s: got %d %q", name, status, typ)
		}
	}
}

func TestQueryGetNotFoundAndOversize(t *testing.T) {
	fake := &queryFakeKind{desc: queryFakeDescriptor("ledger", "items")}
	g := &fakeGuard{}
	tl := queryGetTool(t, g, fake)
	ctx := queryTestContext(t)

	fake.err = errors.Join(errors.New("row gone"), querykind.ErrNotFound)
	status, typ, _ := queryProblem(t, queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "id": "x"}))
	if status != http.StatusNotFound || typ != "intake.not-found" {
		t.Fatalf("not found gave %d %q", status, typ)
	}

	fake.err = nil
	fake.record = querykind.Record{"id": "i1", "body": "x", "extra": strings.Repeat("y", 40<<10)}
	rec := queryPost(ctx, tl, map[string]any{"kind": "ledger.items", "id": "i1"})
	a := queryGetDecode(t, rec.Code, rec.Body.Bytes())
	if _, ok := a.Record["extra"]; ok || len(a.Truncated) != 1 || !a.Truncated[0].Omitted || a.Truncated[0].Field != "extra" {
		t.Fatalf("oversize record %v, truncated %+v: want the big value left out and listed", a.Record, a.Truncated)
	}

	status, typ, _ = queryProblem(t, queryPost(ctx, tl, map[string]any{"kind": "nope.nope", "id": "i1"}))
	if status != http.StatusNotFound || typ != "intake.unknown-kind" {
		t.Fatalf("unknown kind gave %d %q", status, typ)
	}
}
