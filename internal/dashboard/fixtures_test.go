package dashboard

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
)

var baseEventFixtures = []string{
	"snapshot.json", "snapshot-empty.json", "snapshot-all.json", "update.json", "message.json", "reply.json", "ping.json",
}

func readFixture(t *testing.T, path string) []byte {
	t.Helper()
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	for _, w := range []string{"stdout", "stderr", "password", "secret", "sandbox_id", "command_id"} {
		if bytes.Contains(bytes.ToLower(raw), []byte(w)) {
			t.Errorf("%s contains %q", path, w)
		}
	}
	return raw
}

func strictDecode(raw []byte, into any) error {
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.DisallowUnknownFields()
	if err := dec.Decode(into); err != nil {
		return err
	}
	if dec.More() {
		return errTrailing
	}
	return nil
}

var errTrailing = errors.New("data after the JSON value")

func sameJSON(t *testing.T, what string, a, b []byte) {
	t.Helper()
	var x, y any
	if err := json.Unmarshal(a, &x); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if err := json.Unmarshal(b, &y); err != nil {
		t.Fatalf("%s: %v", what, err)
	}
	if !reflect.DeepEqual(x, y) {
		t.Errorf("%s: re-encoding gives different JSON:\n got %s\nwant %s", what, b, a)
	}
}

// walk calls f for every member of every struct of this package inside v,
// with the member's path.
func walk(v reflect.Value, path string, f func(owner reflect.Type, name, path string, m reflect.Value)) {
	for v.Kind() == reflect.Pointer {
		if v.IsNil() {
			return
		}
		v = v.Elem()
	}
	switch {
	case v.Kind() == reflect.Slice:
		for i := range v.Len() {
			walk(v.Index(i), path+"[]", f)
		}
	case isOwnStruct(v.Type()):
		for i := range v.NumField() {
			if name := memberName(v.Type().Field(i)); name != "" {
				p := path + "." + name
				f(v.Type(), name, p, v.Field(i))
				walk(v.Field(i), p, f)
			}
		}
	}
}

// checkShape fails for a list member that is null and for a Date that is not
// a calendar day.
func checkShape(t *testing.T, what string, v any) {
	t.Helper()
	walk(reflect.ValueOf(v), what, func(_ reflect.Type, _, path string, m reflect.Value) {
		if m.Kind() == reflect.Slice && m.IsNil() {
			t.Errorf("%s is null, want a list", path)
		}
		if m.Kind() == reflect.Pointer && !m.IsNil() {
			m = m.Elem()
		}
		if m.Type() == reflect.TypeOf(Date("")) && m.String() != "" {
			if _, err := time.Parse(time.DateOnly, m.String()); err != nil {
				t.Errorf("%s: %v", path, err)
			}
		}
	})
}

func newEvent(name string) Event {
	switch name {
	case "snapshot":
		return &SnapshotEvent{}
	case "update":
		return &UpdateEvent{}
	case "message":
		return &MessageEvent{}
	case "reply":
		return &ReplyEvent{}
	case "ping":
		return &PingEvent{}
	}
	return nil
}

// decodeEventFixture decodes the fixture into its event and, for a snapshot
// or update, each block into its type. It returns every typed value that
// belongs to the event.
func decodeEventFixture(t *testing.T, path string) []any {
	t.Helper()
	raw := readFixture(t, path)
	var file struct {
		Event string          `json:"event"`
		Data  json.RawMessage `json:"data"`
	}
	if err := strictDecode(raw, &file); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	ev := newEvent(file.Event)
	if ev == nil {
		t.Fatalf("%s: unknown event %q", path, file.Event)
	}
	if err := strictDecode(file.Data, ev); err != nil {
		t.Fatalf("%s: %v", path, err)
	}
	name, data, err := Encode(ev)
	if err != nil || name != file.Event {
		t.Fatalf("%s: Encode = %q, %v", path, name, err)
	}
	sameJSON(t, path, file.Data, data)
	values := []any{ev}
	var blocks map[BlockName]json.RawMessage
	switch e := ev.(type) {
	case *SnapshotEvent:
		blocks = e.Blocks
		if len(blocks) != len(BlockNames()) {
			t.Errorf("%s: snapshot holds %d blocks, want %d", path, len(blocks), len(BlockNames()))
		}
	case *UpdateEvent:
		blocks = e.Blocks
	}
	for n, rawBlock := range blocks {
		b, ok := NewBlockValue(n)
		if !ok {
			t.Fatalf("%s: unknown block %q", path, n)
		}
		if err := strictDecode(rawBlock, b); err != nil {
			t.Fatalf("%s: block %s: %v", path, n, err)
		}
		again, err := json.Marshal(b)
		if err != nil {
			t.Fatal(err)
		}
		sameJSON(t, path+" block "+string(n), rawBlock, again)
		values = append(values, b)
	}
	for _, v := range values {
		checkShape(t, path, v)
		if u, ok := v.(*UnitsBlock); ok {
			for _, unit := range u.Units {
				if s, _ := StageOf(unit.Status); s != unit.Stage {
					t.Errorf("%s: unit %s status %s has stage %s, want %s", path, unit.ID, unit.Status, unit.Stage, s)
				}
			}
		}
	}
	return values
}

func eventFixtures(t *testing.T) []string {
	t.Helper()
	var paths []string
	err := filepath.WalkDir("testdata/events", func(p string, d fs.DirEntry, err error) error {
		if err == nil && !d.IsDir() && strings.HasSuffix(p, ".json") {
			paths = append(paths, p)
		}
		return err
	})
	if err != nil {
		t.Fatal(err)
	}
	return paths
}

var (
	usageDays       = []int{1, 7, 30}
	usageCategories = []UsageCategory{CategoryImplementation, CategoryReview, CategoryArchitect, CategoryCoordination}
	usageParts      = []UsagePart{PartTasks, PartJudgement, PartAssistant}
)

// checkRules fails for a decoded fixture value that breaks a rule of the
// contract the Go types cannot express.
func checkRules(t *testing.T, path string, values []any) {
	t.Helper()
	for _, v := range values {
		switch v := v.(type) {
		case *UsageBlock:
			checkUsage(t, path, v)
		case *SnapshotEvent:
			if v.Conversation != nil {
				checkOpenConversation(t, path, *v.Conversation)
			}
		}
	}
}

func checkUsage(t *testing.T, path string, u *UsageBlock) {
	t.Helper()
	days := []int{}
	for _, r := range u.Ranges {
		days = append(days, r.Days)
		where := fmt.Sprintf("%s: usage range of %d days", path, r.Days)
		if (r.Service == nil) == (r.Project == nil) {
			t.Errorf("%s: service set %v, project set %v, want exactly one", where, r.Service != nil, r.Project != nil)
		}
		checkCategories(t, where+" summary", r.Summary.Categories)
		for _, d := range r.Summary.PerDay {
			checkCategories(t, fmt.Sprintf("%s day %s", where, d.Date), d.Categories)
		}
		if r.Project == nil {
			continue
		}
		parts := []UsagePart{}
		for _, p := range r.Project.Parts {
			parts = append(parts, p.Part)
			checkCategories(t, fmt.Sprintf("%s part %s", where, p.Part), p.Categories)
		}
		if !slices.Equal(parts, usageParts) {
			t.Errorf("%s: parts %v, want %v", where, parts, usageParts)
		}
	}
	if !slices.Equal(days, usageDays) {
		t.Errorf("%s: usage ranges of %v days, want %v", path, days, usageDays)
	}
}

func checkCategories(t *testing.T, where string, cs []CategoryUsage) {
	t.Helper()
	got := []UsageCategory{}
	for _, c := range cs {
		got = append(got, c.Category)
	}
	if !slices.Equal(got, usageCategories) {
		t.Errorf("%s: categories %v, want %v", where, got, usageCategories)
	}
}

func checkOpenConversation(t *testing.T, path string, o OpenConversation) {
	t.Helper()
	if want := len(o.Entries) > 0 && o.Entries[0].No > 1; o.Earlier != want {
		t.Errorf("%s: conversation %s has earlier %v with %d entries, want %v", path, o.ID, o.Earlier, len(o.Entries), want)
	}
	if o.Gone && (len(o.Entries) > 0 || o.Live != nil) {
		t.Errorf("%s: gone conversation %s has %d entries and live %v, want none", path, o.ID, len(o.Entries), o.Live)
	}
}

// streamSnapshots names, for an update fixture, the snapshot fixture of the
// stream it continues.
var streamSnapshots = map[string]string{
	"testdata/events/update.json":           "testdata/events/snapshot.json",
	"testdata/events/usage/tasks-many.json": "testdata/events/snapshot.json",

	"testdata/events/usage/no-issue-back-filled.json": "testdata/events/snapshot.json",

	"testdata/events/work/update-deps.json": "testdata/events/work/snapshot-deps.json",

	"testdata/events/now/update-busy.json":  "testdata/events/now/snapshot-busy.json",
	"testdata/events/now/update-clear.json": "testdata/events/now/snapshot-clear.json",
}

// checkStream fails for a block of a fixture that does not fit the stream's
// project: usage must cover all projects without one and that project with
// one, and the objects whose project the wire states directly must belong to
// it. A nil project is a stream of all projects.
func checkStream(t *testing.T, path string, project *ids.ProjectID, values []any) {
	t.Helper()
	var owners []ids.ProjectID
	for _, v := range values {
		switch v := v.(type) {
		case *UsageBlock:
			for _, r := range v.Ranges {
				if (project != nil) != (r.Project != nil) || (project == nil) != (r.Service != nil) {
					t.Errorf("%s: usage range of %d days does not fit the stream project %v", path, r.Days, project)
				}
			}
		case *DispatchStopBlock:
			for _, r := range v.Reasons {
				for _, p := range r.Projects {
					owners = append(owners, p.Project)
				}
			}
		case *PendingBlock:
			for _, p := range v.Items {
				owners = append(owners, p.Target.Project)
			}
		case *DemandsBlock:
			for _, d := range v.Demands {
				owners = append(owners, d.Demand.Project)
			}
		case *UnitsBlock:
			for _, u := range v.Units {
				owners = append(owners, u.Project)
			}
		case *TrainBlock:
			for _, p := range v.Projects {
				owners = append(owners, p.Project)
			}
		case *RecentBlock:
			for _, e := range v.Events {
				owners = append(owners, e.Project)
			}
		case *ConversationsBlock:
			for _, c := range v.Conversations {
				if c.Project != "" {
					owners = append(owners, c.Project)
				}
			}
		}
	}
	if project == nil {
		return
	}
	for _, o := range owners {
		if o != *project {
			t.Errorf("%s: an object of project %s is in the stream of project %s", path, o, *project)
		}
	}
}

// TestEventFixturesMatchTypes checks that every event fixture decodes strictly
// into its types, re-encodes to the same JSON, keeps the rules of the contract
// on usage ranges and the open conversation, and fits the project of its
// stream.
func TestEventFixturesMatchTypes(t *testing.T) {
	paths := eventFixtures(t)
	for _, b := range baseEventFixtures {
		if !slices.Contains(paths, filepath.Join("testdata/events", b)) {
			t.Errorf("base fixture %s is missing", b)
		}
	}
	decoded := map[string][]any{}
	for _, p := range paths {
		decoded[p] = decodeEventFixture(t, p)
		checkRules(t, p, decoded[p])
	}
	for _, p := range paths {
		snapshot := p
		if s, ok := streamSnapshots[p]; ok {
			snapshot = s
		}
		if len(decoded[snapshot]) == 0 {
			t.Errorf("%s: no snapshot fixture %s", p, snapshot)
			continue
		}
		if s, ok := decoded[snapshot][0].(*SnapshotEvent); ok {
			checkStream(t, p, s.Project, decoded[p])
		}
	}
}

type httpOp struct{ req, resp reflect.Type }

var httpOps = map[string]httpOp{
	OpConversationCreate:  {reflect.TypeOf(CreateConversationBody{}), reflect.TypeOf(CreatedConversation{})},
	OpConversationEarlier: {nil, reflect.TypeOf(EarlierEntries{})},
	OpConversationSay:     {reflect.TypeOf(SayBody{}), reflect.TypeOf(SaidEntry{})},
	OpConversationDiscard: {reflect.TypeOf(DiscardBody{}), reflect.TypeOf(DiscardedConversation{})},
}

func TestHTTPFixturesMatchTypes(t *testing.T) {
	paths, err := filepath.Glob("testdata/http/*.json")
	if err != nil {
		t.Fatal(err)
	}
	succeeded := map[string]bool{}
	problems := map[string]bool{}
	for _, p := range paths {
		op, rest, _ := strings.Cut(strings.TrimSuffix(filepath.Base(p), ".json"), ".")
		status, name, isProblem := strings.Cut(rest, "-")
		code, err := strconv.Atoi(status)
		spec, known := httpOps[op]
		if err != nil || !known {
			t.Errorf("%s: name is not <operation id>.<status>[-<problem name>].json", p)
			continue
		}
		var file struct {
			Request  json.RawMessage `json:"request"`
			Response json.RawMessage `json:"response"`
		}
		if err := strictDecode(readFixture(t, p), &file); err != nil {
			t.Errorf("%s: %v", p, err)
			continue
		}
		if spec.req == nil {
			if string(file.Request) != "null" {
				t.Errorf("%s: request is %s, want null", p, file.Request)
			}
		} else {
			checkBody(t, p+" request", file.Request, spec.req)
		}
		if !isProblem {
			if code != 200 {
				t.Errorf("%s: a success fixture has status 200", p)
			}
			succeeded[op] = true
			checkBody(t, p+" response", file.Response, spec.resp)
			continue
		}
		var doc struct {
			Type   string `json:"type"`
			Title  string `json:"title"`
			Status int    `json:"status"`
			Detail string `json:"detail"`
		}
		if err := strictDecode(file.Response, &doc); err != nil {
			t.Errorf("%s: %v", p, err)
		}
		want, ok := ProblemStatus(doc.Type)
		if !ok || want != code || doc.Status != code || doc.Type != "dashboard."+name || doc.Title == "" {
			t.Errorf("%s: problem %+v does not match the name and ProblemStatus", p, doc)
		}
		problems[doc.Type] = true
	}
	for op := range httpOps {
		if !succeeded[op] {
			t.Errorf("no success fixture for %s", op)
		}
	}
	for _, typ := range []string{ProblemConversationNotFound, ProblemConversationDiscarded, ProblemProjectNotRegistered, ProblemInvalidRequest} {
		if !problems[typ] {
			t.Errorf("no fixture for problem type %s", typ)
		}
	}
}

func checkBody(t *testing.T, what string, raw json.RawMessage, typ reflect.Type) {
	t.Helper()
	v := reflect.New(typ)
	if err := strictDecode(raw, v.Interface()); err != nil {
		t.Errorf("%s: %v", what, err)
		return
	}
	again, err := json.Marshal(v.Interface())
	if err != nil {
		t.Fatal(err)
	}
	sameJSON(t, what, raw, again)
	checkShape(t, what, v.Interface())
}

// present records every member of every struct inside v that holds a value:
// not null, and not an empty string, list or map. A false or zero value of a
// boolean or number counts as a value.
func present(v any, seen map[string]bool) {
	walk(reflect.ValueOf(v), "", func(owner reflect.Type, name, _ string, m reflect.Value) {
		switch m.Kind() {
		case reflect.Pointer, reflect.Interface:
			if m.IsNil() {
				return
			}
		case reflect.Slice, reflect.Map, reflect.String:
			if m.Len() == 0 {
				return
			}
		}
		seen[owner.Name()+"."+name] = true
	})
}

// TestFixturesCoverEveryField checks that the event fixtures together give
// every member of the event and block types a value at least once.
func TestFixturesCoverEveryField(t *testing.T) {
	seen := map[string]bool{}
	for _, p := range eventFixtures(t) {
		for _, v := range decodeEventFixture(t, p) {
			present(v, seen)
		}
	}
	for _, key := range memberKeys(reachable(eventRoots())) {
		if !seen[key] {
			t.Errorf("no event fixture gives %s a value", key)
		}
	}
}
