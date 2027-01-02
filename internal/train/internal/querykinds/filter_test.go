package querykinds

import (
	"context"
	"errors"
	"reflect"
	"strconv"
	"strings"
	"testing"
	"time"

	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/base/querykind"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
)

const (
	someProject  = ids.ProjectID("00000000-0000-4000-8000-00000000000a")
	otherProject = ids.ProjectID("00000000-0000-4000-8000-00000000000b")
)

// wantKeyError fails the test unless err wraps querykind.ErrInvalidFilter and
// names key.
func wantKeyError(t *testing.T, what string, err error, key string) {
	t.Helper()
	if !errors.Is(err, querykind.ErrInvalidFilter) || !strings.Contains(err.Error(), strconv.Quote(key)) {
		t.Errorf("%s: error %v; want ErrInvalidFilter naming %q", what, err, key)
	}
}

// TestFilterDecoding checks that filter values become store filter fields:
// strings and canonical ids one or many, an absent key no condition and an
// empty array an empty list, booleans and RFC 3339 times in UTC, and that a
// value of another form is ErrInvalidFilter naming its key.
func TestFilterDecoding(t *testing.T) {
	filter := map[string]any{
		"target":   "main",
		"targets":  []any{"main", ""},
		"none":     []any{},
		"state":    []any{"queued", "on-train"},
		"project":  string(someProject),
		"projects": []any{string(someProject), string(otherProject)},
		"yes":      true,
		"no":       false,
		"since":    "2027-01-01T08:30:00+08:00",
	}

	strs := func(key string) []string {
		got, err := filterStrings[string](filter, key)
		if err != nil {
			t.Errorf("filterStrings(%q): %v", key, err)
		}
		return got
	}
	if got := strs("target"); !reflect.DeepEqual(got, []string{"main"}) {
		t.Errorf("one string = %q, want [main]", got)
	}
	if got := strs("targets"); !reflect.DeepEqual(got, []string{"main", ""}) {
		t.Errorf("an array of strings = %q, want [main \"\"]", got)
	}
	if got := strs("none"); got == nil || len(got) != 0 {
		t.Errorf("an empty array = %#v, want an empty list that is not nil", got)
	}
	if got := strs("absent"); got != nil {
		t.Errorf("an absent key = %#v, want nil", got)
	}
	states, err := filterStrings[train.EntryState](filter, "state")
	if err != nil || !reflect.DeepEqual(states, []train.EntryState{train.EntryQueued, train.EntryOnTrain}) {
		t.Errorf("enumerated values = %q, %v; want queued and on-train", states, err)
	}

	projects, err := filterIDs[ids.ProjectID](filter, "project")
	if err != nil || !reflect.DeepEqual(projects, []ids.ProjectID{someProject}) {
		t.Errorf("one id = %q, %v; want [%s]", projects, err, someProject)
	}
	projects, err = filterIDs[ids.ProjectID](filter, "projects")
	if err != nil || !reflect.DeepEqual(projects, []ids.ProjectID{someProject, otherProject}) {
		t.Errorf("an array of ids = %q, %v; want both", projects, err)
	}
	if projects, err = filterIDs[ids.ProjectID](filter, "absent"); projects != nil || err != nil {
		t.Errorf("an absent id key = %#v, %v; want nil, nil", projects, err)
	}
	if projects, err = filterIDs[ids.ProjectID](filter, "none"); projects == nil || len(projects) != 0 || err != nil {
		t.Errorf("an empty id array = %#v, %v; want an empty list that is not nil", projects, err)
	}

	for key, want := range map[string]bool{"yes": true, "no": false} {
		got, boolErr := filterBool(filter, key)
		if boolErr != nil || got == nil || *got != want {
			t.Errorf("filterBool(%q) = %v, %v; want %t", key, got, boolErr, want)
		}
	}
	if got, boolErr := filterBool(filter, "absent"); got != nil || boolErr != nil {
		t.Errorf("filterBool of an absent key = %v, %v; want nil, nil", got, boolErr)
	}

	since, err := filterTime(filter, "since")
	if want := time.Date(2027, 1, 1, 0, 30, 0, 0, time.UTC); err != nil || !since.Equal(want) || since.Location() != time.UTC {
		t.Errorf("filterTime = %v, %v; want %v in UTC", since, err, want)
	}
	if got, err := filterTime(filter, "absent"); !got.IsZero() || err != nil {
		t.Errorf("filterTime of an absent key = %v, %v; want the zero time", got, err)
	}

	bad := map[string]any{
		"number":      1.0,
		"mixed":       []any{"main", 2.0},
		"upper":       strings.ToUpper(string(someProject)),
		"short":       string(someProject[:35]),
		"empty":       "",
		"one bad":     []any{string(someProject), "project-b"},
		"text":        "true",
		"not a time":  "yesterday",
		"no timezone": "2027-01-01T08:30:00",
	}
	for _, key := range []string{"number", "mixed"} {
		_, err := filterStrings[string](bad, key)
		wantKeyError(t, "filterStrings("+key+")", err, key)
	}
	for _, key := range []string{"number", "mixed", "upper", "short", "empty", "one bad"} {
		got, err := filterIDs[ids.ProjectID](bad, key)
		wantKeyError(t, "filterIDs("+key+")", err, key)
		if got != nil {
			t.Errorf("filterIDs(%q) = %q with an error, want nil", key, got)
		}
	}
	for _, key := range []string{"number", "text"} {
		_, err := filterBool(bad, key)
		wantKeyError(t, "filterBool("+key+")", err, key)
	}
	for _, key := range []string{"number", "not a time", "no timezone"} {
		_, err := filterTime(bad, key)
		wantKeyError(t, "filterTime("+key+")", err, key)
	}
}

// TestRecordIDs checks that a record id is the canonical project id and the
// rest after the first slash, kept whole with its slashes, that a number is
// only its canonical decimal text, and that a malformed id is ErrNotFound.
func TestRecordIDs(t *testing.T) {
	p := string(someProject)
	for _, c := range []struct {
		parts []string
		id    string
		rest  string
	}{
		{[]string{"7"}, p + "/7", "7"},
		{[]string{"build/5/basic-check"}, p + "/build/5/basic-check", "build/5/basic-check"},
		{[]string{"b1", "d2"}, p + "/b1/d2", "b1/d2"},
	} {
		id := recordID(someProject, c.parts...)
		if id != c.id {
			t.Errorf("recordID(%q) = %q, want %q", c.parts, id, c.id)
		}
		project, rest, err := splitRecordID(id)
		if err != nil || project != someProject || rest != c.rest {
			t.Errorf("splitRecordID(%q) = %q, %q, %v; want %s and %q", id, project, rest, err, someProject, c.rest)
		}
	}
	for _, id := range []string{
		"", "7", p, p + "/", "/7", "//7", strings.ToUpper(p) + "/7", p[1:] + "/7", p + "x/7", " " + p + "/7", "project-a/7",
	} {
		if project, rest, err := splitRecordID(id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("splitRecordID(%q) = %q, %q, %v; want ErrNotFound", id, project, rest, err)
		}
	}

	if project, err := projectIDOf(p); err != nil || project != someProject {
		t.Errorf("projectIDOf(%q) = %q, %v; want the project", p, project, err)
	}
	for _, id := range []string{"", p + "/7", strings.ToUpper(p), p[1:], "project-a"} {
		if project, err := projectIDOf(id); !errors.Is(err, querykind.ErrNotFound) {
			t.Errorf("projectIDOf(%q) = %q, %v; want ErrNotFound", id, project, err)
		}
	}

	for text, want := range map[string]int64{"1": 1, "42": 42, "9223372036854775807": 9223372036854775807} {
		if n, ok := numberOf(text); !ok || n != want {
			t.Errorf("numberOf(%q) = %d, %t; want %d", text, n, ok, want)
		}
	}
	for _, text := range []string{"", "0", "-1", "+1", "01", " 1", "1 ", "1.0", "1e3", "x", "9223372036854775808"} {
		if n, ok := numberOf(text); ok {
			t.Errorf("numberOf(%q) = %d, true; want false", text, n)
		}
	}
}

// txRecorder is a ReadRepository whose ReadOnly hands fn the transaction
// tx, or fails with err, and counts its calls. Its other reads are not
// implemented.
type txRecorder struct {
	store.ReadRepository
	tx    *gorm.DB
	err   error
	calls int
}

func (r *txRecorder) ReadOnly(_ context.Context, fn func(tx *gorm.DB) error) error {
	r.calls++
	if r.err != nil {
		return r.err
	}
	return fn(r.tx)
}

// TestInTx checks that a caller's tx is used as given, that a nil tx runs
// everything in one ReadOnly call of the store, and that the errors of fn
// and of ReadOnly come back unchanged.
func TestInTx(t *testing.T) {
	fnErr, beginErr := errors.New("fn failed"), errors.New("begin failed")
	callers, stores := &gorm.DB{}, &gorm.DB{}

	rec := &txRecorder{tx: stores}
	var got []*gorm.DB
	fn := func(tx *gorm.DB) error {
		got = append(got, tx)
		return fnErr
	}
	if err := inTx(t.Context(), rec, callers, fn); !errors.Is(err, fnErr) || rec.calls != 0 || len(got) != 1 || got[0] != callers {
		t.Errorf("with a caller's tx: error %v, %d ReadOnly calls, fn saw %v; want fn's error, 0 calls, the caller's tx once", err, rec.calls, got)
	}

	got = nil
	err := inTx(t.Context(), rec, nil, func(tx *gorm.DB) error {
		got = append(got, tx)
		return nil
	})
	if err != nil || rec.calls != 1 || len(got) != 1 || got[0] != stores {
		t.Errorf("with a nil tx: error %v, %d ReadOnly calls, fn saw %v; want nil, 1 call, the store's tx once", err, rec.calls, got)
	}

	if err := inTx(t.Context(), rec, nil, fn); !errors.Is(err, fnErr) {
		t.Errorf("with a nil tx and a failing fn: error %v, want fn's error", err)
	}
	got = nil
	failing := &txRecorder{err: beginErr}
	if err := inTx(t.Context(), failing, nil, fn); !errors.Is(err, beginErr) || len(got) != 0 {
		t.Errorf("with a failing ReadOnly: error %v, fn ran %d times; want ReadOnly's error and fn not run", err, len(got))
	}
}
