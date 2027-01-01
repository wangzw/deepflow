package dashboard

import (
	"encoding/json"
	"flag"
	"fmt"
	"maps"
	"os"
	"reflect"
	"regexp"
	"slices"
	"sort"
	"strings"
	"testing"
	"time"
)

var update = flag.Bool("update", false, "rewrite testdata/fields.golden")

const goldenPath = "testdata/fields.golden"

// goldenLine is the form of a line of fields.golden: a JSON member path from
// an event name or an operation's request or response, with "[]" for the
// elements of a list, and the JSON kind of the value there.
var goldenLine = regexp.MustCompile(`^[a-z][a-z0-9_]*(\.[a-z][a-z0-9_]*|\[\])* (nullable )?(object|array|string|number|boolean)$`)

// eventRoots are the types the five events are decoded into, and the ten
// block types their blocks hold.
func eventRoots() []reflect.Type {
	roots := []reflect.Type{
		reflect.TypeOf(SnapshotEvent{}), reflect.TypeOf(UpdateEvent{}), reflect.TypeOf(MessageEvent{}),
		reflect.TypeOf(ReplyEvent{}), reflect.TypeOf(PingEvent{}),
	}
	for _, n := range BlockNames() {
		v, _ := NewBlockValue(n)
		roots = append(roots, reflect.TypeOf(v).Elem())
	}
	return roots
}

func httpRoots() []reflect.Type {
	var roots []reflect.Type
	for _, v := range []any{
		CreateConversationBody{},
		CreatedConversation{},
		EarlierEntries{},
		SayBody{},
		SaidEntry{},
		DiscardBody{},
		DiscardedConversation{},
	} {
		roots = append(roots, reflect.TypeOf(v))
	}
	return roots
}

// memberName returns the JSON name of f, or "" when f is not a member.
func memberName(f reflect.StructField) string {
	tag := f.Tag.Get("json")
	if tag == "-" || !f.IsExported() {
		return ""
	}
	name, _, _ := strings.Cut(tag, ",")
	if name == "" {
		panic(fmt.Sprintf("member %s has no json name", f.Name))
	}
	return name
}

func isOwnStruct(t reflect.Type) bool {
	return t.Kind() == reflect.Struct && t.PkgPath() == reflect.TypeOf(Ref{}).PkgPath()
}

// reachable returns the struct types of this package that roots contain,
// roots included, keyed by name.
func reachable(roots []reflect.Type) map[string]reflect.Type {
	out := map[string]reflect.Type{}
	var visit func(t reflect.Type)
	visit = func(t reflect.Type) {
		for t.Kind() == reflect.Pointer || t.Kind() == reflect.Slice {
			t = t.Elem()
		}
		if !isOwnStruct(t) || out[t.Name()] != nil {
			return
		}
		out[t.Name()] = t
		for i := range t.NumField() {
			if memberName(t.Field(i)) != "" {
				visit(t.Field(i).Type)
			}
		}
	}
	for _, r := range roots {
		visit(r)
	}
	return out
}

// memberKeys returns "Type.name" for every member of the types, sorted by
// type name and in declaration order within a type.
func memberKeys(types map[string]reflect.Type) []string {
	names := make([]string, 0, len(types))
	for n := range types {
		names = append(names, n)
	}
	sort.Strings(names)
	var keys []string
	for _, n := range names {
		t := types[n]
		for i := range t.NumField() {
			if name := memberName(t.Field(i)); name != "" {
				keys = append(keys, n+"."+name)
			}
		}
	}
	return keys
}

var (
	timeType   = reflect.TypeFor[time.Time]()
	rawType    = reflect.TypeFor[json.RawMessage]()
	blocksType = reflect.TypeFor[map[BlockName]json.RawMessage]()
)

// fieldPaths returns the lines of fields.golden: every JSON member path of the
// five events and of the request and response bodies of the HTTP operations,
// each followed by the JSON kind of its value.
func fieldPaths() []string {
	var lines []string
	for _, e := range []Event{SnapshotEvent{}, UpdateEvent{}, MessageEvent{}, ReplyEvent{}, PingEvent{}} {
		lines = describe(lines, e.EventName(), reflect.TypeOf(e))
	}
	for _, op := range slices.Sorted(maps.Keys(httpOps)) {
		if req := httpOps[op].req; req != nil {
			lines = describe(lines, op+".request", req)
		}
		lines = describe(lines, op+".response", httpOps[op].resp)
	}
	return lines
}

// describe appends the line of path, whose value has Go type t, and the lines
// of the members and list elements inside it. A blocks map holds the ten
// blocks, each under its name.
func describe(lines []string, path string, t reflect.Type) []string {
	nullable := ""
	if t.Kind() == reflect.Pointer {
		nullable, t = "nullable ", t.Elem()
	}
	line := func(kind string) []string { return append(lines, path+" "+nullable+kind) }
	switch {
	case t == timeType:
		return line("string")
	case t == blocksType:
		lines = line("object")
		for _, n := range BlockNames() {
			v, _ := NewBlockValue(n)
			lines = describe(lines, path+"."+string(n), reflect.TypeOf(v).Elem())
		}
		return lines
	case t == rawType:
		panic(fmt.Sprintf("%s: raw JSON outside a blocks map", path))
	case t.Kind() == reflect.Slice:
		lines = line("array")
		return describe(lines, path+"[]", t.Elem())
	case isOwnStruct(t):
		lines = line("object")
		for i := range t.NumField() {
			if name := memberName(t.Field(i)); name != "" {
				lines = describe(lines, path+"."+name, t.Field(i).Type)
			}
		}
		return lines
	}
	switch t.Kind() {
	case reflect.String:
		return line("string")
	case reflect.Bool:
		return line("boolean")
	case reflect.Int, reflect.Int32, reflect.Int64, reflect.Uint32, reflect.Uint64, reflect.Float64:
		return line("number")
	}
	panic(fmt.Sprintf("%s: no JSON kind for %s", path, t))
}

func allTypes() map[string]reflect.Type {
	all := reachable(eventRoots())
	for n, t := range reachable(httpRoots()) {
		all[n] = t
	}
	return all
}

// allowedNames are members whose names contain a denied word for a reason
// other than what the word denies.
var allowedNames = map[string]string{
	"TokenCounts.output": "output tokens are a count, not command output",
}

// denied reports why the JSON member name may not appear on the page.
func denied(name string) string {
	words := strings.Split(name, "_")
	for i, w := range words {
		switch w {
		case "sandbox", "command", "stdout", "stderr", "output", "secret", "password":
			return w
		case "credential", "credentials":
			if name != "credential_names" {
				return w
			}
		case "token":
			if i+1 < len(words) && words[i+1] == "value" {
				return "token value"
			}
		}
	}
	return ""
}

// TestEventFieldsWhitelisted checks that the JSON member paths of the events
// and the HTTP bodies equal fields.golden and that no member has a name the
// page must never carry.
func TestEventFieldsWhitelisted(t *testing.T) {
	got := strings.Join(fieldPaths(), "\n") + "\n"
	if *update {
		if err := os.WriteFile(goldenPath, []byte(got), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	want, err := os.ReadFile(goldenPath)
	if err != nil {
		t.Fatal(err)
	}
	for _, l := range strings.Split(strings.TrimSuffix(string(want), "\n"), "\n") {
		if !goldenLine.MatchString(l) {
			t.Errorf("%s: line %q is not a JSON member path and its JSON kind", goldenPath, l)
		}
	}
	if string(want) != got {
		gl, wl := strings.Split(got, "\n"), strings.Split(string(want), "\n")
		for _, l := range gl {
			if !slices.Contains(wl, l) {
				t.Errorf("member not in %s: %s", goldenPath, l)
			}
		}
		for _, l := range wl {
			if !slices.Contains(gl, l) {
				t.Errorf("member in %s but not in the types: %s", goldenPath, l)
			}
		}
		t.Fatalf("%s differs from the types; review the change and rerun with -update", goldenPath)
	}
	for _, key := range memberKeys(allTypes()) {
		_, name, _ := strings.Cut(key, ".")
		if w := denied(name); w != "" && allowedNames[key] == "" {
			t.Errorf("member %s names %q, which the page must never carry", key, w)
		}
	}
}

func TestHTMLFieldsNamed(t *testing.T) {
	html := reflect.TypeOf(HTML(""))
	for _, ty := range allTypes() {
		for i := range ty.NumField() {
			f := ty.Field(i)
			name := memberName(f)
			if name == "" {
				continue
			}
			named := name == "html" || strings.HasSuffix(name, "_html")
			if isHTML := f.Type == html; isHTML != named {
				t.Errorf("%s.%s: type HTML is %v, name says %v", ty.Name(), name, isHTML, named)
			}
			if el := f.Type; el.Kind() == reflect.Slice && el.Elem() == html {
				t.Errorf("%s.%s: a list of HTML has no name rule", ty.Name(), name)
			}
		}
	}
}
