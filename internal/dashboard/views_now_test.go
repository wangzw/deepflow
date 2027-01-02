package dashboard

import (
	"fmt"
	"io/fs"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
)

// nowWeb is web/ read from the source tree next to this file, restricted by
// nowViewFiles to the files of the current view.
func nowWeb(t *testing.T) fs.FS {
	t.Helper()
	_, file, _, ok := runtime.Caller(0)
	if !ok {
		t.Fatal("the source directory is unknown")
	}
	return os.DirFS(filepath.Join(filepath.Dir(file), "web"))
}

// nowViewFiles returns the JavaScript files of the current view, as paths
// under web/: views/now.js and views/now/*.js.
func nowViewFiles(t *testing.T, web fs.FS) []string {
	t.Helper()
	files := []string{"views/now.js"}
	parts, err := fs.Glob(web, "views/now/*.js")
	if err != nil {
		t.Fatal(err)
	}
	files = append(files, parts...)
	if len(files) < 2 {
		t.Fatal("web/views/now/ holds no module")
	}
	return files
}

var eventAttribute = regexp.MustCompile(`^on[a-z]+$`)

// nowKeyProblems reports the object keys of toks that set a style or an
// event handler attribute, which the view must never write.
func nowKeyProblems(name string, toks []jsToken) []string {
	var problems []string
	for i := 0; i+1 < len(toks); i++ {
		t := toks[i]
		if t.kind != 'i' && t.kind != 's' || !toks[i+1].is('p', ":") || i == 0 || !toks[i-1].is('p', "{") && !toks[i-1].is('p', ",") {
			continue
		}
		switch {
		case strings.EqualFold(t.text, "style"):
			problems = append(problems, fmt.Sprintf("%s: a style attribute key", name))
		case eventAttribute.MatchString(strings.ToLower(t.text)):
			problems = append(problems, fmt.Sprintf("%s: the event handler attribute key %s", name, t.text))
		}
	}
	return problems
}

var remoteURL = regexp.MustCompile(`url\(\s*["']?\s*(?:[a-zA-Z][a-zA-Z0-9+.-]*:|//)`)

// checkNowViewSource returns the problems of the current view's files in
// web: forbidden constructs, imports that are not relative files of web/, and
// a style sheet that imports or loads from elsewhere.
func checkNowViewSource(t *testing.T, web fs.FS) []string {
	t.Helper()
	mods, problems := readFrontend(web)
	files := nowViewFiles(t, web)
	var out []string
	for _, p := range problems {
		if strings.HasPrefix(p, "views/now") {
			out = append(out, p)
		}
	}
	forbidden := []string{
		"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function", "setInterval",
		"setTimeout", "requestAnimationFrame", "fetch", "XMLHttpRequest", "EventSource", "WebSocket",
		"localStorage", "sessionStorage", ".style", `setAttribute("style"`,
	}
	for _, name := range files {
		m := mods[name]
		if m == nil {
			out = append(out, name+": does not parse")
			continue
		}
		found := jsConstructs(m.tokens)
		for _, c := range forbidden {
			if found[c] > 0 {
				out = append(out, fmt.Sprintf("%s: %s is not allowed in the current view", name, c))
			}
		}
		out = append(out, nowKeyProblems(name, m.tokens)...)
		for _, imp := range m.imports {
			if !strings.HasPrefix(imp, "lib/") && !strings.HasPrefix(imp, "views/now/") {
				out = append(out, fmt.Sprintf("%s imports %s", name, imp))
			}
		}
	}
	css, err := fs.ReadFile(web, "views/now.css")
	if err != nil {
		return append(out, err.Error())
	}
	if strings.Contains(string(css), "@import") {
		out = append(out, "views/now.css: @import")
	}
	if remoteURL.Match(css) {
		out = append(out, "views/now.css: url() of a remote address")
	}
	return out
}

// TestNowViewSourceRules checks, with the source rules of the page files,
// that the current view builds no markup, sends no request, sets no timer or
// style, attaches no event handler attribute, imports only relative modules
// of web/, and that its style sheet loads nothing from elsewhere.
func TestNowViewSourceRules(t *testing.T) {
	for _, p := range checkNowViewSource(t, nowWeb(t)) {
		t.Error(p)
	}
	bad := map[string]string{
		"views/now.js": `import x from "https://example.com/a.js"; import "../skeleton/a.js";` +
			`e.innerHTML = s; setTimeout(f, 1); fetch(u); el("a", { style: s, onclick: f, "onerror": g, on: { click: h } });`,
		"views/now/a.js":  "e.style.color = c; eval(x); new WebSocket(u);",
		"views/now.css":   `@import "x.css"; a { background: url(https://example.com/a.png); }`,
		"skeleton/a.js":   "",
		"lib/contract.js": "",
	}
	fsys := fstest.MapFS{}
	for name, src := range bad {
		fsys[name] = &fstest.MapFile{Data: []byte(src)}
	}
	got := strings.Join(checkNowViewSource(t, fsys), "\n")
	for _, want := range []string{
		`import "https://example.com/a.js" is not a relative path`, "views/now.js imports skeleton/a.js",
		"views/now.js: innerHTML", "views/now.js: setTimeout", "views/now.js: fetch",
		"views/now.js: a style attribute key", "event handler attribute key onclick", "event handler attribute key onerror",
		"views/now/a.js: .style", "views/now/a.js: eval(", "views/now/a.js: WebSocket",
		"views/now.css: @import", "views/now.css: url() of a remote address",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("problems %q do not name %q", got, want)
		}
	}
	if n := strings.Count(got, "event handler attribute key"); n != 2 {
		t.Errorf("%d event handler keys reported in %q, want 2 (the listener key on is allowed)", n, got)
	}
}

var (
	messageBlock = regexp.MustCompile(`^(?:export )?const (?:messages|MESSAGES) = Object\.freeze\(\{$`)
	messageLine  = regexp.MustCompile(`^\s*"((?:[^"\\]|\\.)*)":\s*"((?:[^"\\]|\\.)*)",?\s*$`)
	spreadLine   = regexp.MustCompile(`^\s*\.\.\.[A-Za-z]+,?\s*$`)
	usedText     = regexp.MustCompile(`(?:\btext|\bctx\.t)\(\s*"((?:[^"\\]|\\.)*)"`)
	usedTernary  = regexp.MustCompile(`\bctx\.t\([^"\n]*\?\s*"((?:[^"\\]|\\.)*)"\s*:\s*"((?:[^"\\]|\\.)*)"`)
	stringLit    = regexp.MustCompile(`"((?:[^"\\]|\\.)*)"`)
	placeholder  = regexp.MustCompile(`\{\w+\}`)
	placeholders = regexp.MustCompile(`\{(\w+)\}`)
)

// nowMessages is what the current view's files say about texts: the
// fragments of the Chinese table, the English texts they translate, and the
// string literals outside the fragments.
type nowMessages struct {
	table    map[string]string
	used     map[string]bool
	literals map[string]bool
	problems []string
}

func unquote(s string) string {
	u, err := strconv.Unquote(`"` + s + `"`)
	if err != nil {
		return s
	}
	return u
}

func readNowMessages(t *testing.T, web fs.FS) nowMessages {
	t.Helper()
	m := nowMessages{table: map[string]string{}, used: map[string]bool{}, literals: map[string]bool{}}
	for _, name := range nowViewFiles(t, web) {
		data, err := fs.ReadFile(web, name)
		if err != nil {
			t.Fatal(err)
		}
		inBlock := false
		for i, line := range strings.Split(string(data), "\n") {
			where := fmt.Sprintf("%s:%d", name, i+1)
			switch {
			case messageBlock.MatchString(line):
				inBlock = true
			case inBlock && strings.TrimSpace(line) == "});":
				inBlock = false
			case inBlock && spreadLine.MatchString(line):
			case inBlock:
				g := messageLine.FindStringSubmatch(line)
				if g == nil {
					m.problems = append(m.problems, where+": a message line is not one \"English\": \"Chinese\" entry")
					continue
				}
				key, value := unquote(g[1]), unquote(g[2])
				if old, dup := m.table[key]; dup && old != value {
					m.problems = append(m.problems, fmt.Sprintf("%s: %q has two Chinese texts, %q and %q", where, key, old, value))
				}
				m.table[key] = value
				m.problems = append(m.problems, messageProblems(where, key, value)...)
			default:
				for _, g := range usedText.FindAllStringSubmatch(line, -1) {
					m.used[unquote(g[1])] = true
				}
				for _, g := range usedTernary.FindAllStringSubmatch(line, -1) {
					m.used[unquote(g[1])] = true
					m.used[unquote(g[2])] = true
				}
				for _, g := range stringLit.FindAllStringSubmatch(line, -1) {
					m.literals[unquote(g[1])] = true
				}
			}
		}
	}
	return m
}

func placeholderNames(s string) []string {
	var names []string
	for _, g := range placeholders.FindAllStringSubmatch(s, -1) {
		names = append(names, g[1])
	}
	slices.Sort(names)
	return slices.Compact(names)
}

// messageProblems checks one entry of the Chinese table: a non-empty value
// with the key's placeholders, no space at either end, and the project's
// Chinese punctuation (no ASCII , ; : ? ! ( ) or " and no dash) outside the
// placeholders.
func messageProblems(where, key, value string) []string {
	var problems []string
	if strings.TrimSpace(value) == "" {
		problems = append(problems, fmt.Sprintf("%s: %q has an empty Chinese text", where, key))
	}
	if !slices.Equal(placeholderNames(key), placeholderNames(value)) {
		problems = append(problems, fmt.Sprintf("%s: %q and %q have different placeholders", where, key, value))
	}
	for _, s := range []string{key, value} {
		if s != strings.TrimSpace(s) {
			problems = append(problems, fmt.Sprintf("%s: %q has a space at an end", where, s))
		}
	}
	plain := placeholder.ReplaceAllString(value, "")
	if i := strings.IndexAny(plain, `,;:?!()"`); i >= 0 {
		problems = append(problems, fmt.Sprintf("%s: %q has the ASCII punctuation %q", where, value, plain[i]))
	}
	if strings.Contains(value, "—") || strings.Contains(value, "--") {
		problems = append(problems, fmt.Sprintf("%s: %q has a dash", where, value))
	}
	return problems
}

// TestNowViewMessagesComplete checks that the Chinese table, the union of
// the fragments in the view's files, has a text for every English text the
// view passes to text() or ctx.t(), has no entry that nothing uses, and
// follows the Chinese writing rules.
func TestNowViewMessagesComplete(t *testing.T) {
	m := readNowMessages(t, nowWeb(t))
	for _, p := range m.problems {
		t.Error(p)
	}
	if len(m.table) == 0 {
		t.Fatal("the view has no Chinese table")
	}
	for _, key := range slices.Sorted(maps.Keys(m.used)) {
		if _, ok := m.table[key]; !ok {
			t.Errorf("%q is shown but has no Chinese text", key)
		}
	}
	for _, key := range slices.Sorted(maps.Keys(m.table)) {
		if !m.used[key] && !m.literals[key] {
			t.Errorf("%q has a Chinese text that nothing uses", key)
		}
	}
	for _, c := range []struct{ key, value, want string }{
		{"Show {n} more", "再显示 {m} 条", "different placeholders"},
		{"Pending", "", "empty"},
		{"Pending", "待定, 事项", "ASCII punctuation"},
		{"Pending", "待定 — 事项", "a dash"},
		{"Pending", " 待定", "space at an end"},
	} {
		got := strings.Join(messageProblems("x", c.key, c.value), "\n")
		if !strings.Contains(got, c.want) {
			t.Errorf("entry %q: %q: problems %q do not name %q", c.key, c.value, got, c.want)
		}
	}
	if got := messageProblems("x", "Show {n} more", "再显示 {n} 条"); len(got) != 0 {
		t.Errorf("a well-formed entry has problems %q", got)
	}
}
