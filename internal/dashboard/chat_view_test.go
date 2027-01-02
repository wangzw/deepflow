package dashboard

import (
	"fmt"
	"io/fs"
	"maps"
	"os"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
	"testing/fstest"
)

// chatViewFile reports whether name, a path under web/, belongs to the
// conversation bar.
func chatViewFile(name string) bool {
	return name == "views/chat.js" || strings.HasPrefix(name, "views/chat/")
}

var chatForbidden = []string{
	"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "setTimeout", "setInterval", "fetch",
	"XMLHttpRequest", "EventSource", "localStorage", "sessionStorage", "eval(", "new Function", "import(",
}

// chatDOMProblems checks the files of the bar in fsys against the rules of
// the DOM: none of the forbidden constructs, every static import relative
// and naming a module under web/, every style file existing.
func chatDOMProblems(fsys fs.FS) []string {
	mods, problems := readFrontend(fsys)
	problems = slices.DeleteFunc(problems, func(p string) bool { return !chatMentions(p) })
	for _, name := range slices.Sorted(maps.Keys(mods)) {
		if !chatViewFile(name) {
			continue
		}
		found := jsConstructs(mods[name].tokens)
		for _, c := range chatForbidden {
			if found[c] > 0 {
				problems = append(problems, fmt.Sprintf("%s: %s is not allowed in the view", name, c))
			}
		}
		for _, imp := range mods[name].imports {
			if _, err := fs.Stat(fsys, imp); err != nil {
				problems = append(problems, fmt.Sprintf("%s: import %s names no file", name, imp))
			}
		}
	}
	descriptor, err := fs.ReadFile(fsys, "views/chat.js")
	if err != nil {
		return append(problems, err.Error())
	}
	styles := 0
	for _, t := range mods["views/chat.js"].tokens {
		if t.kind == 's' && strings.HasSuffix(t.text, ".css") {
			styles++
			if _, err := fs.Stat(fsys, t.text); err != nil {
				problems = append(problems, fmt.Sprintf("views/chat.js: the style file %q does not exist", t.text))
			}
		}
	}
	if styles == 0 && len(descriptor) > 0 {
		problems = append(problems, "views/chat.js lists no style file")
	}
	return problems
}

func chatMentions(problem string) bool {
	return strings.HasPrefix(problem, "views/chat.js") || strings.HasPrefix(problem, "views/chat/")
}

// TestChatViewFollowsDOMRules checks the files of the conversation bar under
// web/ on disk.
func TestChatViewFollowsDOMRules(t *testing.T) {
	fsys := os.DirFS("web")
	if _, err := fs.Stat(fsys, "views/chat.js"); err != nil {
		t.Fatal(err)
	}
	for _, p := range chatDOMProblems(fsys) {
		t.Error(p)
	}
	t.Run("catches", func(t *testing.T) {
		files := fstest.MapFS{
			"views/chat.js": {Data: []byte(`import a from "./chat/a.js"; import b from "./chat/none.js"; import c from "../lib/x.js";
export default { styles: ["views/chat/a.css", "views/chat/none.css"] };
a.innerHTML = "x"; setTimeout(f); fetch("/x"); localStorage.x; eval("1"); new Function("1"); import("./chat/a.js");`)},
			"views/chat/a.js":  {Data: []byte("export default 1;")},
			"views/chat/a.css": {Data: []byte("a { color: red; }")},
		}
		got := strings.Join(chatDOMProblems(files), "\n")
		for _, want := range []string{
			"innerHTML is not allowed", "setTimeout is not allowed", "fetch is not allowed", "localStorage is not allowed",
			"eval( is not allowed", "new Function is not allowed", "import( is not allowed",
			"chat/none.js", "lib/x.js", `"views/chat/none.css" does not exist`,
		} {
			if !strings.Contains(got, want) {
				t.Errorf("problems %q do not name %q", got, want)
			}
		}
	})
}

var (
	chatTableOpen   = regexp.MustCompile(`^export const zh = \{$`)
	chatTableEntry  = regexp.MustCompile(`^\s+"((?:[^"\\]|\\.)*)":(?:\s+"((?:[^"\\]|\\.)*)",)?$`)
	chatTableValue  = regexp.MustCompile(`^\s+"((?:[^"\\]|\\.)*)",$`)
	chatPlaceholder = regexp.MustCompile(`\{[A-Za-z0-9_]+\}`)
)

func chatUnquote(s string) string {
	if u, err := strconv.Unquote(`"` + s + `"`); err == nil {
		return u
	}
	return s
}

func chatPlaceholders(s string) []string {
	found := chatPlaceholder.FindAllString(s, -1)
	slices.Sort(found)
	return found
}

// chatTables reads the Chinese tables of src: plain objects opened by
// "export const zh = {" with one entry per line, a long entry written as the
// key line and the value line below it.
func chatTables(name, src string) (map[string]string, []string) {
	table := map[string]string{}
	var problems []string
	lines := strings.Split(src, "\n")
	for i := 0; i < len(lines); i++ {
		if !chatTableOpen.MatchString(lines[i]) {
			continue
		}
		for i++; i < len(lines) && lines[i] != "};"; i++ {
			m := chatTableEntry.FindStringSubmatch(lines[i])
			switch {
			case m == nil:
				problems = append(problems, fmt.Sprintf("%s:%d: not an entry of a table: %s", name, i+1, lines[i]))
				continue
			case m[2] == "" && i+1 < len(lines):
				v := chatTableValue.FindStringSubmatch(lines[i+1])
				if v == nil {
					problems = append(problems, fmt.Sprintf("%s:%d: the entry has no value", name, i+1))
					continue
				}
				m[2] = v[1]
				i++
			}
			key := chatUnquote(m[1])
			if _, dup := table[key]; dup {
				problems = append(problems, fmt.Sprintf("%s:%d: the key %q is written twice", name, i+1, key))
			}
			table[key] = chatUnquote(m[2])
		}
	}
	return table, problems
}

// chatTextProblems checks the texts of the bar in fsys: each literal first
// argument of t( has an entry in the tables, no entry is unused (its key is
// written somewhere besides its entry, as a t( argument or as a text that a
// later t( call translates), and an entry has the placeholders of its key.
func chatTextProblems(fsys fs.FS) []string {
	mods, _ := readFrontend(fsys)
	table := map[string]string{}
	var problems []string
	used, written, entryCount := map[string]bool{}, map[string]int{}, map[string]int{}
	for _, name := range slices.Sorted(maps.Keys(mods)) {
		if !chatViewFile(name) {
			continue
		}
		src, err := fs.ReadFile(fsys, name)
		if err != nil {
			problems = append(problems, err.Error())
			continue
		}
		entries, bad := chatTables(name, string(src))
		problems = append(problems, bad...)
		for k, v := range entries {
			if _, dup := table[k]; dup {
				problems = append(problems, fmt.Sprintf("%s: the key %q is in two tables", name, k))
			}
			table[k] = v
			entryCount[k]++
		}
		toks := mods[name].tokens
		for _, tok := range toks {
			if tok.kind == 's' {
				written[chatUnquote(tok.text)]++
			}
		}
		for i := 0; i+2 < len(toks); i++ {
			if toks[i].is('i', "t") && toks[i+1].is('p', "(") && toks[i+2].kind == 's' && (i == 0 || !toks[i-1].is('i', "function")) {
				used[chatUnquote(toks[i+2].text)] = true
			}
		}
	}
	for _, k := range slices.Sorted(maps.Keys(used)) {
		if _, ok := table[k]; !ok {
			problems = append(problems, fmt.Sprintf("the text %q has no Chinese entry", k))
		}
	}
	for _, k := range slices.Sorted(maps.Keys(table)) {
		switch {
		case written[k] <= entryCount[k]:
			problems = append(problems, fmt.Sprintf("the entry %q is not used by the view", k))
		case !slices.Equal(chatPlaceholders(k), chatPlaceholders(table[k])):
			problems = append(problems, fmt.Sprintf("the entry %q has placeholders %v, its key %v", k, chatPlaceholders(table[k]), chatPlaceholders(k)))
		}
	}
	return problems
}

// TestChatViewTextsTranslated checks that every text the bar passes to t(
// has its Chinese entry and every entry is used.
func TestChatViewTextsTranslated(t *testing.T) {
	for _, p := range chatTextProblems(os.DirFS("web")) {
		t.Error(p)
	}
	t.Run("catches", func(t *testing.T) {
		files := fstest.MapFS{
			"views/chat/a.js": {Data: []byte(`export const zh = {
  "Hello {name}": "你好 {who}",
  "Unused": "没用",
  "Long text":
    "长文字",
};
export const f = (ctx) => [ctx.t("Hello {name}"), ctx.t("Missing"), ctx.t("Long text"), path.t(dynamic)];`)},
		}
		got := strings.Join(chatTextProblems(files), "\n")
		for _, want := range []string{`"Missing" has no Chinese entry`, `"Unused" is not used`, `"Hello {name}" has placeholders [{who}]`} {
			if !strings.Contains(got, want) {
				t.Errorf("problems %q do not name %q", got, want)
			}
		}
		if strings.Contains(got, "Long text") {
			t.Errorf("a two-line entry is reported: %q", got)
		}
	})
}
