package dashboard

import (
	"fmt"
	"io/fs"
	"maps"
	"path"
	"slices"
	"strings"
	"testing"
	"testing/fstest"

	"github.com/evanw/esbuild/pkg/api"
)

// frontendModule is a JavaScript module of web/: the tokens of esbuild's
// comment-free output and the static imports, as paths under web/.
type frontendModule struct {
	tokens  []jsToken
	imports []string
}

// readFrontend parses every .js file of fsys as an ES module and every .css
// file as a style sheet with esbuild, and returns the modules by path with
// every error and warning, and every static import that names no module of
// fsys.
func readFrontend(fsys fs.FS) (map[string]*frontendModule, []string) {
	var problems []string
	mods := map[string]*frontendModule{}
	err := fs.WalkDir(fsys, ".", func(name string, d fs.DirEntry, walkErr error) error {
		ext := path.Ext(name)
		if walkErr != nil || !d.Type().IsRegular() || ext != ".js" && ext != ".css" {
			return walkErr
		}
		data, err := fs.ReadFile(fsys, name)
		if err != nil {
			return err
		}
		opts := api.TransformOptions{Loader: api.LoaderCSS, LegalComments: api.LegalCommentsNone, Sourcefile: name}
		if ext == ".js" {
			opts.Loader, opts.Format, opts.Charset = api.LoaderJS, api.FormatESModule, api.CharsetUTF8
		}
		out := api.Transform(string(data), opts)
		for _, m := range slices.Concat(out.Errors, out.Warnings) {
			problems = append(problems, esbuildMessage(m))
		}
		if ext == ".js" && len(out.Errors) == 0 {
			tokens, tokErr := jsTokens(string(out.Code))
			if tokErr != nil {
				problems = append(problems, fmt.Sprintf("%s: %v", name, tokErr))
			}
			mods[name] = &frontendModule{tokens: tokens}
		}
		return nil
	})
	if err != nil {
		return nil, []string{err.Error()}
	}
	for _, name := range slices.Sorted(maps.Keys(mods)) {
		m := mods[name]
		for i, t := range m.tokens {
			if t.kind != 's' || i == 0 || !m.tokens[i-1].is('i', "from") && !m.tokens[i-1].is('i', "import") {
				continue
			}
			target := path.Join(path.Dir(name), t.text)
			_, statErr := fs.Stat(fsys, target)
			switch {
			case !strings.HasPrefix(t.text, "./") && !strings.HasPrefix(t.text, "../"):
				problems = append(problems, fmt.Sprintf("%s: import %q is not a relative path", name, t.text))
			case statErr != nil || path.Ext(target) != ".js":
				problems = append(problems, fmt.Sprintf("%s: import %q names no module under web/", name, t.text))
			default:
				m.imports = append(m.imports, target)
			}
		}
	}
	return mods, problems
}

func esbuildMessage(m api.Message) string {
	if m.Location == nil {
		return m.Text
	}
	return fmt.Sprintf("%s:%d:%d: %s", m.Location.File, m.Location.Line, m.Location.Column, m.Text)
}

// jsToken is a token of JavaScript: kind 'i' an identifier or keyword, 's' a
// string literal, 't' template text, 'r' a regular expression, 'n' a number,
// 'p' a one-character punctuator or "${". The text of a string is the raw
// text between its quotes, which esbuild's output writes unescaped.
type jsToken struct {
	kind byte
	text string
}

func (t jsToken) is(kind byte, text string) bool { return t.kind == kind && t.text == text }

var regexAfterWord = map[string]bool{
	"return": true, "typeof": true, "instanceof": true, "in": true, "of": true, "new": true, "delete": true,
	"void": true, "throw": true, "case": true, "do": true, "else": true, "yield": true, "await": true,
}

func isIdentPart(c byte) bool {
	return c == '_' || c == '$' || c >= 0x80 || c >= 'a' && c <= 'z' || c >= 'A' && c <= 'Z' || c >= '0' && c <= '9'
}

// jsTokens splits src, esbuild's output, into tokens and drops the block
// comments esbuild keeps, such as pure annotations. A slash starts a regular
// expression unless it follows a value: an identifier that is not one of
// regexAfterWord, a number, a literal or a closing bracket. subs holds the
// brace depth of each open template substitution, so the brace that closes
// one resumes the template.
func jsTokens(src string) ([]jsToken, error) {
	var toks []jsToken
	var subs []int
	depth := 0
	for i := 0; i < len(src); {
		c := src[i]
		switch {
		case c == ' ' || c == '\t' || c == '\n' || c == '\r':
			i++
		case strings.HasPrefix(src[i:], "/*"):
			end := strings.Index(src[i+2:], "*/")
			if end < 0 {
				return nil, fmt.Errorf("unterminated comment at offset %d", i)
			}
			i += end + 4
		case c == '"' || c == '\'':
			j := i + 1
			for ; j < len(src) && src[j] != c && src[j] != '\n'; j++ {
				if src[j] == '\\' {
					j++
				}
			}
			if j >= len(src) || src[j] != c {
				return nil, fmt.Errorf("unterminated string at offset %d", i)
			}
			toks = append(toks, jsToken{'s', src[i+1 : j]})
			i = j + 1
		case c == '`' || c == '}' && len(subs) > 0 && subs[len(subs)-1] == depth:
			if c == '}' {
				subs = subs[:len(subs)-1]
			}
			j := i + 1
			for ; j < len(src) && src[j] != '`' && !strings.HasPrefix(src[j:], "${"); j++ {
				if src[j] == '\\' {
					j++
				}
			}
			switch {
			case j >= len(src):
				return nil, fmt.Errorf("unterminated template at offset %d", i)
			case src[j] == '`':
				toks = append(toks, jsToken{'t', src[i+1 : j]})
				i = j + 1
			default:
				toks = append(toks, jsToken{'t', src[i+1 : j]}, jsToken{'p', "${"})
				subs = append(subs, depth)
				i = j + 2
			}
		case c == '/' && regexAllowed(toks):
			j, class := i+1, false
			for ; j < len(src) && (class || src[j] != '/') && src[j] != '\n'; j++ {
				switch src[j] {
				case '\\':
					j++
				case '[':
					class = true
				case ']':
					class = false
				}
			}
			if j >= len(src) || src[j] != '/' {
				return nil, fmt.Errorf("unterminated regular expression at offset %d", i)
			}
			for j++; j < len(src) && isIdentPart(src[j]); j++ {
			}
			toks = append(toks, jsToken{'r', src[i:j]})
			i = j
		case c >= '0' && c <= '9' || c == '.' && i+1 < len(src) && src[i+1] >= '0' && src[i+1] <= '9':
			j := i + 1
			for ; j < len(src) && (isIdentPart(src[j]) || src[j] == '.'); j++ {
			}
			toks = append(toks, jsToken{'n', src[i:j]})
			i = j
		case isIdentPart(c):
			j := i + 1
			for ; j < len(src) && isIdentPart(src[j]); j++ {
			}
			toks = append(toks, jsToken{'i', src[i:j]})
			i = j
		default:
			switch c {
			case '{':
				depth++
			case '}':
				depth--
			}
			toks = append(toks, jsToken{'p', string(c)})
			i++
		}
	}
	return toks, nil
}

func regexAllowed(toks []jsToken) bool {
	if len(toks) == 0 {
		return true
	}
	switch t := toks[len(toks)-1]; t.kind {
	case 'p':
		return t.text != ")" && t.text != "]" && t.text != "}"
	case 'i':
		return regexAfterWord[t.text]
	}
	return false
}

var watchedNames = []string{
	"setInterval", "setTimeout", "requestAnimationFrame", "fetch", "XMLHttpRequest", "EventSource", "WebSocket",
	"sendBeacon", "localStorage", "sessionStorage", "innerHTML", "outerHTML", "insertAdjacentHTML",
}

// jsConstructs counts the constructs the source rules name. A member name
// counts whether written obj.name or obj["name"].
func jsConstructs(toks []jsToken) map[string]int {
	at := func(i int) jsToken {
		if i >= 0 && i < len(toks) {
			return toks[i]
		}
		return jsToken{}
	}
	found := map[string]int{}
	for i, t := range toks {
		name, member, next := t.text, at(i-1).is('p', "."), i+1
		switch {
		case t.kind == 's' && at(i-1).is('p', "[") && at(i+1).is('p', "]"):
			member, next = true, i+2
		case t.kind != 'i':
			continue
		}
		call := at(next).is('p', "(")
		if slices.Contains(watchedNames, name) {
			found[name]++
		}
		switch {
		case member && name == "style":
			found[".style"]++
		case member && (name == "write" || name == "writeln") && at(i-2).is('i', "document"):
			found["document.write"]++
		case name == "setAttribute" && call && at(next+1).kind == 's' && strings.EqualFold(at(next+1).text, "style"):
			found[`setAttribute("style"`]++
		case member || t.kind != 'i':
		case name == "eval" && call:
			found["eval("]++
		case name == "Function" && (call || at(i-1).is('i', "new")):
			found["new Function"]++
		case name == "import" && call:
			found["import("]++
		}
	}
	return found
}

// checkDynamicImports reports every import() whose argument is neither a
// literal naming one of the contract's VIEW_PATHS nor an expression reading
// VIEW_PATHS.
func checkDynamicImports(mods map[string]*frontendModule) []string {
	views := map[string]bool{}
	if contract := mods["lib/contract.js"]; contract != nil {
		toks := contract.tokens
		i := slices.IndexFunc(toks, func(t jsToken) bool { return t.is('i', "VIEW_PATHS") })
		for j := i + 1; i >= 0 && j < len(toks) && !toks[j].is('p', "}"); j++ {
			if toks[j].kind == 's' {
				views[toks[j].text] = true
			}
		}
	}
	if len(views) != 4 {
		return []string{fmt.Sprintf("lib/contract.js: VIEW_PATHS holds %d paths, want 4", len(views))}
	}
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(mods)) {
		toks := mods[name].tokens
		for i := 0; i+1 < len(toks); i++ {
			if !toks[i].is('i', "import") || !toks[i+1].is('p', "(") || i > 0 && toks[i-1].is('p', ".") {
				continue
			}
			end, level := i+2, 1
			for ; end < len(toks) && level > 0; end++ {
				switch {
				case toks[end].is('p', "("):
					level++
				case toks[end].is('p', ")"):
					level--
				}
			}
			arg := toks[i+2 : end-1]
			literal := len(arg) == 1 && arg[0].kind == 's'
			reads := slices.ContainsFunc(arg, func(t jsToken) bool { return t.is('i', "VIEW_PATHS") })
			if literal && !views[path.Join(path.Dir(name), arg[0].text)] || !literal && !reads {
				problems = append(problems, fmt.Sprintf("%s: import() of something other than a VIEW_PATHS module", name))
			}
		}
	}
	return problems
}

func checkModulesParse(fsys fs.FS) []string {
	mods, problems := readFrontend(fsys)
	return append(problems, checkDynamicImports(mods)...)
}

// requestSiteRules name the one file allowed to hold a construct (none when
// empty) and the most times it may appear there (no limit when zero).
var requestSiteRules = []struct {
	construct, only string
	most            int
}{
	{"setInterval", "skeleton/ticker.js", 1},
	{"fetch", "skeleton/api.js", 0},
	{"EventSource", "skeleton/connection.js", 0},
	{"innerHTML", "lib/dom.js", 0},
	{"outerHTML", "lib/dom.js", 0},
	{"insertAdjacentHTML", "lib/dom.js", 0},
	{"document.write", "lib/dom.js", 0},
	{"XMLHttpRequest", "", 0},
	{"sendBeacon", "", 0},
	{"WebSocket", "", 0},
}

var forbiddenUnder = []struct {
	dir        string
	constructs []string
}{
	{"skeleton/", []string{".style", `setAttribute("style"`}},
	{"views/", []string{
		"innerHTML", "outerHTML", "insertAdjacentHTML", "document.write", "eval(", "new Function", "setInterval",
		"setTimeout", "requestAnimationFrame", "fetch", "XMLHttpRequest", "EventSource", "WebSocket", "sendBeacon",
		"localStorage", "sessionStorage", ".style", `setAttribute("style"`, "import(",
	}},
}

func checkRequestSites(fsys fs.FS) []string {
	mods, _ := readFrontend(fsys)
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(mods)) {
		found := jsConstructs(mods[name].tokens)
		for _, r := range requestSiteRules {
			switch n := found[r.construct]; {
			case n > 0 && name != r.only:
				where := "nowhere in web/"
				if r.only != "" {
					where = "only in web/" + r.only
				}
				problems = append(problems, fmt.Sprintf("%s: %s is allowed %s", name, r.construct, where))
			case n > r.most && r.most > 0:
				problems = append(problems, fmt.Sprintf("%s: %s appears %d times, at most %d", name, r.construct, n, r.most))
			}
		}
		for _, f := range forbiddenUnder {
			for _, c := range f.constructs {
				if strings.HasPrefix(name, f.dir) && found[c] > 0 {
					problems = append(problems, fmt.Sprintf("%s: %s is not allowed under web/%s", name, c, f.dir))
				}
			}
		}
	}
	return problems
}

func checkViewImports(fsys fs.FS) []string {
	mods, _ := readFrontend(fsys)
	var problems []string
	for _, name := range slices.Sorted(maps.Keys(mods)) {
		rest, ok := strings.CutPrefix(name, "views/")
		if !ok {
			continue
		}
		own, _, _ := strings.Cut(rest, "/")
		own = "views/" + strings.TrimSuffix(own, ".js") + "/"
		for _, imp := range mods[name].imports {
			if !strings.HasPrefix(imp, "lib/") && !strings.HasPrefix(imp, own) {
				problems = append(problems, fmt.Sprintf("%s imports %s; a view imports only web/lib/ and web/%s", name, imp, own))
			}
		}
		for _, t := range mods[name].tokens {
			if t.kind != 's' || !strings.HasSuffix(t.text, ".css") {
				continue
			}
			if _, err := fs.Stat(fsys, t.text); err != nil {
				problems = append(problems, fmt.Sprintf("%s: the style file %q is not under web/", name, t.text))
			}
		}
	}
	return problems
}

type frontendCase struct {
	name  string
	files map[string]string
	want  []string
}

// checkFrontend runs check on the embedded web/ directory, which must pass,
// and on each case's files next to the real lib/contract.js, whose problems
// must name every text of want and be empty when want is.
func checkFrontend(t *testing.T, check func(fs.FS) []string, cases []frontendCase) {
	t.Helper()
	base := staticAssets().base
	for _, p := range check(base) {
		t.Error(p)
	}
	contract, err := fs.ReadFile(base, "lib/contract.js")
	if err != nil {
		t.Fatal(err)
	}
	for _, c := range cases {
		fsys := fstest.MapFS{"lib/contract.js": {Data: contract}}
		for name, src := range c.files {
			fsys[name] = &fstest.MapFile{Data: []byte(src)}
		}
		got := strings.Join(check(fsys), "\n")
		for _, w := range c.want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: problems %q do not name %q", c.name, got, w)
			}
		}
		if len(c.want) == 0 && got != "" {
			t.Errorf("%s: unexpected problems %q", c.name, got)
		}
	}
}

// TestFrontendModulesParse checks that every module and style sheet of web/
// parses, that static imports name embedded files, and that import() loads
// only the view modules.
func TestFrontendModulesParse(t *testing.T) {
	checkFrontend(t, checkModulesParse, []frontendCase{
		{"js syntax", map[string]string{"lib/a.js": "export const = 1;"}, []string{"lib/a.js"}},
		{"css syntax", map[string]string{"css/a.css": "a { color: red; } }"}, []string{"css/a.css"}},
		{"missing module", map[string]string{
			"skeleton/a.js":  `import { x } from "./b.js"; export * from "../lib/c.js"; import "./d.css";`,
			"skeleton/d.css": "",
		}, []string{
			`skeleton/a.js: import "./b.js" names no module`, `import "../lib/c.js" names no module`, `import "./d.css" names no module`,
		}},
		{"bare specifier", map[string]string{"skeleton/a.js": `import x from "lit"; import "https://example.com/a.js";`}, []string{
			`import "lit" is not a relative path`, `import "https://example.com/a.js" is not a relative path`,
		}},
		{"other import()", map[string]string{"skeleton/a.js": `await import("./b.js"); await import(x);`}, []string{
			"skeleton/a.js: import() of something other",
		}},
		{"view import()", map[string]string{"skeleton/a.js": `import { VIEW_PATHS } from "../lib/contract.js";` +
			`await import("../views/now.js"); await import("../" + VIEW_PATHS[n]);`}, nil},
	})
}

// TestFrontendRequestSites checks that requests, the interval timer and markup
// insertion appear only in the modules allowed to hold them, that views hold
// none of the constructs forbidden to them, and that views and the skeleton
// never set styles.
func TestFrontendRequestSites(t *testing.T) {
	checkFrontend(t, checkRequestSites, []frontendCase{
		{"interval elsewhere", map[string]string{"skeleton/connection.js": "setInterval(f, 1);"}, []string{"connection.js: setInterval"}},
		{"second interval", map[string]string{"skeleton/ticker.js": "setInterval(f, 1); window.setInterval(g, 1);"}, []string{"2 times"}},
		{"requests", map[string]string{"lib/a.js": `fetch(u); new EventSource(u); navigator["sendBeacon"](u); new WebSocket(u);`}, []string{
			"lib/a.js: fetch", "lib/a.js: EventSource", "lib/a.js: sendBeacon", "lib/a.js: WebSocket",
		}},
		{"markup", map[string]string{"skeleton/a.js": `e.innerHTML = s; document["write"](s); e.setAttribute("STYLE", s); e.style.color = c;`}, []string{
			"skeleton/a.js: innerHTML", "skeleton/a.js: document.write", `skeleton/a.js: setAttribute("style"`, "skeleton/a.js: .style",
		}},
		{"view", map[string]string{"views/now/a.js": "setTimeout(f); requestAnimationFrame(f); localStorage.x; sessionStorage.x; " +
			`eval("1"); new Function("x"); await import("./b.js");`}, []string{
			"setTimeout is not allowed", "requestAnimationFrame is not", "localStorage is not", "sessionStorage is not",
			"eval( is not", "new Function is not", "import( is not",
		}},
		{"text only", map[string]string{"views/now.js": "export const m = { \"Could not fetch\": \"innerHTML\" };" +
			" const r = /setInterval/; const s = `fetch ${a} style`; x.fetchCount = /* @__PURE__ */ f(\"eval\");"}, nil},
	})
}

// TestViewsImportOnlyLib checks that a view imports only web/lib/ and its own
// directory under web/views/, and names only style files that exist.
func TestViewsImportOnlyLib(t *testing.T) {
	checkFrontend(t, checkViewImports, []frontendCase{
		{"skeleton and other views", map[string]string{
			"views/now.js":    `import "../skeleton/a.js"; import "./work/b.js"; import "./now/c.js"; import "../lib/contract.js";`,
			"views/now/c.js":  `import "../work.js";`,
			"views/work.js":   "",
			"views/work/b.js": "",
			"skeleton/a.js":   "",
		}, []string{"views/now.js imports skeleton/a.js", "views/now.js imports views/work/b.js", "views/now/c.js imports views/work.js"}},
		{"styles", map[string]string{
			"views/now.js":      `export default { styles: ["views/now/now.css", "views/now/gone.css"] };`,
			"views/now/now.css": "",
		}, []string{`"views/now/gone.css" is not under web/`}},
	})
}
