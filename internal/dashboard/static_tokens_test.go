package dashboard

import (
	"fmt"
	"io/fs"
	"math"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// colorTable is the colour table of design "视觉规范": light and dark value of
// every colour variable, plus the two banner variables of the contrast rule.
var colorTable = map[string][2]string{
	"--page":              {"#f2f4f0", "#22272b"},
	"--surface":           {"#ffffff", "#2b3136"},
	"--surface-2":         {"#f6f7f4", "#313840"},
	"--ink":               {"#1c2736", "#e6e8e3"},
	"--ink-2":             {"#58616c", "#a3aab1"},
	"--line":              {"#d5dbd2", "#3b4249"},
	"--line-strong":       {"#858e84", "#7e8791"},
	"--accent":            {"#1d5bb8", "#91b9f4"},
	"--accent-wash":       {"#e7eef9", "#263a55"},
	"--stage-queued":      {"#7a838d", "#7d858e"},
	"--stage-in-progress": {"#4f88d0", "#4f88d6"},
	"--stage-in-review":   {"#2c66bd", "#79aef0"},
	"--stage-ready":       {"#163a73", "#b9d8fa"},
	"--stage-done":        {"#1b7337", "#5cc27a"},
	"--warn":              {"#b97800", "#f2b54e"},
	"--warn-ink":          {"#8a4f00", "#f2b54e"},
	"--warn-wash":         {"#fbf1de", "#3d3220"},
	"--warn-line":         {"#dcb46a", "#6e5826"},
	"--critical":          {"#b42318", "#ff8f80"},
	"--critical-ink":      {"#b42318", "#ff8f80"},
	"--critical-wash":     {"#fbe9e7", "#45231f"},
	"--critical-line":     {"#e4a59e", "#7d3a33"},
	"--critical-solid":    {"#b42318", "#b42318"},
	"--on-critical-solid": {"#ffffff", "#ffffff"},
}

// plainTable is the variables that hold one value in both themes.
var plainTable = map[string]string{
	"--space-1": "4px", "--space-2": "8px", "--space-3": "12px",
	"--space-4": "16px", "--space-5": "24px", "--space-6": "32px",
	"--radius-panel": "6px", "--radius-control": "4px",
	"--text-12": "12px", "--text-13": "13px", "--text-14": "14px",
	"--text-16": "16px", "--text-21": "21px", "--text-28": "28px",
}

// contrastPairs are the text pairs (4.5 to 1) and the graphic pairs (3 to 1).
var contrastPairs = []struct {
	fg, bg string
	min    float64
}{
	{"--ink", "--surface", 4.5},
	{"--ink", "--page", 4.5},
	{"--ink-2", "--surface", 4.5},
	{"--ink-2", "--page", 4.5},
	{"--accent", "--surface", 4.5},
	{"--warn-ink", "--warn-wash", 4.5},
	{"--critical-ink", "--critical-wash", 4.5},
	{"--on-critical-solid", "--critical-solid", 4.5},
	{"--stage-queued", "--surface", 3},
	{"--stage-in-progress", "--surface", 3},
	{"--stage-in-review", "--surface", 3},
	{"--stage-ready", "--surface", 3},
	{"--stage-done", "--surface", 3},
	{"--line-strong", "--surface", 3},
	{"--warn", "--surface", 3},
	{"--critical", "--surface", 3},
}

var (
	cssComment  = regexp.MustCompile(`(?s)/\*.*?\*/`)
	cssVarDef   = regexp.MustCompile(`(--[a-z0-9-]+)\s*:\s*([^;}]+);`)
	cssVarUse   = regexp.MustCompile(`var\(\s*(--[a-z0-9-]+)`)
	lightDark   = regexp.MustCompile(`^light-dark\(\s*(#[0-9a-f]{6})\s*,\s*(#[0-9a-f]{6})\s*\)$`)
	cssPrelude  = regexp.MustCompile(`([^{};]+)\{`)
	cssURL      = regexp.MustCompile(`url\(\s*["']?([^"')]*)`)
	colorLit    = regexp.MustCompile(`(?i)#[0-9a-f]{3,8}\b|\b(?:rgba?|hsla?|hwb|lab|lch|oklab|oklch|color|color-mix|light-dark)\(|(?:^|[\s:,(])(?:aliceblue|amber|black|blue|brown|crimson|cyan|gold|gray|grey|green|indigo|lime|magenta|maroon|navy|olive|orange|pink|purple|red|silver|teal|violet|white|yellow)(?:[\s;,)]|$)`)
	contractKey = regexp.MustCompile(`"([a-z][a-z0-9-]*)"`)
)

// stripComments returns css without its comments.
func stripComments(css string) string { return cssComment.ReplaceAllString(css, "") }

// contractBlock returns the quoted strings in the named object of
// lib/contract.js, read from the embedded file.
func contractBlock(t *testing.T, name string) []string {
	t.Helper()
	data, err := fs.ReadFile(Assets(), "lib/contract.js")
	if err != nil {
		t.Fatal(err)
	}
	src := string(data)
	_, rest, ok := strings.Cut(src, "export const "+name+" = Object.freeze({")
	if !ok {
		t.Fatalf("lib/contract.js has no %s", name)
	}
	body, _, _ := strings.Cut(rest, "});")
	var out []string
	for _, m := range contractKey.FindAllStringSubmatch(body, -1) {
		out = append(out, m[1])
	}
	if len(out) == 0 {
		t.Fatalf("%s of lib/contract.js holds no string", name)
	}
	return out
}

// luminance is the relative luminance of a #rrggbb colour.
func luminance(hex string) float64 {
	var l float64
	for i, w := range []float64{0.2126, 0.7152, 0.0722} {
		v, _ := strconv.ParseUint(hex[1+2*i:3+2*i], 16, 8)
		c := float64(v) / 255
		if c <= 0.03928 {
			c /= 12.92
		} else {
			c = math.Pow((c+0.055)/1.055, 2.4)
		}
		l += w * c
	}
	return l
}

// contrast is the contrast ratio of two #rrggbb colours.
func contrast(a, b string) float64 {
	x, y := luminance(a), luminance(b)
	if x < y {
		x, y = y, x
	}
	return (x + 0.05) / (y + 0.05)
}

// tokenProblems checks the custom properties of tokens.css against the design.
func tokenProblems(tokens string) []string {
	var problems []string
	defs := map[string]string{}
	for _, m := range cssVarDef.FindAllStringSubmatch(stripComments(tokens), -1) {
		defs[m[1]] = strings.TrimSpace(m[2])
	}
	if !strings.Contains(tokens, "color-scheme: light dark;") {
		problems = append(problems, "tokens.css does not declare color-scheme: light dark")
	}
	themes := map[string][2]string{}
	for name, want := range colorTable {
		got, ok := defs[name]
		if !ok {
			problems = append(problems, name+": not defined")
			continue
		}
		m := lightDark.FindStringSubmatch(got)
		if m == nil {
			problems = append(problems, fmt.Sprintf("%s: %q is not light-dark(#rrggbb, #rrggbb)", name, got))
			continue
		}
		themes[name] = [2]string{m[1], m[2]}
		if m[1] != want[0] || m[2] != want[1] {
			problems = append(problems, fmt.Sprintf("%s: got %s / %s, want %s / %s", name, m[1], m[2], want[0], want[1]))
		}
	}
	for name, want := range plainTable {
		if got := defs[name]; got != want {
			problems = append(problems, fmt.Sprintf("%s: got %q, want %q", name, got, want))
		}
	}
	for _, font := range []string{"--font-sans", "--font-mono"} {
		stack := defs[font]
		for _, family := range []string{"PingFang SC", "Hiragino Sans GB", "Microsoft YaHei", "Noto Sans CJK SC"} {
			if !strings.Contains(stack, `"`+family+`"`) {
				problems = append(problems, fmt.Sprintf("%s lacks %s", font, family))
			}
		}
	}
	if !strings.HasPrefix(defs["--font-sans"], `"Atkinson Hyperlegible Next"`) ||
		!strings.HasPrefix(defs["--font-mono"], `"Atkinson Hyperlegible Mono"`) {
		problems = append(problems, "font stacks do not start with the Atkinson Hyperlegible faces")
	}
	for _, p := range contrastPairs {
		fg, bg := themes[p.fg], themes[p.bg]
		for i, theme := range []string{"light", "dark"} {
			if fg[i] == "" || bg[i] == "" {
				continue
			}
			if r := contrast(fg[i], bg[i]); r < p.min {
				problems = append(problems, fmt.Sprintf("%s on %s (%s): %.2f to 1, want %.1f", p.fg, p.bg, theme, r, p.min))
			}
		}
	}
	return problems
}

// sheetProblems checks a style sheet other than tokens.css: no colour
// literal, no import, no external url, only variables that exist, and only
// selectors the contract allows.
func sheetProblems(name, css string, vars, classes, attrs map[string]bool) []string {
	var problems []string
	css = stripComments(css)
	if strings.Contains(css, "@import") {
		problems = append(problems, name+": @import")
	}
	for _, m := range cssURL.FindAllStringSubmatch(css, -1) {
		if u := m[1]; strings.Contains(u, ":") || strings.HasPrefix(u, "/") {
			problems = append(problems, fmt.Sprintf("%s: url %q is not relative to the page", name, u))
		}
	}
	for _, lit := range colorLit.FindAllString(css, -1) {
		problems = append(problems, fmt.Sprintf("%s: colour literal %q", name, lit))
	}
	for _, m := range cssVarUse.FindAllStringSubmatch(css, -1) {
		if !vars[m[1]] {
			problems = append(problems, fmt.Sprintf("%s: %s is not defined", name, m[1]))
		}
	}
	for _, m := range cssPrelude.FindAllStringSubmatch(css, -1) {
		prelude := strings.TrimSpace(m[1])
		if strings.HasPrefix(prelude, "@") {
			continue
		}
		problems = append(problems, selectorProblems(name, prelude, classes, attrs)...)
		problems = append(problems, scopeProblems(name, prelude)...)
	}
	return problems
}

// sheetScopes maps a sheet that styles one part of the skeleton to the
// prefix every one of its selectors starts with.
var sheetScopes = map[string]string{"header.css": "body > header"}

// complexSelectors splits a selector list at its top-level commas and
// collapses the white space of each part.
func complexSelectors(list string) []string {
	var out []string
	depth, start := 0, 0
	for i, r := range list {
		switch r {
		case '(', '[':
			depth++
		case ')', ']':
			depth--
		case ',':
			if depth == 0 {
				out = append(out, strings.Join(strings.Fields(list[start:i]), " "))
				start = i + 1
			}
		}
	}
	return append(out, strings.Join(strings.Fields(list[start:]), " "))
}

// scopeProblems reports selectors that reach the views' content: a role
// selector that is neither on a child of body nor inside the header, and in
// a sheet of sheetScopes a selector without the sheet's prefix.
func scopeProblems(name, selector string) []string {
	var problems []string
	for _, sel := range complexSelectors(selector) {
		if strings.Contains(sel, "[role") && !strings.HasPrefix(sel, "body > [role") && !strings.HasPrefix(sel, "body > header") {
			problems = append(problems, fmt.Sprintf("%s: %q matches a role inside the views", name, sel))
		}
		if prefix, ok := sheetScopes[name]; ok && !strings.HasPrefix(sel, prefix) {
			problems = append(problems, fmt.Sprintf("%s: %q does not start with %s", name, sel, prefix))
		}
	}
	return problems
}

var (
	selAttr   = regexp.MustCompile(`\[\s*([a-zA-Z-]+)[^\]]*\]`)
	selClass  = regexp.MustCompile(`\.([a-zA-Z_][\w-]*)`)
	selPseudo = regexp.MustCompile(`::?[\w-]+`)
	selType   = regexp.MustCompile(`(?:^|[\s>+~(,])([a-zA-Z][a-zA-Z0-9]*)`)
)

// elementSelectors are the elements the reset and the components style, and
// the mount points of index.html that the header and layout sheets place.
var elementSelectors = map[string]bool{
	"header": true, "main": true, "aside": true,
	"html": true, "body": true, "a": true, "h1": true, "h2": true, "h3": true, "h4": true,
	"p": true, "ul": true, "ol": true, "dl": true, "dd": true, "figure": true, "th": true,
	"strong": true, "b": true, "button": true, "input": true, "select": true, "textarea": true,
	"table": true, "code": true, "kbd": true, "samp": true, "pre": true, "span": true,
	"svg": true, "progress": true,
}

// selectorProblems reports what a selector list names outside the contract:
// a class that is not in CLASS, an id, an attribute that is not a data
// attribute of ATTR (or aria-*, role, hidden), or an element outside the list.
func selectorProblems(name, selector string, classes, attrs map[string]bool) []string {
	var problems []string
	rest := selector
	for _, m := range selAttr.FindAllStringSubmatch(rest, -1) {
		if a := m[1]; !attrs[a] && !strings.HasPrefix(a, "aria-") {
			problems = append(problems, fmt.Sprintf("%s: %q uses attribute [%s]", name, selector, a))
		}
	}
	rest = selAttr.ReplaceAllString(rest, " ")
	for _, m := range selClass.FindAllStringSubmatch(rest, -1) {
		if !classes[m[1]] {
			problems = append(problems, fmt.Sprintf("%s: %q uses class .%s", name, selector, m[1]))
		}
	}
	rest = selClass.ReplaceAllString(rest, " ")
	if strings.Contains(rest, "#") {
		problems = append(problems, fmt.Sprintf("%s: %q uses an id", name, selector))
	}
	rest = strings.NewReplacer(":is(", " ", ":not(", " ").Replace(rest)
	rest = selPseudo.ReplaceAllString(rest, " ")
	for _, m := range selType.FindAllStringSubmatch(rest, -1) {
		if !elementSelectors[m[1]] {
			problems = append(problems, fmt.Sprintf("%s: %q uses element %s", name, selector, m[1]))
		}
	}
	return problems
}

// sheetVars returns the custom properties every sheet defines.
func sheetVars(sheets map[string]string) map[string]bool {
	vars := map[string]bool{}
	for _, css := range sheets {
		for _, m := range cssVarDef.FindAllStringSubmatch(stripComments(css), -1) {
			vars[m[1]] = true
		}
	}
	return vars
}

// TestTokensMatchDesign checks tokens.css against the colour table of design
// "视觉规范" and the contrast rule, and the other style sheets against the
// rule that they hold no colour literal, style only the contract's names and
// style the skeleton's own parts without reaching the views' content.
func TestTokensMatchDesign(t *testing.T) {
	assets := Assets()
	sheets := map[string]string{}
	for _, name := range []string{"fonts", "tokens", "base", "components", "header", "layout"} {
		data, err := fs.ReadFile(assets, "css/"+name+".css")
		if err != nil {
			t.Fatal(err)
		}
		sheets[name] = string(data)
	}

	for _, p := range tokenProblems(sheets["tokens"]) {
		t.Error(p)
	}

	classes, attrs := map[string]bool{}, map[string]bool{"role": true, "hidden": true}
	for _, c := range contractBlock(t, "CLASS") {
		classes[c] = true
	}
	for _, a := range contractBlock(t, "ATTR") {
		attrs[a] = true
	}
	vars := sheetVars(sheets)
	for _, name := range []string{"base", "components", "header", "layout"} {
		for _, p := range sheetProblems(name+".css", sheets[name], vars, classes, attrs) {
			t.Error(p)
		}
	}
	for _, p := range sheetProblems("fonts.css", sheets["fonts"], vars, classes, attrs) {
		t.Error(p)
	}
	for _, p := range sheetProblems("tokens.css", strings.ReplaceAll(sheets["tokens"], "light-dark(", "("), vars, classes, attrs) {
		if !strings.Contains(p, "colour literal") {
			t.Error(p)
		}
	}
	for _, face := range []string{"atkinson-hyperlegible-next.woff2", "atkinson-hyperlegible-mono.woff2"} {
		if !strings.Contains(sheets["fonts"], "../fonts/"+face) {
			t.Errorf("fonts.css does not load %s", face)
		}
		if _, err := fs.Stat(assets, "fonts/"+face); err != nil {
			t.Error(err)
		}
	}
	if !strings.Contains(sheets["fonts"], "font-display: swap") {
		t.Error("fonts.css does not use font-display: swap")
	}
}

// TestTokenChecksCatch proves each kind of problem is reported on a sheet that
// has it.
func TestTokenChecksCatch(t *testing.T) {
	classes := map[string]bool{"panel": true}
	attrs := map[string]bool{"data-key": true, "role": true}
	vars := map[string]bool{"--ink": true}
	cases := []struct {
		name, css, want string
	}{
		{"role anywhere", `[role="status"] { color: var(--ink); }`, "matches a role inside the views"},
		{"role in a slot", `.panel, body > main [role="group"] a { color: var(--ink); }`, "matches a role inside the views"},
		{"role in a list", `:is([role="navigation"] a, body > header > button) { color: var(--ink); }`, "matches a role inside the views"},
		{"literal", ".panel { color: #fff; }", `colour literal "#fff"`},
		{"function", ".panel { color: rgb(0 0 0); }", "colour literal"},
		{"named", ".panel { color: white; }", "colour literal"},
		{"import", `@import "x.css";`, "@import"},
		{"url", `.panel { background: url("https://x/y.png"); }`, "is not relative"},
		{"variable", ".panel { color: var(--nope); }", "--nope is not defined"},
		{"class", ".pannel { color: var(--ink); }", "class .pannel"},
		{"id", "#main { color: var(--ink); }", "an id"},
		{"attribute", "[data-other] { color: var(--ink); }", "attribute [data-other]"},
		{"element", "marquee { color: var(--ink); }", "element marquee"},
		{"nested", "@media (x) { .panel > blink { color: var(--ink); } }", "element blink"},
	}
	for _, c := range cases {
		got := sheetProblems("x.css", c.css, vars, classes, attrs)
		if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, c.want) }) {
			t.Errorf("%s: problems %q lack %q", c.name, got, c.want)
		}
	}
	ok := ".panel > span:first-child, [data-key] a:hover, button[aria-pressed=\"true\"]::before { color: var(--ink); white-space: nowrap; }"
	if got := sheetProblems("x.css", ok, vars, classes, attrs); len(got) != 0 {
		t.Errorf("clean sheet reports %q", got)
	}
	header := `body > header [role="group"] a, body > header > button > span:not(.panel, :empty), a { color: var(--ink); }`
	if got := sheetProblems("header.css", header, vars, classes, attrs); !slices.Equal(got, []string{`header.css: "a" does not start with body > header`}) {
		t.Errorf("header sheet reports %q, want only the selector outside the header", got)
	}
	if got := sheetProblems("x.css", `body > [role="status"] { color: var(--ink); }`, vars, classes, attrs); len(got) != 0 {
		t.Errorf("a role on a child of body reports %q", got)
	}

	tokens := ":root { color-scheme: light dark; --ink: light-dark(#000000, #ffffff); --surface: light-dark(#1c2736, #e6e8e3); }"
	got := tokenProblems(tokens)
	for _, want := range []string{"--page: not defined", "--ink: got #000000 / #ffffff", "--ink on --surface (light)", "--space-1"} {
		if !slices.ContainsFunc(got, func(p string) bool { return strings.Contains(p, want) }) {
			t.Errorf("token problems %q lack %q", got, want)
		}
	}
}
