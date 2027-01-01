package registry

import (
	"errors"
	"slices"
	"testing"

	"github.com/wangzw/deepflow/internal/external"
)

// TestConfigSyntax checks that each construct of the configuration syntax
// parses to its section, subsection, key and value, and that a malformed
// file fails with the number of the offending line.
func TestConfigSyntax(t *testing.T) {
	entry := func(section, subsection, key, value string) configEntry {
		return configEntry{section: section, subsection: subsection, key: key, value: value, hasValue: true}
	}
	valid := []struct {
		name string
		in   string
		want []configEntry
	}{
		{name: "empty file", in: ""},
		{name: "section and variable", in: "[core]\n\tbare = false\n", want: []configEntry{entry("core", "", "bare", "false")}},
		{name: "names lower-cased", in: "[Core]\n\tIgnoreCase = true\n", want: []configEntry{entry("core", "", "ignorecase", "true")}},
		{name: "digits and dash in a name", in: "[s-2]\n\tk-2 = v\n", want: []configEntry{entry("s-2", "", "k-2", "v")}},
		{name: "quoted subsection", in: "[remote \"origin\"]\n\turl = u\n", want: []configEntry{entry("remote", "origin", "url", "u")}},
		{name: "quoted subsection keeps case", in: "[Remote \"Origin\"]\n\turl = u\n", want: []configEntry{entry("remote", "Origin", "url", "u")}},
		{name: "quoted subsection escapes", in: "[remote \"a\\\"b\\\\c\"]\n\turl = u\n", want: []configEntry{entry("remote", `a"b\c`, "url", "u")}},
		{name: "dotted subsection lower-cased", in: "[Remote.Origin]\n\turl = u\n", want: []configEntry{entry("remote", "origin", "url", "u")}},
		{name: "dotted subsection with dots", in: "[remote.my.fork]\n\turl = u\n", want: []configEntry{entry("remote", "my.fork", "url", "u")}},
		{name: "variable without value", in: "[core]\n\tbare\n", want: []configEntry{{section: "core", key: "bare"}}},
		{name: "empty value", in: "[core]\n\tk =\n", want: []configEntry{entry("core", "", "k", "")}},
		{name: "no space around =", in: "[s]\n\tk=v\n", want: []configEntry{entry("s", "", "k", "v")}},
		{name: "quotes inside a value", in: "[s]\n\tk = a\" b \"c\n", want: []configEntry{entry("s", "", "k", "a b c")}},
		{name: "quoted whitespace kept", in: "[s]\n\tk = \"  x  \"\n", want: []configEntry{entry("s", "", "k", "  x  ")}},
		{name: "unquoted whitespace", in: "[s]\n\tk =   a  b   \n", want: []configEntry{entry("s", "", "k", "a  b")}},
		{name: "escapes", in: "[s]\n\tk = a\\\\b\\\"c\\nd\\te\\bf\n", want: []configEntry{entry("s", "", "k", "a\\b\"c\nd\te\bf")}},
		{name: "escape inside quotes", in: "[s]\n\tk = \"x\\\"y\"\n", want: []configEntry{entry("s", "", "k", `x"y`)}},
		{
			name: "continued line",
			in:   "[s]\n\tk = abc\\\n  def\n\tj = \"x\\\ny\"\n",
			want: []configEntry{entry("s", "", "k", "abc  def"), entry("s", "", "j", "xy")},
		},
		{name: "backslash at the end of the file", in: "[s]\n\tk = v\\", want: []configEntry{entry("s", "", "k", "v")}},
		{
			name: "comments",
			in:   "# top\n; top\n[s] # after the header\n\tk = v # trailing\n\tj = \"v # kept\" ; trailing\n\tn ; no value\n",
			want: []configEntry{
				entry("s", "", "k", "v"),
				entry("s", "", "j", "v # kept"),
				{section: "s", key: "n"},
			},
		},
		{name: "comment ends a continued line", in: "[s]\n\tk = v # c \\\n\tj = w\n", want: []configEntry{entry("s", "", "k", "v"), entry("s", "", "j", "w")}},
		{name: "byte-order mark", in: "\xef\xbb\xbf[s]\n\tk = v\n", want: []configEntry{entry("s", "", "k", "v")}},
		{name: "blank lines and no final newline", in: "\n\n  [s]\n\n\t\tk = v", want: []configEntry{entry("s", "", "k", "v")}},
		{
			name: "sections in order",
			in:   "[a]\nx = 1\n[b \"c\"]\ny = 2\n[a]\nz = 3\nz = 4\n",
			want: []configEntry{entry("a", "", "x", "1"), entry("b", "c", "y", "2"), entry("a", "", "z", "3"), entry("a", "", "z", "4")},
		},
	}
	for _, tc := range valid {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseConfig([]byte(tc.in))
			if err != nil {
				t.Fatalf("parseConfig: %v", err)
			}
			if !slices.Equal(got, tc.want) {
				t.Errorf("parseConfig = %+v, want %+v", got, tc.want)
			}
		})
	}

	malformed := []struct {
		name string
		in   string
		line int
	}{
		{name: "unclosed header", in: "[core\n", line: 1},
		{name: "empty section", in: "[]\n", line: 1},
		{name: "invalid character in a section", in: "[co_re]\n", line: 1},
		{name: "dotted header without subsection", in: "[remote.]\n", line: 1},
		{name: "unquoted subsection", in: "[remote origin]\n", line: 1},
		{name: "unterminated subsection", in: "[remote \"origin]\n", line: 1},
		{name: "other escape in a subsection", in: "[remote \"a\\x\"]\n", line: 1},
		{name: "dotted and quoted subsection", in: "[a.b \"c\"]\n", line: 1},
		{name: "variable after the header", in: "[s]\n[t] k = v\n", line: 2},
		{name: "variable outside a section", in: "k = v\n", line: 1},
		{name: "invalid character in a variable", in: "[s]\n\tk = 1\n\tbad_key = 2\n", line: 3},
		{name: "variable starting with a digit", in: "[s]\n1k = v\n", line: 2},
		{name: "missing =", in: "[s]\n\tk v\n", line: 2},
		{name: "unterminated quote", in: "[s]\n\tk = \"abc\n", line: 2},
		{name: "unterminated quote over a continued line", in: "[s]\n\tk = \"abc\\\ndef\n", line: 3},
		{name: "other escape in a value", in: "[s]\n\tk = a\\q\n", line: 2},
		{name: "line after a continued value", in: "[s]\n\tk = a\\\nb\n\t_x\n", line: 4},
		{name: "byte-order mark after the start", in: "[s]\n\xef\xbb\xbfk = v\n", line: 2},
	}
	for _, tc := range malformed {
		t.Run(tc.name, func(t *testing.T) {
			got, err := parseConfig([]byte(tc.in))
			se, ok := errors.AsType[*configSyntaxError](err)
			if !ok {
				t.Fatalf("parseConfig = %+v, %v; want a *configSyntaxError", got, err)
			}
			if se.line != tc.line {
				t.Errorf("line = %d, want %d (%v)", se.line, tc.line, err)
			}
		})
	}
}

// TestOriginURL checks which url of which remote is taken as the origin and
// that includes, address rewriting and the legacy remote files are ignored.
func TestOriginURL(t *testing.T) {
	cases := []struct {
		name   string
		config string
		extra  map[string]string
		want   string
	}{
		{
			name:   "first non-empty url",
			config: "[remote \"origin\"]\n\turl\n\turl =\n\turl = \"  \"\n\turl = https://example.com/a.git\n\turl = https://example.com/b.git\n",
			want:   "https://example.com/a.git",
		},
		{
			name:   "another remote ignored",
			config: "[remote \"upstream\"]\n\turl = https://example.com/up.git\n[remote \"origin\"]\n\turl = https://example.com/a.git\n",
			want:   "https://example.com/a.git",
		},
		{name: "only another remote", config: "[remote \"upstream\"]\n\turl = https://example.com/up.git\n"},
		{name: "Origin is not origin", config: "[remote \"Origin\"]\n\turl = https://example.com/a.git\n"},
		{
			name:   "section and key compared without case",
			config: "[REMOTE \"origin\"]\n\tURL = https://example.com/a.git\n",
			want:   "https://example.com/a.git",
		},
		{name: "legacy dotted section", config: "[remote.origin]\n\turl = https://example.com/a.git\n", want: "https://example.com/a.git"},
		{name: "legacy dotted section lower-cased", config: "[remote.Origin]\n\turl = https://example.com/a.git\n", want: "https://example.com/a.git"},
		{
			name:   "url in a later section of the same remote",
			config: "[remote \"origin\"]\n\tfetch = +refs/heads/*:refs/remotes/origin/*\n[core]\n\tbare = false\n[remote \"origin\"]\n\turl = https://example.com/a.git\n",
			want:   "https://example.com/a.git",
		},
		{
			name:   "include not followed",
			config: "[include]\n\tpath = origin.inc\n[includeIf \"gitdir:/\"]\n\tpath = origin.inc\n",
			extra:  map[string]string{cloneDir + "/.git/origin.inc": "[remote \"origin\"]\n\turl = https://example.com/a.git\n"},
		},
		{
			name:   "address rewriting not applied",
			config: "[url \"https://mirror.example.net/\"]\n\tinsteadOf = https://example.com/\n\tpushInsteadOf = https://example.com/\n[remote \"origin\"]\n\turl = https://example.com/a.git\n",
			want:   "https://example.com/a.git",
		},
		{
			name:   "legacy remote files not read",
			config: "[core]\n\tbare = false\n",
			extra: map[string]string{
				cloneDir + "/.git/remotes/origin":  "URL: https://example.com/a.git\n",
				cloneDir + "/.git/branches/origin": "https://example.com/a.git\n",
			},
		},
		{name: "empty url values only", config: "[remote \"origin\"]\n\turl\n\turl =\n\turl = \" \"\n"},
		{name: "surrounding whitespace removed", config: "[remote \"origin\"]\n\turl = \" https://example.com/a.git \"\n", want: "https://example.com/a.git"},
		{name: "scp-like remote as written", config: "[remote \"origin\"]\n\turl = git@example.com:team/a.git\n", want: "git@example.com:team/a.git"},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			root, dir := newProjectRoot(t)
			writeFiles(t, dir, cloneFiles(tc.config))
			writeFiles(t, dir, tc.extra)
			got, err := readMainClone(root, cloneDir)
			if tc.want == "" {
				wantRefusal(t, err, external.RefusedNoOrigin, ".git/config", `remote "origin"`)
				return
			}
			if err != nil {
				t.Fatalf("readMainClone: %v", err)
			}
			if got.origin != tc.want {
				t.Errorf("origin = %q, want %q", got.origin, tc.want)
			}
		})
	}
}
