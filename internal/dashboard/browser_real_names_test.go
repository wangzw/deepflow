package dashboard

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// browserTagLine matches a //go:build line that names the tag browser without negating it, the
// selection the Makefile makes for ci-scheduled TAG=browser.
var browserTagLine = regexp.MustCompile(`^//go:build (.*[^!A-Za-z0-9_])?browser([^A-Za-z0-9_]|$)`)

// browserTests returns the test functions of a Go test file whose //go:build line names browser,
// and whether the file has such a line.
func browserTests(t *testing.T, name string, src any) (tests []string, tagged bool) {
	t.Helper()
	f, err := parser.ParseFile(token.NewFileSet(), name, src, parser.ParseComments|parser.PackageClauseOnly)
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	for _, group := range f.Comments {
		if group.Pos() > f.Package {
			break
		}
		for _, c := range group.List {
			if browserTagLine.MatchString(c.Text) {
				tagged = true
			}
		}
	}
	if !tagged {
		return nil, false
	}
	full, err := parser.ParseFile(token.NewFileSet(), name, src, 0)
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	for _, d := range full.Decls {
		fn, ok := d.(*ast.FuncDecl)
		if ok && fn.Recv == nil && strings.HasPrefix(fn.Name.Name, "Test") {
			tests = append(tests, fn.Name.Name)
		}
	}
	return tests, true
}

// TestBrowserRealTestsNamed keeps the two parts of the scheduled browser job complete: the part
// real runs the tests of this package that are named TestBrowserReal..., so a browser-tagged test
// with another name would run in no part.
func TestBrowserRealTestsNamed(t *testing.T) {
	t.Run("detects", func(t *testing.T) {
		src := "//go:build browser && !race\n\npackage x\n\nimport \"testing\"\n\n" +
			"func TestBrowserRealA(t *testing.T) {}\nfunc TestOther(t *testing.T) {}\nfunc helper() {}\n"
		tests, tagged := browserTests(t, "x_test.go", src)
		if !tagged || len(tests) != 2 || tests[0] != "TestBrowserRealA" || tests[1] != "TestOther" {
			t.Fatalf("browserTests = %v, %v, want the two Test functions of a tagged file", tests, tagged)
		}
		for _, line := range []string{"//go:build integration", "//go:build !browser", "//go:build browserx"} {
			if _, tagged := browserTests(t, "y_test.go", line+"\n\npackage y\n"); tagged {
				t.Errorf("%q counted as naming browser", line)
			}
		}
	})

	files, err := filepath.Glob("*_test.go")
	if err != nil {
		t.Fatal(err)
	}
	found := 0
	for _, file := range files {
		src, err := os.ReadFile(file)
		if err != nil {
			t.Fatal(err)
		}
		tests, tagged := browserTests(t, file, src)
		if !tagged {
			continue
		}
		for _, name := range tests {
			found++
			if !strings.HasPrefix(name, "TestBrowserReal") {
				t.Errorf("%s: %s is a browser-tagged test that is not named TestBrowserReal..., so no part of the scheduled browser job runs it", file, name)
			}
		}
	}
	if found == 0 {
		t.Error("no browser-tagged test in this package: the part real of the scheduled browser job would run nothing")
	}
}
