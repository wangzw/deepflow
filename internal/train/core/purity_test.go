package core

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

var pureImports = map[string]bool{
	"cmp": true, "errors": true, "fmt": true, "maps": true, "slices": true,
	"sort": true, "strconv": true, "strings": true, "time": true,
}

var impureTimeFuncs = map[string]bool{
	"Now": true, "Since": true, "Until": true, "Sleep": true, "After": true,
	"AfterFunc": true, "NewTimer": true, "NewTicker": true, "Tick": true,
}

type purityViolation struct {
	pos  token.Position
	what string
}

func (v purityViolation) String() string {
	return fmt.Sprintf("%s:%d: %s", v.pos.Filename, v.pos.Line, v.what)
}

func purityViolations(fset *token.FileSet, files []*ast.File) []purityViolation {
	var found []purityViolation
	report := func(pos token.Pos, what string) {
		found = append(found, purityViolation{pos: fset.Position(pos), what: what})
	}
	for _, f := range files {
		timeNames := map[string]bool{}
		for _, imp := range f.Imports {
			path, err := strconv.Unquote(imp.Path.Value)
			if err != nil {
				report(imp.Pos(), "unreadable import path "+imp.Path.Value)
				continue
			}
			if !pureImports[path] {
				report(imp.Pos(), fmt.Sprintf("import %q", path))
			}
			if path != "time" {
				continue
			}
			switch {
			case imp.Name == nil:
				timeNames["time"] = true
			case imp.Name.Name == ".":
				report(imp.Pos(), `dot import of "time"`)
			case imp.Name.Name != "_":
				timeNames[imp.Name.Name] = true
			}
		}
		ast.Inspect(f, func(n ast.Node) bool {
			switch x := n.(type) {
			case *ast.GoStmt:
				report(x.Pos(), "go statement")
			case *ast.SelectorExpr:
				if id, ok := x.X.(*ast.Ident); ok && timeNames[id.Name] && impureTimeFuncs[x.Sel.Name] {
					report(x.Pos(), "time."+x.Sel.Name)
				}
			}
			return true
		})
	}
	return found
}

// TestCoreIsPure checks that the non-test files of the package import only the allowlisted standard packages,
// never read the clock or start timers, and start no goroutines, and that the checker reports each such item.
func TestCoreIsPure(t *testing.T) {
	t.Run("package", func(t *testing.T) {
		entries, err := os.ReadDir(".")
		if err != nil {
			t.Fatal(err)
		}
		fset := token.NewFileSet()
		var files []*ast.File
		for _, e := range entries {
			name := e.Name()
			if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
				continue
			}
			f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, f)
		}
		if len(files) == 0 {
			t.Fatal("no non-test Go file found")
		}
		for _, v := range purityViolations(fset, files) {
			t.Error(v)
		}
	})

	t.Run("synthetic", func(t *testing.T) {
		sources := map[string]string{
			"plain.go": `package core

import (
	"os"
	"time"
)

func f(t time.Time, d time.Duration) {
	_ = time.Now()
	_ = time.Since(t)
	_ = time.Until(t)
	time.Sleep(d)
	_ = time.After(d)
	_ = time.AfterFunc(d, nil)
	_ = time.NewTimer(d)
	_ = time.NewTicker(d)
	_ = time.Tick(d)
	_ = t.After(t)
	_ = time.Unix(0, 0)
	go f(t, d)
	_ = os.Args
}
`,
			"renamed.go": `package core

import clock "time"

func g() clock.Time { return clock.Now() }
`,
			"dot.go": `package core

import . "time"

func h() Time { return Now() }
`,
		}
		fset := token.NewFileSet()
		var files []*ast.File
		for _, name := range []string{"plain.go", "renamed.go", "dot.go"} {
			f, err := parser.ParseFile(fset, name, sources[name], parser.SkipObjectResolution)
			if err != nil {
				t.Fatal(err)
			}
			files = append(files, f)
		}
		var got []string
		for _, v := range purityViolations(fset, files) {
			got = append(got, v.String())
		}
		want := []string{
			`plain.go:4: import "os"`,
			"plain.go:9: time.Now",
			"plain.go:10: time.Since",
			"plain.go:11: time.Until",
			"plain.go:12: time.Sleep",
			"plain.go:13: time.After",
			"plain.go:14: time.AfterFunc",
			"plain.go:15: time.NewTimer",
			"plain.go:16: time.NewTicker",
			"plain.go:17: time.Tick",
			"plain.go:20: go statement",
			"renamed.go:5: time.Now",
			`dot.go:3: dot import of "time"`,
		}
		if !slices.Equal(got, want) {
			t.Errorf("violations:\n%s\nwant:\n%s", strings.Join(got, "\n"), strings.Join(want, "\n"))
		}
	})
}
