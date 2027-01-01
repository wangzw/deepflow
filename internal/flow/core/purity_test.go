package core_test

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

// coreImports are the packages the core's non-test code may import besides
// context: standard packages that do no I/O, start no goroutine and read no
// clock, and the identifiers, contracts and result kinds the core is built on.
var coreImports = []string{
	"bytes", "cmp", "encoding/json", "errors", "fmt", "maps", "math", "slices", "sort",
	"strconv", "strings", "time", "unicode", "unicode/utf8",
	"github.com/wangzw/deepflow/internal/agent/results/kinds",
	"github.com/wangzw/deepflow/internal/base/ids",
	"github.com/wangzw/deepflow/internal/flow",
	"github.com/wangzw/deepflow/internal/flow/port",
}

// impureCalls are the functions of allowed packages that read the clock,
// wait for it or do I/O.
var impureCalls = map[string][]string{
	"time": {"LoadLocation", "Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTicker", "NewTimer"},
	"fmt":  {"Print", "Printf", "Println", "Scan", "Scanf", "Scanln"},
}

// impurities returns what in f breaks the core's purity: an import outside
// coreImports, context used outside the Handler interface, a call of
// impureCalls (also as a bare name from a dot import), or a go statement.
func impurities(fset *token.FileSet, f *ast.File) []string {
	var found []string
	report := func(n ast.Node, format string, args ...any) {
		found = append(found, fset.Position(n.Pos()).String()+": "+fmt.Sprintf(format, args...))
	}
	byName := make(map[string]string)
	var dotImported []string
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		if path != "context" && !slices.Contains(coreImports, path) {
			report(imp, "imports %s", path)
		}
		name := path[strings.LastIndex(path, "/")+1:]
		if imp.Name != nil {
			name = imp.Name.Name
		}
		if name == "." {
			dotImported = append(dotImported, path)
			continue
		}
		byName[name] = path
	}
	var handler ast.Node
	ast.Inspect(f, func(n ast.Node) bool {
		if ts, ok := n.(*ast.TypeSpec); ok && ts.Name.Name == "Handler" {
			handler = ts
		}
		return handler == nil
	})
	inHandler := func(n ast.Node) bool {
		return handler != nil && n.Pos() >= handler.Pos() && n.End() <= handler.End()
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			report(n, "starts a goroutine")
		case *ast.Ident:
			for _, path := range dotImported {
				if slices.Contains(impureCalls[path], n.Name) {
					report(n, "calls %s.%s", path, n.Name)
				}
			}
		case *ast.SelectorExpr:
			id, ok := n.X.(*ast.Ident)
			if !ok {
				return true
			}
			switch path := byName[id.Name]; {
			case path == "context" && !inHandler(n):
				report(n, "uses context outside the Handler interface")
			case slices.Contains(impureCalls[path], n.Sel.Name):
				report(n, "calls %s.%s", path, n.Sel.Name)
			}
		}
		return true
	})
	return found
}

// TestCorePurity checks that the core's non-test code is as pure as the
// package documentation says, and that the check reports each kind of breach.
func TestCorePurity(t *testing.T) {
	fset := token.NewFileSet()
	entries, err := os.ReadDir(".")
	if err != nil {
		t.Fatalf("read the package directory: %v", err)
	}
	checked := 0
	for _, e := range entries {
		name := e.Name()
		if e.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go") {
			continue
		}
		f, err := parser.ParseFile(fset, name, nil, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse %s: %v", name, err)
		}
		checked++
		for _, v := range impurities(fset, f) {
			t.Error(v)
		}
	}
	if checked == 0 {
		t.Fatal("no non-test file found")
	}

	t.Run("breaches reported", func(t *testing.T) {
		const src = `package core

import (
	"context"
	"fmt"
	"os"
	"time"
)

type Handler interface{ Execute(ctx context.Context) error }

func run(ctx context.Context) {
	fmt.Println(os.Args, time.Now())
	time.LoadLocation("UTC")
	go run(ctx)
}
`
		f, err := parser.ParseFile(fset, "breach.go", src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		got := strings.Join(impurities(fset, f), "\n")
		for _, want := range []string{
			"imports os", "uses context outside the Handler interface", "calls fmt.Println",
			"calls time.Now", "calls time.LoadLocation", "starts a goroutine",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("%q not reported; reported:\n%s", want, got)
			}
		}
		if n := strings.Count(got, "context"); n != 1 {
			t.Errorf("context reported %d times, want once (the use inside Handler is allowed):\n%s", n, got)
		}
	})

	t.Run("dot import of a forbidden package reported", func(t *testing.T) {
		const src = `package core

import . "time"

func run() { Now() }
`
		f, err := parser.ParseFile(fset, "dot.go", src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		got := strings.Join(impurities(fset, f), "\n")
		if !strings.Contains(got, "calls time.Now") {
			t.Errorf("bare Now() of a dot-imported time not reported; reported:\n%s", got)
		}
	})
}
