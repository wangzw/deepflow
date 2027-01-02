package task_test

import (
	"go/ast"
	"go/parser"
	"go/token"
	"os"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// allowedImports are what the package's non-test code may import: standard
// packages that do no I/O, start no goroutine and read no clock, and the
// core with the contracts it is built on.
var allowedImports = []string{
	"cmp", "crypto/sha256", "encoding/json", "errors", "fmt", "maps", "reflect", "slices", "sort", "strings", "time",
	"github.com/wangzw/deepflow/internal/agent/results/kinds",
	"github.com/wangzw/deepflow/internal/base/ids",
	"github.com/wangzw/deepflow/internal/flow",
	"github.com/wangzw/deepflow/internal/flow/core",
	"github.com/wangzw/deepflow/internal/flow/port",
	"github.com/wangzw/deepflow/internal/flow/decide/dispatch",
	"github.com/wangzw/deepflow/internal/flow/decide/loops",
}

var clockCalls = []string{"Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTicker", "NewTimer", "LoadLocation"}

// breaches returns what in src breaks the package's purity: an import outside
// allowedImports, a go statement, or a call that reads the clock.
func breaches(t *testing.T, name, src string) []string {
	t.Helper()
	fset := token.NewFileSet()
	f, err := parser.ParseFile(fset, name, src, parser.SkipObjectResolution)
	if err != nil {
		t.Fatalf("parse %s: %v", name, err)
	}
	var found []string
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		if !slices.Contains(allowedImports, path) {
			found = append(found, name+": imports "+path)
		}
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			found = append(found, name+": go statement")
		case *ast.SelectorExpr:
			if id, ok := n.X.(*ast.Ident); ok && id.Name == "time" && slices.Contains(clockCalls, n.Sel.Name) {
				found = append(found, name+": time."+n.Sel.Name)
			}
		}
		return true
	})
	return found
}

// TestTaskPackagePure checks that the package's non-test code imports only
// what the core may, starts no goroutine and reads no clock, and that the
// check reports each of the three.
func TestTaskPackagePure(t *testing.T) {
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
		src, err := os.ReadFile(name)
		if err != nil {
			t.Fatalf("read %s: %v", name, err)
		}
		checked++
		for _, b := range breaches(t, name, string(src)) {
			t.Error(b)
		}
	}
	if checked == 0 {
		t.Fatal("no non-test file found")
	}

	t.Run("breaches reported", func(t *testing.T) {
		const src = `package task

import (
	"os"
	"time"
)

func f() { go f(); _ = time.Now(); _ = os.Args }
`
		if got := breaches(t, "bad.go", src); len(got) != 3 {
			t.Errorf("breaches %v, want an import, a go statement and a clock read", got)
		}
	})
}
