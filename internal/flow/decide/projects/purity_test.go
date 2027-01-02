package projects_test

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

// pureImports are the packages the package's non-test code may import:
// standard packages that do no I/O, start no goroutine and read no clock, the
// name-based UUIDs, the flow contracts the rules are built on, and the pure
// credential and stop rules.
var pureImports = []string{
	"bytes", "cmp", "crypto/sha256", "encoding/hex", "encoding/json", "errors", "fmt", "maps", "reflect",
	"slices", "sort", "strconv", "strings", "time",
	"github.com/google/uuid",
	"github.com/wangzw/deepflow/internal/base/ids",
	"github.com/wangzw/deepflow/internal/flow",
	"github.com/wangzw/deepflow/internal/flow/core",
	"github.com/wangzw/deepflow/internal/flow/decide/credentials",
	"github.com/wangzw/deepflow/internal/flow/decide/stop",
	"github.com/wangzw/deepflow/internal/flow/port",
}

// impureCalls are the functions of allowed packages that read the clock,
// wait for it, do I/O or draw random numbers.
var impureCalls = map[string][]string{
	"time":                   {"LoadLocation", "Now", "Since", "Until", "Sleep", "After", "AfterFunc", "Tick", "NewTicker", "NewTimer"},
	"fmt":                    {"Print", "Printf", "Println", "Scan", "Scanf", "Scanln"},
	"github.com/google/uuid": {"New", "NewRandom", "NewString", "NewUUID", "NewV6", "NewV7", "SetRand", "SetNodeID"},
}

// impurities returns what in f breaks the package's purity: an import outside
// pureImports, a call of impureCalls, or a go statement.
func impurities(fset *token.FileSet, f *ast.File) []string {
	var found []string
	report := func(n ast.Node, format string, args ...any) {
		found = append(found, fset.Position(n.Pos()).String()+": "+fmt.Sprintf(format, args...))
	}
	byName := make(map[string]string)
	for _, imp := range f.Imports {
		path, _ := strconv.Unquote(imp.Path.Value)
		if !slices.Contains(pureImports, path) {
			report(imp, "imports %s", path)
		}
		name := path[strings.LastIndex(path, "/")+1:]
		if imp.Name != nil {
			name = imp.Name.Name
		}
		byName[name] = path
	}
	ast.Inspect(f, func(n ast.Node) bool {
		switch n := n.(type) {
		case *ast.GoStmt:
			report(n, "starts a goroutine")
		case *ast.SelectorExpr:
			if id, ok := n.X.(*ast.Ident); ok && slices.Contains(impureCalls[byName[id.Name]], n.Sel.Name) {
				report(n, "calls %s.%s", byName[id.Name], n.Sel.Name)
			}
		}
		return true
	})
	return found
}

// TestProjectsPure checks that the package's non-test code reads no clock,
// does no I/O and starts no goroutine, and that the check reports each kind of
// breach.
func TestProjectsPure(t *testing.T) {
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
		const src = `package projects

import (
	"context"
	"fmt"
	"time"

	"github.com/google/uuid"
)

func run(ctx context.Context) {
	fmt.Println(time.Now(), uuid.New())
	go run(ctx)
}
`
		f, err := parser.ParseFile(fset, "breach.go", src, parser.SkipObjectResolution)
		if err != nil {
			t.Fatalf("parse: %v", err)
		}
		got := strings.Join(impurities(fset, f), "\n")
		for _, want := range []string{
			"imports context", "calls fmt.Println", "calls time.Now", "calls github.com/google/uuid.New", "starts a goroutine",
		} {
			if !strings.Contains(got, want) {
				t.Errorf("%q not reported; reported:\n%s", want, got)
			}
		}
	})
}
