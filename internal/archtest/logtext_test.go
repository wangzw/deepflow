package archtest

import (
	"errors"
	"fmt"
	"go/ast"
	"go/parser"
	"go/scanner"
	"go/token"
	"go/types"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"
)

// logMethods are the names of the logger methods, and of the slog functions
// of the same names, whose arguments go into a log record.
var logMethods = map[string]bool{
	"Debug": true, "Info": true, "Warn": true, "Error": true,
	"DebugContext": true, "InfoContext": true, "WarnContext": true, "ErrorContext": true,
	"Log": true, "LogAttrs": true,
}

// slogAttrFuncs are the slog functions that build an attribute of a record.
var slogAttrFuncs = map[string]bool{"Any": true, "String": true, "Group": true}

// logTextException allows the reported calls of one function until the named
// unit fixes them. site is the file's path from the module root, a colon and
// the function.
type logTextException struct {
	site string
	unit string
}

// logTextExceptions are the functions whose log calls still carry error text.
var logTextExceptions = []logTextException{
	{site: "internal/exec/internal/lifecycle/create.go:(*Service).forget", unit: "#40"},
	{site: "internal/exec/internal/lifecycle/signer.go:(*Service).startSigner", unit: "#40"},
	{site: "internal/external/internal/observe/observer.go:(*Observer).discover", unit: "#30"},
	{site: "internal/intake/dispatch_line.go:(*assistantDispatcher).restart", unit: "#295"},
	{site: "internal/intake/dispatch_line.go:logLine", unit: "#295"},
	{site: "internal/intake/dispatch_reader.go:(*assistantDispatcher).readBatch", unit: "#295"},
}

// logTextCall is a log call that passes an error or its text.
type logTextCall struct {
	file string
	line int
	fn   string
}

func (c logTextCall) site() string { return c.file + ":" + c.fn }

// logTextCalls reads every non-test .go file under the dirs of root, skipping
// the directories the go command ignores, and returns the log calls in them
// that pass an error or its text, with file paths relative to root.
func logTextCalls(root string, dirs ...string) ([]logTextCall, error) {
	var rels []string
	for _, dir := range dirs {
		top := filepath.Join(root, dir)
		err := filepath.WalkDir(top, func(path string, d fs.DirEntry, err error) error {
			if err != nil {
				return err
			}
			name := d.Name()
			switch {
			case d.IsDir() && path != top && (name == "testdata" || strings.HasPrefix(name, ".") || strings.HasPrefix(name, "_")):
				return filepath.SkipDir
			case d.IsDir() || !strings.HasSuffix(name, ".go") || strings.HasSuffix(name, "_test.go"):
				return nil
			}
			rel, err := filepath.Rel(root, path)
			if err != nil {
				return err
			}
			rels = append(rels, filepath.ToSlash(rel))
			return nil
		})
		if err != nil {
			return nil, err
		}
	}
	// The files are read in parallel: one by one under the race detector they
	// take longer than a second.
	fset := token.NewFileSet()
	found := make([][]logTextCall, len(rels))
	errs := make([]error, len(rels))
	next := make(chan int)
	var wg sync.WaitGroup
	for range runtime.GOMAXPROCS(0) {
		wg.Go(func() {
			for i := range next {
				found[i], errs[i] = fileLogTextCalls(fset, root, rels[i])
			}
		})
	}
	for i := range rels {
		next <- i
	}
	close(next)
	wg.Wait()
	if err := errors.Join(errs...); err != nil {
		return nil, err
	}
	return slices.Concat(found...), nil
}

// fileLogTextCalls returns the reported calls of the file at rel under root.
func fileLogTextCalls(fset *token.FileSet, root, rel string) ([]logTextCall, error) {
	src, err := os.ReadFile(filepath.Join(root, rel))
	if err != nil || !mayCallLog(src) {
		return nil, err
	}
	f, err := parser.ParseFile(fset, rel, src, parser.SkipObjectResolution)
	if err != nil {
		return nil, err
	}
	var out []logTextCall
	for _, decl := range f.Decls {
		fn := "(top level)"
		if d, ok := decl.(*ast.FuncDecl); ok {
			fn = funcName(d)
		}
		ast.Inspect(decl, func(n ast.Node) bool {
			call, ok := n.(*ast.CallExpr)
			if ok && isLogCall(call) && slices.ContainsFunc(call.Args, carriesErrorText) {
				out = append(out, logTextCall{file: rel, line: fset.Position(call.Pos()).Line, fn: fn})
			}
			return true
		})
	}
	return out, nil
}

// mayCallLog reports whether src has a selector named like a log method or a
// slog attribute function followed by a non-empty argument list. Only such a
// file can hold a reported call; the others are not parsed, which halves the
// time under the race detector.
func mayCallLog(src []byte) bool {
	var s scanner.Scanner
	s.Init(token.NewFileSet().AddFile("", -1, len(src)), src, nil, 0)
	state := 0
	for {
		_, tok, lit := s.Scan()
		switch {
		case tok == token.EOF:
			return false
		case tok == token.PERIOD:
			state = 1
		case state == 1 && tok == token.IDENT && (logMethods[lit] || slogAttrFuncs[lit]):
			state = 2
		case state == 2 && tok == token.LPAREN:
			state = 3
		case state == 3 && tok != token.RPAREN:
			return true
		default:
			state = 0
		}
	}
}

// funcName returns F, T.F or (*T).F for the declaration of F.
func funcName(d *ast.FuncDecl) string {
	if d.Recv == nil || len(d.Recv.List) == 0 {
		return d.Name.Name
	}
	typ := d.Recv.List[0].Type
	star := false
	if s, ok := typ.(*ast.StarExpr); ok {
		typ, star = s.X, true
	}
	switch t := typ.(type) {
	case *ast.IndexExpr:
		typ = t.X
	case *ast.IndexListExpr:
		typ = t.X
	}
	recv := types.ExprString(typ)
	if star {
		return "(*" + recv + ")." + d.Name.Name
	}
	return recv + "." + d.Name.Name
}

func isLogCall(call *ast.CallExpr) bool {
	sel, ok := call.Fun.(*ast.SelectorExpr)
	if !ok {
		return false
	}
	if logMethods[sel.Sel.Name] {
		return true
	}
	pkg, ok := sel.X.(*ast.Ident)
	return ok && pkg.Name == "slog" && slogAttrFuncs[sel.Sel.Name]
}

// carriesErrorText reports an argument that is an error by its name or a call
// of its Error method.
func carriesErrorText(arg ast.Expr) bool {
	switch a := arg.(type) {
	case *ast.Ident:
		return strings.HasSuffix(a.Name, "err") || strings.HasSuffix(a.Name, "Err")
	case *ast.CallExpr:
		sel, ok := a.Fun.(*ast.SelectorExpr)
		return ok && sel.Sel.Name == "Error" && len(a.Args) == 0
	}
	return false
}

// checkLogText returns a failure for each call outside the exceptions and for
// each exception that no call needs any more.
func checkLogText(calls []logTextCall, exceptions []logTextException) []string {
	var out []string
	used := map[string]bool{}
	for _, c := range calls {
		if i := slices.IndexFunc(exceptions, func(e logTextException) bool { return e.site == c.site() }); i >= 0 {
			used[exceptions[i].site] = true
			continue
		}
		out = append(out, fmt.Sprintf("%s:%d: %s passes an error or its text to a log record; log a class with errclass.Of", c.file, c.line, c.fn))
	}
	for _, e := range exceptions {
		if !used[e.site] {
			out = append(out, fmt.Sprintf("%s: the exception for %s has no reported call; remove it", e.site, e.unit))
		}
	}
	return out
}

func TestLogCallsCarryNoErrorText(t *testing.T) {
	calls, err := logTextCalls("../..", "internal", "cmd")
	if err != nil {
		t.Fatal(err)
	}
	for _, f := range checkLogText(calls, logTextExceptions) {
		t.Error(f)
	}
}

func TestLogCallsCarryNoErrorTextFixture(t *testing.T) {
	calls, err := logTextCalls("testdata", "logtext")
	if err != nil {
		t.Fatal(err)
	}
	reported := func(line int, fn string) string {
		return fmt.Sprintf("logtext/logtext.go:%d: %s passes an error or its text to a log record; log a class with errclass.Of", line, fn)
	}
	var inReported []string
	for _, line := range []int{16, 17, 18, 19, 20, 21, 22, 23, 24, 25, 26, 27, 28, 29} {
		inReported = append(inReported, reported(line, "reported"))
	}
	others := []string{
		reported(36, "(*runner).run"),
		reported(41, "runner.each"),
		reported(48, "(*queue).put"),
		reported(51, "(top level)"),
	}
	t.Run("calls", func(t *testing.T) {
		got := checkLogText(calls, nil)
		if want := slices.Concat(inReported, others); !slices.Equal(got, want) {
			t.Errorf("failures:\n got %q\nwant %q", got, want)
		}
	})
	t.Run("exceptions", func(t *testing.T) {
		got := checkLogText(calls, []logTextException{
			{site: "logtext/logtext.go:reported", unit: "#1"},
			{site: "logtext/logtext.go:allowed", unit: "#2"},
		})
		want := slices.Concat(others, []string{"logtext/logtext.go:allowed: the exception for #2 has no reported call; remove it"})
		if !slices.Equal(got, want) {
			t.Errorf("failures:\n got %q\nwant %q", got, want)
		}
	})
}
