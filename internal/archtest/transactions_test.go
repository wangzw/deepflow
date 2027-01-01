package archtest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"go/ast"
	"go/importer"
	"go/parser"
	"go/token"
	"go/types"
	"io"
	"maps"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

const gormPath = "gorm.io/gorm"

// transactionOwner is the only package tree that may open a GORM transaction itself.
const transactionOwner = modulePath + "/internal/base/dbtx"

// allowMarker, followed by a reason, on the line before a use in a _test.go
// file allows that one line.
const allowMarker = "//archtest:allow-direct-tx"

// gormTransactionMethods are the methods of *gorm.DB that open a transaction.
var gormTransactionMethods = []string{"Transaction", "Begin"}

type typedPackage struct {
	ImportPath   string
	Dir          string
	GoFiles      []string
	TestGoFiles  []string
	XTestGoFiles []string
	Export       string
	DepOnly      bool
	ForTest      string
	Error        *struct{ Err string }
}

// transactionViolations type-checks files as the package path and reports every
// use of a (*gorm.DB) method that opens a transaction, a call or a method value,
// except on a line of a _test.go file right after allowMarker and a reason. It
// also reports every marker that is outside a _test.go file, has no reason or
// allows nothing.
func transactionViolations(fset *token.FileSet, path string, files []*ast.File, imp types.Importer) ([]string, error) {
	info := &types.Info{Selections: map[*ast.SelectorExpr]*types.Selection{}}
	var typeErrs []string
	conf := types.Config{Importer: imp, Error: func(err error) { typeErrs = append(typeErrs, err.Error()) }}
	_, _ = conf.Check(path, fset, files, info)
	if len(typeErrs) > 0 {
		return nil, fmt.Errorf("type-check %s: %s", path, strings.Join(typeErrs, "; "))
	}
	type fileLine struct {
		file string
		line int
	}
	var out []string
	allowed := map[fileLine]bool{}
	for _, f := range files {
		name := fset.Position(f.Package).Filename
		for _, group := range f.Comments {
			for _, c := range group.List {
				rest, ok := strings.CutPrefix(c.Text, allowMarker)
				if !ok || (rest != "" && rest[0] != ' ' && rest[0] != '\t') {
					continue
				}
				line := fset.Position(c.Slash).Line
				switch {
				case !strings.HasSuffix(name, "_test.go"):
					out = append(out, fmt.Sprintf("%s:%d: %s is honoured only in _test.go files", filepath.Base(name), line, allowMarker))
				case strings.TrimSpace(rest) == "":
					out = append(out, fmt.Sprintf("%s:%d: %s needs a reason", filepath.Base(name), line, allowMarker))
				default:
					allowed[fileLine{name, line + 1}] = false
				}
			}
		}
	}
	for sel, s := range info.Selections {
		fn, ok := s.Obj().(*types.Func)
		if !ok || fn.Pkg() == nil || fn.Pkg().Path() != gormPath || !slices.Contains(gormTransactionMethods, fn.Name()) {
			continue
		}
		recv := fn.Type().(*types.Signature).Recv()
		ptr, ok := recv.Type().(*types.Pointer)
		if !ok {
			continue
		}
		if named, ok := ptr.Elem().(*types.Named); !ok || named.Obj().Name() != "DB" {
			continue
		}
		pos := fset.Position(sel.Sel.Pos())
		key := fileLine{pos.Filename, pos.Line}
		if _, ok := allowed[key]; ok {
			allowed[key] = true
			continue
		}
		out = append(out, fmt.Sprintf("%s:%d: (*gorm.DB).%s is used outside internal/base/dbtx; open a transaction that writes with speed's db.Transact",
			filepath.Base(pos.Filename), pos.Line, fn.Name()))
	}
	for key, used := range allowed {
		if !used {
			out = append(out, fmt.Sprintf("%s:%d: %s is not followed by a line that opens a GORM transaction", filepath.Base(key.file), key.line-1, allowMarker))
		}
	}
	slices.Sort(out)
	return out, nil
}

func parseFiles(fset *token.FileSet, dir string, names []string) ([]*ast.File, error) {
	var files []*ast.File
	for _, n := range names {
		f, err := parser.ParseFile(fset, filepath.Join(dir, n), nil, parser.SkipObjectResolution|parser.ParseComments)
		if err != nil {
			return nil, err
		}
		files = append(files, f)
	}
	return files, nil
}

func exportImporter(fset *token.FileSet, export map[string]string) types.Importer {
	return importer.ForCompiler(fset, "gc", func(path string) (io.ReadCloser, error) {
		file, ok := export[path]
		if !ok || file == "" {
			return nil, fmt.Errorf("no export data for %q", path)
		}
		return os.Open(file)
	})
}

func listTyped(t *testing.T, tags string, patterns ...string) []typedPackage {
	t.Helper()
	args := []string{"list", "-e", "-export", "-deps", "-test", "-json=ImportPath,Dir,GoFiles,TestGoFiles,XTestGoFiles,Export,DepOnly,ForTest,Error"}
	if tags != "" {
		args = append(args, "-tags="+tags)
	}
	args = append(args, patterns...)
	cmd := exec.Command("go", args...)
	cmd.Dir = "../.."
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.Output()
	if err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	var pkgs []typedPackage
	dec := json.NewDecoder(bytes.NewReader(stdout))
	for {
		var p typedPackage
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("decode go list output: %v", err)
		}
		pkgs = append(pkgs, p)
	}
	return pkgs
}

// checkTransactions applies the transaction rule to the packages of the module
// that pkgs, the output of listTyped, lists. It returns every failure and the
// number of file sets it type-checked.
func checkTransactions(pkgs []typedPackage) (failures []string, checked int) {
	export := map[string]string{}
	// testExport holds, per package under test, the variants go list -test
	// recompiled with its test files: the external test package imports these
	// in place of the plain packages.
	testExport := map[string]map[string]string{}
	for _, p := range pkgs {
		switch {
		case p.Export == "":
		case p.ForTest == "":
			export[p.ImportPath] = p.Export
		default:
			if testExport[p.ForTest] == nil {
				testExport[p.ForTest] = map[string]string{}
			}
			path, _, _ := strings.Cut(p.ImportPath, " ")
			testExport[p.ForTest][path] = p.Export
		}
	}
	for _, p := range pkgs {
		if p.ForTest != "" || p.DepOnly || !strings.HasPrefix(p.ImportPath, modulePath+"/") || strings.HasSuffix(p.ImportPath, ".test") {
			continue
		}
		if p.Error != nil {
			failures = append(failures, fmt.Sprintf("package %s failed to load: %s", p.ImportPath, p.Error.Err))
			continue
		}
		if hasPathPrefix(p.ImportPath, transactionOwner) {
			continue
		}
		xExport := export
		if len(p.XTestGoFiles) > 0 {
			xExport = maps.Clone(export)
			maps.Copy(xExport, testExport[p.ImportPath])
		}
		fset := token.NewFileSet()
		for _, set := range []struct {
			path   string
			names  []string
			export map[string]string
		}{
			{p.ImportPath, slices.Concat(p.GoFiles, p.TestGoFiles), export},
			{p.ImportPath + "_test", p.XTestGoFiles, xExport},
		} {
			if len(set.names) == 0 {
				continue
			}
			files, err := parseFiles(fset, p.Dir, set.names)
			if err != nil {
				failures = append(failures, fmt.Sprintf("parse %s: %v", set.path, err))
				continue
			}
			found, err := transactionViolations(fset, set.path, files, exportImporter(fset, set.export))
			if err != nil {
				failures = append(failures, err.Error())
				continue
			}
			checked++
			for _, v := range found {
				failures = append(failures, set.path+": "+v)
			}
		}
	}
	return failures, checked
}

func TestNoDirectTransactions(t *testing.T) {
	for _, tags := range []string{"", "integration,browser,deepcheck"} {
		t.Run("tags="+tags, func(t *testing.T) {
			failures, checked := checkTransactions(listTyped(t, tags, "./..."))
			for _, f := range failures {
				t.Error(f)
			}
			if checked == 0 {
				t.Error("no package was checked")
			}
		})
	}
}

const violationMsg = " is used outside internal/base/dbtx; open a transaction that writes with speed's db.Transact"

func TestNoDirectTransactionsFixture(t *testing.T) {
	t.Run("calls", func(t *testing.T) {
		got := fixtureViolations(t, "directtx", "directtx.go")
		want := []string{
			"directtx.go:12: (*gorm.DB).Transaction" + violationMsg,
			"directtx.go:16: (*gorm.DB).Begin" + violationMsg,
			"directtx.go:20: (*gorm.DB).Begin" + violationMsg,
			"directtx.go:24: (*gorm.DB).Begin" + violationMsg,
			"directtx.go:30: (*gorm.DB).Transaction" + violationMsg,
		}
		if !slices.Equal(got, want) {
			t.Errorf("violations:\n got %q\nwant %q", got, want)
		}
	})
	t.Run("markers", func(t *testing.T) {
		got := fixtureViolations(t, "allowtx", "allowtx.go", "allowtx_test.go")
		want := []string{
			"allowtx.go:10: (*gorm.DB).Begin" + violationMsg,
			"allowtx.go:9: " + allowMarker + " is honoured only in _test.go files",
			"allowtx_test.go:11: " + allowMarker + " needs a reason",
			"allowtx_test.go:12: (*gorm.DB).Begin" + violationMsg,
			"allowtx_test.go:16: " + allowMarker + " is not followed by a line that opens a GORM transaction",
			"allowtx_test.go:18: (*gorm.DB).Begin" + violationMsg,
			"allowtx_test.go:24: (*gorm.DB).Begin" + violationMsg,
		}
		if !slices.Equal(got, want) {
			t.Errorf("violations:\n got %q\nwant %q", got, want)
		}
	})
	t.Run("test files", func(t *testing.T) {
		const pkg = modulePath + "/internal/archtest/testdata/testfiles"
		got, _ := checkTransactions(listTyped(t, "", "./internal/archtest/testdata/testfiles"))
		want := []string{
			pkg + ": internal_test.go:10: (*gorm.DB).Transaction" + violationMsg,
			pkg + "_test: external_test.go:10: (*gorm.DB).Begin" + violationMsg,
		}
		if !slices.Equal(got, want) {
			t.Errorf("failures:\n got %q\nwant %q", got, want)
		}
	})
}

// fixtureViolations type-checks the named files of testdata/dir as one package
// and returns what transactionViolations reports.
func fixtureViolations(t *testing.T, dir string, names ...string) []string {
	t.Helper()
	cmd := exec.Command("go", "list", "-export", "-deps", "-json=ImportPath,Export", "gorm.io/gorm", "database/sql")
	cmd.Dir = "../.."
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.Output()
	if err != nil {
		t.Fatalf("go list: %v\n%s", err, stderr.String())
	}
	export := map[string]string{}
	dec := json.NewDecoder(bytes.NewReader(stdout))
	for {
		var p typedPackage
		if derr := dec.Decode(&p); derr == io.EOF {
			break
		} else if derr != nil {
			t.Fatalf("decode go list output: %v", derr)
		}
		export[p.ImportPath] = p.Export
	}

	fset := token.NewFileSet()
	files, err := parseFiles(fset, filepath.Join("testdata", dir), names)
	if err != nil {
		t.Fatal(err)
	}
	got, err := transactionViolations(fset, modulePath+"/internal/archtest/testdata/"+dir, files, exportImporter(fset, export))
	if err != nil {
		t.Fatal(err)
	}
	return got
}
