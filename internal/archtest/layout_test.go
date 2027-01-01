package archtest

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"path/filepath"
	"slices"
)

// rootDeclaresModule reports a module root package that declares a top-level function named Module.
func rootDeclaresModule(p listedPackage) []string {
	var out []string
	fset := token.NewFileSet()
	for _, name := range slices.Concat(p.GoFiles, p.TestGoFiles) {
		file, err := parser.ParseFile(fset, filepath.Join(p.Dir, name), nil, parser.SkipObjectResolution)
		if err != nil {
			out = append(out, fmt.Sprintf("%s: cannot parse %s: %v", p.ImportPath, name, err))
			continue
		}
		for _, d := range file.Decls {
			if fn, ok := d.(*ast.FuncDecl); ok && fn.Recv == nil && fn.Name.Name == "Module" {
				out = append(out, fmt.Sprintf("%s: root package declares func Module in %s; the root holds the contract and assembly lives in internal/<module>/assembly", p.ImportPath, name))
			}
		}
	}
	return out
}
