package archtest

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"os/exec"
	"slices"
	"strings"
	"testing"
)

const (
	modulePath = "github.com/wangzw/deepflow"
	speedPath  = "github.com/vislake/speed/pkg"
	// tenanttestPath writes a tenant into a context without the roster's checks, so only test files may import it.
	tenanttestPath = speedPath + "/tenant/tenanttest"
)

// modules lists the business modules from the top of the dependency order to the bottom.
var modules = []string{
	"host", "dashboard", "intake", "stats", "reconcile", "flow",
	"telemetry", "agent", "ledger", "train", "exec", "external",
}

// tagSets are the build-tag sets every dependency check runs under: none, then
// the tags of the scheduled suites.
var tagSets = []string{"", "integration,browser,deepcheck,ledgerdeep,traindeep,flowagree,flowbench"}

// sharedPackages are the top-level packages under internal/ that are not business modules and import none.
var sharedPackages = []string{"base", "stepkit"}

// otherInternal are the top-level packages under internal/ that are neither modules nor shared packages.
var otherInternal = []string{"archtest"}

// speedRules maps a speed package family to the modules allowed to import it.
var speedRules = []struct {
	family  string
	allowed []string
}{
	{"sandbox", []string{"exec", "host"}},
	{"credential", []string{"agent", "exec", "external", "host"}},
	{"audit", []string{"exec", "host"}},
}

type listedPackage struct {
	ImportPath   string
	Dir          string
	GoFiles      []string
	TestGoFiles  []string
	Imports      []string
	TestImports  []string
	XTestImports []string
	Error        *struct{ Err string }
	DepsErrors   []*struct{ Err string }
}

func hasPathPrefix(path, prefix string) bool {
	return path == prefix || strings.HasPrefix(path, prefix+"/")
}

// moduleOf returns the module name when path is a package of a business module under internal/.
func moduleOf(rel string) (string, bool) {
	for _, m := range modules {
		if hasPathPrefix(rel, "internal/"+m) {
			return m, true
		}
	}
	return "", false
}

// isAssembly reports whether rel is a package under internal/<module>/assembly.
func isAssembly(rel string) bool {
	m, ok := moduleOf(rel)
	return ok && hasPathPrefix(rel, "internal/"+m+"/assembly")
}

func isShared(rel string) bool {
	for _, s := range sharedPackages {
		if hasPathPrefix(rel, "internal/"+s) {
			return true
		}
	}
	return false
}

func moduleViolations(pkgs []listedPackage) []string {
	found := map[string]bool{}
	add := func(importer, imported, rule string) {
		found[fmt.Sprintf("%s imports %s: %s", importer, imported, rule)] = true
	}
	for _, p := range pkgs {
		rel, ok := strings.CutPrefix(p.ImportPath, modulePath+"/")
		if !ok {
			continue
		}
		importerModule, inModule := moduleOf(rel)
		importerShared := isShared(rel)
		isCmd := hasPathPrefix(rel, "cmd/deepflow")

		if top, ok := strings.CutPrefix(rel, "internal/"); ok {
			top, _, _ = strings.Cut(top, "/")
			if !inModule && !importerShared && !slices.Contains(otherInternal, top) {
				found[fmt.Sprintf("%s: top-level package internal/%s is not a module, a shared package or archtest", p.ImportPath, top)] = true
			}
		}

		isRoot := inModule && rel == "internal/"+importerModule
		if isRoot {
			for _, v := range rootDeclaresModule(p) {
				found[v] = true
			}
		}

		imports := slices.Concat(p.Imports, p.TestImports, p.XTestImports)
		inProcess := slices.Concat(p.Imports, p.TestImports)
		for _, imp := range imports {
			if relImp, ok := strings.CutPrefix(imp, modulePath+"/"); ok {
				importedModule, importedIsModule := moduleOf(relImp)
				if isRoot && importedIsModule && importedModule == importerModule && relImp != rel && slices.Contains(inProcess, imp) {
					add(p.ImportPath, imp, fmt.Sprintf("the root package of module %s imports none of its subpackages, in-package test files included", importerModule))
				}
				if importedIsModule && isAssembly(relImp) && !hasPathPrefix(rel, "internal/host") && p.ImportPath != imp {
					add(p.ImportPath, imp, "an assembly package is imported only by packages under internal/host and by its own test packages")
				}
				switch {
				case importerShared && importedIsModule:
					add(p.ImportPath, imp, "packages under internal/base and internal/stepkit import no module")
				case isCmd && !hasPathPrefix(relImp, "internal/host"):
					add(p.ImportPath, imp, "cmd/deepflow imports only internal/host among this module's packages")
				case inModule && importedIsModule && importerModule != importedModule:
					im, in := slices.Index(modules, importerModule), slices.Index(modules, importedModule)
					switch {
					case in < im:
						add(p.ImportPath, imp, fmt.Sprintf("module %s must not import %s, which is above it in the module order", importerModule, importedModule))
					case importerModule == "stats" && importedModule == "reconcile":
						add(p.ImportPath, imp, "module stats must not import reconcile")
					}
				}
			}
			for _, r := range speedRules {
				if hasPathPrefix(imp, speedPath+"/"+r.family) && !slices.Contains(r.allowed, importerModule) {
					add(p.ImportPath, imp, fmt.Sprintf("speed %s packages may be imported only by %s", r.family, strings.Join(r.allowed, ", ")))
				}
			}
		}
		if rel == "cmd/deepflow-otel-headers" {
			for _, imp := range p.Imports {
				first, _, _ := strings.Cut(imp, "/")
				if strings.Contains(first, ".") {
					add(p.ImportPath, imp, "cmd/deepflow-otel-headers imports only the standard library outside its tests")
				}
			}
		}
		for _, imp := range p.Imports {
			if hasPathPrefix(imp, tenanttestPath) {
				add(p.ImportPath, imp, "speed's tenanttest may be imported only by test files")
			}
		}
	}
	out := make([]string, 0, len(found))
	for v := range found {
		out = append(out, v)
	}
	slices.Sort(out)
	return out
}

func listPackages(t *testing.T, tags string) []listedPackage {
	t.Helper()
	args := []string{"list", "-e", "-json"}
	if tags != "" {
		args = append(args, "-tags="+tags)
	}
	args = append(args, "./...")
	cmd := exec.Command("go", args...)
	cmd.Dir = "../.."
	var stderr bytes.Buffer
	cmd.Stderr = &stderr
	stdout, err := cmd.Output()
	if err != nil {
		t.Fatalf("go %s: %v\n%s", strings.Join(args, " "), err, stderr.String())
	}
	var pkgs []listedPackage
	dec := json.NewDecoder(bytes.NewReader(stdout))
	for {
		var p listedPackage
		if err := dec.Decode(&p); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("decode go list output: %v", err)
		}
		pkgs = append(pkgs, p)
	}
	return pkgs
}

func TestModuleDependencies(t *testing.T) {
	for _, tags := range tagSets {
		t.Run("tags="+tags, func(t *testing.T) {
			pkgs := listPackages(t, tags)
			seen := map[string]bool{}
			for _, p := range pkgs {
				seen[p.ImportPath] = true
				if p.Error != nil {
					t.Errorf("package %s failed to load: %s", p.ImportPath, p.Error.Err)
				}
				for _, e := range p.DepsErrors {
					t.Errorf("package %s has a dependency that failed to load: %s", p.ImportPath, e.Err)
				}
			}
			for _, m := range modules {
				if path := modulePath + "/internal/" + m; !seen[path] {
					t.Errorf("listing lacks module package %s", path)
				}
			}
			for _, v := range moduleViolations(pkgs) {
				t.Error(v)
			}
		})
	}
}

func TestModuleDependencyViolations(t *testing.T) {
	pkg := func(path string, imports ...string) listedPackage {
		return listedPackage{ImportPath: modulePath + "/" + path, Imports: imports}
	}
	mod := func(name string) string { return modulePath + "/internal/" + name }
	speed := func(rest string) string { return speedPath + "/" + rest }

	rootRule := func(m string) string {
		return "the root package of module " + m + " imports none of its subpackages, in-package test files included"
	}
	const assemblyRule = "an assembly package is imported only by packages under internal/host and by its own test packages"

	tests := []struct {
		name string
		pkgs []listedPackage
		want []string
	}{
		{
			name: "root imports its own subpackage",
			pkgs: []listedPackage{pkg("internal/flow", mod("flow/core"))},
			want: []string{mod("flow") + " imports " + mod("flow/core") + ": " + rootRule("flow")},
		},
		{
			name: "root test file imports its own subpackage",
			pkgs: []listedPackage{{ImportPath: mod("flow"), TestImports: []string{mod("flow/core")}}},
			want: []string{mod("flow") + " imports " + mod("flow/core") + ": " + rootRule("flow")},
		},
		{
			name: "root external test imports its own subpackage",
			pkgs: []listedPackage{{ImportPath: mod("flow"), XTestImports: []string{mod("flow/flowtest")}}},
		},
		{
			name: "subpackage imports its root",
			pkgs: []listedPackage{pkg("internal/flow/core", mod("flow"))},
		},
		{
			name: "module imports another module's assembly",
			pkgs: []listedPackage{pkg("internal/intake", mod("flow/assembly"))},
			want: []string{mod("intake") + " imports " + mod("flow/assembly") + ": " + assemblyRule},
		},
		{
			name: "host imports an assembly",
			pkgs: []listedPackage{pkg("internal/host", mod("flow/assembly")), pkg("internal/host/run", mod("intake/assembly/x"))},
		},
		{
			name: "assembly's external test imports it",
			pkgs: []listedPackage{{ImportPath: mod("flow/assembly"), XTestImports: []string{mod("flow/assembly")}}},
		},
		{
			name: "root declares Module",
			pkgs: []listedPackage{{ImportPath: mod("flow"), Dir: "testdata/layout/rootmodule", GoFiles: []string{"module.go"}}},
			want: []string{mod("flow") + ": root package declares func Module in module.go; the root holds the contract and assembly lives in internal/<module>/assembly"},
		},
		{
			name: "upward import",
			pkgs: []listedPackage{pkg("internal/ledger", mod("flow"))},
			want: []string{mod("ledger") + " imports " + mod("flow") + ": module ledger must not import flow, which is above it in the module order"},
		},
		{
			name: "upward import from a subpackage",
			pkgs: []listedPackage{pkg("internal/ledger/store", mod("flow/run"))},
			want: []string{mod("ledger/store") + " imports " + mod("flow/run") + ": module ledger must not import flow, which is above it in the module order"},
		},
		{
			name: "stats imports reconcile",
			pkgs: []listedPackage{pkg("internal/stats", mod("reconcile"))},
			want: []string{mod("stats") + " imports " + mod("reconcile") + ": module stats must not import reconcile"},
		},
		{
			name: "upward import from a test file only",
			pkgs: []listedPackage{{ImportPath: mod("ledger"), TestImports: []string{mod("flow")}}},
			want: []string{mod("ledger") + " imports " + mod("flow") + ": module ledger must not import flow, which is above it in the module order"},
		},
		{
			name: "upward import from an external test file only",
			pkgs: []listedPackage{{ImportPath: mod("ledger"), XTestImports: []string{mod("flow")}}},
			want: []string{mod("ledger") + " imports " + mod("flow") + ": module ledger must not import flow, which is above it in the module order"},
		},
		{
			name: "base imports a module",
			pkgs: []listedPackage{pkg("internal/base/clock", mod("ledger"))},
			want: []string{mod("base/clock") + " imports " + mod("ledger") + ": packages under internal/base and internal/stepkit import no module"},
		},
		{
			name: "stepkit imports a module",
			pkgs: []listedPackage{pkg("internal/stepkit", mod("host/x"))},
			want: []string{mod("stepkit") + " imports " + mod("host/x") + ": packages under internal/base and internal/stepkit import no module"},
		},
		{
			name: "unlisted top-level package",
			pkgs: []listedPackage{pkg("internal/misc")},
			want: []string{mod("misc") + ": top-level package internal/misc is not a module, a shared package or archtest"},
		},
		{
			name: "cmd/deepflow imports another module",
			pkgs: []listedPackage{pkg("cmd/deepflow", mod("host"), mod("flow"))},
			want: []string{modulePath + "/cmd/deepflow imports " + mod("flow") + ": cmd/deepflow imports only internal/host among this module's packages"},
		},
		{
			name: "cmd/deepflow imports a shared package",
			pkgs: []listedPackage{pkg("cmd/deepflow", mod("host"), mod("base"))},
			want: []string{modulePath + "/cmd/deepflow imports " + mod("base") + ": cmd/deepflow imports only internal/host among this module's packages"},
		},
		{
			name: "cmd/deepflow imports a non-internal package of this module",
			pkgs: []listedPackage{pkg("cmd/deepflow", modulePath+"/pkg/x")},
			want: []string{modulePath + "/cmd/deepflow imports " + modulePath + "/pkg/x: cmd/deepflow imports only internal/host among this module's packages"},
		},
		{
			name: "agent imports speed sandbox",
			pkgs: []listedPackage{pkg("internal/agent", speed("sandbox/docker"))},
			want: []string{mod("agent") + " imports " + speed("sandbox/docker") + ": speed sandbox packages may be imported only by exec, host"},
		},
		{
			name: "flow imports speed credential",
			pkgs: []listedPackage{pkg("internal/flow", speed("credential"))},
			want: []string{mod("flow") + " imports " + speed("credential") + ": speed credential packages may be imported only by agent, exec, external, host"},
		},
		{
			name: "ledger imports speed audit",
			pkgs: []listedPackage{pkg("internal/ledger", speed("audit"))},
			want: []string{mod("ledger") + " imports " + speed("audit") + ": speed audit packages may be imported only by exec, host"},
		},
		{
			name: "non-test file imports speed tenanttest",
			pkgs: []listedPackage{pkg("internal/stats/statstest", speed("tenant/tenanttest"))},
			want: []string{mod("stats/statstest") + " imports " + speed("tenant/tenanttest") + ": speed's tenanttest may be imported only by test files"},
		},
		{
			name: "program outside internal imports speed tenanttest",
			pkgs: []listedPackage{pkg("cmd/deepflow-step", speed("tenant/tenanttest"))},
			want: []string{modulePath + "/cmd/deepflow-step imports " + speed("tenant/tenanttest") + ": speed's tenanttest may be imported only by test files"},
		},
		{
			name: "speed path matched on whole segments",
			pkgs: []listedPackage{pkg("internal/flow", speed("sandboxes"), speed("credentialed/x"), speed("tenant/tenanttests"))},
		},
		{
			name: "host imports every module",
			pkgs: []listedPackage{pkg("internal/host", mod("dashboard"), mod("flow"), mod("external"), mod("base"))},
		},
		{
			name: "flow imports ledger",
			pkgs: []listedPackage{pkg("internal/flow", mod("ledger"))},
		},
		{
			name: "module imports base",
			pkgs: []listedPackage{pkg("internal/ledger", mod("base"), mod("base/x"))},
		},
		{
			name: "exec imports speed sandbox",
			pkgs: []listedPackage{pkg("internal/exec", speed("sandbox"))},
		},
		{
			name: "external imports speed credential",
			pkgs: []listedPackage{pkg("internal/external", speed("credential/helper"))},
		},
		{
			name: "agent imports speed credential",
			pkgs: []listedPackage{pkg("internal/agent", speed("credential"))},
		},
		{
			name: "test files import speed tenanttest",
			pkgs: []listedPackage{{ImportPath: mod("stats/statstest"), TestImports: []string{speed("tenant/tenanttest")}, XTestImports: []string{speed("tenant/tenanttest")}}},
		},
		{
			name: "module imports speed tenant",
			pkgs: []listedPackage{pkg("internal/ledger", speed("tenant"))},
		},
		{
			name: "cmd/deepflow imports host and the standard library",
			pkgs: []listedPackage{pkg("cmd/deepflow", mod("host"), mod("host/run"), "os")},
		},
		{
			name: "other programs are unconstrained",
			pkgs: []listedPackage{pkg("cmd/deepflow-step", mod("flow"), mod("stepkit"))},
		},
		{
			name: "otel headers program imports agent",
			pkgs: []listedPackage{pkg("cmd/deepflow-otel-headers", mod("agent"))},
			want: []string{modulePath + "/cmd/deepflow-otel-headers imports " + mod("agent") + ": cmd/deepflow-otel-headers imports only the standard library outside its tests"},
		},
		{
			name: "otel headers program imports a third-party package",
			pkgs: []listedPackage{pkg("cmd/deepflow-otel-headers", "os", "example.com/x/y")},
			want: []string{modulePath + "/cmd/deepflow-otel-headers imports example.com/x/y: cmd/deepflow-otel-headers imports only the standard library outside its tests"},
		},
		{
			name: "otel headers program imports the standard library and its test imports agent",
			pkgs: []listedPackage{{ImportPath: modulePath + "/cmd/deepflow-otel-headers", Imports: []string{"encoding/json", "os"}, TestImports: []string{mod("agent")}}},
		},
		{
			name: "archtest is a known top-level package",
			pkgs: []listedPackage{pkg("internal/archtest")},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			got := moduleViolations(tt.pkgs)
			if !slices.Equal(got, tt.want) {
				t.Errorf("violations:\n got %q\nwant %q", got, tt.want)
			}
		})
	}
}
