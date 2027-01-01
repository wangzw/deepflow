package exec

import (
	"fmt"
	"path"
	"slices"
	"sort"
	"strings"

	"github.com/wangzw/deepflow/internal/base/ids"
)

// CheckVariableName returns nil when name is letters, digits and underscores with a non-digit first
// character, and a *BadNameError with NameSyntax otherwise.
func CheckVariableName(name string) error {
	ok := name != ""
	for i := 0; i < len(name) && ok; i++ {
		c := name[i]
		switch {
		case c >= 'a' && c <= 'z', c >= 'A' && c <= 'Z', c == '_':
		case c >= '0' && c <= '9':
			ok = i > 0
		default:
			ok = false
		}
	}
	if !ok {
		return &BadNameError{Name: name, Reason: NameSyntax}
	}
	return nil
}

// invalidError lists every problem of one request and matches ErrInvalidRequest.
type invalidError struct {
	problems []string
}

func (e *invalidError) Error() string {
	return "exec: invalid request: " + strings.Join(e.problems, "; ")
}

func (e *invalidError) Unwrap() error { return ErrInvalidRequest }

// checker collects problems; its error is nil when none was found.
type checker struct {
	problems []string
}

func (c *checker) add(field, format string, args ...any) {
	c.problems = append(c.problems, field+": "+fmt.Sprintf(format, args...))
}

func (c *checker) err() error {
	if len(c.problems) == 0 {
		return nil
	}
	return &invalidError{problems: c.problems}
}

func (c *checker) key(field string, k ids.IdempotencyKey) {
	if _, err := ids.ParseKey(string(k)); err != nil {
		c.add(field, "%v", err)
	}
}

func checkID[T ids.ID](c *checker, field string, s T, required bool) {
	if s == "" && !required {
		return
	}
	if _, err := ids.Parse[T](string(s)); err != nil {
		c.add(field, "%v", err)
	}
}

func (c *checker) absClean(field, p string) {
	switch {
	case !path.IsAbs(p):
		c.add(field, "%q is not an absolute path", p)
	case path.Clean(p) != p:
		c.add(field, "%q is not a clean path", p)
	}
}

func (c *checker) envKeys(field string, env map[string]string) {
	for _, k := range sortedKeys(env) {
		if CheckVariableName(k) != nil {
			c.add(field, "key %q is not a valid variable name", k)
		}
	}
}

func sortedKeys(m map[string]string) []string {
	keys := make([]string, 0, len(m))
	for k := range m {
		keys = append(keys, k)
	}
	sort.Strings(keys)
	return keys
}

func (c *checker) labelKeys(field string, labels map[string]string) {
	if _, ok := labels[""]; ok {
		c.add(field, "empty label key")
	}
}

// Validate checks the request and reports every problem in one error wrapping ErrInvalidRequest.
func (r CreateRequest) Validate() error {
	var c checker
	c.key("Key", r.Key)
	checkID(&c, "Project", r.Project, false)
	switch r.Kind {
	case KindSession:
	case KindDedicated:
		if r.Project == "" {
			c.add("Project", "a dedicated sandbox needs a project")
		}
	default:
		c.add("Kind", "unknown kind %q", r.Kind)
	}
	c.labelKeys("Labels", r.Labels)
	if r.Declaration.Image == "" {
		c.add("Declaration.Image", "empty")
	}
	seen := map[string]bool{}
	for i, m := range r.Declaration.Mounts {
		f := fmt.Sprintf("Declaration.Mounts[%d].HostPath", i)
		c.absClean(f, m.HostPath)
		if m.HostPath == "/" {
			c.add(f, "the root directory cannot be mounted")
		}
		if seen[m.HostPath] {
			c.add(f, "%q is declared twice", m.HostPath)
		}
		seen[m.HostPath] = true
		if overlapsProgramDir(m.HostPath) {
			c.add(f, "%q overlaps %s", m.HostPath, ProgramDir)
		}
	}
	c.envKeys("Declaration.Env", r.Declaration.Env)
	return c.err()
}

func overlapsProgramDir(p string) bool {
	return p == ProgramDir || strings.HasPrefix(p, ProgramDir+"/") || strings.HasPrefix(ProgramDir, strings.TrimSuffix(p, "/")+"/")
}

func (r SandboxRef) check(c *checker, field string) {
	switch {
	case r.ID == "" && r.DedicatedOf == "":
		c.add(field, "neither ID nor DedicatedOf is set")
	case r.ID != "" && r.DedicatedOf != "":
		c.add(field, "both ID and DedicatedOf are set")
	default:
		checkID(c, field+".ID", r.ID, false)
		checkID(c, field+".DedicatedOf", r.DedicatedOf, false)
	}
}

// Validate checks that exactly one of ID and DedicatedOf is set and well formed.
func (r SandboxRef) Validate() error {
	var c checker
	r.check(&c, "SandboxRef")
	return c.err()
}

// Validate checks the request and reports every problem in one error wrapping ErrInvalidRequest.
func (r StartRequest) Validate() error {
	var c checker
	r.Sandbox.check(&c, "Sandbox")
	c.key("Key", r.Key)
	if r.Origin == "" {
		c.add("Origin", "empty")
	}
	if len(r.Argv) == 0 || r.Argv[0] == "" {
		c.add("Argv", "needs a non-empty first element")
	}
	c.absClean("Dir", r.Dir)
	c.envKeys("Env", r.Env)
	names := map[string]bool{}
	for i, n := range r.Credentials {
		f := fmt.Sprintf("Credentials[%d]", i)
		if CheckVariableName(n) != nil {
			c.add(f, "%q is not a valid credential name", n)
		}
		if names[n] {
			c.add(f, "%q is listed twice", n)
		}
		names[n] = true
	}
	if r.Timeout < 0 {
		c.add("Timeout", "negative")
	}
	if r.MainClone != "" {
		c.absClean("MainClone", r.MainClone)
	}
	return c.err()
}

// Validate checks the query.
func (q ListQuery) Validate() error {
	var c checker
	checkID(&c, "Project", q.Project, false)
	c.labelKeys("Labels", q.Labels)
	return c.err()
}

// Validate checks the query.
func (q CommandQuery) Validate() error {
	var c checker
	if !slices.Contains([]CommandState{"", CommandQueued, CommandStarting, CommandRunning, CommandFinished}, q.State) {
		c.add("State", "unknown state %q", q.State)
	}
	if q.Limit < 0 {
		c.add("Limit", "negative")
	}
	checkID(&c, "After", q.After, false)
	return c.err()
}

// Validate checks the reference; an empty Path names the root and is accepted.
func (f FileRef) Validate() error {
	var c checker
	checkID(&c, "Project", f.Project, false)
	if f.Path != "" {
		switch {
		case f.Path == ".":
			c.add("Path", "use the empty path for the root")
		case strings.ContainsRune(f.Path, 0):
			c.add("Path", "contains a NUL character")
		case path.IsAbs(f.Path):
			c.add("Path", "%q is not relative", f.Path)
		case path.Clean(f.Path) != f.Path:
			c.add("Path", "%q is not a clean path", f.Path)
		case slices.Contains(strings.Split(f.Path, "/"), ".."):
			c.add("Path", "%q has a .. element", f.Path)
		}
	}
	return c.err()
}

// Validate checks the query.
func (q UseQuery) Validate() error {
	var c checker
	if q.Limit < 0 {
		c.add("Limit", "negative")
	}
	if !q.Since.IsZero() && !q.Until.IsZero() && q.Since.After(q.Until) {
		c.add("Since", "after Until")
	}
	return c.err()
}
