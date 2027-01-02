package steps

import (
	"fmt"
	"io/fs"
	"path/filepath"
	"reflect"
	"strings"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// CheckTargetRequest is the input of flow-check-target.
type CheckTargetRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// URL is the project's registered remote address.
	URL string `config:"url"`
	// Target is the branch checked.
	Target string `config:"target"`
	// Path is a slash-separated path from the top of the target's tree whose presence is
	// checked; optional.
	Path string `config:"path"`
}

// FetchRequest is the input of flow-fetch.
type FetchRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// URL is the project's registered remote address.
	URL string `config:"url"`
	// Targets are the branches fetched: at least one, each once, none with a comma.
	Targets []string `config:"target"`
	// Tips are commits looked for on every fetched target, each once; optional.
	Tips []string `config:"tip"`
}

// CheckoutRequest is the input of flow-checkout.
type CheckoutRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// URL is the project's registered remote address.
	URL string `config:"url"`
	// Target is the branch whose shared checkout is moved.
	Target string `config:"target"`
	// Checkout is the absolute path of the target's shared checkout, inside Repo.
	Checkout string `config:"checkout"`
}

// WorktreeCreateRequest is the input of flow-worktree-create.
type WorktreeCreateRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Worktree is the absolute path of the unit's worktree, inside Repo.
	Worktree string `config:"worktree"`
	// Branch is the unit's work branch.
	Branch string `config:"branch"`
	// Start is the commit the branch starts from. Exactly one of Start and Target is set.
	Start string `config:"start"`
	// Target makes the branch start from the target's tip after a fetch with URL.
	Target string `config:"target"`
	// URL is the project's registered remote address; set with Target only.
	URL string `config:"url"`
	// Replace recreates an unstarted branch at a new start: an existing Branch at Replace
	// is moved to the start together with its worktree; optional. An existing Branch at any
	// commit other than the start and Replace gives ReasonBranchExists.
	Replace string `config:"replace"`
}

// WorktreeCheckRequest is the input of flow-worktree-check.
type WorktreeCheckRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Worktree is the absolute path of the unit's worktree, inside Repo.
	Worktree string `config:"worktree"`
	// Branch is the unit's work branch.
	Branch string `config:"branch"`
	// Rebuild makes the step add the worktree from the branch when the branch exists and
	// the worktree does not.
	Rebuild bool `config:"rebuild"`
}

// WorktreeRemoveRequest is the input of flow-worktree-remove.
type WorktreeRemoveRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Worktree is the absolute path of the unit's worktree, inside Repo.
	Worktree string `config:"worktree"`
	// Branch is the unit's work branch.
	Branch string `config:"branch"`
}

// VerifySubmissionRequest is the input of flow-verify-submission.
type VerifySubmissionRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Worktree is the absolute path of the unit's worktree, inside Repo.
	Worktree string `config:"worktree"`
	// Branch is the unit's work branch.
	Branch string `config:"branch"`
	// Start is the work branch's start.
	Start string `config:"start"`
	// Tip is the commit the evidence names; required unless NoCommits.
	Tip string `config:"tip"`
	// NoCommits checks a report without commits instead of a submission of commits.
	NoCommits bool `config:"no-commits"`
	// Export is the absolute path, inside Repo and outside Worktree, of the file the change
	// between Start and Tip is written to; optional, not with NoCommits.
	Export string `config:"export"`
}

// ExportFixRequest is the input of flow-export-fix.
type ExportFixRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Start and End are the approved range: the first-parent chain after Start up to End.
	Start string `config:"start"`
	End   string `config:"end"`
	// Base and Tip are the fixed segment: the commits after Base up to Tip.
	Base string `config:"base"`
	Tip  string `config:"tip"`
	// Fixes are the fixed segment's appended fixes, each once; optional.
	Fixes []string `config:"fix"`
	// Export is the absolute path, inside Repo, of the file the fixes and the conflict
	// resolution are written to.
	Export string `config:"export"`
}

// ChangeSizeRequest is the input of flow-change-size.
type ChangeSizeRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Base and Tip are the landed change: the difference between their trees.
	Base string `config:"base"`
	Tip  string `config:"tip"`
}

// LsRemoteRequest is the input of flow-ls-remote.
type LsRemoteRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// URL is the remote address being registered.
	URL string `config:"url"`
}

// request is the input of one step.
type request interface {
	Args() []string
	Validate() error
	step() Name
}

var (
	_ request = CheckTargetRequest{}
	_ request = FetchRequest{}
	_ request = CheckoutRequest{}
	_ request = WorktreeCreateRequest{}
	_ request = WorktreeCheckRequest{}
	_ request = WorktreeRemoveRequest{}
	_ request = VerifySubmissionRequest{}
	_ request = ExportFixRequest{}
	_ request = ChangeSizeRequest{}
	_ request = LsRemoteRequest{}
)

// argsOf returns the subcommand name and one --flag=value argument per set string field,
// per list element and per true bool field of carrier, in field order.
func argsOf(n Name, carrier any) []string {
	args := []string{string(n)}
	v := reflect.ValueOf(carrier)
	for i := range v.NumField() {
		flag := "--" + v.Type().Field(i).Tag.Get("config") + "="
		switch value := v.Field(i).Interface().(type) {
		case string:
			if value != "" {
				args = append(args, flag+value)
			}
		case []string:
			for _, e := range value {
				args = append(args, flag+e)
			}
		case bool:
			if value {
				args = append(args, flag+"true")
			}
		}
	}
	return args
}

// Args returns the subcommand name and the arguments for the set fields.
func (q CheckTargetRequest) Args() []string { return argsOf(CheckTarget, q) }

// Validate returns an error naming every invalid field, or nil.
func (q CheckTargetRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.url("url", q.URL)
	p.branch("target", q.Target)
	if q.Path != "" && !ValidTreePath(q.Path) {
		p.add("path", "not a slash-separated relative path without empty, . or .. elements")
	}
	return p.err()
}

func (CheckTargetRequest) step() Name { return CheckTarget }

// Args returns the subcommand name and the arguments for the set fields.
func (q FetchRequest) Args() []string { return argsOf(Fetch, q) }

// Validate returns an error naming every invalid field, or nil.
func (q FetchRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.url("url", q.URL)
	if len(q.Targets) == 0 {
		p.add("target", "missing")
	}
	p.list("target", q.Targets, validListedBranch, badListedBranch)
	p.list("tip", q.Tips, validCommit, badCommit)
	return p.err()
}

func (FetchRequest) step() Name { return Fetch }

// Args returns the subcommand name and the arguments for the set fields.
func (q CheckoutRequest) Args() []string { return argsOf(Checkout, q) }

// Validate returns an error naming every invalid field, or nil.
func (q CheckoutRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.url("url", q.URL)
	p.branch("target", q.Target)
	p.inside("checkout", q.Checkout, q.Repo)
	return p.err()
}

func (CheckoutRequest) step() Name { return Checkout }

// Args returns the subcommand name and the arguments for the set fields.
func (q WorktreeCreateRequest) Args() []string { return argsOf(WorktreeCreate, q) }

// Validate returns an error naming every invalid field, or nil.
func (q WorktreeCreateRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.inside("worktree", q.Worktree, q.Repo)
	p.branch("branch", q.Branch)
	switch {
	case q.Start == "" && q.Target == "":
		p.add("start", "neither --start nor --target given")
	case q.Start != "" && q.Target != "":
		p.add("start", "given with --target")
	case q.Start != "":
		p.commit("start", q.Start)
		if q.URL != "" {
			p.add("url", "given without --target")
		}
	default:
		p.branch("target", q.Target)
		p.url("url", q.URL)
	}
	if q.Replace != "" {
		p.commit("replace", q.Replace)
	}
	return p.err()
}

func (WorktreeCreateRequest) step() Name { return WorktreeCreate }

// Args returns the subcommand name and the arguments for the set fields.
func (q WorktreeCheckRequest) Args() []string { return argsOf(WorktreeCheck, q) }

// Validate returns an error naming every invalid field, or nil.
func (q WorktreeCheckRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.inside("worktree", q.Worktree, q.Repo)
	p.branch("branch", q.Branch)
	return p.err()
}

func (WorktreeCheckRequest) step() Name { return WorktreeCheck }

// Args returns the subcommand name and the arguments for the set fields.
func (q WorktreeRemoveRequest) Args() []string { return argsOf(WorktreeRemove, q) }

// Validate returns an error naming every invalid field, or nil.
func (q WorktreeRemoveRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.inside("worktree", q.Worktree, q.Repo)
	p.branch("branch", q.Branch)
	return p.err()
}

func (WorktreeRemoveRequest) step() Name { return WorktreeRemove }

// Args returns the subcommand name and the arguments for the set fields.
func (q VerifySubmissionRequest) Args() []string { return argsOf(VerifySubmission, q) }

// Validate returns an error naming every invalid field, or nil.
func (q VerifySubmissionRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.inside("worktree", q.Worktree, q.Repo)
	p.branch("branch", q.Branch)
	p.commit("start", q.Start)
	switch {
	case q.NoCommits:
		if q.Tip != "" {
			p.add("tip", "given with --no-commits")
		}
		if q.Export != "" {
			p.add("export", "given with --no-commits")
		}
	default:
		p.commit("tip", q.Tip)
		if q.Export != "" {
			p.inside("export", q.Export, q.Repo)
			if validPath(q.Worktree) && (q.Export == q.Worktree || strings.HasPrefix(q.Export, q.Worktree+"/")) {
				p.add("export", "inside --worktree")
			}
		}
	}
	return p.err()
}

func (VerifySubmissionRequest) step() Name { return VerifySubmission }

// Args returns the subcommand name and the arguments for the set fields.
func (q ExportFixRequest) Args() []string { return argsOf(ExportFix, q) }

// Validate returns an error naming every invalid field, or nil.
func (q ExportFixRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.commit("start", q.Start)
	p.commit("end", q.End)
	p.commit("base", q.Base)
	p.commit("tip", q.Tip)
	p.list("fix", q.Fixes, validCommit, badCommit)
	p.inside("export", q.Export, q.Repo)
	return p.err()
}

func (ExportFixRequest) step() Name { return ExportFix }

// Args returns the subcommand name and the arguments for the set fields.
func (q ChangeSizeRequest) Args() []string { return argsOf(ChangeSize, q) }

// Validate returns an error naming every invalid field, or nil.
func (q ChangeSizeRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.commit("base", q.Base)
	p.commit("tip", q.Tip)
	return p.err()
}

func (ChangeSizeRequest) step() Name { return ChangeSize }

// Args returns the subcommand name and the arguments for the set fields.
func (q LsRemoteRequest) Args() []string { return argsOf(LsRemote, q) }

// Validate returns an error naming every invalid field, or nil.
func (q LsRemoteRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.url("url", q.URL)
	return p.err()
}

func (LsRemoteRequest) step() Name { return LsRemote }

// problem is one invalid argument: the flag without dashes and what is wrong, never the
// value.
type problem struct{ flag, text string }

// problems are the invalid arguments of a request.
type problems []problem

func (p *problems) add(flag, text string) { *p = append(*p, problem{flag, text}) }

func (p problems) err() error {
	if len(p) == 0 {
		return nil
	}
	return p
}

// Error names every invalid flag with what is wrong.
func (p problems) Error() string {
	parts := make([]string, len(p))
	for i, x := range p {
		parts[i] = "--" + x.flag + ": " + x.text
	}
	return "invalid arguments: " + strings.Join(parts, "; ")
}

const (
	badBranch       = "not a valid branch name"
	badListedBranch = "not a valid branch name without a comma"
	badCommit       = "not a full lowercase commit id"
)

// validListedBranch reports whether a branch name can be one value of a list argument:
// the command line splits list values at commas.
func validListedBranch(name string) bool {
	return ValidBranchName(name) && !strings.Contains(name, ",")
}

func validPath(v string) bool { return filepath.IsAbs(v) && filepath.Clean(v) == v }

// ValidTreePath reports whether v names an entry below the top of a tree: slash-separated,
// relative, without empty, "." or ".." elements and without NUL.
func ValidTreePath(v string) bool {
	return v != "." && fs.ValidPath(v) && !strings.ContainsRune(v, 0)
}

// path adds a problem unless v is an absolute clean path and reports whether it is.
func (p *problems) path(flag, v string) bool {
	switch {
	case v == "":
		p.add(flag, "missing")
	case !validPath(v):
		p.add(flag, "not an absolute clean path")
	default:
		return true
	}
	return false
}

// inside adds a problem unless v is an absolute clean path strictly below repo and outside
// its .git directory; with an invalid repo only v itself is checked.
func (p *problems) inside(flag, v, repo string) {
	if !p.path(flag, v) || !validPath(repo) {
		return
	}
	rel, ok := strings.CutPrefix(v, strings.TrimSuffix(repo, "/")+"/")
	switch {
	case !ok:
		p.add(flag, "not inside --repo")
	case rel == ".git" || strings.HasPrefix(rel, ".git/"):
		p.add(flag, "inside the .git directory of --repo")
	}
}

func (p *problems) url(flag, v string) {
	if v == "" {
		p.add(flag, "missing")
		return
	}
	if _, err := stepkit.NewGit(stepkit.GitOptions{RemoteURL: v, Env: []string{}}); err != nil {
		p.add(flag, err.Error())
	}
}

func (p *problems) branch(flag, v string) {
	switch {
	case v == "":
		p.add(flag, "missing")
	case !ValidBranchName(v):
		p.add(flag, badBranch)
	}
}

func (p *problems) commit(flag, v string) {
	switch {
	case v == "":
		p.add(flag, "missing")
	case !validCommit(v):
		p.add(flag, badCommit)
	}
}

// list adds a problem for every value of vs that valid refuses or that repeats an earlier
// one.
func (p *problems) list(flag string, vs []string, valid func(string) bool, bad string) {
	seen := make(map[string]bool, len(vs))
	for i, v := range vs {
		switch {
		case !valid(v):
			p.add(flag, fmt.Sprintf("value %d is %s", i+1, bad))
		case seen[v]:
			p.add(flag, fmt.Sprintf("value %d repeats an earlier value", i+1))
		}
		seen[v] = true
	}
}
