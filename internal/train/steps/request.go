package steps

import (
	"errors"
	"fmt"
	"io"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"
	"time"

	"github.com/vislake/speed/pkg/config"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// FetchRequest is the input of train-fetch.
type FetchRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// URL is the project's registered remote address.
	URL string `config:"url"`
	// Target is the branch fetched.
	Target string `config:"target"`
	// Build is the build the fetch serves; optional.
	Build string `config:"build"`
}

// ReplayRequest is the input of train-replay.
type ReplayRequest struct {
	// Repo is the absolute path of the main clone, where objects and the build ref are
	// written.
	Repo string
	// Location is the absolute path of the build location, through which objects are read.
	Location string
	// Build is the build id.
	Build string
	// Base is the commit the merge segment starts from.
	Base string
	// Start and End are the approved range: the first-parent chain after Start up to End.
	Start, End string
	// CommitterName and CommitterEmail are the committer of every new commit.
	CommitterName, CommitterEmail string
	// CommitterTime is the committer date of every new commit, whole seconds since the
	// epoch. It is chosen once per build and passed unchanged to every replay of the build.
	CommitterTime time.Time
	// FixedBase and FixedTip are the fixed segment of an answer; both or neither.
	FixedBase, FixedTip string
	// Fixes are the answer's listed fixes, by their ids in the fixed segment; only with a
	// fixed segment.
	Fixes []string
}

// BasicCheckRequest is the input of train-basic-check.
type BasicCheckRequest struct {
	// Location is the absolute path of the build location.
	Location string `config:"location"`
	// Build is the build id.
	Build string `config:"build"`
	// Commit is the commit checked.
	Commit string `config:"commit"`
	// Command is the check command, run by sh -c in the location.
	Command string `config:"command"`
}

// RestoreRequest is the input of train-restore.
type RestoreRequest struct {
	// Location is the absolute path of the build location.
	Location string `config:"location"`
	// Build is the build id, for diagnostics.
	Build string `config:"build"`
}

// PushRequest is the input of train-push.
type PushRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// URL is the project's registered remote address.
	URL string `config:"url"`
	// Commit is the commit pushed.
	Commit string `config:"commit"`
	// Branch is the remote branch created.
	Branch string `config:"branch"`
	// Build is the build the push serves; optional.
	Build string `config:"build"`
}

// HoldRequest is the input of train-hold.
type HoldRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Entry is the entry whose fixed segment is kept.
	Entry string `config:"entry"`
	// Commit is the fixed segment's tip.
	Commit string `config:"commit"`
}

// DropRequest is the input of train-drop.
type DropRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// Builds are the builds whose build refs are deleted.
	Builds []string `config:"build"`
	// Entries are the entries whose fixed refs are deleted.
	Entries []string `config:"entry"`
}

// SweepRequest is the input of train-sweep.
type SweepRequest struct {
	// Repo is the absolute path of the main clone.
	Repo string `config:"repo"`
	// KeepBuilds are the builds whose build refs stay.
	KeepBuilds []string `config:"keep-build"`
	// KeepEntries are the entries whose fixed refs stay.
	KeepEntries []string `config:"keep-entry"`
}

// replayParams are the command-line values of train-replay.
type replayParams struct {
	Repo           string   `config:"repo"`
	Location       string   `config:"location"`
	Build          string   `config:"build"`
	Base           string   `config:"base"`
	Range          string   `config:"range"`
	CommitterName  string   `config:"committer-name"`
	CommitterEmail string   `config:"committer-email"`
	CommitterDate  string   `config:"committer-date"`
	FixedBase      string   `config:"fixed-base"`
	FixedTip       string   `config:"fixed-tip"`
	Fixes          []string `config:"fix"`
}

// request is the input of one step, on both sides of its command line.
type request interface {
	Args() []string
	Validate() error
	step() Name
	buildID() string
	// decode fills the request from the invocation and returns the flags whose values do
	// not convert.
	decode(in config.Invocation) problems
}

var (
	_ request = (*FetchRequest)(nil)
	_ request = (*ReplayRequest)(nil)
	_ request = (*BasicCheckRequest)(nil)
	_ request = (*RestoreRequest)(nil)
	_ request = (*PushRequest)(nil)
	_ request = (*HoldRequest)(nil)
	_ request = (*DropRequest)(nil)
	_ request = (*SweepRequest)(nil)
)

// carriers give each step a fresh carrier of its command-line values.
var carriers = map[Name]func() any{
	Fetch:      func() any { return &FetchRequest{} },
	Replay:     func() any { return &replayParams{} },
	BasicCheck: func() any { return &BasicCheckRequest{} },
	Restore:    func() any { return &RestoreRequest{} },
	Push:       func() any { return &PushRequest{} },
	Hold:       func() any { return &HoldRequest{} },
	Drop:       func() any { return &DropRequest{} },
	Sweep:      func() any { return &SweepRequest{} },
}

var flagHelp = map[string]struct{ placeholder, description string }{
	"repo":            {"PATH", "absolute path of the main clone"},
	"location":        {"PATH", "absolute path of the build location"},
	"url":             {"URL", "registered address of the project's remote"},
	"target":          {"BRANCH", "target branch"},
	"branch":          {"BRANCH", "remote branch to create"},
	"build":           {"ID", "build id"},
	"entry":           {"ID", "entry id"},
	"keep-build":      {"ID", "build id whose build ref stays"},
	"keep-entry":      {"ID", "entry id whose fixed ref stays"},
	"base":            {"COMMIT", "commit the merge segment starts from"},
	"commit":          {"COMMIT", "full commit id"},
	"range":           {"START..END", "approved range of the unit"},
	"committer-name":  {"NAME", "committer name of the new commits"},
	"committer-email": {"EMAIL", "committer e-mail of the new commits"},
	"committer-date":  {"SECONDS", "committer date of the new commits, seconds since the epoch"},
	"fixed-base":      {"COMMIT", "base of the fixed segment"},
	"fixed-tip":       {"COMMIT", "tip of the fixed segment"},
	"fix":             {"COMMIT", "listed fix in the fixed segment"},
	"command":         {"SHELL", "check command, run by sh -c"},
}

// clientSpec returns the command-line specification of step n: every leaf is a string or
// a list of strings, taken from the command line only and not required, so that a missing
// or invalid value reaches the step.
func clientSpec(n Name) config.ClientSpec {
	carrier := carriers[n]()
	t := reflect.TypeOf(carrier).Elem()
	items := make(map[string]config.Item, t.NumField())
	for i := range t.NumField() {
		flag := t.Field(i).Tag.Get("config")
		help := flagHelp[flag]
		items[flag] = config.Item{
			Origins:     config.OriginFlag,
			FlagName:    flag,
			Placeholder: help.placeholder,
			Description: help.description,
		}
	}
	return config.ClientSpec{Params: carrier, Items: items}
}

// argsOf returns the subcommand name and one --flag=value argument per set string field
// and per list element of carrier, in field order.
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
		}
	}
	return args
}

func decodeCarrier(in config.Invocation, target any) problems {
	if err := in.Decode(target); err != nil {
		return problems{{text: err.Error()}}
	}
	return nil
}

// Args returns the subcommand name and the arguments for the set fields.
func (q FetchRequest) Args() []string { return argsOf(Fetch, q) }

// Validate returns an error naming every invalid field, or nil.
func (q FetchRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.url("url", q.URL)
	p.branch("target", q.Target)
	p.id("build", q.Build, false)
	return p.err()
}

func (q *FetchRequest) step() Name                           { return Fetch }
func (q *FetchRequest) buildID() string                      { return q.Build }
func (q *FetchRequest) decode(in config.Invocation) problems { return decodeCarrier(in, q) }

// Args returns the subcommand name and the arguments for the set fields: --range is
// <start>..<end> and --committer-date the Unix seconds of CommitterTime.
func (q ReplayRequest) Args() []string { return argsOf(Replay, q.params()) }

func (q ReplayRequest) params() replayParams {
	p := replayParams{
		Repo: q.Repo, Location: q.Location, Build: q.Build, Base: q.Base,
		CommitterName: q.CommitterName, CommitterEmail: q.CommitterEmail,
		FixedBase: q.FixedBase, FixedTip: q.FixedTip, Fixes: q.Fixes,
	}
	if q.Start != "" || q.End != "" {
		p.Range = q.Start + ".." + q.End
	}
	if !q.CommitterTime.IsZero() {
		p.CommitterDate = strconv.FormatInt(q.CommitterTime.Unix(), 10)
	}
	return p
}

// Validate returns an error naming every invalid field, or nil.
func (q ReplayRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.path("location", q.Location)
	p.id("build", q.Build, true)
	p.commit("base", q.Base)
	switch {
	case q.Start == "" && q.End == "":
		p.add("range", "missing")
	case !validCommit(q.Start) || !validCommit(q.End):
		p.add("range", "start and end are not both full lowercase commit ids")
	}
	p.identity("committer-name", q.CommitterName)
	p.identity("committer-email", q.CommitterEmail)
	switch {
	case q.CommitterTime.IsZero():
		p.add("committer-date", "missing")
	case q.CommitterTime.Before(time.Unix(0, 0)):
		p.add("committer-date", "before the epoch")
	}
	fixed := q.FixedBase != "" || q.FixedTip != ""
	if fixed {
		p.commit("fixed-base", q.FixedBase)
		p.commit("fixed-tip", q.FixedTip)
	}
	if len(q.Fixes) > 0 && !fixed {
		p.add("fix", "given without --fixed-base and --fixed-tip")
	}
	for i, c := range q.Fixes {
		if !validCommit(c) {
			p.add("fix", fmt.Sprintf("value %d is not a full lowercase commit id", i+1))
		}
	}
	return p.err()
}

func (q *ReplayRequest) step() Name      { return Replay }
func (q *ReplayRequest) buildID() string { return q.Build }

func (q *ReplayRequest) decode(in config.Invocation) problems {
	var v replayParams
	if bad := decodeCarrier(in, &v); bad != nil {
		return bad
	}
	*q = ReplayRequest{
		Repo: v.Repo, Location: v.Location, Build: v.Build, Base: v.Base,
		CommitterName: v.CommitterName, CommitterEmail: v.CommitterEmail,
		FixedBase: v.FixedBase, FixedTip: v.FixedTip, Fixes: v.Fixes,
	}
	var bad problems
	if v.Range != "" {
		start, end, ok := strings.Cut(v.Range, "..")
		if !ok {
			bad.add("range", "not <start>..<end>")
		}
		q.Start, q.End = start, end
	}
	if v.CommitterDate != "" {
		seconds, err := strconv.ParseInt(v.CommitterDate, 10, 64)
		if err != nil {
			bad.add("committer-date", "not a whole number of seconds since the epoch")
		} else {
			q.CommitterTime = time.Unix(seconds, 0).UTC()
		}
	}
	return bad
}

// Args returns the subcommand name and the arguments for the set fields.
func (q BasicCheckRequest) Args() []string { return argsOf(BasicCheck, q) }

// Validate returns an error naming every invalid field, or nil.
func (q BasicCheckRequest) Validate() error {
	var p problems
	p.path("location", q.Location)
	p.id("build", q.Build, true)
	p.commit("commit", q.Commit)
	if q.Command == "" {
		p.add("command", "missing")
	}
	return p.err()
}

func (q *BasicCheckRequest) step() Name                           { return BasicCheck }
func (q *BasicCheckRequest) buildID() string                      { return q.Build }
func (q *BasicCheckRequest) decode(in config.Invocation) problems { return decodeCarrier(in, q) }

// Args returns the subcommand name and the arguments for the set fields.
func (q RestoreRequest) Args() []string { return argsOf(Restore, q) }

// Validate returns an error naming every invalid field, or nil.
func (q RestoreRequest) Validate() error {
	var p problems
	p.path("location", q.Location)
	p.id("build", q.Build, true)
	return p.err()
}

func (q *RestoreRequest) step() Name                           { return Restore }
func (q *RestoreRequest) buildID() string                      { return q.Build }
func (q *RestoreRequest) decode(in config.Invocation) problems { return decodeCarrier(in, q) }

// Args returns the subcommand name and the arguments for the set fields.
func (q PushRequest) Args() []string { return argsOf(Push, q) }

// Validate returns an error naming every invalid field, or nil.
func (q PushRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.url("url", q.URL)
	p.commit("commit", q.Commit)
	p.branch("branch", q.Branch)
	p.id("build", q.Build, false)
	return p.err()
}

func (q *PushRequest) step() Name                           { return Push }
func (q *PushRequest) buildID() string                      { return q.Build }
func (q *PushRequest) decode(in config.Invocation) problems { return decodeCarrier(in, q) }

// Args returns the subcommand name and the arguments for the set fields.
func (q HoldRequest) Args() []string { return argsOf(Hold, q) }

// Validate returns an error naming every invalid field, or nil.
func (q HoldRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.id("entry", q.Entry, true)
	p.commit("commit", q.Commit)
	return p.err()
}

func (q *HoldRequest) step() Name                           { return Hold }
func (q *HoldRequest) buildID() string                      { return "" }
func (q *HoldRequest) decode(in config.Invocation) problems { return decodeCarrier(in, q) }

// Args returns the subcommand name and the arguments for the set fields.
func (q DropRequest) Args() []string { return argsOf(Drop, q) }

// Validate returns an error naming every invalid field, or nil. At least one build or
// entry is required.
func (q DropRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	if len(q.Builds) == 0 && len(q.Entries) == 0 {
		p.add("build", "neither --build nor --entry given")
	}
	p.ids("build", q.Builds)
	p.ids("entry", q.Entries)
	return p.err()
}

func (q *DropRequest) step() Name                           { return Drop }
func (q *DropRequest) buildID() string                      { return "" }
func (q *DropRequest) decode(in config.Invocation) problems { return decodeCarrier(in, q) }

// Args returns the subcommand name and the arguments for the set fields.
func (q SweepRequest) Args() []string { return argsOf(Sweep, q) }

// Validate returns an error naming every invalid field, or nil.
func (q SweepRequest) Validate() error {
	var p problems
	p.path("repo", q.Repo)
	p.ids("keep-build", q.KeepBuilds)
	p.ids("keep-entry", q.KeepEntries)
	return p.err()
}

func (q *SweepRequest) step() Name                           { return Sweep }
func (q *SweepRequest) buildID() string                      { return "" }
func (q *SweepRequest) decode(in config.Invocation) problems { return decodeCarrier(in, q) }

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
		if x.flag == "" {
			parts[i] = x.text
		} else {
			parts[i] = "--" + x.flag + ": " + x.text
		}
	}
	return "invalid arguments: " + strings.Join(parts, "; ")
}

// merge appends the problems of err for flags p does not name yet.
func (p problems) merge(err error) problems {
	var more problems
	if !errors.As(err, &more) {
		return append(p, problem{text: err.Error()})
	}
	for _, x := range more {
		if !p.names(x.flag) {
			p = append(p, x)
		}
	}
	return p
}

func (p problems) names(flag string) bool {
	for _, x := range p {
		if x.flag == flag {
			return true
		}
	}
	return false
}

func (p *problems) path(flag, v string) {
	switch {
	case v == "":
		p.add(flag, "missing")
	case !filepath.IsAbs(v) || filepath.Clean(v) != v:
		p.add(flag, "not an absolute clean path")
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
	case !validBranchName(v):
		p.add(flag, "not a valid branch name")
	}
}

func (p *problems) commit(flag, v string) {
	switch {
	case v == "":
		p.add(flag, "missing")
	case !validCommit(v):
		p.add(flag, "not a full lowercase commit id")
	}
}

const badID = "not 1 to 100 ASCII letters, digits and hyphens starting with a letter or digit"

func (p *problems) id(flag, v string, required bool) {
	switch {
	case v == "" && required:
		p.add(flag, "missing")
	case v != "" && !ValidID(v):
		p.add(flag, badID)
	}
}

func (p *problems) ids(flag string, vs []string) {
	for i, v := range vs {
		if !ValidID(v) {
			p.add(flag, fmt.Sprintf("value %d is %s", i+1, badID))
		}
	}
}

func (p *problems) identity(flag, v string) {
	switch {
	case v == "":
		p.add(flag, "missing")
	case strings.ContainsAny(v, "<>\n\r"):
		p.add(flag, "contains <, > or a line break")
	}
}

// runner runs the actions of the steps. A step writes its one result document to stdout
// and git's and the basic check command's messages to stderr; env is the base environment
// of git and of the command (nil: the process environment) and git the git executable
// (empty: git from the PATH).
type runner struct {
	stdout io.Writer
	stderr io.Writer
	env    []string
	git    string
}

// input decodes the invocation into q and validates it. When an argument is missing or
// invalid it writes a usage document naming every such flag and returns the action's
// error.
func (r *runner) input(in config.Invocation, q request) error {
	bad := q.decode(in)
	if err := q.Validate(); err != nil {
		bad = bad.merge(err)
	}
	if len(bad) == 0 {
		return nil
	}
	build := q.buildID()
	if !ValidID(build) {
		build = ""
	}
	return r.fail(q.step(), build, ReasonUsage, bad.Error())
}

// newGit returns the step's git runner for the registered URL, which may be empty.
func (r *runner) newGit(url string) (*stepkit.Git, error) {
	return stepkit.NewGit(stepkit.GitOptions{Executable: r.git, RemoteURL: url, Env: r.env})
}

// gitFailed writes the error document for a failed git call: reason unsafe-config with
// the refused keys when stepkit refused the repository's configuration, otherwise reason
// with detail, after err, which carries git's kept standard error, went to stderr.
func (r *runner) gitFailed(step Name, build string, err error, reason Reason, detail string) error {
	var unsafe *stepkit.UnsafeConfigError
	if errors.As(err, &unsafe) {
		return r.fail(step, build, ReasonUnsafeConfig, "repository configuration sets refused keys: "+strings.Join(unsafe.Keys, ", "))
	}
	_, _ = fmt.Fprintln(r.stderr, err)
	return r.fail(step, build, reason, detail)
}
