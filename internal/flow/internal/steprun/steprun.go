package steprun

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/steps"
)

// ErrInvalid is matched by the error of an invalid Request and of ParseEnding.
var ErrInvalid = errors.New("steprun: invalid")

// Step is the request of one script step; every request type of internal/flow/steps
// satisfies it. Args returns the subcommand followed by its arguments, Validate an error
// naming every invalid argument or nil.
type Step interface {
	Args() []string
	Validate() error
}

// Request asks for one run of a script step in the project's sandbox.
type Request struct {
	// Project is the project whose sandbox runs the step.
	Project ids.ProjectID
	// Key is the key of this execution as the caller got it from the executor. One
	// execution runs each step at most once: the step's exec key is Key/<step name>, so a
	// second run of the same step under the same Key finds the command the first one
	// started, or makes Run return an error when its arguments differ; a new Key runs the
	// step again.
	Key ids.IdempotencyKey
	// Origin identifies the action, or for registration the control, that runs the step.
	Origin string
	// Timeout is the project's step timeout, after which exec ends the step.
	Timeout time.Duration
	// Step is the step to run. Its --repo= argument is the main clone exec serialises on
	// and the step's working directory.
	Step Step
	// Stderr asks for the step's standard error, at most 64 KiB; only registration sets
	// it.
	Stderr bool
}

// flowSteps are the steps a Request may run.
var flowSteps = []steps.Name{
	steps.CheckTarget, steps.Fetch, steps.Checkout, steps.WorktreeCreate, steps.WorktreeCheck,
	steps.WorktreeRemove, steps.VerifySubmission, steps.ExportFix, steps.ChangeSize, steps.LsRemote,
}

// longestStep is the longest name in flowSteps. Key must leave room for it, so whether a
// Key is valid does not depend on the step it runs.
var longestStep = slices.MaxFunc(flowSteps, func(a, b steps.Name) int { return cmp.Compare(len(a), len(b)) })

// Validate returns nil when Run accepts r, otherwise an error wrapping ErrInvalid that
// names every invalid field: Project not canonical; Key empty, not a valid key, or too
// long to take "/flow-verify-submission", the longest step name, within a valid key;
// Origin empty; Timeout not positive; Step nil, refused by its own Validate, not one of
// the ten steps of internal/flow/steps, or with no --repo= argument or more than one.
func (r Request) Validate() error {
	var p problems
	if r.Project == "" {
		p.add("Project", "missing")
	} else if _, err := ids.Parse[ids.ProjectID](string(r.Project)); err != nil {
		p.add("Project", err.Error())
	}
	if r.Key == "" {
		p.add("Key", "missing")
	} else if _, err := ids.ParseKey(string(r.Key)); err != nil {
		p.add("Key", err.Error())
	} else if _, err := ids.ParseKey(string(execKey(r.Key, longestStep))); err != nil {
		p.add("Key", fmt.Sprintf("%d bytes leave no room for \"/%s\"", len(r.Key), longestStep))
	}
	if r.Origin == "" {
		p.add("Origin", "missing")
	}
	if r.Timeout <= 0 {
		p.add("Timeout", "not positive")
	}
	if r.Step == nil {
		p.add("Step", "missing")
		return p.err()
	}
	if err := r.Step.Validate(); err != nil {
		p.add("Step", err.Error())
	}
	args := r.Step.Args()
	if _, ok := stepName(args); !ok {
		p.add("Step", "the subcommand is not a flow step")
	}
	switch n := len(repoArgs(args)); {
	case n == 0:
		p.add("Step", "no --repo= argument")
	case n > 1:
		p.add("Step", fmt.Sprintf("%d --repo= arguments", n))
	}
	return p.err()
}

func execKey(key ids.IdempotencyKey, step steps.Name) ids.IdempotencyKey {
	return key + "/" + ids.IdempotencyKey(step)
}

// stepName returns the subcommand of args when it is one of flowSteps.
func stepName(args []string) (steps.Name, bool) {
	if len(args) == 0 || !slices.Contains(flowSteps, steps.Name(args[0])) {
		return "", false
	}
	return steps.Name(args[0]), true
}

// repoArgs returns the values of the --repo= arguments after the subcommand.
func repoArgs(args []string) []string {
	var repos []string
	for _, a := range args[min(1, len(args)):] {
		if v, ok := strings.CutPrefix(a, "--repo="); ok {
			repos = append(repos, v)
		}
	}
	return repos
}

// problems are the invalid fields of a Request, each with what is wrong and never the
// value.
type problems []string

func (p *problems) add(field, text string) { *p = append(*p, field+": "+text) }

func (p problems) err() error {
	if len(p) == 0 {
		return nil
	}
	return fmt.Errorf("%w request: %s", ErrInvalid, strings.Join(p, "; "))
}

// Ending is how one run of a script step ended: one value per row of the table in
// design-flow "执行和结局", the row 丢失 split by whether the command was ever confirmed
// started. The zero value is invalid; the texts are stable.
type Ending string

// The values of Ending.
const (
	// EndResult: the step exited and its exit code and standard output decode to a
	// document.
	EndResult Ending = "result"
	// EndNoResult: the step exited but no document decodes: the exit code is not one of
	// the step's, the document is missing or malformed, standard output has a gap or is
	// over 1 MiB.
	EndNoResult Ending = "no-result"
	// EndTimeout: exec ended the step when its timeout passed.
	EndTimeout Ending = "timeout"
	// EndLost: the command was confirmed started and then lost or ended because its
	// sandbox was destroyed; a cancelled command, which flow never cancels, also ends
	// here.
	EndLost Ending = "lost"
	// EndLostNeverStarted: the command was lost or ended because its sandbox was
	// destroyed, and was never confirmed started.
	EndLostNeverStarted Ending = "lost-never-started"
	// EndNoSandboxPlace: resuming the project sandbox found no place for it.
	EndNoSandboxPlace Ending = "no-sandbox-place"
	// EndBackendUnreachable: the sandbox backend was unreachable while the project
	// sandbox was resumed or the step started; nothing started.
	EndBackendUnreachable Ending = "sandbox-backend-unreachable"
	// EndStartUnknown: exec returned a command id but whether the command started is
	// unknown; a later Run with the same Key waits for that command.
	EndStartUnknown Ending = "start-unknown"
	// EndSandboxUnusable: the project sandbox refused its mounts when it was resumed.
	EndSandboxUnusable Ending = "project-sandbox-unusable"
	// EndNotStarted: resuming the project sandbox or starting the step failed otherwise,
	// for example an unusable image, a destroyed sandbox, or a sandbox still suspended
	// after three rounds of resuming and starting.
	EndNotStarted Ending = "not-started"
)

var endings = []Ending{
	EndResult,
	EndNoResult,
	EndTimeout,
	EndLost,
	EndLostNeverStarted,
	EndNoSandboxPlace,
	EndBackendUnreachable,
	EndStartUnknown,
	EndSandboxUnusable,
	EndNotStarted,
}

// Valid reports whether e is one of the listed values.
func (e Ending) Valid() bool { return slices.Contains(endings, e) }

// String returns the text of e.
func (e Ending) String() string { return string(e) }

// Values returns every value in its documented order.
func (Ending) Values() []Ending { return slices.Clone(endings) }

// ParseEnding returns the value whose text is s, or an error wrapping ErrInvalid.
func ParseEnding(s string) (Ending, error) {
	e := Ending(s)
	if !e.Valid() {
		return "", fmt.Errorf("%w ending %q", ErrInvalid, s)
	}
	return e, nil
}

// Result is how one run of a script step ended.
type Result struct {
	// Project is the request's project.
	Project ids.ProjectID
	// Step is the name of the step that ran.
	Step steps.Name
	// Ending is how the run ended; always valid.
	Ending Ending
	// Command is exec's command of the step, empty when none was started.
	Command ids.CommandID
	// ExitCode is the exit code of a step that exited by itself, nil for every other
	// ending.
	ExitCode *int
	// Document is the step's result document, set exactly for EndResult.
	Document *steps.Document
	// Stderr is the start of the step's standard error, at most 64 KiB, held only when the
	// request asked for it; StderrCut reports that exec saved more.
	Stderr    []byte
	StderrCut bool
	// Detail describes the ending for people in English: the step, the ending and, for an
	// error document, its reason and the document's Detail. It never holds standard
	// error, and is at most 64 KiB, cut without splitting a UTF-8 character.
	Detail string
}

// Done reports whether the step gave its answer: EndResult with outcome ok or
// check_failed, which the action that ran the step handles by the document
// (design-flow "执行和结局").
func (r Result) Done() bool {
	return r.Ending == EndResult && r.Document != nil &&
		(r.Document.Outcome == steps.OutcomeOK || r.Document.Outcome == steps.OutcomeCheckFailed)
}

// Counted returns the default of the column 计入 of design-flow "执行和结局": true for
// EndResult with outcome error, EndNoResult, EndTimeout, EndLost, EndSandboxUnusable
// and EndNotStarted, false for every other ending. A handler whose design section gives
// a step's reason another meaning decides that reason itself.
func (r Result) Counted() bool {
	switch r.Ending {
	case EndResult:
		return r.Document != nil && r.Document.Outcome == steps.OutcomeError
	case EndNoResult, EndTimeout, EndLost, EndSandboxUnusable, EndNotStarted:
		return true
	default:
		return false
	}
}

// Cause returns the marker of the column 原因的标记 of design-flow "执行和结局":
// sandbox-capacity for EndNoSandboxPlace, sandbox-backend for EndBackendUnreachable and
// EndStartUnknown, project-sandbox:<Project> for EndSandboxUnusable, empty otherwise.
func (r Result) Cause() string {
	switch r.Ending {
	case EndNoSandboxPlace:
		return "sandbox-capacity"
	case EndBackendUnreachable, EndStartUnknown:
		return "sandbox-backend"
	case EndSandboxUnusable:
		return "project-sandbox:" + string(r.Project)
	default:
		return ""
	}
}

// Runner runs one script step and reports how it ended. Every ending of design-flow
// "执行和结局" is a Result with a nil error; Run returns once the step has ended, or at
// once when it did not start or its start is unknown. An error comes with the zero
// Result and means an invalid request (wrapping ErrInvalid), an answer exec never gives
// for a flow step, or ctx ending while Run waits (wrapping ctx.Err()).
type Runner interface {
	Run(ctx context.Context, req Request) (Result, error)
}
