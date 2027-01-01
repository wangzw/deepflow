package steps

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"unicode/utf8"

	"github.com/wangzw/deepflow/internal/stepkit"
)

// Outcome is how a step's run ended.
type Outcome string

// The outcomes of the steps.
const (
	OutcomeOK          Outcome = "ok"
	OutcomeConflict    Outcome = "conflict"
	OutcomeNoChange    Outcome = "no_change"
	OutcomeCheckFailed Outcome = "check_failed"
	OutcomeError       Outcome = "error"
)

// Reason is why a step ended with OutcomeError; the caller acts on it.
type Reason string

// The reasons of error documents.
const (
	ReasonUsage               Reason = "usage"
	ReasonUnsafeConfig        Reason = "unsafe-config"
	ReasonTargetMissing       Reason = "target-missing"
	ReasonFetchFailed         Reason = "fetch-failed"
	ReasonObjectError         Reason = "object-error"
	ReasonRangeNotAncestor    Reason = "range-not-ancestor"
	ReasonFixedSegmentInvalid Reason = "fixed-segment-invalid"
	ReasonFixNotInSegment     Reason = "fix-not-in-segment"
	ReasonRootCommit          Reason = "root-commit"
	ReasonMergeFailed         Reason = "merge-failed"
	ReasonCommitFailed        Reason = "commit-failed"
	ReasonRefUpdateFailed     Reason = "ref-update-failed"
	ReasonRefDeleteFailed     Reason = "ref-delete-failed"
	ReasonLocationMissing     Reason = "location-missing"
	ReasonLocationInvalid     Reason = "location-invalid"
	ReasonLocationDirty       Reason = "location-dirty"
	ReasonLocationLocked      Reason = "location-locked"
	ReasonSwitchFailed        Reason = "switch-failed"
	ReasonStatusFailed        Reason = "status-failed"
	ReasonRestoreFailed       Reason = "restore-failed"
	ReasonCommandNotRun       Reason = "command-not-run"
	ReasonCommandKilled       Reason = "command-killed"
	ReasonBranchExists        Reason = "branch-exists"
	ReasonPushFailed          Reason = "push-failed"
	ReasonRemoteUnreachable   Reason = "remote-unreachable"
)

const (
	schemaVersion = 1
	maxDetail     = 64 << 10
)

// Document is the result of one run of a step, written by the step as one JSON object on
// its standard output. Reason and Detail are set only for OutcomeError. Exactly the
// pointer of the document's step is set (Refs for Hold, Drop and Sweep), except that an
// OutcomeError document carries none unless its reason is ReasonCommandNotRun or
// ReasonCommandKilled.
type Document struct {
	// Schema is the version of the document's form, 1.
	Schema int
	// Step is the subcommand that wrote the document.
	Step Name
	// Outcome is how the run ended; it matches the exit code.
	Outcome Outcome
	// Build is the build id the step was given; empty when it was given none.
	Build string
	// Reason is what the caller acts on for OutcomeError.
	Reason Reason
	// Detail describes an error for people, at most 64 KiB; never used for a decision.
	Detail     string
	Fetch      *FetchResult
	Replay     *ReplayResult
	BasicCheck *BasicCheckResult
	Restore    *RestoreResult
	Push       *PushResult
	Refs       *RefsResult
}

// FetchResult is the result of train-fetch.
type FetchResult struct {
	// Ref is the remote-tracking ref of the target.
	Ref string `json:"ref"`
	// Commit is the tracking ref after the fetch.
	Commit string `json:"commit"`
	// Previous is the tracking ref before the fetch; empty when it did not exist.
	Previous string `json:"previous"`
	// Changed reports that Commit differs from Previous.
	Changed bool `json:"changed"`
}

// ReplayResult is the result of train-replay. Lists other than Files are cut at a bound
// and carry their full length in the matching total.
type ReplayResult struct {
	// Base is the commit the merge segment starts from.
	Base string `json:"base"`
	// Tip is the merge segment's tip; empty unless OutcomeOK or OutcomeNoChange.
	Tip string `json:"tip"`
	// Order is "approved", "order1", "order2" or "order3"; empty for a conflict.
	Order string `json:"order"`
	// Range is the approved range replayed.
	Range CommitRange `json:"range"`
	// Replayed are the new commits of the reported order, or for a conflict those
	// replayed before it.
	Replayed      []ReplayedCommit `json:"replayed"`
	ReplayedTotal int              `json:"replayed_total"`
	// Dropped are the approved commits that became empty.
	Dropped      []DroppedCommit `json:"dropped"`
	DroppedTotal int             `json:"dropped_total"`
	// DroppedFixes are the listed fixes that became empty.
	DroppedFixes      []DroppedCommit `json:"dropped_fixes"`
	DroppedFixesTotal int             `json:"dropped_fixes_total"`
	// Files are every path that differs between Base and Tip, never cut; empty for a
	// conflict and for OutcomeNoChange.
	Files []string `json:"files"`
	// Ref is the build ref written; OutcomeOK only.
	Ref *RefUpdate `json:"ref"`
	// Conflict is the reported conflict; OutcomeConflict only.
	Conflict *Conflict `json:"conflict"`
	// Attempts has one entry per order tried.
	Attempts []Attempt `json:"attempts"`
}

// CommitRange is an approved range: the first-parent chain after Start up to End.
type CommitRange struct {
	Start string `json:"start"`
	End   string `json:"end"`
}

// ReplayedCommit is one new commit of a replay.
type ReplayedCommit struct {
	// Role is "approved", "fix" or "segment".
	Role string `json:"role"`
	// Source is the replayed commit; Commit the new one.
	Source string `json:"source"`
	Commit string `json:"commit"`
	// Merge reports a merge replayed as one commit against its first parent.
	Merge bool `json:"merge"`
	// Empty reports a commit empty from the start.
	Empty bool `json:"empty"`
}

// DroppedCommit is a commit left out of a replay.
type DroppedCommit struct {
	Source string `json:"source"`
	// Reason is "empty".
	Reason string `json:"reason"`
}

// Conflict is the commit a replay stopped at and its conflicting paths.
type Conflict struct {
	// Order is the order that conflicted.
	Order string `json:"order"`
	// Source is the commit that conflicted and Subject its subject line.
	Source  string `json:"source"`
	Subject string `json:"subject"`
	// PathsTotal is the number of conflicting paths; Paths is cut at a bound.
	PathsTotal int            `json:"paths_total"`
	Paths      []ConflictPath `json:"paths"`
}

// ConflictPath is one conflicting path.
type ConflictPath struct {
	Path string `json:"path"`
	// Stages are the index stages present, for example "123".
	Stages string `json:"stages"`
	// Kind is "content", "deleted-on-base", "deleted-by-commit", "add-add" or "other".
	Kind string `json:"kind"`
}

// Attempt is one order a replay tried.
type Attempt struct {
	Order string `json:"order"`
	// Outcome is "ok", "conflict" or "skipped".
	Outcome string `json:"outcome"`
	// Reason says why the order was skipped.
	Reason string `json:"reason"`
	// Tip is the order's tip when it succeeded.
	Tip               string    `json:"tip"`
	ReplayedTotal     int       `json:"replayed_total"`
	DroppedTotal      int       `json:"dropped_total"`
	DroppedFixesTotal int       `json:"dropped_fixes_total"`
	Conflict          *Conflict `json:"conflict"`
}

// BasicCheckResult is the result of train-basic-check for OutcomeOK, OutcomeCheckFailed
// and the reasons ReasonCommandNotRun and ReasonCommandKilled.
type BasicCheckResult struct {
	// CommandExit is the command's exit status, 128 plus the signal number when a signal
	// ended it.
	CommandExit int `json:"command_exit"`
	// RecoveredPrevious reports that the step found a marker and restored first.
	RecoveredPrevious bool `json:"recovered_previous"`
}

// RestoreResult is the result of train-restore.
type RestoreResult struct {
	// Restored reports that a marker was found and the location restored.
	Restored bool `json:"restored"`
}

// PushResult is the result of train-push.
type PushResult struct {
	Branch string `json:"branch"`
	Commit string `json:"commit"`
	// AlreadyPresent reports that the branch was at Commit before the step pushed
	// anything.
	AlreadyPresent bool `json:"already_present"`
}

// RefsResult is the result of train-hold, train-drop and train-sweep.
type RefsResult struct {
	// Ref is the fixed ref train-hold wrote.
	Ref *RefUpdate `json:"ref"`
	// Deleted are the refs train-drop or train-sweep deleted, cut at a bound;
	// DeletedTotal is their number.
	Deleted      []string `json:"deleted"`
	DeletedTotal int      `json:"deleted_total"`
	// KeptTotal is the number of train refs train-sweep kept.
	KeptTotal int `json:"kept_total"`
}

// RefUpdate is a written ref.
type RefUpdate struct {
	Name string `json:"name"`
	// Old is the ref's value before; empty when the ref was absent.
	Old string `json:"old"`
	New string `json:"new"`
}

// columns gives each step the outcomes it reports besides OutcomeError and the reasons
// of its error documents.
var columns = map[Name]struct {
	outcomes []Outcome
	reasons  []Reason
}{
	Fetch: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonTargetMissing, ReasonFetchFailed,
	}},
	Replay: {[]Outcome{OutcomeOK, OutcomeConflict, OutcomeNoChange}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonObjectError, ReasonRangeNotAncestor,
		ReasonFixedSegmentInvalid, ReasonFixNotInSegment, ReasonRootCommit, ReasonMergeFailed,
		ReasonCommitFailed, ReasonRefUpdateFailed,
	}},
	BasicCheck: {[]Outcome{OutcomeOK, OutcomeCheckFailed}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonLocationMissing, ReasonLocationInvalid,
		ReasonLocationDirty, ReasonLocationLocked, ReasonObjectError, ReasonSwitchFailed,
		ReasonStatusFailed, ReasonRestoreFailed, ReasonCommandNotRun, ReasonCommandKilled,
	}},
	Restore: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonLocationMissing, ReasonLocationInvalid,
		ReasonRestoreFailed,
	}},
	Push: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonBranchExists, ReasonPushFailed,
		ReasonRemoteUnreachable, ReasonObjectError,
	}},
	Hold: {[]Outcome{OutcomeOK}, []Reason{
		ReasonUsage, ReasonUnsafeConfig, ReasonObjectError, ReasonRefUpdateFailed,
	}},
	Drop:  {[]Outcome{OutcomeOK}, []Reason{ReasonUsage, ReasonUnsafeConfig, ReasonRefDeleteFailed}},
	Sweep: {[]Outcome{OutcomeOK}, []Reason{ReasonUsage, ReasonUnsafeConfig, ReasonRefDeleteFailed}},
}

var exitCodes = map[Outcome]stepkit.ExitCode{
	OutcomeOK:          stepkit.ExitOK,
	OutcomeError:       stepkit.ExitStepError,
	OutcomeConflict:    stepkit.ExitConflict,
	OutcomeNoChange:    stepkit.ExitNoChange,
	OutcomeCheckFailed: stepkit.ExitCheckFailed,
}

// ErrNoResult reports that a step's exit code and standard output do not form a result:
// the caller treats the step as ended without one.
var ErrNoResult = errors.New("steps: the step ended without a result")

// Decode reads the result of a run of step from its exit code and standard output. It
// returns an error wrapping ErrNoResult unless the exit code is one of the step's, stdout
// is exactly one JSON object of the step's form followed by nothing but white space, its
// schema is 1, its step is step, its outcome is the one the exit code gives, an error
// document's reason is one of the step's, and the document carries the result pointer its
// outcome and reason call for and no other.
func Decode(step Name, exitCode int, stdout []byte) (Document, error) {
	cols, known := columns[step]
	if !known {
		return Document{}, noResult("unknown step %q", step)
	}
	var outcome Outcome
	for o, code := range exitCodes {
		if int(code) == exitCode {
			outcome = o
		}
	}
	if outcome == "" || outcome != OutcomeError && !slices.Contains(cols.outcomes, outcome) {
		return Document{}, noResult("exit code %d is not an outcome of %s", exitCode, step)
	}
	if body := bytes.TrimLeft(stdout, jsonSpace); len(body) == 0 || body[0] != '{' {
		return Document{}, noResult("standard output holds no JSON object")
	}
	dec := json.NewDecoder(bytes.NewReader(stdout))
	dec.DisallowUnknownFields()
	d, err := decodeWire(step, dec)
	if err != nil {
		return Document{}, noResult("the document does not decode: %v", err)
	}
	if rest := bytes.TrimLeft(stdout[dec.InputOffset():], jsonSpace); len(rest) != 0 {
		return Document{}, noResult("text follows the document")
	}
	switch {
	case d.Schema != schemaVersion:
		return Document{}, noResult("schema %d is not %d", d.Schema, schemaVersion)
	case d.Step != step:
		return Document{}, noResult("the document is of step %q", d.Step)
	case d.Outcome != outcome:
		return Document{}, noResult("outcome %q does not match exit code %d", d.Outcome, exitCode)
	case outcome == OutcomeError && !slices.Contains(cols.reasons, d.Reason):
		return Document{}, noResult("reason %q is not a reason of %s", d.Reason, step)
	case outcome != OutcomeError && (d.Reason != "" || d.Detail != ""):
		return Document{}, noResult("a document with outcome %q carries a reason or detail", outcome)
	}
	carries := outcome != OutcomeError || d.Reason == ReasonCommandNotRun || d.Reason == ReasonCommandKilled
	if hasResult(d) != carries {
		return Document{}, noResult("the document's result does not match outcome %q", outcome)
	}
	return d, nil
}

const jsonSpace = " \t\r\n"

func noResult(format string, args ...any) error {
	return fmt.Errorf("%w: %s", ErrNoResult, fmt.Sprintf(format, args...))
}

// header holds the fields of every document on the wire, where the step's result fields
// sit beside them in the same object.
type header struct {
	Schema  int     `json:"schema"`
	Step    Name    `json:"step"`
	Outcome Outcome `json:"outcome"`
	Build   string  `json:"build"`
	Reason  Reason  `json:"reason,omitempty"`
	Detail  string  `json:"detail,omitempty"`
}

func (h header) document() Document {
	return Document{Schema: h.Schema, Step: h.Step, Outcome: h.Outcome, Build: h.Build, Reason: h.Reason, Detail: h.Detail}
}

type (
	fetchWire struct {
		header
		*FetchResult
	}
	replayWire struct {
		header
		*ReplayResult
	}
	basicCheckWire struct {
		header
		*BasicCheckResult
	}
	restoreWire struct {
		header
		*RestoreResult
	}
	pushWire struct {
		header
		*PushResult
	}
	refsWire struct {
		header
		*RefsResult
	}
)

func wireOf(d Document) any {
	h := header{Schema: d.Schema, Step: d.Step, Outcome: d.Outcome, Build: d.Build, Reason: d.Reason, Detail: d.Detail}
	switch d.Step {
	case Fetch:
		return fetchWire{h, d.Fetch}
	case Replay:
		return replayWire{h, d.Replay}
	case BasicCheck:
		return basicCheckWire{h, d.BasicCheck}
	case Restore:
		return restoreWire{h, d.Restore}
	case Push:
		return pushWire{h, d.Push}
	case Hold, Drop, Sweep:
		return refsWire{h, d.Refs}
	}
	return h
}

func decodeWire(step Name, dec *json.Decoder) (Document, error) {
	var d Document
	var err error
	switch step {
	case Fetch:
		var w fetchWire
		err = dec.Decode(&w)
		d, d.Fetch = w.document(), w.FetchResult
	case Replay:
		var w replayWire
		err = dec.Decode(&w)
		d, d.Replay = w.document(), w.ReplayResult
	case BasicCheck:
		var w basicCheckWire
		err = dec.Decode(&w)
		d, d.BasicCheck = w.document(), w.BasicCheckResult
	case Restore:
		var w restoreWire
		err = dec.Decode(&w)
		d, d.Restore = w.document(), w.RestoreResult
	case Push:
		var w pushWire
		err = dec.Decode(&w)
		d, d.Push = w.document(), w.PushResult
	default:
		var w refsWire
		err = dec.Decode(&w)
		d, d.Refs = w.document(), w.RefsResult
	}
	return d, err
}

func hasResult(d Document) bool {
	return d.Fetch != nil || d.Replay != nil || d.BasicCheck != nil || d.Restore != nil || d.Push != nil || d.Refs != nil
}

// emit writes d with its schema set as the step's result document, one JSON object and a
// newline in a single write, and returns the action's error: nil for OutcomeOK, otherwise
// an error carrying the outcome's exit code whose text reaches the step's standard error.
func (r *runner) emit(d Document) error {
	d.Schema = schemaVersion
	d.Detail = truncate(d.Detail, maxDetail)
	var buf bytes.Buffer
	enc := json.NewEncoder(&buf)
	enc.SetEscapeHTML(false)
	err := enc.Encode(wireOf(d))
	if err == nil {
		_, err = r.stdout.Write(buf.Bytes())
	}
	if err != nil {
		return stepkit.Fail(stepkit.ExitStepError, fmt.Errorf("%s: write the result document: %w", d.Step, err))
	}
	code, known := exitCodes[d.Outcome]
	if !known {
		code = stepkit.ExitStepError
	}
	if code == stepkit.ExitOK {
		return nil
	}
	msg := fmt.Sprintf("%s: %s", d.Step, d.Outcome)
	if d.Reason != "" {
		msg += ": " + string(d.Reason)
	}
	if d.Detail != "" {
		msg += ": " + d.Detail
	}
	return stepkit.Fail(code, errors.New(msg))
}

// fail writes an error document with reason and detail and returns the action's error.
func (r *runner) fail(step Name, build string, reason Reason, detail string) error {
	return r.emit(Document{Step: step, Outcome: OutcomeError, Build: build, Reason: reason, Detail: detail})
}

// truncate returns s cut to at most n bytes at a character boundary.
func truncate(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n]
}
