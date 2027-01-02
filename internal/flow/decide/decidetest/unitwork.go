package decidetest

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/wangzw/deepflow/internal/agent/results/kinds"
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// ClassCheckFailed is the budget class of a submission check that does not
// pass.
const ClassCheckFailed = "check-failed"

// TargetTip is the commit a start on the target branch resolves to: the
// model does not move the target branch.
const TargetTip = port.Commit("00000000000000000000000000000000000071b0")

// UnitWork returns the models of the actions of a unit's start, worktree and
// submission check: SessionStarts' models, with the done data of a start
// that carries a work branch start echoing it and, for a start on the target
// branch, the commit it resolved to (TargetTip); prepare-worktree, which
// ends done with the worktree the arguments ask for, the issue opened when
// they ask for one; check-submission, which ends done passing, or not
// passing under ClassCheckFailed. A passing check of the engineer's commits
// reports a tip derived from the returning run, of the engine's own check
// the submission's tip, of a report the report and its command records as
// the export.
func UnitWork() map[core.ActionKind]modelcheck.ActionModel {
	m := SessionStarts()
	start := m[core.ActionStartEngineer]
	m[core.ActionStartEngineer] = modelcheck.ActionModel{Begin: start.Begin, Outcomes: func(w *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
		return withStart(r, start.Outcomes(w, r))
	}}
	m[core.ActionPrepareWorktree] = modelcheck.ActionModel{Outcomes: prepareOutcomes}
	m[core.ActionCheckSubmission] = modelcheck.ActionModel{Outcomes: checkOutcomes}
	return m
}

// withStart adds the brief's work branch start to the data of the done
// outcome among outs.
func withStart(r modelcheck.ActionRecord, outs []modelcheck.Outcome) []modelcheck.Outcome {
	b, err := core.DecodeSessionBrief(r.Action)
	if err != nil || b.Start == nil {
		return outs
	}
	for i, o := range outs {
		if o.Outcome.Status != core.StatusDone {
			continue
		}
		started, err := core.DecodeSessionStarted(o.Outcome)
		if err != nil {
			continue
		}
		started.Start = b.Start
		if b.Start.Source == "" {
			started.StartCommit = TargetTip
		}
		data, err := core.EncodeSessionStarted(started)
		outs[i].Outcome.Data = data
		if err != nil {
			effect := o.Effect
			outs[i].Effect = func(w *modelcheck.World) error {
				if effect != nil {
					return errors.Join(err, effect(w))
				}
				return err
			}
		}
	}
	return outs
}

func failing(err error) func(*modelcheck.World) error {
	return func(*modelcheck.World) error { return err }
}

func prepareOutcomes(_ *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
	var args core.PrepareWorktreeArgs
	if err := json.Unmarshal(r.Action.Payload, &args); err != nil {
		return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone}, Effect: failing(fmt.Errorf("arguments of %s: %w", r.Action.Key, err))}}
	}
	p := core.WorktreePrepared{
		Path: args.Path, Branch: args.Branch, StartCommit: args.Start.Commit, StartUnit: args.Start.Source, Replaced: args.Replace != "",
	}
	if p.StartCommit == "" {
		p.StartCommit = TargetTip
	}
	if args.OpenIssue {
		p.Issue = &port.IssueRef{Ref: "issue/" + r.Action.Object.ID}
	}
	data, err := json.Marshal(p)
	o := modelcheck.Outcome{Outcome: core.ActionOutcome{Status: core.StatusDone, Data: data}}
	if err != nil {
		o.Effect = failing(err)
	}
	return []modelcheck.Outcome{o}
}

// commitOf returns a commit derived from what, the same for the same text.
func commitOf(what string) port.Commit {
	sum := sha256.Sum256([]byte(what))
	return port.Commit(hex.EncodeToString(sum[:20]))
}

func checkOutcomes(_ *modelcheck.World, r modelcheck.ActionRecord) []modelcheck.Outcome {
	var args core.CheckSubmissionArgs
	if err := json.Unmarshal(r.Action.Payload, &args); err != nil {
		return []modelcheck.Outcome{{Outcome: core.ActionOutcome{Status: core.StatusDone}, Effect: failing(fmt.Errorf("arguments of %s: %w", r.Action.Key, err))}}
	}
	dir := args.ExportDir + "/" + strconv.Itoa(r.Tries)
	d := core.SubmissionChecked{
		Passed: true, Kind: args.Kind, Run: args.Run, Submission: args.Submission, PlanVersion: args.PlanVersion,
		Evidence: &port.Artifact{Path: dir + "/evidence", Digest: "sha256:evidence"},
	}
	switch tip := args.Tip; {
	case args.Commits:
		if tip == "" {
			tip = commitOf(string(args.Run))
		}
		d.Commits = &port.CommitRange{Base: args.StartCommit, Tip: tip}
		d.Size = &port.ChangeSize{Files: 1, CodeAdded: 10}
		d.Export = &port.Artifact{Path: dir + "/export", Digest: "sha256:export"}
	default:
		d.Report = &port.Artifact{Path: dir + "/report", Digest: "sha256:report"}
		d.Export = &port.Artifact{Path: dir + "/commands", Digest: "sha256:commands"}
	}
	failed := d
	failed.Passed, failed.Problems = false, []string{"the fixture's check did not pass"}
	var outs []modelcheck.Outcome
	for _, x := range []struct {
		data  core.SubmissionChecked
		class string
	}{{d, ""}, {failed, ClassCheckFailed}} {
		data, err := json.Marshal(x.data)
		o := modelcheck.Outcome{Outcome: core.ActionOutcome{Status: core.StatusDone, Data: data}, Class: x.class}
		if err != nil {
			o.Effect = failing(err)
		}
		outs = append(outs, o)
	}
	return outs
}

// Submit is the engineer's submission of its commits.
func Submit() kinds.Result {
	return &kinds.EngineerSubmit{
		Envelope: kinds.Envelope{Kind: kinds.KindEngineerSubmit},
		Commits:  kinds.CommitRange{Base: kinds.Commit(TargetTip), Head: kinds.Commit(commitOf("head"))},
		Evidence: kinds.Evidence{Path: "evidence.md", Commit: kinds.Commit(commitOf("head"))},
	}
}

// Report is the engineer's report of a unit that changes no code.
func Report() kinds.Result {
	return &kinds.EngineerReport{Envelope: kinds.Envelope{Kind: kinds.KindEngineerReport}, Report: "report.md", Evidence: "evidence.md"}
}

// NeedWorktree is the engineer's request for a worktree of mode.
func NeedWorktree(mode kinds.WorktreeMode) kinds.Result {
	return &kinds.EngineerNeedWorktree{Envelope: kinds.Envelope{Kind: kinds.KindEngineerNeedWorktree}, Mode: mode}
}

// EngineerResults returns the valid results of SessionRuns for the
// engineers: what results gives for the engineer's unit, none for a session
// of another role.
func EngineerResults(results func(w *modelcheck.World, unit ids.ItemID) []kinds.Result) func(*modelcheck.World, modelcheck.Session) []kinds.Result {
	return func(w *modelcheck.World, s modelcheck.Session) []kinds.Result {
		if s.Role != modelcheck.RoleEngineer || s.Object.Kind != core.ObjectUnit {
			return nil
		}
		return results(w, ids.ItemID(s.Object.ID))
	}
}
