package executor

import (
	"encoding/json"
	"fmt"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/core"
)

// spec is one action record to write for a decision, before its project, target and time are known.
type spec struct {
	key     ids.IdempotencyKey
	kind    train.ActionKind
	entry   int64
	segment int64
	payload json.RawMessage
}

type fetchPayload struct {
	Location core.BuildLocationRef `json:"location"`
	Target   core.BranchRef        `json:"target"`
}

type replayPayload struct {
	Location core.BuildLocationRef `json:"location"`
	Base     core.CommitRef        `json:"base"`
	From     core.CommitRef        `json:"from"`
	To       core.CommitRef        `json:"to"`
	Fix      *fixPayload           `json:"fix,omitempty"`
	// CommitterTime is the time the build's replay was first recorded, in whole seconds.
	CommitterTime time.Time `json:"committer_time"`
}

type fixPayload struct {
	Base  core.CommitRef   `json:"base"`
	Tip   core.CommitRef   `json:"tip"`
	Fixes []core.CommitRef `json:"fixes"`
}

type basicCheckPayload struct {
	Location core.BuildLocationRef `json:"location"`
	Tip      core.CommitRef        `json:"tip"`
	Command  string                `json:"command"`
	// Credentials are names of build credentials, never values.
	Credentials []string `json:"credentials"`
	// Base tells that Tip is the build's base.
	Base bool `json:"base"`
}

type locationPayload struct {
	Location core.BuildLocationRef `json:"location"`
}

type credentialsPayload struct {
	// Credentials are names of build credentials, never values.
	Credentials []string `json:"credentials"`
}

type containsPayload struct {
	Target  core.BranchRef   `json:"target"`
	Commits []core.CommitRef `json:"commits"`
}

type pushPayload struct {
	Location core.BuildLocationRef `json:"location"`
	Tip      core.CommitRef        `json:"tip"`
	Branch   core.BranchRef        `json:"branch"`
}

type startCheckPayload struct {
	Branch core.BranchRef `json:"branch"`
	Tip    core.CommitRef `json:"tip"`
}

type requestPayload struct {
	Request core.CheckRequestRef `json:"request"`
}

type conclusionPayload struct {
	Request core.CheckRequestRef `json:"request"`
	// Tip is the tip of the segment of Request.
	Tip core.CommitRef `json:"tip"`
	// ChangedFiles are the files the segment of Request changes.
	ChangedFiles []string `json:"changed_files"`
}

type tipReadPayload struct {
	Target     core.BranchRef     `json:"target"`
	Candidates []core.CommitRef   `json:"candidates"`
	Branches   []branchTipPayload `json:"branches"`
	Recorded   core.CommitRef     `json:"recorded"`
	ChecksOf   core.CommitRef     `json:"checks_of"`
	// Missing tells that the decision that issued the observation left Target found missing.
	Missing bool `json:"missing"`
}

// branchTipPayload is a segment branch with its tip; an empty tip stands for a missing branch.
type branchTipPayload struct {
	Branch core.BranchRef `json:"branch"`
	Tip    core.CommitRef `json:"tip"`
}

type retryTipPayload struct {
	Target core.BranchRef `json:"target"`
	Tip    core.CommitRef `json:"tip"`
}

type landedPagePayload struct {
	Target core.BranchRef `json:"target"`
	Tip    core.CommitRef `json:"tip"`
	Below  core.TipUpdate `json:"below"`
}

type fastForwardPayload struct {
	Target core.BranchRef `json:"target"`
	From   core.CommitRef `json:"from"`
	To     core.CommitRef `json:"to"`
}

type branchPayload struct {
	Branch core.BranchRef `json:"branch"`
}

type holdPayload struct {
	Entry  int64          `json:"entry"`
	Commit core.CommitRef `json:"commit"`
}

// refsPayload names the build whose refs a drop or sweep concerns, or the boarding entry whose fixed ref a drop
// deletes.
type refsPayload struct {
	Build int64 `json:"build,omitempty"`
	Entry int64 `json:"entry,omitempty"`
}

// encodeAction returns the action records of a, the action of a decision made at now that left the state after,
// without their subject: one record under a's key, or for a Cleanup a close record under <key>/close and a delete
// record under <key>/delete, each only when its field is set. A read of a conclusion takes the tip and the changed
// files of its request's segment from after, and an observation whether after found the target branch missing. A core
// action type it does not know is an error naming the type.
func encodeAction(a core.Action, after core.State, now time.Time) ([]spec, error) {
	key := ids.IdempotencyKey(a.Key())
	var kind train.ActionKind
	var payload any
	switch a := a.(type) {
	case core.Fetch:
		kind, payload = train.ActionFetch, fetchPayload{Location: a.Location, Target: a.Target}
	case core.Replay:
		p := replayPayload{
			Location: a.Location, Base: a.Base, From: a.Commits.From, To: a.Commits.To,
			CommitterTime: now.UTC().Truncate(time.Second),
		}
		if a.Fix != nil {
			p.Fix = &fixPayload{Base: a.Fix.Base, Tip: a.Fix.Tip, Fixes: a.Fix.Fixes}
		}
		kind, payload = train.ActionReplay, p
	case core.RunBasicCheck:
		kind, payload = train.ActionBasicCheck, basicCheckPayload{
			Location: a.Location, Tip: a.Tip, Command: a.Command, Credentials: a.Credentials, Base: a.Base,
		}
	case core.Push:
		kind, payload = train.ActionPush, pushPayload{Location: a.Location, Tip: a.Tip, Branch: a.Branch}
	case core.Restore:
		kind, payload = train.ActionRestore, locationPayload{Location: a.Location}
	case core.ResumeSandbox:
		kind, payload = train.ActionResumeSandbox, struct{}{}
	case core.CheckCredentials:
		kind, payload = train.ActionCheckCredentials, credentialsPayload{Credentials: a.Names}
	case core.CheckContains:
		kind, payload = train.ActionCheckContains, containsPayload{Target: a.Target, Commits: a.Commits}
	case core.RetryCheck:
		kind, payload = train.ActionRetryCheck, requestPayload{Request: a.CheckRequest}
	case core.StartCheck:
		kind, payload = train.ActionStartCheck, startCheckPayload{Branch: a.Branch, Tip: a.Tip}
	case core.ReadConclusion:
		p := conclusionPayload{Request: a.Request}
		if i := slices.IndexFunc(after.Segments, func(g core.Segment) bool { return g.CheckRequest == a.Request }); i >= 0 {
			p.Tip, p.ChangedFiles = after.Segments[i].Tip, after.Segments[i].ChangedFiles
		}
		kind, payload = train.ActionReadConclusion, p
	case core.CancelCheck:
		kind, payload = train.ActionCancelCheck, requestPayload{Request: a.CheckRequest}
	case core.FastForward:
		kind, payload = train.ActionFastForward, fastForwardPayload{Target: a.Target, From: a.From, To: a.To}
	case core.ReadTip:
		p := tipReadPayload{
			Target: a.Target, Candidates: a.Candidates, Recorded: a.Recorded, ChecksOf: a.ChecksOf, Missing: after.Branch.Missing,
		}
		for _, b := range a.Branches {
			p.Branches = append(p.Branches, branchTipPayload{Branch: b.Branch, Tip: b.Tip})
		}
		kind, payload = train.ActionReadTip, p
	case core.RetryTipCheck:
		kind, payload = train.ActionRetryTipCheck, retryTipPayload{Target: a.Target, Tip: a.Tip}
	case core.CheckLandedPage:
		kind, payload = train.ActionCheckLanded, landedPagePayload{Target: a.Target, Tip: a.Tip, Below: a.Below}
	case core.Cleanup:
		return encodeCleanup(key, a)
	default:
		return nil, fmt.Errorf("executor: core action %T has no action record", a)
	}
	s, err := newSpec(key, kind, payload)
	if err != nil {
		return nil, err
	}
	return []spec{s}, nil
}

func encodeCleanup(key ids.IdempotencyKey, c core.Cleanup) ([]spec, error) {
	var specs []spec
	if c.CheckRequest != "" {
		s, err := newSpec(key+"/close", train.ActionCloseCheckRequest, requestPayload{Request: c.CheckRequest})
		if err != nil {
			return nil, err
		}
		specs = append(specs, s)
	}
	if c.Branch != "" {
		s, err := newSpec(key+"/delete", train.ActionDeleteBranch, branchPayload{Branch: c.Branch})
		if err != nil {
			return nil, err
		}
		specs = append(specs, s)
	}
	return specs, nil
}

func newSpec(key ids.IdempotencyKey, kind train.ActionKind, payload any) (spec, error) {
	data, err := json.Marshal(payload)
	if err != nil {
		return spec{}, fmt.Errorf("executor: encode the payload of %s action %q: %w", kind, key, err)
	}
	return spec{key: key, kind: kind, payload: data}, nil
}

// committedAs returns the replay payload p with the committer time of the replay payload stored.
func committedAs(p, stored json.RawMessage) (json.RawMessage, error) {
	var next, first replayPayload
	if err := json.Unmarshal(p, &next); err != nil {
		return nil, fmt.Errorf("executor: decode a replay payload: %w", err)
	}
	if err := json.Unmarshal(stored, &first); err != nil {
		return nil, fmt.Errorf("executor: decode a recorded replay payload: %w", err)
	}
	next.CommitterTime = first.CommitterTime
	data, err := json.Marshal(next)
	if err != nil {
		return nil, fmt.Errorf("executor: encode a replay payload: %w", err)
	}
	return data, nil
}
