package executor

import (
	"cmp"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"strconv"

	"github.com/wangzw/deepflow/internal/train"
	"github.com/wangzw/deepflow/internal/train/internal/store"
	"github.com/wangzw/deepflow/internal/train/port"
	"github.com/wangzw/deepflow/internal/train/steps"
)

const (
	committerName  = "deepflow merge train"
	committerEmail = "merge-train@deepflow.invalid"
)

var stepNames = map[train.ActionKind]steps.Name{
	train.ActionFetch: steps.Fetch, train.ActionReplay: steps.Replay, train.ActionBasicCheck: steps.BasicCheck,
	train.ActionRestore: steps.Restore, train.ActionPush: steps.Push, train.ActionHoldRef: steps.Hold,
	train.ActionDropRefs: steps.Drop, train.ActionSweepRefs: steps.Sweep,
}

// errInvalidStep reports a script step whose request cannot be made from its record: a defect, not a condition to
// wait out.
var errInvalidStep = errors.New("executor: invalid script step request")

// stepArgs is the request of a step of package steps.
type stepArgs interface {
	Args() []string
	Validate() error
}

// stepRequest returns the request that starts the script step of r under the exec key of r's try: the arguments
// come from r's payload and segment and the project's main clone and remote, the timeout from the project's params,
// and a sweep reads here the refs it keeps. A request that cannot be made from r or fails validation is
// errInvalidStep; an error reading the project or the refs is returned as it is.
func (e *Executor) stepRequest(ctx context.Context, r store.ActionRecord) (port.StepRequest, error) {
	info, err := e.external.Project(ctx, nil, r.Project)
	if err != nil {
		return port.StepRequest{}, err
	}
	project, err := e.repo.Project(ctx, nil, r.Project)
	if err != nil {
		return port.StepRequest{}, err
	}
	args, workDir, credentials, err := e.stepArgs(ctx, r, info)
	if err == nil {
		if invalid := args.Validate(); invalid != nil {
			err = fmt.Errorf("%w: %s action %q: %w", errInvalidStep, r.Kind, r.Key, invalid)
		}
	}
	if err != nil {
		return port.StepRequest{}, err
	}
	q := port.StepRequest{
		Project: r.Project, Key: execKey(r), Source: string(platformKey(r)), Args: args.Args(),
		WorkDir: cmp.Or(workDir, info.MainClone), Timeout: project.Params.StepTimeout, Credentials: credentials,
	}
	if stepNames[r.Kind].DeclaresMainClone() {
		q.MainClone = info.MainClone
	}
	return q, nil
}

// stepArgs returns the arguments of the script step of r and, for a basic check, the build location it runs in and
// the names of the build credentials it needs.
func (e *Executor) stepArgs(ctx context.Context, r store.ActionRecord, info port.ProjectInfo) (
	args stepArgs, workDir string, credentials []string, err error,
) {
	build := ""
	if r.Segment != 0 {
		build = decimal(r.Segment)
	}
	switch r.Kind {
	case train.ActionFetch:
		var p fetchPayload
		err = decodePayload(r, &p)
		args = steps.FetchRequest{Repo: info.MainClone, URL: info.Remote, Target: string(p.Target), Build: build}
	case train.ActionReplay:
		var p replayPayload
		err = decodePayload(r, &p)
		q := steps.ReplayRequest{
			Repo: info.MainClone, Location: string(p.Location), Build: build, Base: string(p.Base), Start: string(p.From),
			End: string(p.To), CommitterName: committerName, CommitterEmail: committerEmail, CommitterTime: p.CommitterTime,
		}
		if f := p.Fix; f != nil {
			q.FixedBase, q.FixedTip = string(f.Base), string(f.Tip)
			for _, c := range f.Fixes {
				q.Fixes = append(q.Fixes, string(c))
			}
		}
		args = q
	case train.ActionBasicCheck:
		var p basicCheckPayload
		err = decodePayload(r, &p)
		args = steps.BasicCheckRequest{Location: string(p.Location), Build: build, Commit: string(p.Tip), Command: p.Command}
		workDir, credentials = string(p.Location), p.Credentials
	case train.ActionRestore:
		var p locationPayload
		err = decodePayload(r, &p)
		args = steps.RestoreRequest{Location: string(p.Location), Build: build}
	case train.ActionPush:
		var p pushPayload
		err = decodePayload(r, &p)
		args = steps.PushRequest{Repo: info.MainClone, URL: info.Remote, Commit: string(p.Tip), Branch: string(p.Branch), Build: build}
	default:
		args, err = e.refArgs(ctx, r, info.MainClone)
	}
	return args, workDir, credentials, err
}

func decodePayload(r store.ActionRecord, p any) error {
	if json.Unmarshal(r.Payload, p) != nil {
		return fmt.Errorf("%w: the payload of %s action %q does not decode", errInvalidStep, r.Kind, r.Key)
	}
	return nil
}

func decimal(n int64) string { return strconv.FormatInt(n, 10) }
