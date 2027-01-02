package projects

import "github.com/wangzw/deepflow/internal/flow/core"

const (
	nameFetchTimer  core.TableInput = "定时抓取目标分支"
	nameFetchResult core.TableInput = "更新远端跟踪引用，定时抓取也在内，发现下车之后合并段由外部合入的写明是哪些单元"
)

func fetchTimer(s *core.Snapshot, in core.Input, _ core.ObjectRef) core.Plan {
	if in.Kind != core.InputTimerFetchTargetBranch {
		return unexpected(nameFetchTimer, in)
	}
	p := decided(nameFetchTimer, core.FetchTimer(s.Now.Add(s.ProjectView.Policy.FetchInterval)))
	if !hasUnfinished(s, core.ActionFetchTargetBranch) {
		p.Actions = append(p.Actions, projectAction(s, in, core.ActionFetchTargetBranch, FetchPayload{}))
	}
	return p
}
