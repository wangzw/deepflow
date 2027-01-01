package executor

import (
	"cmp"
	"slices"
	"time"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/internal/store"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// scheduleInput is what one run knows about a tenant when it chooses the
// executions to launch.
type scheduleInput struct {
	// actions are the tenant's unfinished action records in Seq order.
	actions   []store.Action
	executing map[ids.IdempotencyKey]bool
	now       time.Time
	// free is the number of executions that may start now.
	free int
	// release reports a pending place release: a sandbox place was freed,
	// or the previous head of the place queue ended with another outcome.
	release bool
	// priority holds the ledger priorities of the units among the place
	// queue's waiters; a unit missing from it counts as normal.
	priority map[ids.ItemID]port.Priority
}

// scheduled is the choice of one run.
type scheduled struct {
	// launch are the actions to execute now, in Seq order.
	launch []store.Action
	// next is the earliest time after now at which an action not launched
	// may become eligible; zero when there is none.
	next time.Time
	// released reports that a pending release is used up: the head of the
	// place queue is launched with it, or no action waits for a place.
	released bool
	// head is the head of the place queue when launch holds it with a pending
	// release; the release may start it before its NextTryAt.
	head ids.IdempotencyKey
}

type trainLane struct {
	project ids.ProjectID
	object  store.Object
}

// schedule chooses the executions of one run. A record at done,
// not-executed or retry-limit is never launched (design-flow "核心数据结构",
// row 动作记录; "各状态通用的规定", row 重试到上限). Train operations on one
// object run one at a time in Seq order, a record at retry-limit keeping its
// lane (design-flow "并发与事务边界"). Of the records waiting for a sandbox
// place only the head of the place queue may launch, when due or on a
// pending release; the other actions are not held back. next leaves out the
// times of actions that only the end of an execution can unblock.
func schedule(in scheduleInput) scheduled {
	var (
		ready, queue []store.Action
		next         time.Time
		lanes        = map[trainLane]bool{}
		headKey      ids.IdempotencyKey
	)
	wait := func(a store.Action) {
		if a.NextTryAt != nil && a.NextTryAt.After(in.now) && (next.IsZero() || a.NextTryAt.Before(next)) {
			next = *a.NextTryAt
		}
	}
	for _, a := range in.actions {
		status := core.ActionStatus(a.Status)
		if status == core.StatusDone || status == core.StatusNotExecuted {
			continue
		}
		if core.ActionKind(a.Kind).Props().TrainOperation {
			lane := trainLane{a.Project, a.Object}
			if lanes[lane] {
				continue
			}
			lanes[lane] = true
		}
		switch {
		case status == core.StatusRetryLimit:
		case status == core.StatusNoSandboxPlace:
			queue = append(queue, a)
		case in.executing[a.Key]:
		case due(a, in.now):
			ready = append(ready, a)
		default:
			wait(a)
		}
	}
	if len(queue) > 0 {
		slices.SortStableFunc(queue, placeOrder(in.priority))
		switch head := queue[0]; {
		case in.executing[head.Key]:
		case in.release || due(head, in.now):
			ready = append(ready, head)
			headKey = head.Key
		default:
			wait(head)
		}
	}
	slices.SortFunc(ready, func(a, b store.Action) int { return cmp.Compare(a.Seq, b.Seq) })
	launch := ready[:min(len(ready), max(in.free, 0))]
	released := in.release && (len(queue) == 0 ||
		slices.ContainsFunc(launch, func(a store.Action) bool { return a.Key == headKey }))
	var head ids.IdempotencyKey
	if in.release && slices.ContainsFunc(launch, func(a store.Action) bool { return a.Key == headKey }) {
		head = headKey
	}
	return scheduled{launch: launch, next: next, released: released, head: head}
}

func due(a store.Action, now time.Time) bool {
	return a.NextTryAt == nil || !a.NextTryAt.After(now)
}

// placeOrder is the order of the place queue (design-flow "启动、恢复和结束会话").
func placeOrder(priority map[ids.ItemID]port.Priority) func(a, b store.Action) int {
	step := func(a store.Action) bool {
		p := core.ActionKind(a.Kind).Props()
		return p.NeedsSandbox && !p.StartsSession
	}
	high := func(a store.Action) bool {
		return a.Object.Kind == string(core.ObjectUnit) && priority[ids.ItemID(a.Object.ID)] == port.PriorityHigh
	}
	since := func(a store.Action) time.Time {
		if a.FirstFailureAt == nil {
			return time.Time{}
		}
		return *a.FirstFailureAt
	}
	return func(a, b store.Action) int {
		return cmp.Or(
			trueFirst(step(a), step(b)),
			trueFirst(high(a), high(b)),
			since(a).Compare(since(b)),
			cmp.Compare(a.Seq, b.Seq),
		)
	}
}

func trueFirst(x, y bool) int {
	switch {
	case x == y:
		return 0
	case x:
		return -1
	}
	return 1
}
