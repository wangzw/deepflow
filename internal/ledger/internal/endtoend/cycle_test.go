package endtoend

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"testing"

	"github.com/vislake/speed/pkg/db"
	"github.com/vislake/speed/pkg/tenant/tenanttest"
	"gorm.io/gorm"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/ledger"
)

// The gate's counts of closing and control rounds; the ledgerdeep tier's are
// in cycle_deep_test.go.
const (
	cycGateClosing = 2
	cycGateControl = 1
)

// cycCall is one registration: it runs in the transaction tx of its own
// goroutine and names the constraint it adds.
type cycCall struct {
	key ledger.ConstraintKey
	run func(ctx context.Context, tx *gorm.DB) error
}

// cycRound is a pair of registrations on the units a and b, a in project-p and
// b in project-q.
type cycRound struct {
	a, b    ids.ItemID
	calls   [2]cycCall
	closing bool
}

// cycOutcome is what one goroutine's transaction did: the error of its
// registration and the latest change number it saw before and after it.
type cycOutcome struct {
	err            error
	before, after  int64
	transactionErr error
}

func cycDependency(w ledger.Writer, waiting, on ids.ItemID, until ledger.Until, blocks ledger.Blocks) cycCall {
	return cycCall{
		key: ledger.ConstraintKey{Kind: ledger.ConstraintDependency, Waiting: waiting, Counterpart: on, Until: until, Blocks: blocks},
		run: func(ctx context.Context, tx *gorm.DB) error {
			_, err := w.UpdateItem(ctx, tx, ledger.UpdateInput{
				Item: waiting,
				AddDependencies: []ledger.DependencySpec{{
					On: on, Until: until, Blocks: blocks, Reason: "waits for the other project",
				}},
				By: engine,
			})
			return err
		},
	}
}

func cycWait(w ledger.Writer, unit, on ids.ItemID) cycCall {
	return cycCall{
		key: ledger.ConstraintKey{Kind: ledger.ConstraintWait, Waiting: unit, Counterpart: on},
		run: func(ctx context.Context, tx *gorm.DB) error {
			by := engine
			by.Reason = "waits for the other project"
			_, err := w.StartWait(ctx, tx, ledger.WaitInput{Unit: unit, On: on, By: by})
			return err
		},
	}
}

// cycRounds builds closing rounds and then control rounds over the units as
// and bs, one pair each. Closing rounds alternate two dependencies with a
// dependency and a wait; controls add the pairs of the design's example that
// do not close a cycle.
func cycRounds(w ledger.Writer, as, bs []ids.ItemID, closing, control int) []cycRound {
	var rounds []cycRound
	for i := range closing {
		a, b := as[i], bs[i]
		r := cycRound{a: a, b: b, closing: true}
		if i%2 == 0 {
			r.calls = [2]cycCall{
				cycDependency(w, a, b, ledger.UntilStarted, ledger.BlocksStart),
				cycDependency(w, b, a, ledger.UntilStarted, ledger.BlocksStart),
			}
		} else {
			r.calls = [2]cycCall{
				cycDependency(w, a, b, ledger.UntilStarted, ledger.BlocksStart),
				cycWait(w, b, a),
			}
		}
		rounds = append(rounds, r)
	}
	for i := closing; i < closing+control; i++ {
		a, b := as[i], bs[i]
		rounds = append(rounds, cycRound{a: a, b: b, calls: [2]cycCall{
			cycDependency(w, a, b, ledger.UntilApproved, ledger.BlocksStart),
			cycDependency(w, b, a, ledger.UntilLanded, ledger.BlocksBoard),
		}})
	}
	return rounds
}

// cycRace runs both calls of r in transactions of their own, released
// together, and returns what each did. A transaction commits only when its
// registration succeeded.
func (r *rig) cycRace(ctx context.Context, rd cycRound) [2]cycOutcome {
	var (
		out   [2]cycOutcome
		ready sync.WaitGroup
		done  sync.WaitGroup
		start = make(chan struct{})
	)
	for i := range rd.calls {
		ready.Add(1)
		done.Add(1)
		go func() {
			defer done.Done()
			ready.Done()
			<-start
			out[i].transactionErr = db.Transact(ctx, r.f.DB, func(ctx context.Context, tx *gorm.DB) error {
				var err error
				if out[i].before, err = r.changes.LatestChange(ctx, tx, ""); err != nil {
					return err
				}
				out[i].err = rd.calls[i].run(ctx, tx)
				if out[i].after, err = r.changes.LatestChange(ctx, tx, ""); err != nil {
					return err
				}
				return out[i].err
			})
		}()
	}
	ready.Wait()
	close(start)
	done.Wait()
	return out
}

// TestTwoProjectsCycleOneRefused checks that of two registrations in two
// projects that together close a cycle through the steps, the one that commits
// second sees the first and is refused with a *ledger.CycleError, and that a
// pair that closes none is accepted whole.
func TestTwoProjectsCycleOneRefused(t *testing.T) {
	cycCheck(t, cycGateClosing, cycGateControl)
}

// cycCheck runs the checks of TestTwoProjectsCycleOneRefused over closing
// rounds, at least two so that both shapes run, and at least one control.
func cycCheck(t *testing.T, closing, control int) {
	if closing < 2 || control < 1 {
		t.Fatalf("%d closing and %d control rounds: want at least 2 and 1, so both shapes and the control run", closing, control)
	}
	led := newRig(t)
	ctx := tenanttest.Enter(t, context.Background(), tenantA)
	n := closing + control

	units := func(project ids.ProjectID) []ids.ItemID {
		in := ledger.CreateInput{
			Project: project,
			Tasks: []ledger.NewTask{{
				Ref: "task", Title: "Hold the units of the rounds", Origin: ledger.Origin{Requirement: "requirement-r"},
				TargetBranch: "main",
			}},
			By: engine,
		}
		for i := range n {
			in.Units = append(in.Units, ledger.NewUnit{
				Ref: fmt.Sprintf("unit-%02d", i), Task: ledger.ItemRef{Ref: "task"}, Title: "Take part in a round",
			})
		}
		var created ledger.CreateResult
		led.commit(t, ctx, func(ctx context.Context, tx *gorm.DB) error {
			var err error
			created, err = led.w.CreateItems(ctx, tx, in)
			return err
		})
		out := make([]ids.ItemID, n)
		for i := range n {
			out[i] = created.Items[fmt.Sprintf("unit-%02d", i)]
		}
		return out
	}
	rounds := cycRounds(led.w, units(projectP), units(projectQ), closing, control)

	accepted := map[ledger.ConstraintKey]bool{}
	for i, r := range rounds {
		out := led.cycRace(ctx, r)
		var succeeded, refused []int
		for k, o := range out {
			var ce *ledger.CycleError
			switch {
			case o.err == nil:
				succeeded = append(succeeded, k)
				accepted[r.calls[k].key] = true
			case errors.As(o.err, &ce):
				refused = append(refused, k)
				if got := slices.Sorted(slices.Values(ce.Items)); !slices.Equal(got, slices.Sorted(slices.Values([]ids.ItemID{r.a, r.b}))) {
					t.Errorf("round %d: cycle error names %v, want the units %q and %q", i, ce.Items, r.a, r.b)
				}
				if o.after != o.before {
					t.Errorf("round %d: the refused transaction saw latest change %d after its call, %d before", i, o.after, o.before)
				}
			default:
				t.Errorf("round %d: call %d failed with %v, want success or a *ledger.CycleError", i, k, o.err)
			}
			if o.err == nil && o.transactionErr != nil {
				t.Errorf("round %d: call %d succeeded but its transaction failed with %v", i, k, o.transactionErr)
			}
		}
		switch {
		case r.closing && (len(succeeded) != 1 || len(refused) != 1):
			t.Errorf("round %d (closing): %d succeeded and %d refused with a cycle error, want one each", i, len(succeeded), len(refused))
		case !r.closing && len(succeeded) != 2:
			t.Errorf("round %d (control): %d succeeded and %d refused, want both to succeed", i, len(succeeded), len(refused))
		}
	}

	led.commit(t, ctx, func(ctx context.Context, tx *gorm.DB) error {
		live := map[ledger.ConstraintKey]bool{}
		for _, c := range led.whole(t, ctx, tx).Constraints {
			if c.Removed == nil {
				live[c.Key] = true
			}
		}
		for i, r := range rounds {
			want := 1
			if !r.closing {
				want = 2
			}
			got := 0
			for _, c := range r.calls {
				if live[c.key] {
					got++
				}
				if live[c.key] != accepted[c.key] {
					t.Errorf("round %d: constraint %+v live in the ledger = %t, accepted by its call = %t", i, c.key, live[c.key], accepted[c.key])
				}
			}
			if got != want {
				t.Errorf("round %d: %d of the round's constraints are live in the ledger, want %d", i, got, want)
			}
		}
		return nil
	})
}

// TestCycleThroughEveryStep checks the cycle check on the real ledger for a
// dependency of P's unit A on Q's task T: the cycle goes from A to T, to T's
// unit B, to B's work item W, to P's work item V, which W waits for, from V to
// its unit E and on to F, which E waits for and which waits for A to start.
// Of the constraints on the cycle, the write's closure loads only F's. The
// dependency is refused naming A, B, W, V, E and F in that order while V is
// open, and accepted once V has completed, when only an ended item would
// close the cycle.
func TestCycleThroughEveryStep(t *testing.T) {
	for _, completed := range []bool{false, true} {
		t.Run(fmt.Sprintf("V completed %t", completed), func(t *testing.T) {
			led := newRig(t)
			ctx := tenanttest.Enter(t, context.Background(), tenantA)
			ref := func(r string) ledger.ItemRef { return ledger.ItemRef{Ref: r} }
			create := func(in ledger.CreateInput) map[string]ids.ItemID {
				var res ledger.CreateResult
				led.commit(t, ctx, func(ctx context.Context, tx *gorm.DB) error {
					var err error
					res, err = led.w.CreateItems(ctx, tx, in)
					return err
				})
				return res.Items
			}
			task := []ledger.NewTask{{
				Ref: "task", Title: "Hold the units", Origin: ledger.Origin{Requirement: "requirement-r"}, TargetBranch: "main",
			}}
			p := create(ledger.CreateInput{
				Project: projectP, Tasks: task, By: engine,
				Units: []ledger.NewUnit{
					{Ref: "a", Task: ref("task"), Title: "Add the dependency"},
					{Ref: "e", Task: ref("task"), Title: "Wait for F to start"},
					{Ref: "f", Task: ref("task"), Title: "Wait for A to start"},
				},
				WorkItems: []ledger.NewWorkItem{{Ref: "v", Unit: ref("e"), Number: "W1", Title: "Be awaited"}},
				Dependencies: []ledger.NewDependency{
					{Waiting: ref("e"), On: ref("f"), Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "It follows F."},
					{Waiting: ref("f"), On: ref("a"), Until: ledger.UntilStarted, Blocks: ledger.BlocksStart, Reason: "It follows A."},
				},
			})
			q := create(ledger.CreateInput{
				Project: projectQ, Tasks: task, By: engine,
				Units:     []ledger.NewUnit{{Ref: "b", Task: ref("task"), Title: "Land for the task"}},
				WorkItems: []ledger.NewWorkItem{{Ref: "w", Unit: ref("b"), Number: "W1", Title: "Wait for V"}},
				Dependencies: []ledger.NewDependency{{
					Waiting: ref("w"), On: ledger.ItemRef{ID: p["v"]}, Until: ledger.UntilCompleted, Blocks: ledger.BlocksStart,
					Reason: "It uses V.",
				}},
			})
			if completed {
				for _, kind := range []ledger.EventKind{ledger.EventStarted, ledger.EventCompleted} {
					led.commit(t, ctx, func(ctx context.Context, tx *gorm.DB) error {
						_, err := led.w.ReportWorkItem(ctx, tx, ledger.WorkItemInput{Item: p["v"], Kind: kind, Run: "run-v"})
						return err
					})
				}
			}

			var err error
			led.commit(t, ctx, func(ctx context.Context, tx *gorm.DB) error {
				_, err = led.w.UpdateItem(ctx, tx, ledger.UpdateInput{
					Item: p["a"], By: engine,
					AddDependencies: []ledger.DependencySpec{{
						On: q["task"], Until: ledger.UntilCompleted, Blocks: ledger.BlocksStart, Reason: "It needs the task done.",
					}},
				})
				return nil
			})
			var ce *ledger.CycleError
			switch want := []ids.ItemID{p["a"], q["b"], q["w"], p["v"], p["e"], p["f"]}; {
			case completed && err != nil:
				t.Errorf("UpdateItem with V completed: %v, want it accepted", err)
			case !completed && (!errors.As(err, &ce) || !slices.Equal(ce.Items, want)):
				t.Errorf("UpdateItem with V open: %v, want a *ledger.CycleError naming %v", err, want)
			}
		})
	}
}
