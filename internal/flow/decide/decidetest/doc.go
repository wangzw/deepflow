// Package decidetest runs the engine's decision rules in the model check of
// internal/flow/core/modelcheck (design-flow "算法保持的性质和验证").
//
// Stages wires the framework's stages to the engine's: core.RouteInput over
// Resolver, which answers the routing's reads from the snapshot and the
// actions the world recorded, the rules' Register and NextStep, and
// core.DecidedSet. The re-check before a session start comes from the
// caller. SessionStarts models the actions that start or resume a session,
// ask a run to stop and end a session; SessionRuns is the source of the ends
// of the runs in progress, the valid results coming from the caller.
// StartRefusals adds the starts the sandbox backend refuses and those that
// find credentials missing; CredentialChecks models reading the credential
// directory again.
//
// Two stand-ins take the place of rules the engine does not register yet; a
// property checked on a rule that relies on one is not checked on the
// engine's rules:
//
//   - StandInPrecondition is the precondition while the rules have none;
//     Stages registers it on such a rule set.
//   - The re-check of an action about a report, a triage session's start,
//     looks only at the precondition and whether the report is still being
//     handled, while the rules have no next step for a report.
//
// The scenarios of a task use more of them: TaskStandIns stands in for the
// rules of other units those scenarios reach and for the precondition,
// with the task's own premise, TaskRecheck for the re-check of a start of
// the task's architect, and UnitEnds ends the units as their own
// progression would.
package decidetest
