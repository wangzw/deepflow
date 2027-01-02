// Package handlers holds the action handlers of the small action kinds that
// call one port: the handler of each kind lives with the decision rules that
// build its payload and read its outcome, in a file of its own here, and
// carries no rule about what happens next. Each handler reports a failure in
// the outcome's Status, classifies an error with errclass and never puts an
// error's text, a path on the host or a credential value into an outcome.
//
// The handlers, one per action kind:
//
//   - NewCheckHandler: check-credentials, the credential names exec cannot use.
//   - NewCheckRequirement: check-requirement, whether the design document is on
//     the target branch.
//   - NewAnswerQuestion: answer-question, the engine's answer recorded with agent.
package handlers
