// Package sessions executes the actions that start and resume the sessions
// the flow engine manages (design-flow "启动、恢复和结束会话"): it composes
// the message when the action runs, calls agent and turns agent's answers
// into the outcomes the rules read. The five start kinds and the fix check
// share one Starter.
//
// The handlers run after the line's transaction commits and live under
// internal/flow/internal, so the decide packages stay pure and import none of
// them. The package logs nothing; a message, a Detail and the text of a
// returned error carry error classes, never an error's text or a credential
// value.
package sessions
