// Package steps holds the flow engine's script steps, the subcommands flow-check-target,
// flow-fetch, flow-checkout, flow-worktree-create, flow-worktree-check,
// flow-worktree-remove, flow-verify-submission, flow-export-fix, flow-change-size and
// flow-ls-remote of the step program, and both sides of their command lines and result
// documents: the caller builds a step's arguments from a request (Args, Validate) and
// reads its result document with Decode; the subcommand parses the same arguments and
// writes the document.
//
// It imports only the standard library, internal/stepkit and speed's config package, so
// the step program takes in neither the flow module nor the database.
package steps
