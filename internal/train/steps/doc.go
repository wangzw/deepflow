// Package steps holds the merge train's script steps, the subcommands train-fetch,
// train-replay, train-basic-check, train-restore, train-push, train-hold, train-drop and
// train-sweep of the step program, and both sides of their command lines and result
// documents: the caller builds a step's arguments from a request (Args, Validate) and reads
// its result with Decode; the subcommand parses the same arguments and writes the
// document.
//
// It imports only the standard library, internal/stepkit and speed's config package, so
// the step program takes in neither the train module nor the database.
package steps
