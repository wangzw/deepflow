// Package records holds the ledger's write rules for waits, holds, plan
// versions, submissions and change sizes: the checks and writes of StartWait,
// CancelWait, PlaceHold, UpdateHold, ReleaseHold, RegisterPlanVersion,
// RegisterSubmission, RepointSubmission and RecordSize as pure model.Mutation
// values, and the Writer that runs them on a model.Runner. Derived state and
// the cycle check come in through the Derivation and Cycles ports; the package
// imports no other write-rule package.
package records
