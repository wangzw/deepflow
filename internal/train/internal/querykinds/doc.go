// Package querykinds holds train's query kinds for intake's query tools: one
// kind for each family of train's stored records, and one for the train
// view.
//
// A kind reads through the store's reads and train.Reader and writes
// nothing. It makes every read of one List or Get in the caller's tx, or in
// one read-only transaction of the store when tx is nil, and sees only the
// tenant in ctx.
package querykinds
