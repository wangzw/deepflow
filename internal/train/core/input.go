package core

// Input is one operation of the caller or the result of one action. Each kind is its own type in this package;
// a result carries the ActionKey of the action it answers.
type Input interface {
	input()
}
