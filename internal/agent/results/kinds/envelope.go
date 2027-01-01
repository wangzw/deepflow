package kinds

import "regexp"

// Name is the name of a result kind, written "<session>.<conclusion>", for
// example "engineer.submit". It is the value of a result document's kind
// member.
type Name string

const namePattern = `^[a-z]+\.[a-z]+(_[a-z]+)*$`

var (
	nameRE = regexp.MustCompile(namePattern)
	_      = declareForm[Name](namePattern)
)

// Envelope holds the members that every result kind carries. Every kind type
// embeds it, and no kind type declares these members itself.
type Envelope struct {
	// Kind is the document's kind member. The schema of each kind accepts only
	// that kind's name.
	Kind Name `json:"kind"`
	// Replies answers questions or user messages. It is optional, except that a
	// kind whose Spec.RepliesRequired is set needs at least one reply.
	Replies []Reply `json:"replies,omitempty"`
}

// ResultReplies returns the replies the result carries.
func (e Envelope) ResultReplies() []Reply { return e.Replies }

// Reply answers one question or user message.
type Reply struct {
	// To identifies the question or user message answered. It is opaque here
	// and must not be empty.
	To string `json:"to"`
	// Text is the answer and must not be empty.
	Text string `json:"text"`
}

// Result is a decoded result document. A pointer to every kind type
// implements it.
type Result interface {
	// ResultKind returns the name of the kind of the Go type, whatever the
	// document's kind member held.
	ResultKind() Name
	// ResultReplies returns the replies the result carries.
	ResultReplies() []Reply
}
