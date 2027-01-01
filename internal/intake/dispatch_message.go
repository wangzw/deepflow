package intake

import (
	"fmt"
	"strings"
)

// composeRunMessage returns the Markdown handed to agent as the message of a
// run: why it starts, the words handed to it in order and the digest. Every
// message is complete on its own and does not refer to an earlier one.
func composeRunMessage(note runNote, words []Entry, dg digest) string {
	var b strings.Builder
	b.WriteString("# Why this run starts\n\n")
	b.WriteString(noteText(note))
	b.WriteString("\n\n# The user's words\n\n")
	if len(words) == 0 {
		b.WriteString("No words are handed with this run.\n")
	} else {
		b.WriteString("Each message below has an identifier. In the `replies` of your result, ")
		b.WriteString("set `to` to the identifier of the message a reply answers. ")
		b.WriteString("The messages are in the order they were said.\n")
		for _, e := range words {
			b.WriteString("\n")
			b.WriteString(wordsBlock(e))
		}
	}
	b.WriteString("\n# Recent state\n\n")
	if strings.TrimSpace(dg.Text) == "" {
		b.WriteString("There is nothing to report.\n")
	} else {
		b.WriteString(strings.TrimRight(dg.Text, "\n"))
		b.WriteString("\n")
	}
	if dg.Truncated {
		b.WriteString("\nThe recent state above was cut short because it was too long; ")
		b.WriteString("use the control and query tools for anything that is missing.\n")
	}
	return b.String()
}

// composeSentWords returns the text of words sent to a run that is already
// running.
func composeSentWords(e Entry) string {
	return "The user said more while you were working.\n\n" + wordsBlock(e)
}

func wordsBlock(e Entry) string {
	var b strings.Builder
	fmt.Fprintf(&b, "Message `%s`", messageID(e.No))
	if e.User != nil && e.User.FromConversation != "" {
		fmt.Fprintf(&b, ", relayed from conversation `%s` (answer it in a reply addressed to this identifier)", e.User.FromConversation)
	}
	b.WriteString(":\n\n")
	b.WriteString(fenced(e.Text))
	return b.String()
}

// fenced puts text in a code fence longer than any run of backticks in it, so
// the words cannot end the block early.
func fenced(text string) string {
	longest, run := 0, 0
	for _, r := range text {
		if r == '`' {
			run++
			longest = max(longest, run)
		} else {
			run = 0
		}
	}
	fence := strings.Repeat("`", max(3, longest+1))
	return fence + "text\n" + strings.TrimRight(text, "\n") + "\n" + fence + "\n"
}

func noteText(n runNote) string {
	var s string
	switch n.Kind {
	case noteFirstStart:
		s = "This is the first run of this conversation. You have no earlier context here."
	case noteNewWords:
		s = "The user spoke again after your last run ended with a valid result. Answer the words below."
	case noteAfterStop:
		s = "The user stopped your last run, and then spoke again. Go on from the words below; do not redo what the user stopped."
	case noteAfterLoginOrQuota:
		s = "Your last run could not finish because the login had expired or the quota was used up, and nothing was retried by itself. The user has spoken again, so try again with the words below."
	case noteAfterLimit:
		s = "Several runs in a row ended without a valid result, and automatic retries stopped. The user has spoken again, so this run tries once more. Write a valid result this time, and say what went wrong before if you know."
	case noteAfterNoResult:
		s = "Your last run ended without writing a result file. Write a result this time, in the result file named below."
	case noteAfterInvalidResult:
		s = "The result of your last run was not valid, so none of it was used."
	case noteAfterLost:
		s = "Your last run was lost midway and its result was not seen. First check the workspace and the system state to see which controls took effect, then go on, so that nothing is done twice."
	case noteAfterServerError:
		s = "Your last run ended on a server error, and it is being tried again. Answer the words below."
	default:
		s = "Answer the words below."
	}
	if len(n.Problems) > 0 {
		s += "\n\nProblems found in the last result:\n"
		for _, p := range n.Problems {
			s += "\n- " + p
		}
	}
	return s
}
