package sessions

import (
	"fmt"
	"strconv"
	"strings"
	"time"

	"github.com/wangzw/deepflow/internal/flow"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// situation is what a message says about the session before this run.
type situation struct {
	// last is the outcome of the session's newest ended run, nil for none.
	last *port.Outcome
	// sessionEnded says the session to resume had ended and a new one starts.
	sessionEnded bool
}

// mailboxSentences has one sentence per flow.MailboxKind; a unit adding a
// kind adds its sentence.
var mailboxSentences = map[flow.MailboxKind]string{
	flow.MailboxApproved:           "A unit was approved.",
	flow.MailboxReturned:           "A unit was returned by its review.",
	flow.MailboxLanded:             "A unit landed.",
	flow.MailboxPendingAnswer:      "The user answered a pending item an engineer raised.",
	flow.MailboxUndeliveredAnswer:  "An answer did not reach its engineer before the unit ended.",
	flow.MailboxWithheldCredential: "A credential a plan names was not handed to its engineer: no grant in force carries it.",
	flow.MailboxIssueComment:       "An issue has a new comment.",
	flow.MailboxSizeExceeded:       "A unit's change is over the size limit.",
	flow.MailboxBasicCheckFailing:  "The basic checks already fail on a base.",
	flow.MailboxNeverMet:           "A dependency or a wait will never be met.",
}

// engineerItemSentences has one sentence per flow.EngineerItemKind; a unit
// adding a kind adds its sentence.
var engineerItemSentences = map[flow.EngineerItemKind]string{
	flow.EngineerItemWorkUnfinished:      "Your work is not finished; continue it.",
	flow.EngineerItemMoveToNewStart:      "Your work branch has a new start; move the branch onto it before you go on.",
	flow.EngineerItemIssueList:           "The review returned a list of issues; address them.",
	flow.EngineerItemCheckFailure:        "The check of your submission did not pass; find out why and fix it.",
	flow.EngineerItemAnswers:             "Your questions or pending items have answers.",
	flow.EngineerItemScheduledLook:       "The time you set for another look has come.",
	flow.EngineerItemArchitectConclusion: "The architect has concluded on what you raised.",
	flow.EngineerItemUserMessage:         "The user sent you words.",
	flow.EngineerItemReworkReason:        "The unit is to be reworked; see the reason.",
}

var deliverySentences = map[core.DeliveryKind]string{
	core.DeliveryQuestion: "Question `%s` is for you; answer it in this run's result.",
	core.DeliveryAnswer:   "Answer `%s` to a question you asked has arrived.",
	core.DeliveryWords:    "The user's words `%s` are for you; reply to them in this run's result.",
}

var outcomeSentences = map[port.OutcomeKind]string{
	port.OutcomeNotStarted:    "The previous run did not start.",
	port.OutcomeStopped:       "The previous run was stopped before it finished.",
	port.OutcomeLost:          "The previous run was lost midway. Look at the current state of the work before you continue.",
	port.OutcomeLoginExpired:  "The previous run ended because the model login expired.",
	port.OutcomeRateLimited:   "The previous run ended on a rate limit or an exhausted usage quota.",
	port.OutcomeServerError:   "The previous run ended with a model server error.",
	port.OutcomeNoResult:      "The previous run returned no result.",
	port.OutcomeInvalidResult: "The previous run returned a result that was not valid:",
}

// message returns the Markdown message of a start or resume of b: mailbox
// entries first, then the situation, why and what, the matter, the
// dispatcher's work, the other carried items and the sections taken when the
// start ran. It holds no error text and no credential value.
func message(b core.SessionBrief, sit situation, taken []section) string {
	var m markdown
	var mailbox, carried []string
	for _, c := range b.Carried {
		if c.Kind == core.CarriedMailboxEntry {
			mailbox = append(mailbox, sentence(mailboxSentences[c.Mailbox], c.Mailbox)+since(c.Since))
		} else {
			carried = append(carried, carriedLine(c))
		}
	}
	m.list("Mailbox", mailbox)
	m.situation(sit)
	m.text("Why this run", b.Reason)
	m.text("What to do", b.Task)
	m.matter(b)
	m.dispatcher(b)
	m.list("Carried to this run", carried)
	for _, sec := range taken {
		m.section(sec)
	}
	return strings.TrimSuffix(m.String(), "\n")
}

func sentence[K ~string](s string, k K) string {
	if s == "" {
		return fmt.Sprintf("An entry of kind `%s`.", k)
	}
	return s
}

func since(t time.Time) string {
	return " (since " + t.UTC().Format(time.RFC3339) + ")"
}

func carriedLine(c core.CarriedItem) string {
	switch c.Kind {
	case core.CarriedEngineerItem:
		return sentence(engineerItemSentences[c.Engineer], c.Engineer) + since(c.Since)
	case core.CarriedQueueEntry:
		return fmt.Sprintf("This run takes up entry %d of your queue.", c.No)
	case core.CarriedDispatcherEntry:
		var parts []string
		if c.No > 0 {
			parts = append(parts, strconv.FormatInt(c.No, 10))
		}
		if c.Ref != "" {
			parts = append(parts, "`"+c.Ref+"`")
		}
		return "This run handles dispatcher entry " + strings.Join(parts, " ") + "."
	case core.CarriedDelivery:
		if f, ok := deliverySentences[c.Delivery]; ok {
			return fmt.Sprintf(f, c.Ref)
		}
		return fmt.Sprintf("A delivery of kind `%s`: `%s`.", c.Delivery, c.Ref)
	default:
		return sentence("", c.Kind)
	}
}

type markdown struct {
	strings.Builder
}

func (m *markdown) heading(title string) {
	m.WriteString("## ")
	m.WriteString(title)
	m.WriteString("\n\n")
}

func (m *markdown) text(title, body string) {
	if body == "" {
		return
	}
	m.heading(title)
	m.WriteString(body)
	m.WriteString("\n\n")
}

func (m *markdown) list(title string, items []string) {
	m.section(section{title: title, items: items})
}

func (m *markdown) section(s section) {
	if s.lead == "" && len(s.items) == 0 {
		return
	}
	m.heading(s.title)
	if s.lead != "" {
		m.WriteString(s.lead)
		m.WriteString("\n\n")
	}
	for _, it := range s.items {
		m.WriteString("- ")
		m.WriteString(it)
		m.WriteString("\n")
	}
	if len(s.items) > 0 {
		m.WriteString("\n")
	}
}

func (m *markdown) situation(sit situation) {
	var lines []string
	switch {
	case sit.sessionEnded:
		lines = append(lines, "The session that did this work before has ended. This is a new session; everything it needs is below.")
	case sit.last != nil:
		if s := outcomeSentences[sit.last.Kind]; s != "" {
			lines = append(lines, s)
		}
		if sit.last.Kind == port.OutcomeInvalidResult {
			for _, p := range sit.last.Problems {
				lines = append(lines, "- "+p)
			}
		}
		if sit.last.SessionNotBegun {
			lines = append(lines, "The session has not begun its work yet: this message gives the full content of its start.")
		}
	}
	if len(lines) == 0 {
		return
	}
	m.heading("The previous run")
	m.WriteString(strings.Join(lines, "\n"))
	m.WriteString("\n\n")
}

func (m *markdown) matter(b core.SessionBrief) {
	var items []string
	if b.Origin != "" {
		items = append(items, "Origin: `"+string(b.Origin)+"`")
	}
	if len(b.Units) > 0 {
		var units []string
		for _, u := range b.Units {
			units = append(units, "`"+string(u)+"`")
		}
		items = append(items, "Units: "+strings.Join(units, ", "))
	}
	if b.Ref != "" {
		items = append(items, "Reference: `"+b.Ref+"`")
	}
	if b.First {
		items = append(items, "This is the first run on this task.")
	}
	if b.Matter == "" && len(items) == 0 {
		return
	}
	m.heading("The matter")
	if b.Matter != "" {
		m.WriteString(b.Matter)
		m.WriteString("\n\n")
	}
	for _, it := range items {
		m.WriteString("- ")
		m.WriteString(it)
		m.WriteString("\n")
	}
	if len(items) > 0 {
		m.WriteString("\n")
	}
}

func (m *markdown) dispatcher(b core.SessionBrief) {
	var items []string
	if b.DispatcherKind != "" {
		items = append(items, "Kind: `"+string(b.DispatcherKind)+"`")
	}
	if len(b.Batches) > 0 {
		var batches []string
		for _, n := range b.Batches {
			batches = append(batches, strconv.FormatInt(n, 10))
		}
		items = append(items, "Batches: "+strings.Join(batches, ", "))
	}
	m.list("What this dispatcher run covers", items)
}
