package task

import (
	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core"
	"github.com/wangzw/deepflow/internal/flow/port"
)

// Mail returns the write that puts e into the mailbox of the architect of
// task, to be written into its next resume (design-flow "提问、答复、队列和信箱").
func Mail(task ids.ItemID, e core.MailboxEntry) core.MailboxWrite {
	return core.MailboxWrite{Task: task, Entry: e}
}

// VerifiedAndDone returns the ledger writes that several rows of design-flow
// "交给 architect 的事和它的结论" call 等于验收通过并声明没有后续: the
// verification conclusion of task with grounds, then the statement that no
// units follow.
func VerifiedAndDone(task ids.ItemID, grounds string) []port.LedgerWrite {
	by := port.By{Registrant: port.Registrant{Kind: port.RegistrantKindEngine}, Reason: "verified, nothing follows"}
	return []port.LedgerWrite{
		port.RecordEvent{Item: task, Payload: port.VerificationPassed{Grounds: grounds}, By: by},
		port.RecordEvent{Item: task, Payload: port.NoMoreUnits{}, By: by},
	}
}
