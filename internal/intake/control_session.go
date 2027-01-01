package intake

import "github.com/wangzw/deepflow/internal/base/ids"

type discardSessionIn struct {
	Key     string `json:"key" description:"Your key for this control."`
	Session string `json:"session" description:"Identifier of the session."`
}

type runControlIn struct {
	Key string `json:"key" description:"Your key for this control."`
	Run string `json:"run" description:"Identifier of the run."`
}

// controlSessionTools returns the tools of the discard, interrupt and
// terminate controls.
func controlSessionTools(d controlDeps) []tool {
	run := func(in runControlIn) (string, string) { return in.Key, in.Run }
	return []tool{
		controlIdentifierTool[ids.SessionID](d, controlIDDiscardSession, "Discard a session",
			"Discards a session that is not running, so that a new session redoes its work. It does not apply to assistant sessions.",
			"session", func(in discardSessionIn) (string, string) { return in.Key, in.Session }, d.Items.DiscardSession),
		controlIdentifierTool[ids.RunID](d, controlIDInterruptRun, "Interrupt a run",
			"Interrupts a run. Interrupt first; terminate only when interrupting did not work.",
			"run", run, d.Items.InterruptRun),
		controlIdentifierTool[ids.RunID](d, controlIDTerminateRun, "Terminate a run",
			"Terminates a run by force. Use it only when interrupting the run did not work.",
			"run", run, d.Items.TerminateRun),
	}
}
