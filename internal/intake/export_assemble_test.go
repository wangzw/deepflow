package intake

// ResumeFailedMessage is the message of the record a failed hand-over at
// Start leaves.
const ResumeFailedMessage = resumeFailedMessage

// Exports of the root entry for the external test package.
var (
	ControlPriorities = controlPriorities
	ControlUntils     = controlUntils
	ControlBlocks     = controlBlocks
)

// AssembleLive returns the live-reply service a built and the ones its
// conversation service and dispatcher were given.
func AssembleLive(a *Assembly) (own *LiveService, conv, dispatch any) {
	return a.live, a.conv.c.Live, a.dispatch.c.Live
}

// AssembleDispatcher returns the dispatcher a built.
func AssembleDispatcher(a *Assembly) *Dispatcher { return a.dispatch }
