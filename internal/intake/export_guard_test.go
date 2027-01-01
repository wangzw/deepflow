package intake

// Exports of the guard for the external test package.
type GuardConfig = guardConfig

var (
	NewGuard    = newGuard
	GuardAdmit  = (*guard).admit
	GuardFinish = (*guard).finish
)
