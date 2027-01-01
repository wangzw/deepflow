package intake

// Exports of the mark-known tool and its reconcile double for the external
// test package.
type (
	ControlReconcile     = fakeReconcileControls
	ControlReconcileCall = controlMarkKnownCall
)

// NewControlReconcile returns a reconcile double that answers reply, or err
// when err is not nil.
func NewControlReconcile(reply ControlReply, err error) *ControlReconcile {
	return &fakeReconcileControls{reply: reply, err: err}
}

// SetControlReconcile changes what f answers.
func SetControlReconcile(f *ControlReconcile, reply ControlReply, err error) {
	f.mu.Lock()
	defer f.mu.Unlock()
	f.reply, f.err = reply, err
}

// ControlReconcileCalls returns the calls f received.
func ControlReconcileCalls(f *ControlReconcile) []ControlReconcileCall { return f.markKnownCalls() }

// MarkKnownControl builds control_mark_known from a guard that admits c, the
// runner r and the reconcile double f.
func MarkKnownControl(c Caller, r controlRunner, f *ControlReconcile) tool {
	return controlAnomalyTools(controlDeps{Guard: &fakeGuard{caller: c}, Runner: r, Reconcile: f})[0]
}
