// Package steprun runs the flow engine's script steps through exec and classifies how
// each run ended (design-flow "执行和结局"): a Runner resumes the project sandbox,
// starts the step, waits for it to end and decodes its result document, or reports the
// ending that took the document's place.
//
// Flow's handlers, the registration path and the assembly call it. It imports only the
// standard library, internal/base/ids, internal/flow/port, internal/flow/steps and
// speed's clock package; not the root flow package, flow's core or the store.
//
// The tenant travels in the caller's ctx, which every exec call receives unchanged.
package steprun
