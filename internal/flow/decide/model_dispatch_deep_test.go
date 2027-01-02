//go:build deepcheck

package decide_test

import (
	"testing"

	"github.com/wangzw/deepflow/internal/base/ids"
	"github.com/wangzw/deepflow/internal/flow/core/modelcheck"
	"github.com/wangzw/deepflow/internal/flow/decide/decidetest"
)

// TestModelDispatchStopDeep runs the explorations of dispatch stops and
// missing credentials too wide for the gate, each with the agreement check:
// the gate's own; one unit with the sandbox backend, a login that expired
// and the platform's token stopping dispatch together; one unit whose retry
// fails again for the sandbox backend; one unit whose retry after a login
// that expired sees no failure before the next retry; two units, the retry
// dispatching one of them while the other waits; a credential a grant
// carries found missing a second time, or interleaved with a stop for the
// sandbox backend; a build credential the starts of two units find missing.
func TestModelDispatchStopDeep(t *testing.T) {
	both := []ids.ItemID{firstUnit, secondUnit}
	dispatchCases := []modelCase{
		dispatchGate,
		{"dispatch stops, one unit, three reasons", []ids.ItemID{firstUnit}, map[string]int{
			modelcheck.ClassTime: 1, decidetest.ClassBackendUnreachable: 1, decidetest.ClassRunLoginExpired: 1, classPlatform: 1,
		}, 6588},
		{"dispatch stops, one unit, backend twice", []ids.ItemID{firstUnit}, map[string]int{
			modelcheck.ClassTime: 2, decidetest.ClassBackendUnreachable: 2,
		}, 2426},
		{"dispatch stops, one unit, login, two retries", []ids.ItemID{firstUnit}, map[string]int{
			modelcheck.ClassTime: 2, decidetest.ClassRunLoginExpired: 1,
		}, 134},
		{"dispatch stops, two units", both, map[string]int{modelcheck.ClassTime: 1, decidetest.ClassBackendUnreachable: 1}, 12898},
	}
	for _, c := range dispatchCases {
		t.Run(c.name, func(t *testing.T) { modelcheck.Run(t, dispatchScenario(t, c)) })
	}
	credentialCases := []struct {
		missing string
		c       modelCase
	}{
		{grantName, grantGate},
		{buildName, buildGate},
		{grantName, modelCase{"credentials missing, grant, twice", []ids.ItemID{firstUnit}, map[string]int{
			modelcheck.ClassTime: 0, decidetest.ClassCredentialsMissing: 1,
		}, 1452}},
		{grantName, modelCase{"credentials missing, grant, backend", []ids.ItemID{firstUnit}, map[string]int{
			modelcheck.ClassTime: 1, decidetest.ClassBackendUnreachable: 1,
		}, 10797}},
		{buildName, modelCase{"credentials missing, build, two units", both, map[string]int{
			modelcheck.ClassTime: 0, decidetest.ClassCredentialsMissing: 1,
		}, 350}},
	}
	for _, c := range credentialCases {
		t.Run(c.c.name, func(t *testing.T) { modelcheck.Run(t, credentialScenario(t, c.missing, c.c)) })
	}
}
