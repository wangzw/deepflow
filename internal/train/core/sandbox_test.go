package core

import (
	"reflect"
	"testing"
)

func credentialState(names ...string) State {
	s := baseState()
	s.Params.BuildCredentials = names
	return s
}

// replayed runs the build of the queue head through its replay to "U1" and returns the next round's decision.
func replayed(h *harness) Decision {
	h.t.Helper()
	h.fetched(only[Fetch](h.t, h.round()).Key())
	h.apply(ReplayDone{Key: only[Replay](h.t, h.round()).Key(), Tip: "U1"})
	return h.round()
}

func blocked(a Action, cause BlockCause, detail ...string) ActionBlocked {
	in := ActionBlocked{Key: a.Key(), Cause: cause}
	switch cause {
	case BlockMountRefused:
		in.Directory = detail[0]
	case BlockCredentialsMissing:
		in.Credentials = detail
	}
	return in
}

func mountRefused(dir string) SandboxUnusable {
	return SandboxUnusable{Cause: BlockMountRefused, Directory: dir}
}

func credentialsMissing(names ...string) SandboxUnusable {
	return SandboxUnusable{Cause: BlockCredentialsMissing, Credentials: names}
}

// boardFrom answers a, an action of the build of entry 1, and each later step of that build with success until the
// entry boards.
func boardFrom(h *harness, a Action) {
	h.t.Helper()
	for h.entry(1).Status == EntryBuilding {
		switch a := a.(type) {
		case Fetch:
			h.fetched(a.Key())
		case Replay:
			h.apply(ReplayDone{Key: a.Key(), Tip: "U1"})
		case CheckCredentials:
			h.apply(CredentialsPresent{Key: a.Key()})
		case RunBasicCheck:
			h.apply(BasicCheckDone{Key: a.Key()})
		case Push:
			h.apply(PushDone{Key: a.Key(), Branch: a.Branch})
		default:
			h.t.Fatalf("no answer for %T", a)
		}
		if d := h.round(); len(d.Actions) > 0 {
			a = d.Actions[0]
		}
	}
}

func wantSandbox(t *testing.T, s State, mount string, missing ...string) {
	t.Helper()
	if s.Sandbox.RefusedMount != mount || !reflect.DeepEqual(s.Sandbox.MissingCredentials, missing) {
		t.Fatalf("sandbox %+v, want mount %q and missing %v", s.Sandbox, mount, missing)
	}
}

// TestSandboxAndCredentialRows checks the build-table rows for the sandbox backend, the project sandbox and the build
// credentials, with held and alighted entries.
func TestSandboxAndCredentialRows(t *testing.T) {
	type blockCase struct {
		step  BuildStep
		block ActionBlocked
		event []Event
	}
	var cases []blockCase
	for _, step := range []BuildStep{StepFetch, StepReplay, StepBasicCheck, StepPush} {
		cases = append(cases,
			blockCase{step, ActionBlocked{Cause: BlockBackend}, nil},
			blockCase{step, ActionBlocked{Cause: BlockMountRefused, Directory: "/work"}, []Event{mountRefused("/work")}})
	}
	for _, c := range cases {
		t.Run("a "+string(c.step)+" blocked by "+string(c.block.Cause)+" runs again as it was, uncounted", func(t *testing.T) {
			h := newHarness(t, failState(1))
			h.apply(submit("U"))
			a := stepOf(h, c.step)
			for i := range 2 {
				in := c.block
				in.Key = a.Key()
				d := h.apply(in)
				if i > 0 {
					quiet(t, d)
				} else if wantEvents(t, d, c.event...); len(d.Actions) != 0 {
					t.Fatalf("actions %+v", d.Actions)
				}
				if e := h.entry(1); !e.Build.Redo || e.Build.StepKey != "" || e.Build.Step != c.step {
					t.Fatalf("build %+v", e.Build)
				}
				wantFailures(t, h.entry(1), 0, false, EntryBuilding)
				if d := h.round(); len(d.Actions) != 1 || !reflect.DeepEqual(d.Actions[0], a) {
					t.Fatalf("actions %+v, want %+v again", d.Actions, a)
				}
			}
			boardFrom(h, a)
			wantEntry(t, h.entry(1), EntryOnTrain, 1)
			wantSandbox(t, h.state, "")
		})
	}

	t.Run("credentials named: checked with the names of the params before the basic check, not before the check on the base", func(t *testing.T) {
		h := newHarness(t, credentialState("TOKEN", "NPM"))
		h.apply(submit("U"))
		c := only[CheckCredentials](t, replayed(h))
		if c.Key() != "credentials/1/1" || !reflect.DeepEqual(c.Names, []string{"TOKEN", "NPM"}) {
			t.Fatalf("check %+v", c)
		}
		quiet(t, h.round())
		quiet(t, h.apply(CredentialsPresent{Key: c.Key()}))
		check := only[RunBasicCheck](t, h.round())
		if check.Key() != "basic_check/1/1" || check.Base || !reflect.DeepEqual(check.Credentials, []string{"TOKEN", "NPM"}) {
			t.Fatalf("basic check %+v", check)
		}
		h.apply(BasicCheckFailed{Key: check.Key(), Output: "FAIL"})
		if onBase := only[RunBasicCheck](t, h.round()); !onBase.Base || onBase.Tip != "T0" {
			t.Fatalf("check on the base %+v", onBase)
		}
	})

	t.Run("an empty basic-check command checks no credentials", func(t *testing.T) {
		s := credentialState("TOKEN")
		s.Params.BasicCheckCommand = ""
		h := newHarness(t, s)
		h.apply(submit("U"))
		only[Push](t, replayed(h))
	})

	t.Run("a blocked check: the event once for each condition, the check again with the current names, then the basic check", func(t *testing.T) {
		h := newHarness(t, credentialState("TOKEN", "NPM"))
		h.apply(submit("U"))
		c := only[CheckCredentials](t, replayed(h))
		d := h.apply(blocked(c, BlockCredentialsMissing, "TOKEN"))
		wantEvents(t, d, credentialsMissing("TOKEN"))
		wantSandbox(t, h.state, "", "TOKEN")
		if b := h.entry(1).Build; len(d.Actions) != 0 || !b.Redo || b.CredentialsKey != "" || b.Step != StepCredentials {
			t.Fatalf("actions %+v, build %+v", d.Actions, b)
		}
		if got := only[CheckCredentials](t, h.round()); !reflect.DeepEqual(got, c) {
			t.Fatalf("check %+v, want %+v", got, c)
		}
		quiet(t, h.apply(blocked(c, BlockCredentialsMissing, "TOKEN")))
		h.state.Params.BuildCredentials = []string{"TOKEN", "NPM", "GH"}
		again := only[CheckCredentials](t, h.round())
		if again.Key() != c.Key() || !reflect.DeepEqual(again.Names, []string{"TOKEN", "NPM", "GH"}) {
			t.Fatalf("check %+v", again)
		}
		wantEvents(t, h.apply(blocked(again, BlockCredentialsMissing, "TOKEN", "GH")), credentialsMissing("TOKEN", "GH"))
		only[CheckCredentials](t, h.round())
		quiet(t, h.apply(blocked(again, BlockCredentialsMissing, "GH")))
		wantSandbox(t, h.state, "", "GH")
		only[CheckCredentials](t, h.round())
		quiet(t, h.apply(CredentialsPresent{Key: again.Key()}))
		wantSandbox(t, h.state, "")
		only[RunBasicCheck](t, h.round())
		wantFailures(t, h.entry(1), 0, false, EntryBuilding)
	})

	t.Run("a basic check without its credentials at launch runs again as it was; its result clears the condition", func(t *testing.T) {
		h := newHarness(t, credentialState("TOKEN"))
		h.apply(submit("U"))
		h.apply(CredentialsPresent{Key: only[CheckCredentials](t, replayed(h)).Key()})
		check := only[RunBasicCheck](t, h.round())
		wantEvents(t, h.apply(blocked(check, BlockCredentialsMissing, "TOKEN")), credentialsMissing("TOKEN"))
		for range 2 {
			if b := h.entry(1).Build; !b.Redo || b.StepKey != "" || b.Step != StepBasicCheck {
				t.Fatalf("build %+v", b)
			}
			wantFailures(t, h.entry(1), 0, false, EntryBuilding)
			if got := only[RunBasicCheck](t, h.round()); !reflect.DeepEqual(got, check) {
				t.Fatalf("basic check %+v, want %+v", got, check)
			}
			quiet(t, h.apply(blocked(check, BlockCredentialsMissing, "TOKEN")))
		}
		only[RunBasicCheck](t, h.round())
		h.apply(BasicCheckFailed{Key: check.Key(), Output: "FAIL"})
		wantSandbox(t, h.state, "")
	})

	t.Run("names leaving the params clear their part of the condition; a check left without names goes on to the basic check", func(t *testing.T) {
		h := newHarness(t, credentialState("TOKEN", "NPM"))
		h.apply(submit("U"))
		c := only[CheckCredentials](t, replayed(h))
		h.apply(blocked(c, BlockCredentialsMissing, "TOKEN", "NPM"))
		h.state.Params.BuildCredentials = []string{"NPM"}
		if again := only[CheckCredentials](t, h.round()); !reflect.DeepEqual(again.Names, []string{"NPM"}) {
			t.Fatalf("check %+v", again)
		}
		wantSandbox(t, h.state, "", "NPM")
		quiet(t, h.apply(blocked(c, BlockCredentialsMissing, "NPM")))
		h.state.Params.BuildCredentials = nil
		if check := only[RunBasicCheck](t, h.round()); len(check.Credentials) != 0 || check.Key() != "basic_check/1/1" {
			t.Fatalf("basic check %+v", check)
		}
		wantSandbox(t, h.state, "")
	})

	t.Run("a refused mount: the event once for each directory, cleared by a step's result", func(t *testing.T) {
		h := newHarness(t, credentialState("TOKEN"))
		h.state.Sandbox.MissingCredentials = []string{"TOKEN"}
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		wantEvents(t, h.apply(blocked(fetch, BlockMountRefused, "/work")), mountRefused("/work"))
		h.round()
		quiet(t, h.apply(blocked(fetch, BlockMountRefused, "/work")))
		h.round()
		wantEvents(t, h.apply(blocked(fetch, BlockMountRefused, "/cache")), mountRefused("/cache"))
		wantSandbox(t, h.state, "/cache", "TOKEN")
		h.round()
		h.fetched(fetch.Key())
		wantSandbox(t, h.state, "", "TOKEN")
		replay := only[Replay](t, h.round())
		wantEvents(t, h.apply(blocked(replay, BlockMountRefused, "/cache")), mountRefused("/cache"))
	})

	t.Run("held: a blocked step is not emitted again, the yield follows, it runs again after the release", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		fetch := only[Fetch](t, h.round())
		h.apply(Hold{Unit: "U"})
		d := h.apply(blocked(fetch, BlockMountRefused, "/work"))
		wantEvents(t, d, mountRefused("/work"), Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold})
		quiet(t, h.round())
		h.apply(Release{Unit: "U"})
		if got := only[Fetch](t, h.round()); !reflect.DeepEqual(got, fetch) {
			t.Fatalf("fetch %+v, want %+v", got, fetch)
		}
	})

	t.Run("alighted: a blocked step ends the alight", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		replay := stepOf(h, StepReplay)
		quiet(t, h.apply(Alight{Unit: "U"}))
		wantEvents(t, h.apply(blocked(replay, BlockBackend)), Yielded{Unit: "U", Approval: "ap-U", Cause: YieldAlight})
		if e := h.entry(1); e.Build != nil || e.Status != EntryAlighted {
			t.Fatalf("entry %+v", e)
		}
		quiet(t, h.round())
	})

	t.Run("a blocked restore runs again, uncounted; held, the yield says the location was not restored", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(StepFailed{Key: stepOf(h, StepReplay).Key()}))
		before := *h.entry(1).Build
		quiet(t, h.apply(blocked(r, BlockBackend)))
		wantFailures(t, h.entry(1), 1, true, EntryBuilding)
		if b := h.entry(1).Build; b.Step != before.Step || b.Redo != before.Redo || b.StepKey != "" {
			t.Fatalf("build %+v, want %+v with no step in flight", b, before)
		}
		if got := only[Restore](t, h.round()); !reflect.DeepEqual(got, r) {
			t.Fatalf("restore %+v, want %+v", got, r)
		}
		h.apply(Hold{Unit: "U"})
		d := h.apply(blocked(r, BlockBackend))
		wantEvents(t, d, Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold, NotRestored: true})
		quiet(t, h.round())
		h.apply(Release{Unit: "U"})
		if got := only[Restore](t, h.round()); !reflect.DeepEqual(got, r) {
			t.Fatalf("restore %+v, want %+v", got, r)
		}
		wantFailures(t, h.entry(1), 1, true, EntryBuilding)
	})

	t.Run("a blocked restore after a basic check that did not switch back does not mark the build for redo", func(t *testing.T) {
		h := newHarness(t, failState(3))
		h.apply(submit("U"))
		r := only[Restore](t, h.apply(BasicCheckDone{Key: stepOf(h, StepBasicCheck).Key(), NotSwitchedBack: true}))
		if b := h.entry(1).Build; b.Redo || b.StepKey != r.Key() {
			t.Fatalf("build %+v before the block", b)
		}
		quiet(t, h.apply(blocked(r, BlockBackend)))
		if b := h.entry(1).Build; b.Redo || b.StepKey != "" || b.Step != StepBasicCheck {
			t.Fatalf("build %+v, want the basic check without redo and no step in flight", b)
		}
		if got := only[Restore](t, h.round()); !reflect.DeepEqual(got, r) {
			t.Fatalf("restore %+v, want %+v", got, r)
		}
	})

	t.Run("the credential check is not a step on the build location: a hold yields and an alight ends at once", func(t *testing.T) {
		h := newHarness(t, credentialState("TOKEN"))
		h.apply(submit("U"))
		c := only[CheckCredentials](t, replayed(h))
		wantEvents(t, h.apply(Hold{Unit: "U"}), Yielded{Unit: "U", Approval: "ap-U", Cause: YieldHold})
		quiet(t, h.apply(CredentialsPresent{Key: c.Key()}))
		quiet(t, h.round())
		h.apply(Release{Unit: "U"})
		only[RunBasicCheck](t, h.round())

		h = newHarness(t, credentialState("TOKEN"))
		h.apply(submit("U"))
		c = only[CheckCredentials](t, replayed(h))
		wantEvents(t, h.apply(Alight{Unit: "U"}), Yielded{Unit: "U", Approval: "ap-U", Cause: YieldAlight})
		for _, in := range []Input{CredentialsPresent{Key: c.Key()}, blocked(c, BlockCredentialsMissing, "TOKEN")} {
			before := h.state.Clone()
			if d := h.apply(in); len(d.Events)+len(d.Actions) != 0 || !reflect.DeepEqual(d.State, before) {
				t.Fatalf("%T after the alight: %+v", in, d)
			}
		}
	})

	t.Run("results nobody waits for change nothing", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		only[Fetch](t, h.round())
		h.state.Sandbox = SandboxCondition{RefusedMount: "/work", MissingCredentials: []string{"TOKEN"}}
		for _, in := range []Input{
			ActionBlocked{Key: "fetch/1/9", Cause: BlockMountRefused, Directory: "/cache"},
			ActionBlocked{Cause: BlockCredentialsMissing, Credentials: []string{"NPM"}},
			FetchDone{Key: "fetch/1/9", Tip: "T0"},
			BasicCheckDone{Key: "basic_check/1/9"},
			SandboxResumed{Key: "yield_resume/2/1"},
			SandboxResumed{},
			CredentialsPresent{Key: "credentials/1/1"},
			CredentialsPresent{},
		} {
			before := h.state.Clone()
			if d := h.apply(in); len(d.Events)+len(d.Actions) != 0 || !reflect.DeepEqual(d.State, before) {
				t.Fatalf("%T%+v changed something: %+v", in, in, d)
			}
		}
	})
}

// heldWithPriority puts U on the train (segment 1, tip U1), holds it and submits the priority entry P.
func heldWithPriority(t *testing.T) *harness {
	t.Helper()
	h := newHarness(t, baseState())
	h.apply(submit("U"))
	h.build("U1")
	h.apply(Hold{Unit: "U"})
	h.apply(submit("P", priority))
	return h
}

var yieldedU = Voided{Unit: "U", Approval: "ap-U", Segment: 1, Reason: VoidYieldedToPriority, Next: NextRequeue}

// TestHeldYieldPreconditions checks the fourth condition of voiding held segments for a priority entry: the project
// sandbox resumed and the build credentials checked after the first three hold, then those rechecked.
func TestHeldYieldPreconditions(t *testing.T) {
	t.Run("the void follows the resume and, with credentials named, their check", func(t *testing.T) {
		h := heldWithPriority(t)
		h.state.Params.BuildCredentials = []string{"TOKEN"}
		d := h.round()
		resume, check := find[ResumeSandbox](t, d), find[CheckCredentials](t, d)
		if len(d.Actions) != 2 || len(d.Events) != 0 || resume.Key() != "yield_resume/2/1" ||
			check.Key() != "yield_credentials/2/1" || !reflect.DeepEqual(check.Names, []string{"TOKEN"}) {
			t.Fatalf("decision %+v", d)
		}
		if p := h.state.YieldPreparation; p == nil || p.Entry != 2 || p.Segment != 1 {
			t.Fatalf("preparation %+v", p)
		}
		quiet(t, h.apply(SandboxResumed{Key: resume.Key()}))
		quiet(t, h.round())
		quiet(t, h.apply(CredentialsPresent{Key: check.Key()}))
		d = h.round()
		wantVoided(t, d, yieldedU)
		if fetch := find[Fetch](t, d); fetch.Location != "loc-P" || h.entry(2).Build.Base != "T0" || h.state.YieldPreparation != nil {
			t.Fatalf("fetch %+v, build %+v, preparation %+v", fetch, h.entry(2).Build, h.state.YieldPreparation)
		}
	})

	t.Run("a blocked preparation voids nothing and starts no build; it runs again under the same key", func(t *testing.T) {
		h := heldWithPriority(t)
		h.state.Params.BuildCredentials = []string{"TOKEN"}
		d := h.round()
		resume, check := find[ResumeSandbox](t, d), find[CheckCredentials](t, d)
		wantEvents(t, h.apply(blocked(resume, BlockMountRefused, "/work")), mountRefused("/work"))
		wantEvents(t, h.apply(blocked(check, BlockCredentialsMissing, "TOKEN")), credentialsMissing("TOKEN"))
		for range 2 {
			d = h.round()
			if len(d.Actions) != 2 || !reflect.DeepEqual(find[ResumeSandbox](t, d), resume) || !reflect.DeepEqual(find[CheckCredentials](t, d), check) {
				t.Fatalf("actions %+v", d.Actions)
			}
			if len(d.Events) != 0 || h.segment(1).Status == SegmentVoided || h.entry(2).Status != EntryQueued {
				t.Fatalf("decision %+v", d)
			}
			quiet(t, h.apply(blocked(resume, BlockMountRefused, "/work")))
			quiet(t, h.apply(blocked(check, BlockCredentialsMissing, "TOKEN")))
		}
		h.round()
		h.apply(SandboxResumed{Key: resume.Key()})
		h.apply(CredentialsPresent{Key: check.Key()})
		wantSandbox(t, h.state, "")
		wantVoided(t, h.round(), yieldedU)
	})

	t.Run("while it waits the held segment keeps checking and lands after the release; the late result changes nothing", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		poll := only[ReadConclusion](t, h.round())
		h.apply(Hold{Unit: "U"})
		h.apply(submit("P", priority))
		resume := only[ResumeSandbox](t, h.round())
		h.apply(blocked(resume, BlockBackend))
		h.apply(CheckConcluded{Key: poll.Key(), Conclusion: ConclusionPassed})
		only[ResumeSandbox](t, h.round())
		if h.segment(1).Status != SegmentPassed {
			t.Fatalf("segment %+v", h.segment(1))
		}
		h.apply(Release{Unit: "U"})
		d := h.round()
		if ff, fetch := find[FastForward](t, d), find[Fetch](t, d); ff.To != "U1" || fetch.Location != "loc-P" || len(d.Events) != 0 {
			t.Fatalf("decision %+v", d)
		}
		if h.state.YieldPreparation != nil || h.entry(2).Build.Base != "U1" {
			t.Fatalf("preparation %+v, build %+v", h.state.YieldPreparation, h.entry(2).Build)
		}
		before := h.state.Clone()
		if d := h.apply(SandboxResumed{Key: resume.Key()}); len(d.Events)+len(d.Actions) != 0 || !reflect.DeepEqual(d.State, before) {
			t.Fatalf("late resume: %+v", d)
		}
	})

	t.Run("a priority entry behind the held one goes first; meanwhile the regular head does not start", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(submit("X", priority))
		d := h.round()
		h.apply(CheckStartDone{Key: find[StartCheck](t, d).Key(), Request: "cr1"})
		finishBuild(h, find[Fetch](t, d), "X1")
		wantEntry(t, h.entry(2), EntryOnTrain, 2)
		h.apply(Hold{Unit: "U"})
		h.apply(submit("R"))
		d = h.round()
		resume := find[ResumeSandbox](t, d)
		if resume.Key() != "yield_resume/2/1" || len(find0[Fetch](d)) != 0 || len(d.Events) != 0 {
			t.Fatalf("decision %+v", d)
		}
		for range 2 {
			if d = h.round(); len(find0[Fetch](d)) != 0 || len(find0[ResumeSandbox](d)) != 0 {
				t.Fatalf("a build started or the resume in flight was emitted again: %+v", d)
			}
		}
		h.apply(SandboxResumed{Key: resume.Key()})
		d = h.round()
		wantVoided(t, d, yieldedU, Voided{Unit: "X", Approval: "ap-X", Segment: 2, Reason: VoidCascaded, Next: NextRequeue})
		if fetch := find[Fetch](t, d); fetch.Location != "loc-X" || h.entry(2).Build.Base != "T0" || h.entry(3).Status != EntryQueued {
			t.Fatalf("fetch %+v, entries %+v", fetch, h.state.Entries)
		}
	})

	t.Run("the first three rechecked after success: lost, the preparation is dropped and later starts again", func(t *testing.T) {
		h := heldWithPriority(t)
		resume := only[ResumeSandbox](t, h.round())
		h.apply(Hold{Unit: "P"})
		quiet(t, h.apply(SandboxResumed{Key: resume.Key()}))
		quiet(t, h.round())
		if h.state.YieldPreparation != nil || h.segment(1).Status == SegmentVoided {
			t.Fatalf("preparation %+v, segment %+v", h.state.YieldPreparation, h.segment(1))
		}
		h.apply(Release{Unit: "P"})
		if again := only[ResumeSandbox](t, h.round()); again.Key() != resume.Key() || h.state.YieldPreparation.Resumed {
			t.Fatalf("resume %+v, preparation %+v", again, h.state.YieldPreparation)
		}
	})

	t.Run("a regular entry does not make held segments yield", func(t *testing.T) {
		h := newHarness(t, baseState())
		h.apply(submit("U"))
		h.build("U1")
		h.apply(CheckStartDone{Key: only[StartCheck](t, h.round()).Key(), Request: "cr1"})
		only[ReadConclusion](t, h.round())
		failAt(h, 1, "a.go")
		h.apply(Hold{Unit: "U"})
		h.apply(submit("R"))
		wantEntry(t, h.entry(1), EntryAwaitingAnswer, 1)
		if d := h.round(); len(d.Actions)+len(d.Events) != 0 || h.state.YieldPreparation != nil {
			t.Fatalf("decision %+v", d)
		}
	})

	t.Run("a preparation for another priority entry starts again", func(t *testing.T) {
		h := heldWithPriority(t)
		quiet(t, h.apply(SandboxResumed{Key: only[ResumeSandbox](t, h.round()).Key()}))
		h.apply(Alight{Unit: "P"})
		h.apply(submit("Q", priority))
		d := h.round()
		if resume := only[ResumeSandbox](t, d); resume.Key() != "yield_resume/3/1" || len(voidedEvents(d)) != 0 {
			t.Fatalf("decision %+v", d)
		}
		if p := h.state.YieldPreparation; p.Entry != 3 || p.Resumed {
			t.Fatalf("preparation %+v", p)
		}
	})

	t.Run("a problem after the void leaves the priority entry waiting at its build", func(t *testing.T) {
		h := heldWithPriority(t)
		h.apply(SandboxResumed{Key: only[ResumeSandbox](t, h.round()).Key()})
		fetch := find[Fetch](t, h.round())
		wantEvents(t, h.apply(blocked(fetch, BlockMountRefused, "/work")), mountRefused("/work"))
		if got := only[Fetch](t, h.round()); !reflect.DeepEqual(got, fetch) {
			t.Fatalf("fetch %+v, want %+v", got, fetch)
		}
		wantEntry(t, h.entry(2), EntryBuilding, 2)
		wantEntry(t, h.entry(1), EntryQueued, 1)
	})
}
