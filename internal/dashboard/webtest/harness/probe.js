// The probe page of the browser tests. It loads no skeleton code by itself:
// webtest.Probe imports the modules a test checks through load and keeps what
// the test builds on globalThis.__probe.

const probe = {
  ready: false,
  load: (path) => import(new URL(`../web/${path}`, import.meta.url).href),
  watch,
};
globalThis.__probe = probe;

// watch connects to the stream with params ({project, conversation}) and
// merges its events into probe.state as the page does; probe.mismatches
// counts the replies that did not fit, probe.changes the calls of onChange.
async function watch(params) {
  const [{ connect }, { initialState, applyEvent }] = await Promise.all([
    probe.load("skeleton/connection.js"),
    probe.load("skeleton/state.js"),
  ]);
  probe.state = initialState({ project: params.project, view: "now", layout: null, conversation: params.conversation });
  probe.mismatches = 0;
  probe.changes = 0;
  probe.connection = connect({
    params,
    onEvent(event) {
      const result = applyEvent(probe.state, event);
      probe.state = result.state;
      probe.mismatches += result.mismatch ? 1 : 0;
      return !result.mismatch;
    },
    onChange() {
      probe.changes += 1;
    },
  });
}

probe.ready = true;
