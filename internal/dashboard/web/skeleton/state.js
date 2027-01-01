// The page's state (State of web/lib/contract.js) and the merge of the
// stream's events into it. Every function returns a frozen state that shares
// its unchanged members with the one it was given and changes no argument,
// except that an event's data taken into the state is frozen with it.

function freeze(value) {
  if (value !== null && typeof value === "object" && !Object.isFrozen(value)) {
    Object.freeze(value);
    for (const member of Object.values(value)) {
      freeze(member);
    }
  }
  return value;
}

/**
 * The state before the first snapshot: no blocks and no conversation.
 *
 * @param {import("../lib/contract.js").State["params"]} params
 * @returns {import("../lib/contract.js").State}
 */
export function initialState(params) {
  return freeze({
    now: 0,
    today: "",
    pageVersion: "",
    connection: "connecting",
    disconnectedSince: null,
    params: { ...params },
    blocks: {},
    conversation: null,
  });
}

/**
 * Returns state with the members the page owns, `connection`,
 * `disconnectedSince` and `params`, replaced by those given.
 *
 * @param {import("../lib/contract.js").State} state
 * @param {{connection?: string, disconnectedSince?: number|null, params?: object}} page
 * @returns {import("../lib/contract.js").State}
 */
export function withPage(state, page) {
  const next = { ...state };
  for (const key of ["connection", "disconnectedSince", "params"]) {
    if (Object.hasOwn(page, key)) {
      next[key] = key === "params" ? { ...page.params } : page[key];
    }
  }
  return freeze(next);
}

function mergeSnapshot(held, next) {
  if (held === null || next === null || held.id !== next.id || next.gone ||
    held.entries.length === 0 || next.entries.length === 0) {
    return next;
  }
  const first = next.entries[0].no;
  if (first > held.entries[held.entries.length - 1].no + 1) {
    return { ...next, earlier: true };
  }
  const older = held.entries.filter((entry) => entry.no < first);
  if (older.length === 0) {
    return next;
  }
  return { ...next, entries: older.concat(next.entries), earlier: held.earlier };
}

function withEntry(held, data) {
  if (held === null || held.id !== data.conversation) {
    return held;
  }
  const entries = held.entries.filter((entry) => entry.no !== data.entry.no).concat([data.entry]);
  entries.sort((a, b) => a.no - b.no);
  const ended = data.entry.kind === "reply" && held.live !== null && data.entry.reply?.run === held.live.run;
  return { ...held, entries, live: ended ? null : held.live };
}

// withReply returns undefined when the text does not start where the held
// text of its run ends.
function withReply(held, data) {
  if (held === null || held.id !== data.conversation) {
    return held;
  }
  const live = held.live !== null && held.live.run === data.run ? held.live : { run: data.run, from: 0, text: "" };
  if (data.from !== live.from + live.text.length) {
    return undefined;
  }
  return { ...held, live: { run: live.run, from: live.from, text: live.text + data.text } };
}

/**
 * Applies one event of the stream.
 *
 * A snapshot replaces `now`, `today`, `pageVersion`, all blocks,
 * `params.project` and the conversation, whose entries merge with the held
 * ones of the same conversation when their numbers join. An update replaces
 * `now`, `today` and the blocks it carries. A message merges its entry by
 * number and ends the live reply when it is the reply of that run. A reply
 * appends its text to the live reply of its run, which starts empty at 0 for
 * a new run; position and length are counted in UTF-16 code units. A ping
 * changes nothing. An event for another conversation than the held one
 * changes nothing.
 *
 * @param {import("../lib/contract.js").State} state
 * @param {{event: string, data: object}} event
 * @returns {{state: import("../lib/contract.js").State, mismatch: boolean}}
 *   `mismatch` is true, with `state` as given, when a reply does not start
 *   where the held text ends.
 */
export function applyEvent(state, { event, data }) {
  let next;
  switch (event) {
    case "snapshot":
      next = {
        ...state,
        now: Date.parse(data.now),
        today: data.today,
        pageVersion: data.page_version,
        params: { ...state.params, project: data.project },
        blocks: data.blocks,
        conversation: mergeSnapshot(state.conversation, data.conversation),
      };
      break;
    case "update":
      next = { ...state, now: Date.parse(data.now), today: data.today, blocks: { ...state.blocks, ...data.blocks } };
      break;
    case "message":
    case "reply": {
      const conversation = (event === "message" ? withEntry : withReply)(state.conversation, data);
      if (conversation === undefined) {
        return { state, mismatch: true };
      }
      if (conversation === state.conversation) {
        return { state, mismatch: false };
      }
      next = { ...state, conversation };
      break;
    }
    case "ping":
      return { state, mismatch: false };
    default:
      throw new Error(`state: unknown event ${JSON.stringify(event)}`);
  }
  return { state: freeze(next), mismatch: false };
}
