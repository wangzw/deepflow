// The mount contract between the page skeleton and the view modules: the view
// descriptor, the state and ctx the skeleton passes, the DOM attribute and
// class names both sides use, and the check of a descriptor.

/**
 * The default export of a view module.
 *
 * @typedef {object} ViewDescriptor
 * @property {string} name Lower-case name, for example "now".
 * @property {"main"|"side"} slot "main" for the now, work and usage views, "side" for the conversation bar.
 * @property {string} label English label of the view's tab; also its message key.
 * @property {{zh: Object<string, string>}} messages Chinese text keyed by the English text.
 * @property {string[]} styles The view's style files, paths under web/.
 * @property {(state: State, ctx: Ctx) => Badge|null} badge What the view's tab shows besides the label.
 * @property {(state: State, ctx: Ctx) => Panel[]} panels The view's panels in page order.
 */

/**
 * @typedef {object} Badge
 * @property {number|null} count
 * @property {"warn"|"critical"|null} tone
 * @property {boolean} dot
 */

/**
 * One panel. The skeleton calls `build` only when `signature` differs from the
 * one it last built for `key`; `build` returns a new element every call.
 *
 * @typedef {object} Panel
 * @property {string} key Unique among the view's panels.
 * @property {string} signature {@link signature} of everything `build` reads, UI state included.
 * @property {() => Element} build
 */

/**
 * The pushed state, frozen. Block and conversation members are the JSON of
 * the events as pushed; conversation entries are merged by `no`.
 *
 * @typedef {object} State
 * @property {number} now Server time of the last event, ms since the epoch.
 * @property {string} today Host-local date of `now`, YYYY-MM-DD.
 * @property {string} pageVersion
 * @property {"connecting"|"live"|"disconnected"|"away"} connection
 * @property {number|null} disconnectedSince ms since the epoch.
 * @property {{project: string|null, view: string, layout: string|null, conversation: string|null}} params
 * @property {Object<string, object>} blocks The ten blocks keyed by block name.
 * @property {object|null} conversation The open conversation.
 */

/**
 * The result of an `api` call. `status` is 0 when no answer came.
 *
 * @typedef {{ok: true, status: number, body: object}|{ok: false, status: number, problem: object|null}} ApiResult
 */

/**
 * What the skeleton gives a view. `t` translates an English text and fills
 * `{name}` placeholders from `params`; `time` marks `el` as a live time text
 * the skeleton refreshes; `ui.set` schedules a re-render; `local` holds the
 * browser's stored values; `talk` opens the conversation bar with `text` in the
 * input and sends nothing.
 *
 * @typedef {object} Ctx
 * @property {"zh"|"en"} lang
 * @property {(text: string, params?: Object<string, *>) => string} t
 * @property {{number: (n: number) => string, tokens: (n: number) => string, cost: (microUSD: number) => string, duration: (ms: number) => string, dateTime: (rfc3339: string) => string, date: (day: string) => string}} fmt
 * @property {() => number} now Estimated server time, ms since the epoch.
 * @property {(el: Element, iso: string, format: "ago"|"since"|"until") => Element} time
 * @property {{get: (key: string, fallback: *) => *, set: (key: string, value: *) => void}} ui
 * @property {{get: (key: string) => *, set: (key: string, value: *) => void}} local
 * @property {(params: Object<string, string|null>) => void} navigate
 * @property {(text: string) => void} talk
 * @property {{create: (body: object) => Promise<ApiResult>, earlier: (conv: string, before: number) => Promise<ApiResult>, say: (conv: string, body: object) => Promise<ApiResult>, discard: (conv: string, body: object) => Promise<ApiResult>}} api
 */

/** Module paths of the four views, under web/. */
export const VIEW_PATHS = Object.freeze({
  now: "views/now.js",
  work: "views/work.js",
  usage: "views/usage.js",
  chat: "views/chat.js",
});

/** The slots a view can occupy. */
export const SLOTS = Object.freeze(["main", "side"]);

/** The formats of {@link Ctx}.time. */
export const TIME_FORMATS = Object.freeze(["ago", "since", "until"]);

/**
 * DOM attributes: `key` on keyed siblings; `focusKey`, `openKey` and
 * `scrollKey` mark what the skeleton preserves across an update; `time` and
 * `timeFormat` are set by {@link Ctx}.time; `liveRun` marks the element whose
 * first child is a text node that receives the text of a `reply` event of
 * that run directly, so a `reply` does not call `panels` while it exists.
 */
export const ATTR = Object.freeze({
  key: "data-key",
  focusKey: "data-focus-key",
  openKey: "data-open-key",
  scrollKey: "data-scroll-key",
  time: "data-time",
  timeFormat: "data-time-format",
  liveRun: "data-live-run",
});

/** Component class names styled by the skeleton's CSS. */
export const CLASS = Object.freeze({
  panel: "panel",
  panelHead: "panel-head",
  panelBody: "panel-body",
  empty: "empty",
  row: "row",
  rowAttention: "row-attention",
  pill: "pill",
  pillWarn: "pill-warn",
  pillCritical: "pill-critical",
  tag: "tag",
  segmented: "segmented",
  more: "more",
  banner: "banner",
  bannerCritical: "banner-critical",
  bannerWarn: "banner-warn",
  progress: "progress",
  progressSegment: "progress-segment",
  stageQueued: "stage-queued",
  stageInProgress: "stage-in-progress",
  stageInReview: "stage-in-review",
  stageReady: "stage-ready",
  stageDone: "stage-done",
});

const NAME = /^[a-z][a-z0-9-]*$/;

function isObject(value) {
  return value !== null && typeof value === "object" && !Array.isArray(value);
}

function isStylePath(path) {
  return typeof path === "string" && path !== "" && !path.startsWith("/") &&
    !path.includes("\\") && !path.includes(":") &&
    path.split("/").every((part) => part !== "" && part !== "." && part !== "..");
}

/**
 * Checks a view descriptor and returns it. Members are checked in the order
 * name, slot, label, messages, styles, badge, panels; the first malformed one
 * throws an Error whose message starts with `view descriptor: "<member>"`.
 *
 * @param {*} d
 * @returns {ViewDescriptor}
 */
export function checkView(d) {
  const fail = (member, want) => {
    throw new Error(`view descriptor: "${member}" must be ${want}`);
  };
  if (!isObject(d)) {
    throw new Error("view descriptor: must be an object");
  }
  if (typeof d.name !== "string" || !NAME.test(d.name)) {
    fail("name", "a lower-case name");
  }
  if (!SLOTS.includes(d.slot)) {
    fail("slot", `one of ${SLOTS.join(", ")}`);
  }
  if (typeof d.label !== "string" || d.label === "") {
    fail("label", "a non-empty string");
  }
  if (!isObject(d.messages) || !isObject(d.messages.zh) ||
    !Object.values(d.messages.zh).every((text) => typeof text === "string")) {
    fail("messages", "{zh: {<English text>: <Chinese text>}}");
  }
  if (!Array.isArray(d.styles) || !d.styles.every(isStylePath)) {
    fail("styles", "an array of relative paths under web/");
  }
  if (typeof d.badge !== "function") {
    fail("badge", "a function");
  }
  if (typeof d.panels !== "function") {
    fail("panels", "a function");
  }
  return d;
}

function canonical(value) {
  if (value === null || value === undefined) {
    return null;
  }
  if (Array.isArray(value)) {
    return value.map(canonical);
  }
  if (typeof value === "object") {
    const sorted = {};
    for (const key of Object.keys(value).sort()) {
      sorted[key] = canonical(value[key]);
    }
    return sorted;
  }
  if (typeof value === "number") {
    return Number.isFinite(value) ? value : String(value);
  }
  if (typeof value === "string" || typeof value === "boolean") {
    return value;
  }
  return String(value);
}

/**
 * Returns stable JSON of `value`: object keys sorted at every level,
 * `undefined` as null, non-finite numbers and other non-JSON values as their
 * string form. Equal inputs give equal signatures.
 *
 * @param {*} value
 * @returns {string}
 */
export function signature(value) {
  return JSON.stringify(canonical(value));
}
