// The ctx each view gets (Ctx of web/lib/contract.js), built from the parts
// the page holds. Conventions views rely on, besides the contract:
//
// - One ui store is shared by the skeleton and every view. Keys carry the
//   view's prefix (now., work., usage., chat.); the skeleton writes only
//   chat.open and chat.seed. Values are JSON values, compared through
//   signature. ui.set schedules one re-render for all calls of a task.
// - local.get returns undefined for a key never set. Keys carry the view's
//   prefix; the skeleton adds the storage prefix "deepflow.". Values are JSON.
//   Where the browser's storage is unavailable the values are kept in memory.
// - talk(text) sets chat.open to true and chat.seed to {text, seq}, seq one
//   larger each call. The chat view puts text into its input when seq differs
//   from the last one it applied.
// - t looks a text up in the view's messages.zh first, then in the
//   skeleton's table; a text with no Chinese entry is reported once.
// - api.* are plain requests; their results go back to the calling view only.

import { timeText } from "./timetext.js";

/**
 * A store of JSON values kept in the browser under `prefix`, falling back to
 * memory when the browser's storage throws.
 *
 * @param {string} [prefix]
 * @returns {{get: (key: string) => *, set: (key: string, value: *) => void}}
 */
export function createLocal(prefix = "deepflow.") {
  const memory = new Map();
  const storage = () => {
    try {
      return globalThis.localStorage ?? null;
    } catch {
      return null;
    }
  };
  return Object.freeze({
    get(key) {
      if (memory.has(key)) {
        return memory.get(key);
      }
      try {
        const text = storage()?.getItem(prefix + key);
        return text === null || text === undefined ? undefined : JSON.parse(text);
      } catch {
        return undefined;
      }
    },
    set(key, value) {
      try {
        storage().setItem(prefix + key, JSON.stringify(value));
        memory.delete(key);
      } catch {
        memory.set(key, value);
      }
    },
  });
}

/**
 * Builds the parts every view's ctx shares and the function that makes one
 * view's ctx.
 *
 * @param {object} parts
 * @param {"zh"|"en"} parts.lang
 * @param {{forView: (viewZh: object) => Function}} parts.translator
 * @param {import("../lib/contract.js").Ctx["fmt"]} parts.fmt
 * @param {() => number} parts.now Estimated server time.
 * @param {{get: Function, set: Function}} parts.local
 * @param {(params: object) => void} parts.navigate
 * @param {import("../lib/contract.js").Ctx["api"]} parts.api
 * @param {() => void} parts.render Called from a microtask after ui.set.
 * @param {object} [parts.shared] The `shared` of an earlier result, whose ui
 *   values and talk sequence the new contexts keep (a language switch).
 * @returns {{ui: {get: Function, set: Function}, shared: object, forView: (view: {messages: {zh: object}}) => import("../lib/contract.js").Ctx}}
 */
export function createContexts({ lang, translator, fmt, now, local, navigate, api, render, shared = createShared(render) }) {
  const { ui, talk } = shared;
  const time = (node, iso, format) => timeText(node, iso, format, { now, lang, fmt });
  return Object.freeze({
    ui,
    shared,
    forView: (view) => Object.freeze({
      lang,
      t: translator.forView(view.messages.zh),
      fmt,
      now,
      time,
      ui,
      local,
      navigate,
      talk,
      api,
    }),
  });
}

function createShared(render) {
  const values = new Map();
  let queued = false;
  let seq = 0;
  const ui = Object.freeze({
    get: (key, fallback) => (values.has(key) ? values.get(key) : fallback),
    set(key, value) {
      values.set(key, value);
      if (!queued) {
        queued = true;
        queueMicrotask(() => {
          queued = false;
          render();
        });
      }
    },
  });
  const talk = (text) => {
    seq += 1;
    ui.set("chat.open", true);
    ui.set("chat.seed", { text, seq });
  };
  return Object.freeze({ ui, talk });
}
