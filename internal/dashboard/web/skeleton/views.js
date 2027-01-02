// The four view modules: loading them and asking them for panels and badges.
// Conventions views rely on, besides the contract and those in ctx.js:
//
// - A module that cannot be imported shows a placeholder panel and a
//   console.warn; a descriptor checkView refuses, or whose slot is not the
//   one of its path (views/chat.js is "side", the others "main"), shows a
//   placeholder with the error and a console.error. Views land in any order.
// - The main slot shows the view params.view names; it is the container
//   named main. The side slot shows while ui chat.open is true or
//   params.conversation is set, and a set params.conversation also sets
//   chat.open to true; it is a flex column filling the bar's height with
//   min-height 0.
// - The side view's panels is called only while the side slot shows. Every
//   loaded view's badge is called on every update, after that update's
//   panels, whether or not its slot shows.
// - Views are asked for nothing before the first snapshot.
// - params.layout is the address's value, a string or null.
// - A language switch forgets every panel's signature.
// - On a snapshot whose conversation is gone the skeleton removes
//   conversation from the address and sets chat.open to true.

import { VIEW_PATHS, checkView, signature } from "../lib/contract.js";
import { el } from "../lib/dom.js";
import { VIEWS } from "./params.js";

const LABELS = { now: "Now", work: "Work", usage: "Usage" };
const TONES = [null, "warn", "critical"];

/**
 * One of the four views: its name in VIEW_PATHS, its slot, and either its
 * descriptor or why there is none.
 *
 * @typedef {object} LoadedView
 * @property {string} name
 * @property {"main"|"side"} slot
 * @property {import("../lib/contract.js").ViewDescriptor|null} view
 * @property {string|null} problem The skeleton's text shown instead of the view.
 * @property {string} detail The error of a refused descriptor, or "".
 */

function message(err) {
  return err instanceof Error ? err.message : String(err);
}

async function load(name) {
  const slot = name === "chat" ? "side" : "main";
  let module;
  try {
    module = await import("../" + VIEW_PATHS[name]);
  } catch (err) {
    console.warn(`views: ${VIEW_PATHS[name]} did not load: ${message(err)}`);
    return { name, slot, view: null, problem: "This view is not available yet", detail: "" };
  }
  try {
    const view = checkView(module.default);
    if (view.slot !== slot) {
      throw new Error(`view descriptor: "slot" must be ${slot}`);
    }
    for (const path of view.styles) {
      document.head.append(el("link", { rel: "stylesheet", href: new URL("../" + path, import.meta.url).href }));
    }
    return { name, slot, view, problem: null, detail: "" };
  } catch (err) {
    console.error(`views: ${VIEW_PATHS[name]}: ${message(err)}`);
    return { name, slot, view: null, problem: "This view could not be loaded", detail: message(err) };
  }
}

/**
 * Imports the four view modules in parallel and links the styles of each
 * accepted one.
 *
 * @returns {Promise<LoadedView[]>} In the order of VIEW_PATHS; never rejects.
 */
export function loadViews() {
  return Promise.all(Object.keys(VIEW_PATHS).map(load));
}

function checkBadge(name, badge) {
  const ok = badge === null || (typeof badge === "object" && TONES.includes(badge.tone) &&
    (badge.count === null || Number.isFinite(badge.count)) && typeof badge.dot === "boolean");
  if (!ok) {
    throw new Error(`views: the badge of ${name} must be null or {count, tone, dot}`);
  }
  return badge;
}

function panelsOf(entry, state, ctxOf, own) {
  if (entry.view === null) {
    return [{
      key: `${entry.name}:placeholder`,
      signature: signature([entry.problem, entry.detail, own(entry.problem)]),
      build: () => el("section", { class: "panel" },
        el("p", { class: ["panel-body", "empty"] }, own(entry.problem), entry.detail === "" ? null : ` (${entry.detail})`)),
    }];
  }
  const panels = entry.view.panels(state, ctxOf(entry.name));
  if (!Array.isArray(panels)) {
    throw new TypeError(`views: panels of ${entry.name} must return an array`);
  }
  // Keys are prefixed with the view's name so that panels of two main views
  // never match across a change of view.
  return panels.map((panel) => (typeof panel?.key === "string" && panel.key !== ""
    ? { key: `${entry.name}:${panel.key}`, signature: panel.signature, build: panel.build }
    : panel));
}

/**
 * Asks the views for one update: the panels of the main slot and, when it
 * shows, of the side slot, then every loaded view's badge. Before the first
 * snapshot there are no blocks: the slots stay empty and no view is asked.
 *
 * @param {LoadedView[]} loaded
 * @param {import("../lib/contract.js").State} state
 * @param {object} page
 * @param {(name: string) => import("../lib/contract.js").Ctx} page.ctxOf
 * @param {(text: string) => string} page.own The skeleton's texts.
 * @param {boolean} page.showSide
 * @returns {{main: object[], side: object[]|null, tabs: Array<{name: string, label: string, badge: object|null}>, dot: boolean}}
 *   `tabs` are the main views in tab order; `dot` is the side view's badge dot.
 * @throws {*} What a view throws, or an Error for a malformed badge.
 */
export function viewParts(loaded, state, { ctxOf, own, showSide }) {
  const byName = new Map(loaded.map((entry) => [entry.name, entry]));
  const started = state.today !== "";
  const main = started ? panelsOf(byName.get(state.params.view), state, ctxOf, own) : [];
  const side = !showSide ? null : started ? panelsOf(byName.get("chat"), state, ctxOf, own) : [];
  const badges = new Map();
  for (const entry of loaded) {
    if (started && entry.view !== null) {
      badges.set(entry.name, checkBadge(entry.name, entry.view.badge(state, ctxOf(entry.name))));
    }
  }
  const tabs = VIEWS.map((name) => {
    const entry = byName.get(name);
    const label = entry.view === null ? own(LABELS[name]) : ctxOf(name).t(entry.view.label);
    return { name, label, badge: badges.get(name) ?? null };
  });
  return { main, side, tabs, dot: badges.get("chat")?.dot === true };
}
