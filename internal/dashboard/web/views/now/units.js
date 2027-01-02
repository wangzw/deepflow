// The started-units and waiting-units panels of the current view, on the
// partition of model.js.
//
// Exports: messages, panels.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import {
  expander, isOpen, issueRef, nowPanel, paged, panelRoot, pill, projectTag, serverHTML, shown, talkButton, timeMark,
} from "./common.js";
import { itemText, partitionUnits, projectName, projectTagsShown, waitText } from "./model.js";
import { messages as detailMessages, unitDetail } from "./unit-detail.js";
import { HOLD_KINDS, UNIT_STATUSES, term, text } from "./vocab.js";

const STARTED = Object.freeze({ list: "started", first: 15, step: 25 });
const WAITING = Object.freeze({ list: "waiting", first: 8, step: 20 });

/** Chinese text of every English text of units.js and unit-detail.js. */
export const messages = Object.freeze({
  ...detailMessages,
  "Started units": "已开工的单元",
  "Waiting units": "在等的单元",
  "No started units": "没有已开工的单元",
  "No waiting units": "没有在等的单元",
  "Session running": "会话在运行",
  "Rework": "返工",
  "Behind {unit}": "排在 {unit} 后面",
  "{wait}, and {unit} in turn: {end}": "{wait}，{unit} {end}",
});

function rowKey(u) {
  return `unit.${u.project}.${u.id}`;
}

function reworkPill(ctx, u) {
  return u.attention.includes("rework") ? pill(ctx.t("Rework"), { tone: "warn" }) : null;
}

function holdMarks(ctx, u) {
  const marks = u.holds.map((h) => [
    h.kind === "iteration-limit"
      ? pill(term(ctx, HOLD_KINDS, h.kind), { tone: "warn" })
      : el("span", { class: CLASS.tag }, term(ctx, HOLD_KINDS, h.kind)),
    " ", serverHTML(h.reason_html, `${rowKey(u)}.wait.${h.kind}.${h.since}`), " ", timeMark(ctx, h.since, "since"), " ",
  ]);
  if (u.attention.includes("iteration-limit") && !u.holds.some((h) => h.kind === "iteration-limit")) {
    marks.push(pill(term(ctx, HOLD_KINDS, "iteration-limit"), { tone: "warn" }));
  }
  return marks;
}

function isAttention(u, waiting) {
  if (waiting) {
    return u.attention.includes("iteration-limit") || u.holds.some((h) => h.kind === "iteration-limit");
  }
  return u.attention.includes("rework") || u.attention.includes("boarding-problem");
}

function waitLine(ctx, w) {
  const fact = w.facts.length === 0 ? null : waitText(ctx, w.facts[0]);
  if (fact !== null && w.end !== null && w.via.length > 0) {
    return ctx.t("{wait}, and {unit} in turn: {end}", {
      wait: fact,
      unit: itemText(w.via[w.via.length - 1]),
      end: waitText(ctx, w.end),
    });
  }
  return fact;
}

function waitingDetail(ctx, u) {
  const parts = [];
  if (u.waiting !== null && u.waiting.facts.length > 0) {
    const w = u.waiting;
    parts.push(el("span", { class: "now-wait-text" }, waitLine(ctx, w)));
    if (w.behind !== null) {
      parts.push(el("span", { class: "now-wait-behind" }, ctx.t("Behind {unit}", { unit: itemText(w.behind) })));
    }
    if (w.since !== null) {
      parts.push(el("span", { class: "now-wait-since" }, timeMark(ctx, w.since, "since")));
    }
  }
  const holds = holdMarks(ctx, u);
  if (holds.length > 0) {
    parts.push(el("div", { class: "now-wait-holds" }, holds));
  }
  return parts.length === 0 ? null : el("div", { class: "now-wait" }, parts);
}

function unitRow(ctx, state, u, waiting) {
  const key = rowKey(u);
  const open = isOpen(ctx, key);
  const attention = isAttention(u, waiting);
  const warnStatus = u.status === "boarding-problem" || u.attention.includes("boarding-problem");
  return el("div", { class: [CLASS.row, "now-unit", attention ? CLASS.rowAttention : null], [ATTR.key]: key },
    el("div", { class: "now-unit-head" },
      expander(ctx, key, el("span", { class: "now-unit-title", title: u.title }, u.title)),
      issueRef(u, key),
      pill(term(ctx, UNIT_STATUSES, u.status), { tone: warnStatus ? "warn" : null, stage: u.stage }),
      waiting ? null : reworkPill(ctx, u),
      u.running ? el("span", { class: "now-running" }, ctx.t("Session running")) : null,
      waiting ? null : el("span", { class: "now-status-since" }, timeMark(ctx, u.status_since, "since")),
      projectTag(state, u.project),
      talkButton(ctx, "unit", u)),
    waiting ? waitingDetail(ctx, u) : null,
    open ? el("div", { class: "now-unit-detail" }, unitDetail(ctx, u)) : null);
}

function unitPanel(ctx, state, units, { list, first, step }, title, empty) {
  const { entries, more } = paged(ctx, list, units, first, step);
  const waiting = list === "waiting";
  const tags = projectTagsShown(state);
  const parts = {
    lang: ctx.lang,
    total: units.length,
    shown: shown(ctx, list, first),
    units: entries,
    open: entries.map((u) => isOpen(ctx, rowKey(u))),
    projects: tags ? entries.map((u) => projectName(state, u.project)) : null,
  };
  return nowPanel(list, parts, () => panelRoot(ctx, list, { title: ctx.t(title), count: units.length },
    units.length === 0 ? el("p", { class: CLASS.empty }, ctx.t(empty)) : null,
    units.length === 0 ? null : el("div", { class: "now-rows" }, entries.map((u) => unitRow(ctx, state, u, waiting))),
    more));
}

/**
 * The panels `now-started` and `now-waiting`. Every unit that has not ended
 * is in exactly one (see partitionUnits in model.js); expanding a row only
 * sets its state in ctx.ui.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const { started, waiting } = partitionUnits(state);
  return [
    unitPanel(ctx, state, started, STARTED, text("Started units"), text("No started units")),
    unitPanel(ctx, state, waiting, WAITING, text("Waiting units"), text("No waiting units")),
  ];
}
