// The "等你决定" panel of the current view: the pending items waiting for the
// user.
//
// Exports: messages, panels.

import { ATTR, CLASS } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { objectText } from "./model.js";
import {
  expander, isOpen, itemLabel, joined, nowPanel, objectLabel, paged, panelRoot, serverHTML, sessionLabel, shown,
  talkButton, timeMark,
} from "./common.js";

const FULL = 3;
const LINES = Object.freeze({ list: "pending", first: 10, step: 10 });

/** Chinese text of every English text of pending.js. */
export const messages = Object.freeze({
  "Waiting for you": "等你决定",
  "Background": "背景",
  "Options": "选项",
  "Recommendation": "建议",
  "Raised by": "提出者",
  "The engine": "引擎",
  "Concerns": "涉及",
  "Waiting": "已等",
  "Holds up": "挡住",
});

function field(label, ...value) {
  return el("div", { class: "now-field" }, el("h4", null, label), ...value);
}

function body(ctx, item) {
  const scope = `pending.${item.id}`;
  // The options of a pending item never change, so their position identifies
  // them in their focus keys.
  return [
    serverHTML(item.question_html, `${scope}.question`, "now-html now-question"),
    item.background_html === "" ? null : field(ctx.t("Background"), serverHTML(item.background_html, `${scope}.background`)),
    item.options.length === 0 ? null : field(ctx.t("Options"),
      el("ol", { class: "now-options" }, item.options.map((o, i) => el("li", null, serverHTML(o.html, `${scope}.option.${i}`))))),
    item.recommendation_html === "" ? null :
      field(ctx.t("Recommendation"), serverHTML(item.recommendation_html, `${scope}.recommendation`)),
    el("p", { class: "now-meta" },
      ctx.t("Raised by"), " ", item.raised_by.session === null ? ctx.t("The engine") : sessionLabel(ctx, item.raised_by.session, `${scope}.raised`), " ",
      ctx.t("Concerns"), " ", objectLabel(ctx, item.target, `${scope}.target`), " ",
      ctx.t("Waiting"), " ", timeMark(ctx, item.raised_at, "since"),
      item.blocks.length === 0 ? null : [" ", ctx.t("Holds up"), " ", joined(ctx, item.blocks.map((b) => itemLabel(b, `${scope}.blocks`)))]),
  ];
}

function fullItem(ctx, item) {
  return el("article", { class: [CLASS.row, "now-pending-item"], [ATTR.key]: `pending.${item.id}` },
    body(ctx, item), talkButton(ctx, "pending", item));
}

function lineItem(ctx, item) {
  const key = `pending.${item.id}`;
  return el("div", { class: [CLASS.row, "now-pending-line"], [ATTR.key]: key },
    el("div", { class: "now-pending-head" },
      expander(ctx, key, el("span", { class: "now-object" }, objectText(ctx, item.target))),
      timeMark(ctx, item.raised_at, "since"),
      talkButton(ctx, "pending", item)),
    isOpen(ctx, key) ? el("div", { class: "now-pending-detail" }, body(ctx, item)) : null);
}

/**
 * The panel `now-pending`, absent when no item waits: the first three items
 * in full, the others one line each that expands to the full text, ten more
 * lines per press. Items keep the block's order.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("../../lib/contract.js").Panel[]}
 */
export function panels(state, ctx) {
  const { items } = state.blocks.pending;
  if (items.length === 0) {
    return [];
  }
  const full = items.slice(0, FULL);
  const { entries, more } = paged(ctx, LINES.list, items.slice(FULL), LINES.first, LINES.step);
  const parts = {
    lang: ctx.lang,
    full,
    lines: entries,
    total: items.length,
    shown: shown(ctx, LINES.list, LINES.first),
    opened: entries.map((i) => isOpen(ctx, `pending.${i.id}`)),
  };
  return [nowPanel("pending", parts, () => panelRoot(ctx, "pending",
    { title: ctx.t("Waiting for you"), count: items.length, className: "now-panel-critical" },
    full.map((i) => fullItem(ctx, i)),
    entries.map((i) => lineItem(ctx, i)),
    more))];
}
