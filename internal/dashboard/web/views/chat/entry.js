// One renderer per kind of conversation entry.

import { ATTR } from "../../lib/contract.js";
import { el, insertServerHTML } from "../../lib/dom.js";
import { controlOutcome, deliveryText, sessionLabel, tellOutcome } from "./labels.js";

export const zh = {
  "Sent from the conversation “{name}”": "由对话“{name}”发来",
  "To": "发给",
  "Target: {target}": "目标：{target}",
};

function timeMark(entry, ctx) {
  const node = el("time", { class: "chat-time", datetime: entry.time, title: ctx.fmt.dateTime(entry.time) });
  return ctx.time(node, entry.time, "ago");
}

function serverHTML(entry) {
  const node = insertServerHTML(el("div", { class: "chat-html" }), entry.html);
  node.querySelectorAll("a").forEach((link, i) => link.setAttribute(ATTR.focusKey, `chat-link:${entry.no}:${i}`));
  return node;
}

const linkKey = (entry) => `chat-link:${entry.no}`;

function user(entry, ctx, names) {
  const from = entry.user.from_conversation;
  return [
    el("div", { class: "chat-words" }, entry.text),
    el("p", { class: "chat-meta" }, timeMark(entry, ctx),
      el("span", { class: "chat-delivery" }, deliveryText(entry.user.delivery, ctx))),
    from === "" ? null : el("p", { class: "chat-relayed" },
      ctx.t("Sent from the conversation “{name}”", { name: names[from] ?? from })),
  ];
}

function reply(entry, ctx) {
  return [serverHTML(entry), el("p", { class: "chat-meta" }, timeMark(entry, ctx))];
}

function control(entry, ctx) {
  const c = entry.control;
  return el("p", { class: "chat-line" }, timeMark(entry, ctx),
    el("span", { class: "chat-words" }, entry.text),
    c.target === "" ? null : el("span", { class: "chat-target" }, ctx.t("Target: {target}", { target: c.target })),
    controlOutcome(c, ctx));
}

function tell(entry, ctx) {
  const t = entry.tell;
  return el("p", { class: "chat-line" }, timeMark(entry, ctx),
    el("span", { class: "chat-to" }, ctx.t("To"), " ", sessionLabel(t.session_label, t.session, ctx, linkKey(entry))),
    el("span", { class: ["chat-words", "chat-clamp"], title: entry.text }, entry.text),
    tellOutcome(t, ctx));
}

function answer(entry, ctx) {
  const a = entry.answer;
  return [
    el("p", { class: "chat-answer-head" }, sessionLabel(a.session_label, a.session, ctx, linkKey(entry)), timeMark(entry, ctx)),
    a.question === "" ? null : el("blockquote", { class: "chat-question" }, a.question),
    serverHTML(entry),
  ];
}

const RENDERERS = { user, reply, control, tell, answer };

/**
 * The element of one entry, keyed by its number. Words and questions are
 * text; reply and answer HTML goes through insertServerHTML.
 *
 * @param {object} entry ConversationEntry JSON.
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {Object<string, string>} names Names of the conversations user words were relayed from, by id.
 * @returns {HTMLElement}
 */
export function renderEntry(entry, ctx, names) {
  const known = Object.hasOwn(RENDERERS, entry.kind);
  return el("li", { class: ["chat-entry", known && `chat-${entry.kind}`], [ATTR.key]: String(entry.no) },
    known ? RENDERERS[entry.kind](entry, ctx, names) : el("p", { class: "chat-meta" }, timeMark(entry, ctx)));
}
