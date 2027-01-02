// Texts of sessions, items, conversations and outcomes in the bar.

import { ATTR } from "../../lib/contract.js";
import { el, svg } from "../../lib/dom.js";

export const zh = {
  "architect": "architect",
  "engineer": "engineer",
  "reviewer": "评审",
  "triager": "受理会话",
  "dispatcher": "调度会话",
  "assistant": "助理会话",
  "other session": "其他会话",
  "unknown session": "未知会话",
  "Unknown": "未知",
  "Global": "全局",
  "task": "任务",
  "unit": "单元",
  "Received": "已收到",
  "Delivered": "已送达",
  "Handled at the next reply": "下一次回复时处理",
  "Waiting for the result": "等待结果",
  "Took effect": "已生效",
  "Did not take effect": "没有生效",
  "Did not take effect: {reason}": "没有生效：{reason}",
  "Handed to the engine to resume": "已交给引擎去恢复",
  "The session has ended": "对方已经结束",
  "The session has ended: {reason}": "对方已经结束：{reason}",
};

const KINDS = {
  architect: (t) => t("architect"),
  engineer: (t) => t("engineer"),
  reviewer: (t) => t("reviewer"),
  triager: (t) => t("triager"),
  dispatcher: (t) => t("dispatcher"),
  assistant: (t) => t("assistant"),
  other: (t) => t("other session"),
};

const WARN_ICON = "M8 1 15.5 14.5H.5ZM7.25 5.5v4.5h1.5V5.5ZM7.25 11.25v1.5h1.5v-1.5Z";

const LINK_PROTOCOLS = new Set(["http:", "https:"]);

function linkTarget(url) {
  try {
    const parsed = new URL(url);
    return LINK_PROTOCOLS.has(parsed.protocol) ? parsed.href : null;
  } catch {
    return null;
  }
}

function issue(item, key) {
  const text = item.issue === null || item.issue.text === "" ? item.id : item.issue.text;
  const href = item.issue === null ? null : linkTarget(item.issue.url);
  return href === null ? text : el("a", { href, rel: "noopener noreferrer", [ATTR.focusKey]: key }, text);
}

/**
 * The label of a task or unit: its kind, its issue (a link only for an http
 * or https URL) or else its id, and its title.
 *
 * @param {object} item ItemLabel JSON.
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {string} key The focus key of the link, when there is one.
 * @returns {Array<Node|string|null>}
 */
export function itemLabel(item, ctx, key) {
  return [item.kind === "unit" ? ctx.t("unit") : ctx.t("task"), " ", issue(item, key), item.title === "" ? null : " " + item.title];
}

/**
 * The label of a session: its kind and the task or unit it works for; the
 * session id when the label is null.
 *
 * @param {object|null} label SessionLabel JSON.
 * @param {string} session
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {string} key The focus key of the link of the task or unit, when there is one.
 * @returns {HTMLElement}
 */
export function sessionLabel(label, session, ctx, key) {
  if (label === null) {
    return el("span", { class: "chat-session" }, session === "" ? ctx.t("unknown session") : session);
  }
  const kind = (Object.hasOwn(KINDS, label.kind) ? KINDS[label.kind] : KINDS.other)(ctx.t);
  return el("span", { class: "chat-session" }, kind, label.item === null ? null : [" · ", itemLabel(label.item, ctx, key)]);
}

/**
 * The name of a conversation: its title from the conversations block, else
 * its id.
 *
 * @param {string} id
 * @param {import("../../lib/contract.js").State} state
 * @returns {string}
 */
export function conversationName(id, state) {
  const row = (state.blocks.conversations?.conversations ?? []).find((c) => c.id === id);
  return row === undefined || row.title === "" ? id : row.title;
}

/**
 * How far the words of a user entry got.
 *
 * @param {string} delivery
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {string}
 */
export function deliveryText(delivery, ctx) {
  switch (delivery) {
    case "received":
      return ctx.t("Received");
    case "delivered":
      return ctx.t("Delivered");
    case "next-reply":
      return ctx.t("Handled at the next reply");
    default:
      return ctx.t("Unknown");
  }
}

/**
 * Relabels the control that has the focus with `to` when its key is `from`,
 * for a control that is about to go away while the page changes to one where
 * the control with `to` will be: the page restores the focus by key.
 *
 * @param {string} from
 * @param {string} to
 */
export function handFocus(from, to) {
  const active = document.activeElement;
  if (active?.getAttribute(ATTR.focusKey) === from) {
    active.setAttribute(ATTR.focusKey, to);
  }
}

/**
 * Puts the focus on the control with `key` as its `data-focus-key`, for a
 * control that is about to go away: the page restores the focus on the
 * control with that key when it rebuilds the panels.
 *
 * @param {string} key
 */
export function moveFocus(key) {
  document.querySelector(`[${ATTR.focusKey}="${CSS.escape(key)}"]`)?.focus({ preventScroll: true });
}

export function warnIcon() {
  return svg("svg", { viewBox: "0 0 16 16", width: 12, height: 12, "aria-hidden": "true" },
    svg("path", { d: WARN_ICON, fill: "currentColor", "fill-rule": "evenodd" }));
}

/**
 * The outcome of a control entry; one that did not take effect is a warning
 * with an icon and its reason.
 *
 * @param {object} control Control JSON.
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {HTMLElement}
 */
export function controlOutcome(control, ctx) {
  switch (control.outcome) {
    case "applied":
      return el("span", { class: "chat-outcome" }, ctx.t("Took effect"));
    case "not-applied":
      return el("span", { class: ["chat-outcome", "chat-warn"] }, warnIcon(), control.reason === ""
        ? ctx.t("Did not take effect")
        : ctx.t("Did not take effect: {reason}", { reason: control.reason }));
    default:
      return el("span", { class: "chat-outcome" }, ctx.t("Waiting for the result"));
  }
}

/**
 * The outcome of a tell entry.
 *
 * @param {object} tell ConversationTell JSON.
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {HTMLElement}
 */
export function tellOutcome(tell, ctx) {
  let text = ctx.t("Unknown");
  if (tell.outcome === "delivered") {
    text = ctx.t("Delivered");
  } else if (tell.outcome === "handed-to-engine") {
    text = ctx.t("Handed to the engine to resume");
  } else if (tell.outcome === "ended") {
    text = tell.reason === "" ? ctx.t("The session has ended") : ctx.t("The session has ended: {reason}", { reason: tell.reason });
  }
  return el("span", { class: "chat-outcome" }, text);
}

/**
 * The scope of a conversation: Global for an empty project, else the name
 * from the projects block, else the project id.
 *
 * @param {string} project
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {string}
 */
export function scopeName(project, state, ctx) {
  if (project === "") {
    return ctx.t("Global");
  }
  return (state.blocks.projects?.projects ?? []).find((p) => p.id === project)?.name ?? project;
}
