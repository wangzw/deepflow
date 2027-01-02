// The panel at the top of the bar: the title of the list with its New
// button, or the open conversation's title, scope and state with a way back.

import { ATTR, signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { scopeName } from "./labels.js";
import { openForm } from "./list.js";

export const zh = {
  "New conversation": "新建对话",
  "Running": "运行中",
};

const RUNNING = new Set(["replying", "retrying"]);

/** @type {import("./timeline.js").Tail} */
const NO_MENU = { signature: null, build: () => [] };

function listHead(state, ctx, creating) {
  return el("div", { class: ["panel-head", "chat-head"] },
    el("h2", { class: "chat-head-title" }, ctx.t("Conversations")),
    el("button", {
      type: "button",
      class: ["more", "chat-new-open"],
      [ATTR.focusKey]: "chat-new-open",
      "aria-expanded": creating ? "true" : "false",
      on: { click: () => openForm(state, ctx) },
    }, ctx.t("New conversation")));
}

function openHead(state, ctx, row, menu) {
  const id = state.params.conversation;
  const title = row === undefined ? id : row.title === "" ? ctx.t("New conversation") : row.title;
  return el("div", { class: ["panel-head", "chat-head"] },
    el("button", {
      type: "button",
      class: ["more", "chat-back"],
      [ATTR.focusKey]: "chat-back",
      on: { click: () => ctx.navigate({ conversation: null }) },
    }, ctx.t("Conversations")),
    el("h2", { class: "chat-head-title" }, title),
    row === undefined ? null : el("span", { class: ["tag", "chat-head-scope"] }, scopeName(row.project, state, ctx)),
    row !== undefined && RUNNING.has(row.state) ? el("span", { class: ["pill", "chat-head-state"] }, ctx.t("Running")) : null,
    menu.build());
}

/**
 * The panel `chat-head`. `menu` is what follows the state in an open
 * conversation's header. Its signature holds what the header shows, so that
 * activity in the conversation does not rebuild the header and the open
 * confirmation in it.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {import("./timeline.js").Tail} [menu]
 * @returns {import("../../lib/contract.js").Panel}
 */
export function headPanel(state, ctx, menu = NO_MENU) {
  const id = state.params.conversation;
  const row = (state.blocks.conversations?.conversations ?? []).find((r) => r.id === id);
  const creating = ctx.ui.get("chat.new", null) !== null;
  const shown = row === undefined ? null : [row.title, scopeName(row.project, state, ctx), RUNNING.has(row.state)];
  return {
    key: "chat-head",
    signature: signature([ctx.lang, id, shown, creating, id === null ? state.params.project : null, menu.signature]),
    build: () => (id === null ? listHead(state, ctx, creating) : openHead(state, ctx, row, menu)),
  };
}
