// The body panel of an open conversation: its entries in order and a tail
// after them in one scroller, or the notice for a conversation that is gone
// or not held yet.

import { ATTR, signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { renderEntry } from "./entry.js";
import { conversationName } from "./labels.js";

export const zh = {
  "Conversations": "对话列表",
  "Conversation entries": "对话内容",
  "The assistant starts when the first words are sent.": "助理会话在用户说第一句话时才启动。",
  "This conversation does not exist.": "这段对话不存在。",
  "Opening the conversation": "正在打开对话",
};

/**
 * What follows the last entry inside the scroller: `signature` covers
 * everything `build` reads, and `build` returns new nodes every call.
 *
 * @typedef {object} Tail
 * @property {*} signature
 * @property {() => Node[]} build
 */

/** @type {(state: object, ctx: object) => Tail} */
const NO_TAIL = () => ({ signature: null, build: () => [] });

function body(parts, content) {
  return {
    key: "chat-body",
    signature: signature(parts),
    build: () => el("section", { class: ["chat-panel", "chat-body"] }, content()),
  };
}

function relayedNames(entries, state) {
  const names = {};
  for (const entry of entries) {
    const from = entry.kind === "user" ? entry.user.from_conversation : "";
    if (from !== "") {
      names[from] = conversationName(from, state);
    }
  }
  return names;
}

function timeline(open, ctx, names, tail) {
  const entries = [...open.entries].sort((a, b) => a.no - b.no);
  return el("div", {
    class: "chat-scroll",
    tabindex: "0",
    role: "region",
    "aria-label": ctx.t("Conversation entries"),
    [ATTR.scrollKey]: `chat-timeline:${open.id}`,
  }, el("div", { class: "chat-flow" },
    entries.length === 0 ? el("p", { class: "empty" }, ctx.t("The assistant starts when the first words are sent.")) : null,
    el("ol", { class: "chat-entries" }, entries.map((entry) => renderEntry(entry, ctx, names))),
    tail.build()));
}

/**
 * The panel `chat-body` while the address names a conversation. Its
 * signature holds the language, the entries and the tail's signature, never
 * `state.now`: time marks are refreshed by the skeleton.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {(state: object, ctx: object) => Tail} [tailOf]
 * @returns {import("../../lib/contract.js").Panel}
 */
export function timelinePanel(state, ctx, tailOf = NO_TAIL) {
  const id = state.params.conversation;
  const open = state.conversation?.id === id ? state.conversation : null;
  if (open === null) {
    return body(["opening", ctx.lang, id], () => el("p", { class: "empty" }, ctx.t("Opening the conversation")));
  }
  if (open.gone) {
    return body(["gone", ctx.lang, id], () => el("div", { class: "chat-notice" },
      el("p", null, ctx.t("This conversation does not exist.")),
      el("button", { type: "button", class: "more", on: { click: () => ctx.navigate({ conversation: null }) } },
        ctx.t("Conversations"))));
  }
  const names = relayedNames(open.entries, state);
  const tail = tailOf(state, ctx);
  return body(["entries", ctx.lang, id, open.entries, names, tail.signature], () => timeline(open, ctx, names, tail));
}
