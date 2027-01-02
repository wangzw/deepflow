// The body panel of an open conversation: its entries in order and a tail
// after them in one scroller, or the notice for a conversation that is gone
// or not held yet.

import { ATTR, signature } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";
import { renderEntry } from "./entry.js";
import { conversationName, moveFocus } from "./labels.js";
import { activeAt, markSeen } from "./seen.js";

export const zh = {
  "Conversations": "对话列表",
  "Conversation entries": "对话内容",
  "The assistant starts when the first words are sent.": "助理会话在用户说第一句话时才启动。",
  "This conversation does not exist.": "这段对话不存在。",
  "Opening the conversation": "正在打开对话",
  "Earlier": "更早的",
  "The earlier entries could not be loaded. Try again.": "没能加载更早的内容，请重试。",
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

const keptKey = (id) => `chat.earlier:${id}`;
const stateKey = (id) => `chat.earlier-state:${id}`;
const scrollKey = (id) => `chat-timeline:${id}`;
const EARLIER_KEY = "chat-earlier";

/**
 * The entries held with those fetched earlier, by number, and whether more
 * exist below them. The fetched ones are dropped when they no longer join the
 * lowest entry of the state (a gap after a reconnect); then the state's own
 * flag decides.
 */
export function merged(open, ctx) {
  const entries = [...open.entries].sort((a, b) => a.no - b.no);
  const kept = ctx.ui.get(keptKey(open.id), null);
  if (kept === null || entries.length === 0 || kept.entries.length === 0) {
    return { entries, earlier: open.earlier };
  }
  const lowest = entries[0].no;
  if (Math.max(...kept.entries.map((e) => e.no)) < lowest - 1) {
    return { entries, earlier: open.earlier };
  }
  const older = kept.entries.filter((e) => e.no < lowest).sort((a, b) => a.no - b.no);
  return { entries: older.concat(entries), earlier: older.length > 0 ? kept.earlier : open.earlier };
}

async function fetchEarlier(open, ctx, held) {
  const id = open.id;
  if (ctx.ui.get(stateKey(id), null) === "loading") {
    return;
  }
  ctx.ui.set(stateKey(id), "loading");
  const result = await ctx.api.earlier(id, held.entries[0].no);
  if (!result.ok || !Array.isArray(result.body?.entries)) {
    ctx.ui.set(stateKey(id), "failed");
    return;
  }
  const lowest = Math.min(...open.entries.map((e) => e.no));
  const older = held.entries.filter((e) => e.no < lowest);
  const byNo = new Map([...older, ...result.body.entries].map((e) => [e.no, e]));
  const more = result.body.earlier === true;
  if (!more && document.activeElement?.getAttribute(ATTR.focusKey) === EARLIER_KEY) {
    moveFocus(scrollKey(id));
  }
  ctx.ui.set(keptKey(id), { entries: [...byNo.values()], earlier: more });
  ctx.ui.set(stateKey(id), null);
}

function earlierBar(open, ctx, held) {
  const status = ctx.ui.get(stateKey(open.id), null);
  return el("div", { class: "chat-earlier" },
    el("button", {
      type: "button",
      class: "more",
      [ATTR.focusKey]: EARLIER_KEY,
      "aria-disabled": status === "loading" ? "true" : "false",
      on: { click: () => fetchEarlier(open, ctx, held) },
    }, ctx.t("Earlier")),
    status === "failed" ? el("p", { class: "chat-earlier-error", role: "status" },
      ctx.t("The earlier entries could not be loaded. Try again.")) : null);
}

function timeline(open, ctx, held, names, tail) {
  const entries = held.entries;
  return el("div", {
    class: "chat-scroll",
    tabindex: "0",
    role: "region",
    "aria-label": ctx.t("Conversation entries"),
    [ATTR.scrollKey]: scrollKey(open.id),
    [ATTR.focusKey]: scrollKey(open.id),
  }, el("div", { class: "chat-flow" },
    held.earlier && entries.length > 0 ? earlierBar(open, ctx, held) : null,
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
      el("button", {
        type: "button",
        class: "more",
        [ATTR.focusKey]: "chat-gone-back",
        on: { click: () => ctx.navigate({ conversation: null }) },
      }, ctx.t("Conversations"))));
  }
  const held = merged(open, ctx);
  const names = relayedNames(held.entries, state);
  const tail = tailOf(state, ctx);
  const at = activeAt(state, open);
  const status = ctx.ui.get(stateKey(id), null);
  return body(["entries", ctx.lang, id, held, status, at, names, tail.signature], () => {
    markSeen(ctx, id, at);
    return timeline(open, ctx, held, names, tail);
  });
}
