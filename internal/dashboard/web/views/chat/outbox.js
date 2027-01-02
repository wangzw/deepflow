// The words the user sent that no entry confirms yet: their storage, the
// request that carries them, and how they show after the last entry.

import { el } from "../../lib/dom.js";
import { ATTR } from "../../lib/contract.js";
import { deliveryText, moveFocus, warnIcon } from "./labels.js";
import { merged } from "./timeline.js";

export const zh = {
  "Sending": "发送中",
  "Not sent": "没有发出",
  "Retry": "重试",
  "Put back in the input": "放回输入框",
  "This conversation was discarded.": "这段对话已经丢弃。",
  "The words were not accepted.": "这句话没有被接受。",
};

export const storeKey = (id) => `chat.outbox:${id}`;
const phaseKey = (id) => `chat.outbox-phase:${id}`;

/** The stored key of the draft of a conversation. */
export const draftKey = (id) => `chat.draft:${id}`;

/** The stored key of the counter that rebuilds the input after a put back. */
export const refillKey = (id) => `chat.refill:${id}`;

/**
 * The draft with `text` on a new line after what is there.
 *
 * @param {string} draft
 * @param {string} text
 * @returns {string}
 */
export function joinDraft(draft, text) {
  return draft === "" ? text : `${draft}\n${text}`;
}

const REFUSED = {
  "dashboard.conversation-discarded": (ctx) => ctx.t("This conversation was discarded."),
  "dashboard.conversation-not-found": (ctx) => ctx.t("This conversation does not exist."),
  "dashboard.invalid-request": (ctx) => ctx.t("The words were not accepted."),
};

/**
 * A key for one send: a UUID, made from random bytes where `randomUUID` does
 * not exist (outside secure contexts).
 *
 * @returns {string}
 */
export function newKey() {
  if (typeof crypto.randomUUID === "function") {
    return crypto.randomUUID();
  }
  const bytes = crypto.getRandomValues(new Uint8Array(16));
  bytes[6] = (bytes[6] & 0x0f) | 0x40;
  bytes[8] = (bytes[8] & 0x3f) | 0x80;
  const hex = Array.from(bytes, (b) => b.toString(16).padStart(2, "0")).join("");
  return `${hex.slice(0, 8)}-${hex.slice(8, 12)}-${hex.slice(12, 16)}-${hex.slice(16, 20)}-${hex.slice(20)}`;
}

function stored(ctx, id) {
  const items = ctx.local.get(storeKey(id));
  return Array.isArray(items) ? items : [];
}

function setPhase(ctx, id, key, phase) {
  const phases = { ...ctx.ui.get(phaseKey(id), {}) };
  if (phase === null) {
    delete phases[key];
  } else {
    phases[key] = phase;
  }
  ctx.ui.set(phaseKey(id), phases);
}

async function deliver(ctx, id, item) {
  setPhase(ctx, id, item.key, { sending: true });
  const result = await ctx.api.say(id, { key: item.key, text: item.text });
  if (result.ok) {
    setPhase(ctx, id, item.key, { delivery: result.body?.entry?.user?.delivery ?? "received" });
    return;
  }
  const type = result.problem?.type;
  if (typeof type === "string" && Object.hasOwn(REFUSED, type)) {
    ctx.local.set(storeKey(id), stored(ctx, id).map((i) => (i.key === item.key ? { ...i, refused: type } : i)));
  }
  setPhase(ctx, id, item.key, null);
}

/**
 * Keeps the words in the browser under a new key and sends them.
 *
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @param {string} id The conversation.
 * @param {string} text
 * @returns {Promise<void>}
 */
export function send(ctx, id, text) {
  const item = { key: newKey(), text };
  ctx.local.set(storeKey(id), [...stored(ctx, id), item]);
  return deliver(ctx, id, item);
}

const inputKey = (id) => `chat-input:${id}`;

function putBack(ctx, id, item) {
  moveFocus(inputKey(id));
  ctx.local.set(storeKey(id), stored(ctx, id).filter((i) => i.key !== item.key));
  const draft = ctx.local.get(draftKey(id));
  ctx.local.set(draftKey(id), joinDraft(typeof draft === "string" ? draft : "", item.text));
  ctx.ui.set(refillKey(id), ctx.ui.get(refillKey(id), 0) + 1);
}

function stateLine(item, ctx) {
  if (item.phase?.sending) {
    return el("span", { class: "chat-outbox-state" }, ctx.t("Sending"));
  }
  if (item.phase?.delivery !== undefined) {
    return el("span", { class: "chat-outbox-state" }, deliveryText(item.phase.delivery, ctx));
  }
  return el("span", { class: ["chat-outbox-state", "chat-warn"] }, warnIcon(), ctx.t("Not sent"));
}

function itemNode(item, ctx, id) {
  const refused = item.refused !== undefined && Object.hasOwn(REFUSED, item.refused);
  const retryable = item.phase === null && !refused;
  return el("li", { class: ["chat-outbox-item", "chat-user"], "data-key": `out:${item.key}` },
    el("div", { class: "chat-words" }, item.text),
    el("p", { class: "chat-meta" },
      stateLine(item, ctx),
      refused ? el("span", { class: "chat-outbox-reason" }, REFUSED[item.refused](ctx)) : null,
      retryable ? el("button", {
        type: "button",
        class: ["more", "chat-outbox-retry"],
        [ATTR.focusKey]: `chat-outbox-retry:${item.key}`,
        on: { click: () => { moveFocus(inputKey(id)); deliver(ctx, id, item); } },
      }, ctx.t("Retry")) : null,
      refused ? el("button", {
        type: "button",
        class: ["more", "chat-outbox-putback"],
        [ATTR.focusKey]: `chat-outbox-putback:${item.key}`,
        on: { click: () => putBack(ctx, id, item) },
      }, ctx.t("Put back in the input")) : null));
}

/**
 * The tail of the timeline: the words no entry confirms yet. One that an
 * entry with its key confirms is not shown and is dropped from the storage
 * when the panel is built.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("./timeline.js").Tail}
 */
export function outboxTail(state, ctx) {
  const id = state.params.conversation;
  const confirmed = new Set(merged(state.conversation, ctx).entries.map((e) => e.user?.key ?? ""));
  const all = stored(ctx, id);
  const phases = ctx.ui.get(phaseKey(id), {});
  const items = all.filter((i) => !confirmed.has(i.key)).map((i) => ({ ...i, phase: phases[i.key] ?? null }));
  return {
    signature: [ctx.lang, items],
    build() {
      if (items.length !== all.length) {
        ctx.local.set(storeKey(id), items.map(({ key, text, refused }) => (refused === undefined ? { key, text } : { key, text, refused })));
      }
      return items.length === 0 ? [] : [el("ol", { class: "chat-outbox" }, items.map((item) => itemNode(item, ctx, id)))];
    },
  };
}
