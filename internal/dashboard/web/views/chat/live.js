// The end of the timeline: the assistant's state and the reply it is writing.

import { ATTR } from "../../lib/contract.js";
import { el } from "../../lib/dom.js";

export const zh = {
  "Starting": "正在启动",
  "Replying": "正在回复",
  "The last run did not finish. Retrying.": "上一次没有答完，正在重试",
  "The assistant stopped after too many failed tries.": "助理会话连续多次没有答完，已经不再自动重试。",
  "The assistant was stopped.": "助理会话已被停止。",
  "The assistant stopped.": "助理会话已停止。",
  "The assistant's login has expired. Log in again on the host.": "助理会话的登录已失效，请在主机上重新登录。",
  "The assistant hit a rate limit.": "助理会话遇到了额度限制。",
  "Say something to resume it.": "再说一句话，就会恢复。",
  "Open anomalies": "查看异常",
  "The assistant is replying": "助理会话正在回复",
  "Reply received": "已收到回复",
};

const STOP_REASONS = {
  "limit": "The assistant stopped after too many failed tries.",
  "stopped": "The assistant was stopped.",
  "login-expired": "The assistant's login has expired. Log in again on the host.",
  "rate-limited": "The assistant hit a rate limit.",
};

function replying(summary, live, ctx) {
  if (summary.starting) {
    return { announce: ctx.t("The assistant is replying"), block: el("p", null, ctx.t("Starting")) };
  }
  if (live === null) {
    return { announce: "", block: null };
  }
  return {
    announce: ctx.t("The assistant is replying"),
    block: [
      el("p", { class: "chat-live-label" }, ctx.t("Replying")),
      el("p", { class: "chat-live-text", [ATTR.liveRun]: live.run }, live.text),
    ],
  };
}

function stopped(summary, ctx) {
  const reason = ctx.t(Object.hasOwn(STOP_REASONS, summary.stop) ? STOP_REASONS[summary.stop] : "The assistant stopped.");
  return {
    announce: reason,
    block: [
      el("p", { class: "chat-live-reason" }, reason),
      summary.stop === "limit" ? el("button", {
        type: "button",
        class: ["more", "chat-live-anomalies"],
        [ATTR.focusKey]: "chat-live-anomalies",
        on: { click: () => ctx.navigate({ view: "now" }) },
      }, ctx.t("Open anomalies")) : null,
      el("p", { class: "chat-live-resume" }, ctx.t("Say something to resume it.")),
    ],
  };
}

function describe(summary, open, ctx) {
  switch (summary.state) {
    case "replying":
      return replying(summary, open.live, ctx);
    case "retrying":
      return { announce: ctx.t("The last run did not finish. Retrying."), block: el("p", null, ctx.t("The last run did not finish. Retrying.")) };
    case "stopped":
      return stopped(summary, ctx);
    case "discarding":
      return { announce: ctx.t("Discarding"), block: el("p", null, ctx.t("Discarding")) };
    default: {
      const last = open.entries.reduce((a, b) => (a === null || b.no > a.no ? b : a), null);
      return { announce: last?.kind === "reply" ? ctx.t("Reply received") : "", block: null };
    }
  }
}

// What the live text adds to the signature. A `reply` event reaches the text
// node on the page directly, so the text's length must not be part of it:
// the next unrelated update would rebuild the whole body. The text counts
// only once it exists, and by its content only when the page shows another
// text for the run than the state holds (a snapshot after a reconnect).
function liveMark(live) {
  if (live === null || live.text === "") {
    return null;
  }
  const shown = document.querySelector(`[${ATTR.liveRun}="${CSS.escape(live.run)}"]`)?.textContent ?? "";
  return shown === "" || shown === live.text ? true : live.text;
}

/**
 * The tail item of the open conversation's timeline. The state is the
 * summary's in the `conversations` block; a conversation missing there shows
 * nothing. The live text stays out of the signature by its length: see
 * `liveMark`.
 *
 * @param {import("../../lib/contract.js").State} state
 * @param {import("../../lib/contract.js").Ctx} ctx
 * @returns {import("./timeline.js").Tail}
 */
export function liveTail(state, ctx) {
  const open = state.conversation;
  const summary = state.blocks.conversations?.conversations.find((c) => c.id === open.id);
  if (summary === undefined) {
    return { signature: null, build: () => [] };
  }
  const lastNo = open.entries.reduce((n, e) => Math.max(n, e.no), 0);
  const lastKind = open.entries.find((e) => e.no === lastNo)?.kind ?? null;
  const signature = [ctx.lang, summary.state, summary.starting, summary.stop, open.live?.run ?? null, liveMark(open.live), lastKind];
  return {
    signature,
    build() {
      const { announce, block } = describe(summary, open, ctx);
      return [
        el("p", { class: "chat-sr", role: "status" }, announce),
        block === null ? null : el("div", { class: ["chat-live", `chat-live-${summary.state}`] }, block),
      ];
    },
  };
}
