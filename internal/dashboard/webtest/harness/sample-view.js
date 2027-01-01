// A small view that follows the mount contract; the harness's own tests mount it.

import { ATTR, signature } from "../web/lib/contract.js";
import { el, insertServerHTML } from "../web/lib/dom.js";

function panel(key, title, ...body) {
  return el("section", { class: "panel", "data-key": key }, el("h2", { class: "panel-head" }, title), ...body);
}

export default {
  name: "sample",
  slot: "main",
  label: "Sample",
  messages: {
    zh: {
      "Sample": "样例",
      "Projects": "项目",
      "Pending": "待定事项",
      "Nothing is pending": "没有待定事项",
      "Talk about it": "在对话里谈",
      "Units": "单元",
      "Unit {id}: {status}": "单元 {id}：{status}",
      "Reply": "回复",
      "No reply in progress": "没有正在回复的内容",
    },
  },
  styles: [],
  badge(state) {
    const count = state.blocks.pending.items.length;
    return count === 0 ? null : { count, tone: "critical", dot: false };
  },
  panels(state, ctx) {
    const projects = state.blocks.projects.projects;
    const first = state.blocks.pending.items[0] ?? null;
    const units = state.blocks.units.units;
    const live = state.conversation?.live ?? null;
    return [
      {
        key: "projects",
        signature: signature([ctx.lang, projects]),
        build: () => panel("projects", ctx.t("Projects"),
          el("ul", { class: "panel-body" },
            projects.map((p) => el("li", { class: "project", "data-key": p.id }, p.name)))),
      },
      {
        key: "pending",
        signature: signature([ctx.lang, state.now, first]),
        build: () => panel("pending", ctx.t("Pending"), first === null
          ? el("p", { class: "empty" }, ctx.t("Nothing is pending"))
          : el("div", { class: "panel-body" },
            insertServerHTML(el("div", { class: "question" }), first.question_html),
            ctx.time(el("span", { class: "raised" }), first.raised_at, "ago"),
            el("button", { type: "button", class: "talk", on: { click: () => ctx.talk(first.id) } },
              ctx.t("Talk about it")))),
      },
      {
        key: "units",
        signature: signature([ctx.lang, units]),
        build: () => panel("units", ctx.t("Units"),
          el("ul", { class: "panel-body" },
            units.map((u) => el("li", { class: "unit", "data-key": String(u.id) },
              ctx.t("Unit {id}: {status}", { id: u.id, status: u.status }))))),
      },
      {
        key: "live",
        signature: signature([ctx.lang, live]),
        build: () => panel("live", ctx.t("Reply"),
          el("p", { class: "live", [ATTR.liveRun]: live === null ? null : live.run }, live === null ? ctx.t("No reply in progress") : live.text)),
      },
    ];
  },
};
