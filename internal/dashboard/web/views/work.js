// The work view: a layout switch, then either the merge train panel and the
// board or the dependency layout. It reads the units, train, demands and
// projects blocks and `params.layout` ("dependencies"; null or any other value
// is the board). It keeps `work.open` (unit ids), `work.limit.<stage>`,
// `work.done-days` (1, 3 or 7) and `work.selected` (unit id or null) in the
// page's UI state, makes no request and starts no timer.

import { signature } from "../lib/contract.js";
import { el } from "../lib/dom.js";
import { STAGES } from "./work/common.js";
import * as board from "./work/board.js";
import * as deps from "./work/deps.js";
import * as train from "./work/train.js";

const LAYOUTS = Object.freeze([["board", "Board"], ["dependencies", "Dependencies"]]);

const messages = Object.freeze({
  ...train.messages,
  ...board.messages,
  ...deps.messages,
  "Work": "工作",
  "Dependencies": "依赖",
  "Layout": "布局",
});

function layoutOf(state) {
  return state.params.layout === "dependencies" ? "dependencies" : "board";
}

function layoutPanel(ctx, layout) {
  return {
    key: "layout",
    signature: signature([layout, ctx.lang]),
    build: () => el("section", { class: "work-layout", "data-key": "layout" },
      el("div", { class: "segmented", role: "group", "aria-label": ctx.t("Layout") },
        LAYOUTS.map(([value, label]) => el("button", {
          type: "button",
          "data-layout": value,
          "aria-pressed": String(layout === value),
          "data-focus-key": `layout:${value}`,
          on: { click: () => ctx.navigate({ layout: value }) },
        }, ctx.t(label))))),
  };
}

export default {
  name: "work",
  slot: "main",
  label: "Work",
  messages: { zh: messages },
  styles: [...new Set([...train.styles, ...board.styles, ...deps.styles])],
  badge: (state) => ({ count: state.blocks.units.units.filter((u) => u.ended === null && STAGES.includes(u.stage)).length, tone: null, dot: false }),
  panels(state, ctx) {
    const layout = layoutOf(state);
    return [layoutPanel(ctx, layout), ...(layout === "dependencies"
      ? deps.panels(state, ctx)
      : [...train.panels(state, ctx), ...board.panels(state, ctx)])];
  },
};
