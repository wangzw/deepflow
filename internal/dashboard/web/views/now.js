// The current view: the status banner and the attention panels above the stage
// strip, then the progress, unit lists, merge train and recent activity in two
// columns. It takes everything from the pushed state and ctx.

import { columns } from "./now/common.js";
import { messages as bannerMessages, panels as bannerPanels } from "./now/banner.js";
import { messages as dispatchMessages, panels as dispatchPanels } from "./now/dispatch.js";
import { messages as pendingMessages, panels as pendingPanels } from "./now/pending.js";
import { messages as anomalyMessages, panels as anomalyPanels } from "./now/anomalies.js";
import { messages as demandMessages, panels as demandPanels } from "./now/demands.js";
import { messages as progressMessages } from "./now/progress.js";
import { messages as unitMessages, panels as unitPanels } from "./now/units.js";
import { messages as trainMessages, panels as trainPanels } from "./now/train.js";
import { messages as recentMessages, panels as recentPanels } from "./now/recent.js";
import { attention } from "./now/model.js";
import { messages as vocabMessages } from "./now/vocab.js";

const MESSAGES = Object.freeze({
  ...vocabMessages,
  ...bannerMessages,
  ...dispatchMessages,
  ...pendingMessages,
  ...anomalyMessages,
  ...demandMessages,
  ...progressMessages,
  ...unitMessages,
  ...trainMessages,
  ...recentMessages,
  "Current": "当前",
});

function badge(state) {
  const { categories, total } = attention(state);
  if (total === 0) {
    return null;
  }
  const critical = categories.some((c) => c.key === "pending" && c.count > 0);
  return { count: total, tone: critical ? "critical" : "warn", dot: false };
}

function panels(state, ctx) {
  const [banner, strip] = bannerPanels(state, ctx);
  return [
    banner,
    ...dispatchPanels(state, ctx),
    ...pendingPanels(state, ctx),
    ...anomalyPanels(state, ctx),
    strip,
    columns("columns",
      [...demandPanels(state, ctx), ...unitPanels(state, ctx)],
      [...trainPanels(state, ctx), ...recentPanels(state, ctx)]),
  ];
}

export default {
  name: "now",
  slot: "main",
  label: "Current",
  messages: { zh: MESSAGES },
  styles: ["views/now.css"],
  badge,
  panels,
};
