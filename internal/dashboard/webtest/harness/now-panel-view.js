// A view for the browser tests of one panel module of the current view.
// Loaded as now-panel-view.js?panel=<module>, it mounts
// web/views/now/<module>.js: its Chinese table merges vocab.js's and the
// module's, its panels are the module's, and it has no badge. A module that
// cannot be imported, or exports no panels function, fails the mount.

import { messages as shared } from "../web/views/now/vocab.js";

const name = new URL(import.meta.url).searchParams.get("panel") ?? "";

let module;
try {
  module = await import(`../web/views/now/${name}.js`);
} catch (err) {
  throw new Error(`now-panel-view: no panel module ${JSON.stringify(name)}: ${err.message}`);
}
if (typeof module.panels !== "function") {
  throw new Error(`now-panel-view: ${JSON.stringify(name)} exports no panels`);
}

export default {
  name: "now",
  slot: "main",
  label: "Current",
  messages: { zh: { ...shared, ...module.messages, Current: "当前" } },
  styles: [],
  badge: () => null,
  panels: module.panels,
};
