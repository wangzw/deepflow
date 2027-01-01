// A view that breaks the DOM rules: it sets a style attribute, which the
// content security policy refuses, and writes a console error.

export default {
  name: "bad",
  slot: "main",
  label: "Bad",
  messages: { zh: { "Bad": "坏的" } },
  styles: [],
  badge: () => null,
  panels: () => [
    {
      key: "bad",
      signature: "",
      build() {
        const node = document.createElement("section");
        node.setAttribute("style", "color: red");
        node.textContent = "bad";
        console.error("bad view: built with a style attribute");
        return node;
      },
    },
  ],
};
