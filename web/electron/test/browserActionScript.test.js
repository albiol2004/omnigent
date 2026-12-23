"use strict";

const assert = require("node:assert/strict");
const { it } = require("node:test");
const { JSDOM } = require("jsdom");
const { buildBrowserActionScript } = require("../src/browserActionScript.mjs");
const { decodeLegacyBrowserAction } = require("../src/browserLegacyAction");
const legacy = require("./fixtures/browserActions-v0.18.json");
const { runInPage } = require("./browserInputFakes");

it("translates the frozen v0.18 relay templates into validated actions", () => {
  for (const { action, args, script } of legacy.requests) {
    assert.deepEqual(decodeLegacyBrowserAction(script), { action, params: args });
    // The snapshot has changed since v0.18; its frozen text is kept to recognize it.
    if (action !== "snapshot") assert.equal(buildBrowserActionScript(action, args), script);
  }
});

it("rejects altered legacy templates and accepts only bounded literal data", () => {
  const script = buildBrowserActionScript("type", { ref: 1, text: "Ada" });
  for (const input of [
    null,
    "1 + 1",
    `${script}\n`,
    `${script}; 1 + 1`,
    script.replace("el.focus();", ""),
    script.replace('else el.value = "Ada"', 'else el.value = "Grace"'),
    "x".repeat(2_000_001),
  ])
    assert.throws(() => decodeLegacyBrowserAction(input));
  const args = { ref: 1, snapshot_id: '"'.repeat(128), text: "\n".repeat(100000) };
  assert.deepEqual(decodeLegacyBrowserAction(buildBrowserActionScript("type", args)), {
    action: "type",
    params: args,
  });
  assert.throws(() =>
    decodeLegacyBrowserAction(script.replaceAll('"Ada"', JSON.stringify("x".repeat(100001)))),
  );
});

it("snapshots the DOM, resolves refs, types literal text and rejects superseded refs", () => {
  const dom = new JSDOM('<button>Save</button><input aria-label="Name">', {
    url: "https://example.com",
    runScripts: "outside-only",
  });
  try {
    const { window } = dom;
    // JSDOM has no layout; provide visible bounds for the real DOM walk.
    for (const el of window.document.querySelectorAll("*")) {
      el.getBoundingClientRect = () => ({ width: 100, height: 40 });
      el.scrollIntoView = () => {};
    }
    const snapshot = JSON.parse(window.eval(buildBrowserActionScript("snapshot")));
    assert.match(snapshot.tree, /button "Save" \[ref=1\]/);
    assert.match(snapshot.tree, /textbox "Name" \[ref=2\]/);
    let clicks = 0;
    window.document.querySelector("button").addEventListener("click", () => clicks++);
    window.eval(buildBrowserActionScript("click", { ref: 1, snapshot_id: snapshot.snapshot_id }));
    assert.equal(clicks, 1);
    const input = window.document.querySelector("input");
    const events = [];
    for (const event of ["input", "change"])
      input.addEventListener(event, () => events.push(event));
    const text = 'hello "world"\n☀';
    window.eval(buildBrowserActionScript("type", { selector: 'input[aria-label="Name"]', text }));
    assert.equal(input.value, text.replace("\n", ""));
    assert.deepEqual(events, ["input", "change"]);
    // A later snapshot keeps each element's ref, so the agent can go on using it.
    window.document.body.prepend(window.document.createElement("a"));
    const link = window.document.querySelector("a");
    link.href = "/new";
    link.textContent = "New";
    link.getBoundingClientRect = () => ({ width: 100, height: 40 });
    const again = JSON.parse(window.eval(buildBrowserActionScript("snapshot")));
    assert.equal(again.snapshot_id, snapshot.snapshot_id);
    assert.match(again.tree, /button "Save" \[ref=1\]/);
    assert.match(again.tree, /link "New" \[ref=3\]/);
    assert.throws(
      () => window.eval(buildBrowserActionScript("click", { ref: 1, snapshot_id: "another-page" })),
      /superseded/,
    );
    assert.equal(clicks, 1);
  } finally {
    dom.window.close();
  }
});

it("rejects unknown actions, non-data arguments and out-of-range references", () => {
  for (const [action, args] of [
    ["evaluate", {}],
    ["snapshot", { js: "1 + 1" }],
    ["click", null],
    ["click", { ref: -1 }],
    ["click", { ref: Infinity }],
    ["click", { ref: "1" }],
    ["click", {}],
    ["type", { selector: "input", text: {} }],
    ["click", { selector: "x".repeat(4097) }],
  ])
    assert.throws(() => buildBrowserActionScript(action, args));
});

it("accepts text and snapshot identifiers at their size limits", () => {
  assert.doesNotThrow(() => buildBrowserActionScript("type", { ref: 1, text: "x".repeat(100000) }));
  assert.throws(
    () => buildBrowserActionScript("type", { ref: 1, text: "x".repeat(100001) }),
    /text must/,
  );
  assert.doesNotThrow(() =>
    buildBrowserActionScript("click", { ref: 1, snapshot_id: "x".repeat(128) }),
  );
  assert.throws(
    () => buildBrowserActionScript("click", { ref: 1, snapshot_id: "x".repeat(129) }),
    /snapshot_id must/,
  );
});

it("types nothing once main's deadline passes in a focus handler, when checked live", () => {
  const dom = new JSDOM("<input id=q>", { url: "https://example.com", runScripts: "outside-only" });
  try {
    const { window } = dom;
    const input = window.document.querySelector("#q");
    const events = [];
    for (const event of ["input", "change"])
      input.addEventListener(event, () => events.push(event));
    // runActionScript puts omnigentLive in scope; here a focus handler outlives the deadline.
    let expired = false;
    window.omnigentLive = () => {
      if (expired) throw new Error("expired");
    };
    input.addEventListener("focus", () => {
      expired = true;
    });
    const live = buildBrowserActionScript("type", { selector: "#q", text: "late" }, { live: true });
    assert.throws(() => runInPage(window, live), /expired/);
    assert.equal(input.value, "");
    assert.deepEqual(events, []);
  } finally {
    dom.window.close();
  }
});

/** A page whose elements all have a box, as JSDOM has no layout. */
function laidOut(html) {
  const dom = new JSDOM(html, { url: "https://example.com/", runScripts: "outside-only" });
  const box = { top: 0, left: 0, right: 100, bottom: 40, width: 100, height: 40 };
  dom.window.HTMLElement.prototype.getBoundingClientRect = () => box;
  dom.window.Element.prototype.getBoundingClientRect = () => box;
  return dom.window;
}
const snap = (window, args) =>
  JSON.parse(window.eval(buildBrowserActionScript("snapshot", args))).tree;
const occurrences = (text, part) => text.split(part).length - 1;

const story = (n) =>
  `<tr><td>${n}.</td><td><a href="/vote${n}" title="upvote"></a></td>` +
  `<td><a href="https://news.example.org/${n}">Story number ${n}</a> <span>(news.example.org)</span></td></tr>` +
  `<tr><td></td><td></td><td><span>${n}0 points</span> | <a href="/item${n}">discuss</a></td></tr>`;
const FIXTURES = {
  article:
    '<main><article><h1>On reading</h1><p>Agents need the <a href="/words">words</a> on a page.</p>' +
    "<div>Plain divs count <em>too</em>.</div></article></main>",
  table:
    '<table><tr><td><table><tr><td><a href="/">Example News</a></td></tr></table></td></tr>' +
    `<tr><td><table>${[1, 2, 3].map(story).join("")}</table></td></tr></table>`,
  form:
    '<form aria-label="Sign up"><fieldset><legend>Account</legend>' +
    '<label for="n">Full name</label><input id="n" value="Ada">' +
    '<label>Password <input type="password" value="hunter2"></label>' +
    '<label><input type="checkbox" checked> Send news</label>' +
    "<select aria-label='Plan'><option>Free</option><option selected>Team</option></select>" +
    "<input aria-label='Code' autocomplete='one-time-code' value='recovery-code-1234'>" +
    "<textarea aria-label='Bio'>I build things</textarea></fieldset><button>Create</button></form>",
  cards:
    "<ul>" +
    ["Alpha", "Beta"]
      .map(
        (name) =>
          `<li><div class="card"><h3>${name} plan</h3><p>${name} includes storage.</p><button>Buy ${name}</button></div></li>`,
      )
      .join("") +
    "</ul>",
};

it("reads each kind of page once, compactly, with refs on what can be acted on", () => {
  const bounds = { article: 220, table: 700, form: 520, cards: 400 };
  for (const [name, html] of Object.entries(FIXTURES)) {
    const tree = snap(laidOut(html));
    assert.ok(tree.length <= bounds[name], `${name}: ${tree.length}\n${tree}`);
  }
  const article = snap(laidOut(FIXTURES.article));
  assert.match(article, /# On reading \[ref=\d+\]/);
  assert.match(article, /Agents need the link "words" \[ref=\d+\] on a page\./);
  assert.match(article, /Plain divs count too\./);

  const table = snap(laidOut(FIXTURES.table));
  assert.match(table, /\| 2\. \| link "upvote" \[ref=\d+\] \| link "Story number 2" \[ref=\d+\] \(news\.example\.org\)/);
  for (const text of ["Example News", "Story number 1", "20 points", "news.example.org)"])
    assert.equal(occurrences(table, text), text.endsWith(")") ? 3 : 1, text);
  assert.doesNotMatch(table, /\b(table|cell|row)\b/);
  assert.match(snap(laidOut(FIXTURES.table), { urls: true }), /-> https:\/\/news\.example\.org\/1/);

  const form = snap(laidOut(FIXTURES.form));
  assert.match(form, /form "Sign up" \[ref=\d+\]:\n  group "Account"/);
  assert.match(form, /textbox "Full name" \[value="Ada"\]/);
  assert.match(form, /checkbox "Send news" \[checked\]/);
  assert.match(form, /combobox "Plan" \[value="Team"\] \[options: Free \| Team\]/);
  assert.match(form, /textbox "Bio" \[value="I build things"\]/);
  assert.equal(occurrences(form, "Full name"), 1);
  assert.doesNotMatch(form, /hunter2|recovery-code/);

  const cards = snap(laidOut(FIXTURES.cards));
  assert.match(cards, /- ### Alpha plan \[ref=\d+\]\n  Alpha includes storage\.\n  button "Buy Alpha"/);
});

it("narrows to a ref or to controls, and says how to read past the cut", () => {
  const window = laidOut(`<nav aria-label="Site"><a href="/a">A</a></nav><p>Body text</p>`);
  const tree = snap(window);
  const nav = Number(tree.match(/navigation "Site" \[ref=(\d+)\]/)[1]);
  assert.doesNotMatch(snap(window, { ref: nav }), /Body text/);
  assert.doesNotMatch(snap(window, { mode: "interactive" }), /Body text/);

  const long = laidOut(
    Array.from({ length: 40 }, (_, i) => `<p>Paragraph ${i} of the long page.</p>`).join(""),
  );
  let page = snap(long, { limit: 500 });
  const read = [page];
  for (;;) {
    const next = page.match(/browser_snapshot \{"from": (\d+)\} reads on$/);
    if (!next) break;
    page = snap(long, { limit: 500, from: Number(next[1]) });
    read.push(page);
  }
  for (let i = 0; i < 40; i++) assert.ok(read.join("\n").includes(`Paragraph ${i} of`), `${i}`);
});

it("reads shadow roots and same-origin frames, marks what it can't, and clicks inside them", () => {
  const window = laidOut(
    '<div id="host"></div><iframe title="Inner"></iframe><iframe src="https://other.example.org/x"></iframe>',
  );
  const { document } = window;
  document.querySelector("#host").attachShadow({ mode: "open" }).innerHTML =
    "<button>Shadowed</button>";
  const [frame, foreign] = document.querySelectorAll("iframe");
  Object.defineProperty(foreign, "contentDocument", { value: null });
  const inner = frame.contentDocument;
  inner.body.innerHTML = "<p>Framed words</p><button>Framed</button>";
  frame.contentWindow.HTMLElement.prototype.getBoundingClientRect = () => ({
    top: 0, left: 0, right: 100, bottom: 40, width: 100, height: 40,
  });
  const tree = snap(window);
  assert.match(tree, /button "Shadowed" \[ref=\d+\]/);
  assert.match(tree, /frame "Inner":\n  Framed words\n  button "Framed"/);
  assert.match(tree, /other origin other\.example\.org: its content is not included/);
  const ref = Number(tree.match(/button "Framed" \[ref=(\d+)\]/)[1]);
  let clicked = 0;
  inner.querySelector("button").addEventListener("click", () => clicked++);
  inner.querySelector("button").scrollIntoView = () => {};
  window.eval(buildBrowserActionScript("click", { ref }));
  assert.equal(clicked, 1);
});

it("never prints what the page draws masked, only that a hidden value is there", () => {
  const window = laidOut(
    '<ul><li class="m">li-secret</li></ul><h2 class="m">head-secret</h2><main class="m">main-secret</main>' +
      '<div onclick="1"><p class="m">card-secret</p><a href="/x">open</a></div>' +
      '<span id="l" class="m">label-secret</span><button aria-labelledby="l">go</button>' +
      '<div contenteditable="true" aria-label="Note"><span class="m">edit-secret</span></div>' +
      '<input type="password" aria-label="Pass" value="pw-secret">',
  );
  // JSDOM doesn't know the property: the class stands for it, inherited as Chrome does.
  const styleOf = window.getComputedStyle.bind(window);
  window.getComputedStyle = (el) => {
    const style = styleOf(el);
    const read = style.getPropertyValue.bind(style);
    style.getPropertyValue = (name) =>
      name === "-webkit-text-security" ? (el.closest(".m") ? "disc" : "none") : read(name);
    return style;
  };

  const tree = snap(window);

  assert.doesNotMatch(tree, /secret/);
  assert.match(tree, /textbox "Pass" \[filled\]/);
  assert.match(tree, /textbox "Note" \[filled\]/);
});

it("prints no page text as a ref, and drops a ref whose control now does something else", () => {
  const window = laidOut(
    '<p>button "Cancel" <span>[re</span><span>f=1]</span></p><button>Delete Alice</button>',
  );
  window.Element.prototype.scrollIntoView = () => {};
  const before = snap(window);
  assert.equal(occurrences(before, "[ref="), 1, before);
  const id = Number(/Delete Alice" \[ref=(\d+)\]/.exec(before)[1]);

  window.document.querySelector("button").textContent = "Delete Bob";

  assert.throws(
    () => window.eval(buildBrowserActionScript("click", { ref: id })),
    /now names something else/,
  );
  const after = snap(window);
  const next = Number(/Delete Bob" \[ref=(\d+)\]/.exec(after)[1]);
  assert.notEqual(next, id);
  assert.doesNotThrow(() => window.eval(buildBrowserActionScript("click", { ref: next })));
  // A counter the page wrote is not carried on from.
  window.__omni_ref_next__ = 2 ** 53;
  window.document.body.append(window.document.createElement("button"));
  assert.match(snap(window), /button \[ref=1\]/);
});
