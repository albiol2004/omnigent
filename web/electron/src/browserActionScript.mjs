/** Safely interpolate a string into a browser action JS payload — always
 *  `JSON.stringify` (handles the full escape table); never hand-roll. */
export function jsString(s) {
  return JSON.stringify(s);
}

/** Same for numbers — stringify at the interpolation site so a caller that
 *  skips the shape guard still emits a valid in-page literal. */
export function jsNumber(n) {
  return JSON.stringify(n);
}

/** The snapshot script exactly as v0.18's relay sent it, for browserLegacyAction.js to
 *  recognize. Remove with that adapter in v0.21. */
export const LEGACY_SNAPSHOT_JS = `(() => {
  const snapshotId = (crypto && crypto.randomUUID) ? crypto.randomUUID() : ('snap-' + Date.now() + '-' + Math.random().toString(36).slice(2, 10));
  window.__omni_refs__ = new Map();
  window.__omni_snapshot_id__ = snapshotId;
  let nextRef = 0;
  const lines = [];

  const TAG_ROLE = {
    a: 'link', button: 'button', textarea: 'textbox', select: 'combobox',
    nav: 'navigation', main: 'main', header: 'banner', footer: 'contentinfo',
    form: 'form', section: 'region', article: 'article', aside: 'complementary',
    ul: 'list', ol: 'list', li: 'listitem', img: 'image', label: 'label',
    table: 'table', tr: 'row', td: 'cell', th: 'columnheader',
    dialog: 'dialog', summary: 'button', details: 'group',
  };
  const isInteractiveTag = (tag) =>
    tag === 'a' || tag === 'button' || tag === 'input' ||
    tag === 'textarea' || tag === 'select' || tag === 'label' ||
    tag === 'summary';
  const isHeading = (tag) => tag && tag.length === 2 && tag[0] === 'h' && tag[1] >= '1' && tag[1] <= '6';

  function getRole(el) {
    const explicit = el.getAttribute && el.getAttribute('role');
    if (explicit) return explicit;
    const tag = el.tagName && el.tagName.toLowerCase();
    if (!tag) return null;
    if (tag === 'input') {
      const t = (el.type || 'text').toLowerCase();
      if (t === 'submit' || t === 'button' || t === 'reset') return 'button';
      if (t === 'checkbox') return 'checkbox';
      if (t === 'radio') return 'radio';
      if (t === 'range') return 'slider';
      if (t === 'hidden') return null;
      return 'textbox';
    }
    if (isHeading(tag)) return 'heading';
    if (TAG_ROLE[tag]) return TAG_ROLE[tag];
    if (el.hasAttribute && (el.hasAttribute('tabindex') || el.hasAttribute('onclick'))) return 'generic';
    return null;
  }

  function getName(el, depth = 0) {
    if (depth > 4) return '';
    if (el.getAttribute) {
      const lbl = el.getAttribute('aria-label');
      if (lbl) return lbl;
      const alt = el.getAttribute('alt');
      if (alt) return alt;
      const ph = el.getAttribute('placeholder');
      if (ph) return ph;
      const ttl = el.getAttribute('title');
      if (ttl) return ttl;
    }
    const tag = el.tagName && el.tagName.toLowerCase();
    if (tag === 'input' && el.value && el.type !== 'password') return String(el.value).slice(0, 80);
    let text = '';
    for (const node of el.childNodes) {
      if (node.nodeType === 3) text += node.textContent;
      else if (node.nodeType === 1) {
        const childTag = node.tagName && node.tagName.toLowerCase();
        if (depth === 0 && isInteractiveTag(childTag)) continue;
        text += getName(node, depth + 1);
      }
      if (text.length > 80) break;
    }
    return text.trim().replace(/\\s+/g, ' ').slice(0, 80);
  }

  function isVisible(el) {
    if (!el.getBoundingClientRect) return false;
    const style = window.getComputedStyle(el);
    if (style.display === 'none' || style.visibility === 'hidden') return false;
    if (style.opacity === '0') return false;
    const rect = el.getBoundingClientRect();
    return rect.width > 0 && rect.height > 0;
  }

  function walk(el, depth) {
    if (!(el instanceof Element)) return;
    if (!isVisible(el)) return;
    const role = getRole(el);
    const picked = role !== null && role !== 'generic';
    let childDepth = depth;
    if (picked) {
      const ref = ++nextRef;
      window.__omni_refs__.set(ref, new WeakRef(el));
      const name = getName(el);
      const indent = '  '.repeat(depth);
      let line = indent + '- ' + role;
      if (name) line += ' ' + JSON.stringify(name);
      line += ' [ref=' + ref + ']';
      lines.push(line);
      childDepth = depth + 1;
    }
    for (const child of el.children) {
      walk(child, childDepth);
    }
  }

  if (document.body) walk(document.body, 0);

  return JSON.stringify({
    snapshot_id: snapshotId,
    url: window.location.href,
    title: document.title,
    tree: lines.join('\\n'),
  });
})()`;

/** The page as the agent reads it: text in reading order, refs on what can be
 *  acted on. A ref names the same element for as long as the document lives.
 *  Stringified into the page, so it uses nothing from this module. */
function snapshotPage(options) {
  if (!window.__omni_ref_ids__) window.__omni_ref_ids__ = new WeakMap();
  if (!window.__omni_refs__ || !window.__omni_snapshot_id__) {
    window.__omni_refs__ = new Map();
    window.__omni_snapshot_id__ =
      crypto && crypto.randomUUID
        ? crypto.randomUUID()
        : "snap-" + Date.now() + "-" + Math.random().toString(36).slice(2, 10);
  }
  const refs = window.__omni_refs__;
  const ids = window.__omni_ref_ids__;
  // The page can write the counter too: only a plausible one carries on.
  const first = options.first_ref || 1;
  const counted = window.__omni_ref_next__;
  const plausible = Number.isSafeInteger(counted) && counted > first && counted <= first + 1000000;
  window.__omni_ref_next__ = plausible ? counted : first;
  for (const [id, entry] of refs) if (!(entry.held || entry).deref()) refs.delete(id);
  if (options.snapshot_id !== undefined && options.snapshot_id !== window.__omni_snapshot_id__) {
    throw new Error(
      "snapshot " + options.snapshot_id + " was superseded (the page changed) — call browser_snapshot again",
    );
  }
  let root = document.body;
  if (options.ref !== undefined) {
    const target = refs.get(options.ref);
    if (!target) throw new Error("ref " + options.ref + " not in snapshot — call browser_snapshot again");
    root = target.deref();
    if (!root || !root.isConnected) {
      throw new Error("ref " + options.ref + " is no longer on the page — call browser_snapshot again");
    }
  }

  const LIMIT = options.limit || 20000;
  const PIECE = 1000;
  const ROW = 500;
  const interactiveOnly = options.mode === "interactive";

  const TAG_ROLE = {
    a: "link", button: "button", textarea: "textbox", select: "combobox",
    nav: "navigation", main: "main", header: "banner", footer: "contentinfo",
    form: "form", section: "region", aside: "complementary", ul: "list", ol: "list",
    li: "listitem", img: "image", table: "table", tr: "row", dialog: "dialog",
    summary: "button", fieldset: "group", figure: "figure", search: "search",
  };
  const CONTROL_ROLES = new Set([
    "link", "button", "textbox", "searchbox", "combobox", "checkbox", "radio", "switch",
    "slider", "spinbutton", "tab", "menuitem", "menuitemcheckbox", "menuitemradio",
    "option", "treeitem",
  ]);
  const LANDMARKS = new Set([
    "navigation", "main", "banner", "contentinfo", "complementary", "search", "form",
    "dialog", "alertdialog",
  ]);
  const NAMED_ONLY = new Set([
    "region", "group", "list", "table", "grid", "figure", "article", "listbox", "menu",
    "tablist", "toolbar", "tree", "radiogroup", "tabpanel", "feed",
  ]);
  const UNREAD = new Set(["script", "style", "template", "noscript", "head"]);
  const INLINE_TAGS = new Set([
    "a", "abbr", "b", "bdi", "bdo", "cite", "code", "data", "dfn", "em", "i", "kbd", "label",
    "mark", "q", "s", "samp", "small", "span", "strong", "sub", "sup", "time", "u", "var",
    "button", "input", "select", "textarea", "img", "font", "nobr",
  ]);

  // Page text can't print what reads as this snapshot's own marks.
  const FORGED = /\[(?=\s*(?:ref=|value=|options:|(?:checked|unchecked|mixed|disabled|expanded|collapsed|selected|filled|above|below|left|right)\]))/g;
  const neutral = (text) =>
    text.replace(FORGED, "(").replace(/…(?=\s*cut:)/g, "...").replace(/viewport:/g, "viewport :");
  const clean = (text) => neutral(String(text).replace(/\s+/g, " ").trim());
  const clip = (text, size) => (text.length > size ? text.slice(0, size - 1) + "…" : text);
  const tagOf = (el) => (el.tagName || "").toLowerCase();

  // A field whose text the page hides as a password's: masked characters, text drawn
  // clear, or one the page marks as a secret's (a password or one-time code, a card).
  const SECRET_AUTOCOMPLETE = /(^|\s)(current-password|new-password|one-time-code|cc-number|cc-csc)(\s|$)/i;
  function secured(style) {
    const security = style.getPropertyValue("-webkit-text-security") || style.webkitTextSecurity || "";
    return !!security && security !== "none";
  }
  function masked(el) {
    if (SECRET_AUTOCOMPLETE.test(el.getAttribute("autocomplete") || "")) return true;
    const style = window.getComputedStyle(el);
    if (secured(style)) return true;
    const clear = (color) =>
      color === "transparent" || /^rgba\(.*,\s*0(\.0+)?\)$/.test(color) || /\/\s*0(\.0+)?%?\)$/.test(color);
    return clear(style.color) || clear(style.getPropertyValue("-webkit-text-fill-color"));
  }

  // What an element's own content says (not aria-hidden, hidden or script text, nor
  // what a field holds). Cut at NAME characters.
  const NAME = 120;
  function contentName(el, depth, budget) {
    if (--budget.nodes < 0) return "";
    if (depth > 0) {
      const label = el.getAttribute("aria-label") || el.getAttribute("alt");
      if (label) return label;
    }
    const tag = tagOf(el);
    if (tag === "textarea" || tag === "select" || tag === "input") return "";
    if (secured(window.getComputedStyle(el))) return "";
    let text = "";
    for (const node of el.shadowRoot ? el.shadowRoot.childNodes : el.childNodes) {
      if (node.nodeType === 3) text += node.textContent;
      else if (node.nodeType === 1) {
        if (UNREAD.has(tagOf(node)) || node.hidden || node.getAttribute("aria-hidden") === "true") continue;
        text += " " + contentName(node, depth + 1, budget) + " ";
      }
      if (text.length > 4 * NAME) break;
    }
    return clean(text);
  }
  const shownText = (node) =>
    node.getAttribute("aria-label") || contentName(node, 0, { nodes: 500 }) || node.getAttribute("alt") || "";
  const holdsSecured = (el) =>
    [...el.querySelectorAll("*")].some((child) => secured(window.getComputedStyle(child)));
  // A name the page gives in an attribute; `within` omits one the content repeats.
  function givenName(el, within) {
    const label = el.getAttribute("aria-label");
    if (label) return clean(label);
    const labelledBy = el.getAttribute("aria-labelledby");
    if (!labelledBy) return "";
    const scope = el.getRootNode();
    const nodes = labelledBy
      .split(/\s+/)
      .map((id) => (scope.getElementById ? scope.getElementById(id) : document.getElementById(id)))
      .filter(Boolean)
      .filter((node) => !(within && el.contains(node)));
    return clean(nodes.map(shownText).join(" "));
  }
  function controlName(el, role) {
    let name = givenName(el);
    const tag = tagOf(el);
    if (!name && el.labels && el.labels.length) {
      name = clean([...el.labels].map((label) => contentName(label, 0, { nodes: 100 })).join(" "));
    }
    if (!name) name = clean(el.getAttribute("alt") || el.getAttribute("placeholder") || "");
    if (!name && tag === "input" && /^(submit|button|reset|image)$/i.test(el.type)) {
      name = clean(el.value || el.type);
    }
    if (!name && !/^(textbox|searchbox|combobox|slider|spinbutton)$/.test(role)) {
      name = contentName(el, 0, { nodes: 500 });
    }
    if (!name) name = clean(el.getAttribute("title") || "");
    return clip(name, NAME);
  }

  function roleOf(el) {
    const explicit = (el.getAttribute("role") || "").split(/\s+/)[0];
    if (explicit) return explicit;
    const tag = tagOf(el);
    if (tag === "input") {
      const type = (el.type || "text").toLowerCase();
      if (/^(submit|button|reset|image|file)$/.test(type)) return "button";
      if (type === "checkbox" || type === "radio") return type;
      if (type === "range") return "slider";
      return type === "hidden" ? null : "textbox";
    }
    if (/^h[1-6]$/.test(tag)) return "heading";
    if (tag === "a") return el.hasAttribute("href") || el.hasAttribute("onclick") ? "link" : null;
    if (el.isContentEditable || el.getAttribute("contenteditable") === "" || el.getAttribute("contenteditable") === "true") {
      const parent = el.parentElement;
      if (!parent || !parent.isContentEditable) return "textbox";
    }
    return TAG_ROLE[tag] || null;
  }

  // What a control is set to, so the agent can check what it changed.
  function stateOf(el, role) {
    const tag = tagOf(el);
    let state = "";
    if (/^(checkbox|radio|switch|menuitemcheckbox|menuitemradio)$/.test(role)) {
      const aria = el.getAttribute("aria-checked");
      const native = tag === "input" && (el.type === "checkbox" || el.type === "radio");
      if (native) state = el.indeterminate ? " [mixed]" : el.checked ? " [checked]" : " [unchecked]";
      else if (aria === "mixed") state = " [mixed]";
      else if (aria === "true" || aria === "false") state = aria === "true" ? " [checked]" : " [unchecked]";
    }
    let value = "";
    // A hidden value is only said to be there, not even how long it is.
    let filled = false;
    if (tag === "textarea" || (tag === "input" && !/^(submit|button|reset|checkbox|radio|range|file|image|hidden)$/i.test(el.type || "text"))) {
      if (el.value) {
        if (el.type === "password" || masked(el)) filled = true;
        else value = String(el.value);
      }
    } else if (tag === "input" && el.type === "range") {
      value = String(el.value);
    } else if (tag === "select") {
      const chosen = [...el.selectedOptions].map((option) => clean(option.label || option.textContent));
      value = chosen.join(", ");
      const all = [...el.options].map((option) => clip(clean(option.label || option.textContent), 40));
      state += " [options: " + all.slice(0, 12).join(" | ") + (all.length > 12 ? " | … " + (all.length - 12) + " more" : "") + "]";
    } else if (role === "textbox" && tag !== "input") {
      const written = String(typeof el.innerText === "string" ? el.innerText : el.textContent).trim();
      if (written && (masked(el) || holdsSecured(el))) filled = true;
      else value = written;
    }
    value = neutral(value);
    if (filled) state = " [filled]" + state;
    // Whole, unlike a name: the agent compares it with what it typed.
    if (value) state = " [value=" + JSON.stringify(value.length > 2000 ? value.slice(0, 2000) + "…" : value) + "]" + state;
    if (el.matches(":disabled") || el.getAttribute("aria-disabled") === "true") state += " [disabled]";
    const expanded = el.getAttribute("aria-expanded");
    if (expanded === "true" || expanded === "false") state += expanded === "true" ? " [expanded]" : " [collapsed]";
    if (el.getAttribute("aria-selected") === "true") state += " [selected]";
    return state;
  }

  const viewWidth = window.innerWidth;
  const viewHeight = window.innerHeight;
  // Which side of the screen an element is entirely off; '' when any of it shows.
  function sideOf(el) {
    const r = el.getBoundingClientRect();
    if (!r.width && !r.height) return "";
    if (r.bottom <= 0) return "above";
    if (r.top >= viewHeight) return "below";
    if (r.right <= 0) return "left";
    if (r.left >= viewWidth) return "right";
    return "";
  }

  // The lines, in reading order. A part is text, or a control whose ref is given
  // only if its line is shown.
  let lines = [];
  let parts = [];
  let owner = null;
  let depth = 0;
  let parent = -1;
  let frameSide = null;

  const length = (items) => items.reduce((sum, part) => sum + (part.el ? part.head.length + 11 : part.length), 0);
  function push(items, side, extra) {
    lines.push({ parts: items, depth, parent, side, ...extra });
    return lines.length - 1;
  }
  function flush() {
    const items = parts;
    const from = owner;
    parts = [];
    owner = null;
    if (!items.some((part) => part.el || /[\p{L}\p{N}\p{S}]/u.test(part))) return;
    // Join text runs, then break what is too long to page through.
    const joined = [];
    for (const part of items) {
      if (!part.el && joined.length && !joined[joined.length - 1].el) joined[joined.length - 1] += part;
      else joined.push(part);
    }
    let line = [];
    let size = 0;
    const side = frameSide ?? sideOf(from);
    for (let part of joined) {
      if (!part.el) {
        part = neutral(part.replace(/\s+/g, " "));
        while (part.length > PIECE) {
          const space = part.lastIndexOf(" ", PIECE);
          const cut = space > PIECE / 2 ? space : PIECE;
          push([...line, part.slice(0, cut)], side);
          part = part.slice(cut);
          line = [];
          size = 0;
        }
      }
      line.push(part);
      size += part.el ? part.head.length : part.length;
      if (size > PIECE) {
        push(line, side);
        line = [];
        size = 0;
      }
    }
    if (line.length) push(line, side);
  }
  const add = (part, from) => {
    if (!owner) owner = from;
    parts.push(part);
  };
  // `named`: a control whose ref stands for its role and name too.
  const control = (el, head, named = false) => ({ el, head, named });
  const signature = (el) => {
    const role = roleOf(el) || "clickable";
    return role + "\n" + controlName(el, role);
  };

  const childrenOf = (el) => {
    if (el.shadowRoot) return el.shadowRoot.childNodes;
    if (tagOf(el) === "slot" && el.assignedNodes && el.assignedNodes().length) return el.assignedNodes();
    return el.childNodes;
  };
  const walkChildren = (el, block) => {
    for (const child of childrenOf(el)) walk(child, block);
  };

  // `header` and what `body` writes under it; dropped when nothing was written
  // unless `keep`.
  function section(el, header, body, keep) {
    flush();
    const at = push(header, frameSide ?? sideOf(el), { header: true });
    const before = [parent, depth];
    parent = at;
    depth += 1;
    body();
    flush();
    [parent, depth] = before;
    if (lines.length === at + 1 && !keep) lines.pop();
  }

  // What `body` writes, taken back out to be laid out differently.
  function capture(body) {
    flush();
    const before = [lines, parent, depth];
    lines = [];
    parent = -1;
    depth = 0;
    body();
    flush();
    const made = lines;
    [lines, parent, depth] = before;
    return made;
  }
  function place(made) {
    const offset = lines.length;
    for (const line of made) {
      lines.push({ ...line, depth: line.depth + depth, parent: line.parent === -1 ? parent : line.parent + offset });
    }
  }

  // A list item: a bullet, with the rest of it indented under its first line.
  function item(el) {
    const made = capture(() => walkChildren(el, el));
    if (!made.length) return;
    made[0] = { ...made[0], parts: ["- ", ...made[0].parts] };
    for (let i = 1; i < made.length; i++) {
      if (made[i].parent === -1) made[i] = { ...made[i], parent: 0, depth: made[i].depth + 1 };
      else made[i] = { ...made[i], depth: made[i].depth + 1 };
    }
    place(made);
  }

  // A table row reads as one line when every cell does; otherwise cell by cell.
  function row(el) {
    flush();
    const cells = [];
    for (const child of childrenOf(el)) {
      if (child.nodeType !== 1) continue;
      const made = capture(() => walk(child, el));
      if (made.length) cells.push(made);
    }
    if (!cells.length) return;
    const flat = cells.every((made) => made.length === 1 && !made[0].header);
    if (flat && cells.reduce((sum, made) => sum + length(made[0].parts), 0) <= ROW) {
      const joined = [];
      cells.forEach((made, i) => joined.push(...(i ? [" | "] : []), ...made[0].parts));
      if (cells.length > 1) joined.unshift("| ");
      push(joined, frameSide ?? sideOf(el));
    } else {
      for (const made of cells) place(made);
    }
  }

  const scrolls = (el, style) =>
    (/(auto|scroll)/.test(style.overflowY) && el.scrollHeight > el.clientHeight + 4) ||
    (/(auto|scroll)/.test(style.overflowX) && el.scrollWidth > el.clientWidth + 4);

  const HAS_STRUCTURE = "a[href],button,input,select,textarea,p,div,ul,ol,table,h1,h2,h3,h4,h5,h6,[role=button],[role=link]";

  function walk(node, block) {
    if (node.nodeType === 3) {
      if (interactiveOnly || !node.textContent.trim()) {
        if (!interactiveOnly) add(node.textContent, block);
        return;
      }
      const host = node.parentElement || node.getRootNode().host;
      add(host && secured(window.getComputedStyle(host)) ? "•••" : node.textContent, block);
      return;
    }
    if (node.nodeType !== 1) return;
    const el = node;
    const tag = tagOf(el);
    if (UNREAD.has(tag)) return;
    if (tag === "br") return flush();
    const view = el.ownerDocument.defaultView || window;
    const style = view.getComputedStyle(el);
    const contents = style.display === "contents";
    if (style.display === "none" || style.visibility === "hidden" || style.opacity === "0") return;
    if (!contents) {
      const rect = el.getBoundingClientRect();
      // An empty box draws nothing itself; what overflows it still shows.
      if (!rect.width || !rect.height) {
        const clips = /(hidden|clip)/.test(style.overflow + style.overflowX + style.overflowY);
        if (clips || !el.firstElementChild) return;
      }
    }
    const role = roleOf(el);
    const inline = contents || (style.display ? style.display.startsWith("inline") : INLINE_TAGS.has(tag));
    const inBlock = inline ? block : el;
    const end = () => {
      if (!inline) flush();
    };
    if (!inline) flush();

    if (tag === "iframe" || tag === "frame") {
      const title = clip(clean(el.getAttribute("title") || el.getAttribute("aria-label") || ""), 80);
      const head = "frame" + (title ? " " + JSON.stringify(title) : "");
      let inner = null;
      try {
        inner = el.contentDocument && el.contentDocument.body;
      } catch {
        inner = null;
      }
      if (inner) {
        const outer = frameSide;
        frameSide = frameSide ?? sideOf(el);
        section(el, [head], () => walkChildren(inner, inner), false);
        frameSide = outer;
      } else {
        let from = "";
        try {
          from = new URL(el.src, location.href).host;
        } catch {
          from = "";
        }
        flush();
        push([head + " (other origin" + (from ? " " + from : "") + ": its content is not included)"], frameSide ?? sideOf(el));
      }
      return;
    }
    if (tag === "svg" || tag === "canvas") {
      const name = givenName(el) || clean((el.querySelector && el.querySelector(":scope > title")?.textContent) || "");
      if (name) add("image " + JSON.stringify(clip(name, 80)), block);
      return end();
    }
    if (role === "image" || role === "img") {
      const name = clean(givenName(el) || el.getAttribute("alt") || "");
      if (name && !interactiveOnly) add(" image " + JSON.stringify(clip(name, 80)) + " ", inBlock);
      return end();
    }
    // A label of a shown control is that control's name, not text of its own.
    if (tag === "label" && el.control) {
      const target = el.control;
      const box = target.getBoundingClientRect();
      const targetStyle = view.getComputedStyle(target);
      const shown = box.width > 0 && box.height > 0 && targetStyle.visibility !== "hidden" && targetStyle.opacity !== "0";
      if (shown && !givenName(target)) {
        for (const held of el.querySelectorAll("input,select,textarea,button")) walk(held, inBlock);
        return end();
      }
      if (!shown) {
        add(control(el, "label " + JSON.stringify(clip(contentName(el, 0, { nodes: 100 }), NAME)), true), inBlock);
        return end();
      }
    }

    const tabindex = el.getAttribute("tabindex");
    const semantic = role !== null && CONTROL_ROLES.has(role);
    const up = el.parentElement;
    const clickable =
      !semantic &&
      tag !== "label" &&
      role !== "dialog" &&
      role !== "heading" &&
      ((tabindex !== null && tabindex !== "-1") ||
        el.hasAttribute("onclick") ||
        (style.cursor === "pointer" && (!up || view.getComputedStyle(up).cursor !== "pointer")));

    if (semantic || clickable) {
      const name = controlName(el, role || "clickable");
      const head = (semantic ? role : "clickable") + (name ? " " + JSON.stringify(name) : "") + stateOf(el, role);
      // One holding blocks and more than its name says (a card) lists what it holds.
      const holds =
        !/^(textbox|searchbox|combobox)$/.test(role || "") &&
        el.querySelector(HAS_STRUCTURE) &&
        (!semantic || name.endsWith("…") || el.querySelector("a[href],button,input,select,textarea"));
      if (holds) {
        const bare = semantic ? role : "clickable";
        section(el, [control(el, bare, true)], () => walkChildren(el, el), true);
        return;
      }
      let target = "";
      if (role === "link" && el.getAttribute("href") && (options.urls || !name)) {
        const href = el.href && el.href.startsWith(location.origin + "/") ? el.href.slice(location.origin.length) : el.href || "";
        target = " -> " + neutral(clip(href, options.urls ? 200 : 60));
      }
      // A field reads on a line of its own.
      const field = /^(textbox|searchbox|combobox)$/.test(role || "");
      if (field) flush();
      // A field's name may follow what is typed in it; any other control's says what it does.
      const changes = /^(textbox|searchbox|combobox|slider|spinbutton)$/.test(role || "");
      add(control(el, head + target, !changes), inline ? block : el);
      if (field) flush();
      return end();
    }

    if (role === "heading") {
      const level = /^h[1-6]$/.test(tag) ? Number(tag[1]) : Number(el.getAttribute("aria-level")) || 2;
      const made = capture(() => {
        const was = interactiveOnly;
        if (was) {
          const name = clip(contentName(el, 0, { nodes: 200 }), NAME);
          if (el.querySelector("a[href],button")) walkChildren(el, el);
          else add(name, el);
        } else walkChildren(el, el);
      });
      if (!made.length) return;
      const first = made[0];
      const only = made.length === 1 && first.parts.length === 1 && first.parts[0].el;
      if (!only) made[made.length - 1].parts.push(control(el, ""));
      made[0] = { ...first, parts: ["#".repeat(Math.min(level, 6)) + " ", ...made[0].parts] };
      place(made);
      return;
    }

    if (role === "row" && el.closest("table,[role=table],[role=grid],[role=treegrid]")) return row(el);
    if (role === "listitem") return item(el);

    let name = "";
    if (role !== null && (LANDMARKS.has(role) || NAMED_ONLY.has(role))) {
      name = givenName(el, true);
      const caption = tag === "table" ? "caption" : tag === "fieldset" ? "legend" : tag === "figure" ? "figcaption" : "";
      const titled = caption ? el.querySelector(":scope > " + caption) : null;
      if (!name && titled) name = contentName(titled, 0, { nodes: 100 });
      name = clip(name, 80);
      if (name || LANDMARKS.has(role)) {
        const head = role + (name ? " " + JSON.stringify(name) : "");
        const modal = role === "dialog" || role === "alertdialog";
        section(
          el,
          [name || modal ? control(el, head) : head],
          () => {
            for (const child of childrenOf(el)) if (!(name && child === titled)) walk(child, el);
          },
          modal,
        );
        return;
      }
    }
    if (scrolls(el, style) && el !== document.body && el !== document.documentElement) {
      section(el, [control(el, "scrollable")], () => walkChildren(el, el), true);
      return;
    }
    if (secured(style)) {
      add("•••", inBlock);
      return end();
    }
    if (tag === "pre" && !interactiveOnly && !el.querySelector("a[href],button") && !holdsSecured(el)) {
      for (const text of el.textContent.split("\n")) {
        add(text, el);
        flush();
      }
      return;
    }
    walkChildren(el, inBlock);
    end();
  }

  if (root) {
    if (options.ref !== undefined) walk(root, root.parentElement || root);
    else walkChildren(root, root);
    flush();
  }

  const cost = (line) => length(line.parts) + 2 * line.depth + 10;
  const kept = new Array(lines.length).fill(false);
  let used = 0;
  // Keep line i and the headers above it, if they all fit.
  function keep(i) {
    const chain = [];
    let total = 0;
    for (let at = i; at !== -1 && !kept[at]; at = lines[at].parent) {
      chain.push(at);
      total += cost(lines[at]);
    }
    if (chain.length && used + total > LIMIT && used > 0) return false;
    used += total;
    for (const at of chain) kept[at] = true;
    return true;
  }
  const from = options.from;
  if (from === undefined) {
    // What's on screen first, then the rest in page order while it fits.
    for (let i = 0; i < lines.length; i++) if (!lines[i].side) keep(i);
    for (let i = 0; i < lines.length; i++) keep(i);
  } else {
    for (let i = from; i < lines.length; i++) if (!keep(i)) break;
  }

  const give = ({ el, named }) => {
    const shown = named ? signature(el) : null;
    let known = ids.get(el);
    // An element reused for something else (a recycled row) is a new target.
    if (!known || (shown !== null && known.shown !== null && known.shown !== shown)) {
      known = { id: window.__omni_ref_next__++, shown };
      ids.set(el, known);
    }
    const { id } = known;
    const held = new WeakRef(el);
    // Resolving refuses an element that no longer says what was shown for the ref.
    refs.set(id, {
      held,
      deref() {
        const node = held.deref();
        if (node && node.isConnected && shown !== null && signature(node) !== shown) {
          throw new Error("ref " + id + " now names something else than you were shown — call browser_snapshot again");
        }
        return node;
      },
    });
    return id;
  };
  const scrollTop = Math.max(0, Math.round(window.scrollY || 0));
  const pageHeight = Math.max(
    document.documentElement ? document.documentElement.scrollHeight : 0,
    document.body ? document.body.scrollHeight : 0,
    scrollTop + viewHeight,
  );
  // Which refs each line gave, for the runner to compare snapshots by.
  const lineRefs = [[]];
  const out = ["viewport: " + scrollTop + "–" + (scrollTop + viewHeight) + " of " + pageHeight + "px"];
  let left = 0;
  let next = -1;
  let gap = false;
  for (let i = 0; i < lines.length; i++) {
    const line = lines[i];
    if (!kept[i]) {
      if (from === undefined || i >= from) {
        left++;
        if (next === -1) next = i;
        gap = true;
      }
      continue;
    }
    if (gap) {
      out.push("…");
      lineRefs.push([]);
    }
    gap = false;
    let text = "";
    const given = [];
    for (const part of line.parts) {
      if (!part.el) text += part;
      else {
        if (text && !/[\s([{"'“‘]$/.test(text)) text += " ";
        const id = give(part);
        given.push(id);
        text += (part.head ? part.head + " " : "") + "[ref=" + id + "]";
      }
    }
    text = text.trim() + (line.header ? ":" : "");
    if (line.side && !(line.parent !== -1 && lines[line.parent].side === line.side)) text += " [" + line.side + "]";
    out.push("  ".repeat(line.depth) + text);
    lineRefs.push(given);
  }
  if (left > 0) {
    out.push("… cut: " + left + " of " + lines.length + ' lines left out; browser_snapshot {"from": ' + next + "} reads on");
  }

  const result = {
    snapshot_id: window.__omni_snapshot_id__,
    url: window.location.href,
    title: clean(document.title),
    tree: out.join("\n"),
  };
  if (options.first_ref !== undefined) {
    result.next_ref = window.__omni_ref_next__;
    result.line_refs = lineRefs;
  }
  return JSON.stringify(result);
}

const SNAPSHOT_ARGS = ["ref", "snapshot_id", "mode", "from", "urls", "limit", "first_ref"];

/** The snapshot script for `args`, all optional. */
function snapshotJs(args) {
  if (Object.keys(args).some((key) => !SNAPSHOT_ARGS.includes(key))) {
    throw new Error("Unsupported browser action argument");
  }
  for (const [key, max] of [["ref", Number.MAX_SAFE_INTEGER], ["limit", 1000000], ["first_ref", Number.MAX_SAFE_INTEGER]]) {
    if (args[key] !== undefined && (!Number.isSafeInteger(args[key]) || args[key] <= 0 || args[key] > max)) {
      throw new Error(key + " must be a positive integer");
    }
  }
  if (args.from !== undefined && (!Number.isSafeInteger(args.from) || args.from < 0)) {
    throw new Error("from must be a line number, 0 or more");
  }
  if (args.mode !== undefined && !["all", "interactive"].includes(args.mode)) {
    throw new Error('mode must be "all" or "interactive"');
  }
  if (args.urls !== undefined && typeof args.urls !== "boolean") throw new Error("urls must be a boolean");
  if (args.snapshot_id !== undefined && (typeof args.snapshot_id !== "string" || args.snapshot_id.length > 128)) {
    throw new Error("snapshot_id must be a string of at most 128 characters");
  }
  return `(${snapshotPage})(${JSON.stringify(args)})`;
}

/** Build the "find element" preamble for an action that accepts EITHER ref OR
 *  selector. Sets `el` in the in-page scope; throws on miss.
 *
 *  When `snapshot_id` is provided (recommended), the resolver validates it
 *  matches `window.__omni_snapshot_id__` BEFORE looking up the ref — gives the
 *  agent a precise "snapshot superseded" error instead of a generic "ref is
 *  stale". */
export function findElJs(args) {
  const ref = typeof args.ref === "number" ? args.ref : undefined;
  const snapshotId = typeof args.snapshot_id === "string" ? args.snapshot_id : undefined;
  const selector = typeof args.selector === "string" ? args.selector : "";
  if (ref !== undefined) {
    const idCheck = snapshotId
      ? `if (window.__omni_snapshot_id__ !== ${jsString(snapshotId)}) ` +
        `throw new Error('snapshot ' + ${jsString(snapshotId)} + ' was superseded by ' + (window.__omni_snapshot_id__ || '(none)') + ' — call browser_snapshot again'); `
      : "";
    return (
      idCheck +
      `const el = (window.__omni_refs__ && window.__omni_refs__.get(${jsNumber(ref)}))?.deref(); ` +
      // Distinguish no-snapshot / ref-missing / GC'd so the agent's retry is specific.
      `if (!window.__omni_refs__) throw new Error('no snapshot in this page — call browser_snapshot first'); ` +
      `if (!window.__omni_refs__.has(${jsNumber(ref)})) throw new Error('ref ' + ${jsNumber(ref)} + ' not in snapshot — call browser_snapshot again'); ` +
      `if (!el) throw new Error('ref ' + ${jsNumber(ref)} + ' was garbage-collected — call browser_snapshot again'); `
    );
  }
  return (
    `const el = document.querySelector(${jsString(selector)}); ` +
    `if (!el) throw new Error('selector not found: ' + ${jsString(selector)}); `
  );
}

/**
 * The page script for a standard action. With `live`, type checks
 * `omnigentLive()` (main's deadline check, in scope) after each step page code
 * can run in; the default output stays byte-for-byte what older apps send.
 */
export function buildBrowserActionScript(action, args = {}, { live = false } = {}) {
  if (!args || typeof args !== "object" || Array.isArray(args)) {
    throw new Error("Browser action arguments must be an object");
  }
  if (!["snapshot", "click", "type"].includes(action)) {
    throw new Error("Unsupported browser action");
  }
  if (action === "snapshot") return snapshotJs(args);
  const allowed = ["ref", "snapshot_id", "selector"];
  if (action === "type") allowed.push("text");
  if (Object.keys(args).some((key) => !allowed.includes(key))) {
    throw new Error("Unsupported browser action argument");
  }
  if (args.ref !== undefined && (!Number.isSafeInteger(args.ref) || args.ref <= 0)) {
    throw new Error("ref must be a positive integer");
  }
  if (args.ref === undefined && (typeof args.selector !== "string" || !args.selector)) {
    throw new Error("A ref or selector is required");
  }
  if (
    args.selector !== undefined &&
    (typeof args.selector !== "string" || args.selector.length > 4096)
  ) {
    throw new Error("selector must be a string of at most 4096 characters");
  }
  if (
    args.snapshot_id !== undefined &&
    (typeof args.snapshot_id !== "string" || args.snapshot_id.length > 128)
  ) {
    throw new Error("snapshot_id must be a string of at most 128 characters");
  }
  if (action === "type" && (typeof args.text !== "string" || args.text.length > 100000)) {
    throw new Error("text must be a string of at most 100000 characters");
  }
  if (action === "click") {
    return (
      `(() => { ${findElJs(args)} ` +
      `el.scrollIntoView({ block: 'center', inline: 'center' }); ` +
      `el.click(); return 'ok'; })()`
    );
  }
  const text = args.text;
  const check = live ? "omnigentLive(); " : "";
  return (
    `(() => { ${findElJs(args)} ` +
    `el.focus(); ${check}` +
    `const setter = Object.getOwnPropertyDescriptor(el.constructor.prototype, 'value')?.set; ` +
    `if (setter) setter.call(el, ${jsString(text)}); else el.value = ${jsString(text)}; ` +
    `${check}el.dispatchEvent(new Event('input', { bubbles: true })); ` +
    `${check}el.dispatchEvent(new Event('change', { bubbles: true })); ` +
    `return 'ok'; })()`
  );
}
