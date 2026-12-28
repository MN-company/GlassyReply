(() => {
  const lib = GlassyLib;
  const gmail = GlassyGmail;
  const t = (key, ...args) => chrome.i18n.getMessage(key, args.map(String));

  const GLYPHS = { none: "○", prefetched: "◐", opened: "●", replied: "↩", undeterminable: "?" };
  /** A compose still open after this long was not sent (missing recipient, dismissed warning). */
  const SENT_CHECK_MS = 4000;
  /** Removing a pixel this young means the send was undone, not that an old message is quoted. */
  const UNDO_WINDOW_MS = 2 * 60_000;

  let settings = { server: "", trackByDefault: true };
  let messages = {};
  const enabledByBody = new WeakMap();
  const armed = new WeakMap();
  const reportedImages = new WeakSet();

  /** After an extension update the old content script loses its connection: do nothing then. */
  const tell = (message) => {
    if (chrome.runtime?.id) chrome.runtime.sendMessage(message).catch(() => {});
  };
  const isEnabled = (body) => enabledByBody.get(body) ?? settings.trackByDefault;
  const mine = () => Object.values(messages).filter((r) => !r.account || r.account === gmail.account());

  // ---- Sending -------------------------------------------------------------

  /** Three ways to load an image, because clients differ in which ones they honour. */
  function pixelMarkup(token) {
    const url = (layer) => `${settings.server}/p/${token}/${layer}.png`;
    const make = (tag, attributes, ...children) => {
      const el = document.createElement(tag);
      for (const [name, value] of Object.entries(attributes)) el.setAttribute(name, value);
      el.append(...children);
      return el;
    };
    const image = (layer) => make("img", { src: url(layer), width: "2", height: "1", alt: "", style: "border:0" });
    const cell = make("td", { background: url("bg"), width: "2", height: "1", style: "padding:0;font-size:1px;line-height:1px" });
    return make(
      "div",
      { style: "line-height:1px;font-size:1px" },
      image("img"),
      make("picture", {}, make("source", { srcset: url("picture") }), image("picture")),
      make("table", { cellpadding: "0", cellspacing: "0", border: "0", role: "presentation" }, make("tbody", {}, make("tr", {}, cell))),
    );
  }

  const tokenOf = (el) => lib.tokenFromUrl(el.getAttribute("src") || el.getAttribute("srcset") || el.getAttribute("background"), settings.server);

  function stripPixels(body) {
    const removed = new Set();
    for (const el of body.querySelectorAll("img[src], source[srcset], [background]")) {
      const token = tokenOf(el);
      if (!token) continue;
      removed.add(token);
      (el.closest("table[role=presentation]") ?? el).remove();
    }
    return removed;
  }

  /** Runs just before Gmail reads the message, on the event that triggers the send. */
  function beforeSend(compose) {
    if (!compose || !settings.server) return;
    const { body } = compose;
    if (armed.has(body)) return;

    for (const token of stripPixels(body)) {
      if (Date.now() - (messages[token]?.sentAt ?? 0) < UNDO_WINDOW_MS) tell({ type: "discard", id: token });
    }
    if (!isEnabled(body)) return;

    const record = { id: lib.newToken(), sentAt: Date.now(), account: gmail.account(), ...gmail.composeDetails(compose) };
    gmail.insertAfterText(body, pixelMarkup(record.id));
    body.dispatchEvent(new InputEvent("input", { bubbles: true }));
    messages[record.id] = record;
    tell({ type: "sent", record });

    armed.set(body, record.id);
    setTimeout(() => {
      armed.delete(body);
      if (body.isConnected && body.offsetParent !== null && stripPixels(body).has(record.id)) {
        tell({ type: "discard", id: record.id });
      }
    }, SENT_CHECK_MS);
  }

  // Gmail acts on mouse and key events itself, so these listen first, in the capture phase.
  addEventListener("mousedown", (e) => {
    const button = e.button === 0 && gmail.sendButtonAt(e.target);
    if (button) beforeSend(gmail.composeOf(button));
  }, true);
  addEventListener("keydown", (e) => {
    const button = gmail.sendButtonAt(e.target);
    if (button && (e.key === "Enter" || e.key === " ")) beforeSend(gmail.composeOf(button));
    else if (e.key === "Enter" && (e.ctrlKey || e.metaKey)) beforeSend(gmail.composeAround(e.target));
  }, true);

  // ---- The sender's own views ----------------------------------------------

  function reportOwnViews(root) {
    if (!settings.server || root.nodeType !== 1) return;
    const images = root.matches("img") ? [root] : root.querySelectorAll("img");
    for (const img of images) {
      const src = img.getAttribute("src") ?? "";
      // Images pointing straight at the server are the ones we add; the browser rule blocks them.
      if (src.startsWith(settings.server) || reportedImages.has(img)) continue;
      const token = lib.tokenFromUrl(src, settings.server);
      if (!token) continue;
      reportedImages.add(img);
      const threadId = img.closest('[role="main"]') && !img.closest(".gmail_quote") ? gmail.openThread()?.id : null;
      tell({ type: "own-view", id: token, threadId: threadId ?? null });
    }
  }

  // ---- Drawing -------------------------------------------------------------

  const formatTime = (time) =>
    new Intl.DateTimeFormat(chrome.i18n.getUILanguage(), { dateStyle: "medium", timeStyle: "short" }).format(time);

  function describe(record) {
    const status = lib.displayStatus(record);
    if (status !== "opened") return t(`status_${status}`);
    const { opens, lastOpenAt } = record.verdict;
    return opens > 1 ? t("status_opened_many", opens, formatTime(lastOpenAt)) : t("status_opened", formatTime(lastOpenAt));
  }

  function drawBadge(slot, record) {
    let badge = slot.querySelector(":scope > .glassy-badge");
    if (!record) return badge?.remove();
    if (!badge) {
      badge = document.createElement("span");
      badge.className = "glassy-badge";
      badge.setAttribute("role", "img");
      slot.prepend(badge);
    }
    const status = lib.displayStatus(record);
    const label = describe(record);
    if (badge.dataset.status === status && badge.title === label) return;
    badge.dataset.status = status;
    badge.textContent = GLYPHS[status];
    badge.title = label;
    badge.setAttribute("aria-label", label);
  }

  function drawRows() {
    const records = mine();
    if (!records.length) return;
    const inSent = gmail.inSent();
    for (const row of gmail.rows()) {
      if (!row.slot) continue;
      const record = lib.matchRow(row, records, inSent);
      if (record && !record.threadId && row.threadId) {
        record.threadId = row.threadId;
        tell({ type: "link", id: record.id, threadId: row.threadId });
      }
      // Outside Sent, a row lists who wrote in the thread, so a recipient there has answered.
      if (record && !inSent && !record.repliedAt) {
        const from = row.emails.find((address) => record.to.includes(address));
        if (from && lib.hasReply(record, [{ id: row.lastMessageId, from }]) && isFirstInThread(record, records)) markReplied(record);
      }
      drawBadge(row.slot, record);
    }
  }

  /** In a thread with earlier tracked messages the recipient may have answered one of those instead. */
  const isFirstInThread = (record, records) => record.startsThread && !records.some((r) => r !== record && r.threadId === record.threadId);

  function markReplied(record) {
    record.repliedAt = Date.now();
    tell({ type: "replied", id: record.id });
  }

  function checkOpenThread() {
    const thread = gmail.openThread();
    if (!thread) return;
    for (const record of mine()) {
      if (record.threadId === thread.id && !record.repliedAt && lib.hasReply(record, thread.messages)) markReplied(record);
    }
  }

  const EYE = "M12 5C6.5 5 2.7 9 1.5 12 2.7 15 6.5 19 12 19s9.3-4 10.5-7C21.3 9 17.5 5 12 5Zm0 11a4 4 0 1 1 0-8 4 4 0 0 1 0 8Z";

  function drawToggles() {
    for (const sendButton of gmail.sendButtons()) {
      const compose = gmail.composeOf(sendButton);
      const host = sendButton.closest("td") ?? sendButton.parentElement;
      if (!compose || host.parentElement.querySelector(".glassy-toggle")) continue;

      const button = document.createElement("button");
      button.type = "button";
      button.className = "glassy-toggle";
      const svg = document.createElementNS("http://www.w3.org/2000/svg", "svg");
      svg.setAttribute("viewBox", "0 0 24 24");
      svg.setAttribute("aria-hidden", "true");
      const path = document.createElementNS("http://www.w3.org/2000/svg", "path");
      path.setAttribute("d", EYE);
      svg.append(path);
      button.append(svg);

      const refresh = () => {
        const on = Boolean(settings.server) && isEnabled(compose.body);
        button.setAttribute("aria-pressed", String(on));
        button.title = t(!settings.server ? "toggle_setup" : on ? "toggle_on" : "toggle_off");
        button.setAttribute("aria-label", button.title);
      };
      button.addEventListener("click", () => {
        if (!settings.server) return tell({ type: "open-options" });
        enabledByBody.set(compose.body, !isEnabled(compose.body));
        refresh();
      });
      refresh();

      const cell = host.tagName === "TD" ? document.createElement("td") : null;
      cell?.append(button);
      host.after(cell ?? button);
    }
  }

  let drawTimer = null;
  function scheduleDraw() {
    drawTimer ??= setTimeout(() => {
      drawTimer = null;
      if (!chrome.runtime?.id) return;
      drawToggles();
      checkOpenThread();
      drawRows();
    }, 200);
  }

  // ---- Start ---------------------------------------------------------------

  async function start() {
    const stored = await chrome.storage.local.get(["settings", "messages"]);
    settings = { ...settings, ...stored.settings };
    messages = stored.messages ?? {};

    chrome.storage.onChanged.addListener((changes) => {
      if (changes.settings) {
        settings = { ...settings, ...changes.settings.newValue };
        document.querySelectorAll(".glassy-toggle").forEach((el) => el.remove());
      }
      if (changes.messages) messages = changes.messages.newValue ?? {};
      scheduleDraw();
    });

    new MutationObserver((mutations) => {
      for (const m of mutations) {
        if (m.type === "attributes") reportOwnViews(m.target);
        else m.addedNodes.forEach(reportOwnViews);
      }
      scheduleDraw();
    }).observe(document.documentElement, { childList: true, subtree: true, attributes: true, attributeFilter: ["src"] });

    reportOwnViews(document.documentElement);
    scheduleDraw();
    addEventListener("hashchange", scheduleDraw);
    addEventListener("focus", () => tell({ type: "refresh" }));
  }

  start();
})();
