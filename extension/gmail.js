// Everything that depends on Gmail's markup lives here. If Gmail changes, this is the file to fix.
globalThis.GlassyGmail = (() => {
  const BODY = 'div[contenteditable="true"][role="textbox"], div[contenteditable="true"][g_editable="true"]';
  const SEND = 'div[role="button"].aoO';
  const ROW = "tr.zA";

  const emailsIn = (root, skip) => {
    const found = new Set();
    for (const el of root.querySelectorAll("[email], [data-hovercard-id]")) {
      if (skip?.contains(el)) continue;
      const value = (el.getAttribute("email") || el.getAttribute("data-hovercard-id") || "").toLowerCase();
      if (/^[^\s@]+@[^\s@]+$/.test(value)) found.add(value);
    }
    return [...found];
  };

  /** Nearest ancestor of `el` that contains `selector`, never climbing past the page's main areas. */
  const ancestorWith = (el, selector) => {
    for (let node = el.parentElement; node && node !== document.body; node = node.parentElement) {
      if (node.querySelector(selector)) return node;
      if (node.matches('[role="main"]')) return null;
    }
    return null;
  };

  const sendButtons = () => document.querySelectorAll(SEND);
  const sendButtonAt = (target) => target.closest?.(SEND) ?? null;

  /** The compose that a send button belongs to. */
  function composeOf(sendButton) {
    const body = ancestorWith(sendButton, BODY)?.querySelector(BODY);
    return body ? { body, sendButton } : null;
  }

  function composeAround(target) {
    const body = target.closest?.(BODY);
    const near = body ?? target;
    const root = near.nodeType === 1 && ancestorWith(near, SEND);
    const sendButton = root?.querySelector(SEND);
    return sendButton ? composeOf(sendButton) : null;
  }

  function composeDetails({ body, sendButton }) {
    const root = ancestorWith(sendButton, 'input[name="subjectbox"]') ?? ancestorWith(sendButton, BODY);
    const thread = sendButton.closest('[role="main"]') ? openThread() : null;
    return {
      subject: root.querySelector('input[name="subjectbox"]')?.value || thread?.subject || "",
      to: emailsIn(root, body).filter((address) => address !== account()),
      threadId: thread?.id ?? null,
    };
  }

  /**
   * Adds the pixel right after the text just written. Gmail collapses quotes and signatures and
   * clips long messages, so anything placed below them may never be displayed.
   */
  function insertAfterText(body, element) {
    const tail = body.querySelector(".gmail_quote_container, .gmail_quote, .gmail_signature_prefix, .gmail_signature");
    if (tail) tail.before(element);
    else body.append(element);
  }

  function rows() {
    return [...document.querySelectorAll(ROW)].map((el) => ({
      el,
      threadId: el.querySelector("[data-legacy-thread-id]")?.getAttribute("data-legacy-thread-id") ?? null,
      lastMessageId: el.querySelector("[data-legacy-last-message-id]")?.getAttribute("data-legacy-last-message-id") ?? null,
      subject: el.querySelector(".bog")?.textContent.trim() ?? "",
      emails: emailsIn(el),
      slot: el.querySelector(".bog")?.parentElement ?? null,
    }));
  }

  function openThread() {
    const heading = document.querySelector('[role="main"] h2[data-legacy-thread-id]');
    if (!heading) return null;
    const messages = [...document.querySelectorAll('[role="main"] [data-legacy-message-id]')].map((el) => ({
      id: el.getAttribute("data-legacy-message-id"),
      from: (el.querySelector(".gD[email]") ?? el.querySelector("[email]"))?.getAttribute("email")?.toLowerCase() ?? "",
    }));
    return { id: heading.getAttribute("data-legacy-thread-id"), subject: heading.textContent.trim(), messages };
  }

  /** The signed-in address, which Gmail always puts last in the page title. */
  const account = () => document.title.match(/[^\s@]+@[^\s@]+\.[^\s@]+/g)?.at(-1)?.toLowerCase() ?? "";
  const inSent = () => location.hash.startsWith("#sent");

  return { sendButtons, sendButtonAt, composeOf, composeAround, composeDetails, insertAfterText, rows, openThread, account, inSent };
})();
