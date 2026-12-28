// Pure logic shared by the service worker, the content script and the tests.
(() => {
  const MINUTE = 60_000;
  const TOKEN = "[A-Za-z0-9_-]{22}";

  function newToken() {
    const bytes = crypto.getRandomValues(new Uint8Array(16));
    return btoa(String.fromCharCode(...bytes)).replace(/\+/g, "-").replace(/\//g, "_").replace(/=+$/, "");
  }

  /** Finds our token in a pixel URL, including Gmail's proxied form `https://ci3.google…#https://server/p/…`. */
  function tokenFromUrl(url, server) {
    if (!url || !server) return null;
    let text = url;
    try {
      text = decodeURIComponent(url);
    } catch {
      // Not percent-encoded: use it as it is.
    }
    const start = text.indexOf(`${server}/p/`);
    if (start < 0) return null;
    return new RegExp(`^/p/(${TOKEN})/`).exec(text.slice(start + server.length))?.[1] ?? null;
  }

  function normalizeSubject(subject) {
    let text = (subject ?? "").replace(/\s+/g, " ").trim().toLowerCase();
    while (/^(re|r|fwd?|i|aw|wg|tr|rif)\s*:\s*/.test(text)) text = text.replace(/^\w+\s*:\s*/, "");
    return text;
  }

  /** Gmail's 64-bit hexadecimal ids carry the creation time in milliseconds above bit 20. */
  function idTime(hexId) {
    if (!/^[0-9a-f]{12,16}$/i.test(hexId ?? "")) return null;
    return Number(BigInt(`0x${hexId}`) >> 20n);
  }

  const newest = (records) => records.reduce((a, b) => (!a || b.sentAt > a.sentAt ? b : a), null);

  /**
   * Finds the tracked message for a row of the message list. A known thread id decides.
   * Otherwise, in Sent only, subject and recipient do, and the nearest in time wins.
   */
  function matchRow(row, records, inSent) {
    const linked = records.filter((r) => r.threadId && r.threadId === row.threadId);
    if (linked.length) return newest(linked);
    if (!inSent) return null;
    const startedAt = idTime(row.threadId);
    // Gmail shows "(no subject)", in the user's language, for an empty one.
    const sameSubject = (r) =>
      r.subject.trim() ? normalizeSubject(r.subject) === normalizeSubject(row.subject) : /^\(.*\)$/.test(row.subject);
    const distance = (r) => (startedAt === null ? -r.sentAt : Math.abs(r.sentAt - startedAt));
    return (
      records
        .filter((r) => !r.threadId)
        .filter(sameSubject)
        .filter((r) => r.to.some((address) => row.emails.includes(address)))
        .filter((r) => startedAt === null || startedAt <= r.sentAt + 5 * MINUTE)
        .sort((a, b) => distance(a) - distance(b))[0] ?? null
    );
  }

  /** True when a message written by one of the recipients follows the tracked one. */
  function hasReply(record, messages) {
    return messages.some((m) => record.to.includes(m.from) && (idTime(m.id) ?? 0) > record.sentAt);
  }

  function displayStatus(record) {
    if (record.repliedAt) return "replied";
    return record.verdict?.status ?? "none";
  }

  const api = { newToken, tokenFromUrl, normalizeSubject, idTime, matchRow, hasReply, displayStatus };
  globalThis.GlassyLib = api;
  if (typeof module !== "undefined") module.exports = api;
})();
