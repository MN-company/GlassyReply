importScripts("lib.js");

const DAY = 86_400_000;
const KEEP_DAYS = 180;
const POLL_DAYS = 30;
/** The server accepts at most this many ids per request. */
const STATUS_BATCH = 90;
const BLOCK_RULE_ID = 1;

// Every read-modify-write goes through this chain, so two messages cannot overwrite each other.
let chain = Promise.resolve();
function exclusive(task) {
  const result = chain.then(task);
  chain = result.catch((error) => console.warn("GlassyReply:", error));
  return result;
}

async function load() {
  const { settings = {}, messages = {}, queue = [] } = await chrome.storage.local.get(["settings", "messages", "queue"]);
  return { settings: { server: "", key: "", notify: true, ...settings }, messages, queue };
}

async function call(settings, path, body) {
  const response = await fetch(`${settings.server}/api/${path}`, {
    method: "POST",
    headers: { "content-type": "application/json", authorization: `Bearer ${settings.key}` },
    body: JSON.stringify(body),
    signal: AbortSignal.timeout(15_000),
  });
  if (!response.ok) throw new Error(`${path}: HTTP ${response.status}`);
  return response.json();
}

/** Sends queued reports in order and keeps the ones that failed for the next attempt. */
async function flushQueue() {
  const { settings, queue } = await load();
  if (!settings.server || !queue.length) return;
  let done = 0;
  try {
    for (const { path, id, at } of queue) {
      await call(settings, path, { id, ago: Math.max(0, Date.now() - at) });
      done++;
    }
  } finally {
    if (done) await chrome.storage.local.set({ queue: queue.slice(done) });
  }
}

async function enqueue(path, id) {
  const { queue } = await load();
  await chrome.storage.local.set({ queue: [...queue, { path, id, at: Date.now() }] });
}

async function update(id, change) {
  const { messages } = await load();
  if (!messages[id]) return;
  Object.assign(messages[id], change);
  await chrome.storage.local.set({ messages });
}

async function refresh({ all = false } = {}) {
  const { settings, messages } = await load();
  if (!settings.server) return;
  const maxAge = (all ? POLL_DAYS : 3) * DAY;
  const ids = Object.values(messages).filter((m) => Date.now() - m.sentAt < maxAge).map((m) => m.id);
  const opened = [];
  let changed = false;

  for (let i = 0; i < ids.length; i += STATUS_BATCH) {
    const { statuses } = await call(settings, "status", { ids: ids.slice(i, i + STATUS_BATCH) });
    for (const [id, verdict] of Object.entries(statuses)) {
      const record = messages[id];
      if (JSON.stringify(record.verdict) === JSON.stringify(verdict)) continue;
      record.verdict = verdict;
      changed = true;
      if (verdict.status === "opened" && !record.notified) {
        record.notified = true;
        if (!record.repliedAt) opened.push(record);
      }
    }
  }
  if (changed) await chrome.storage.local.set({ messages });
  if (settings.notify && opened.length) await announce(opened);
}

/** Safari has no notifications API, so there the toolbar icon counts the news instead. */
async function announce(records) {
  if (chrome.notifications) return records.forEach(notify);
  const count = Number(await chrome.action.getBadgeText({})) || 0;
  await chrome.action.setBadgeText({ text: String(count + records.length) });
}

function notify(record) {
  chrome.notifications.create(record.id, {
    type: "basic",
    iconUrl: "icons/128.png",
    title: chrome.i18n.getMessage("notification_title"),
    message: record.subject || chrome.i18n.getMessage("no_subject"),
    contextMessage: record.to.join(", "),
  });
}

async function prune() {
  const { messages } = await load();
  const kept = Object.fromEntries(Object.entries(messages).filter(([, m]) => Date.now() - m.sentAt < KEEP_DAYS * DAY));
  if (Object.keys(kept).length !== Object.keys(messages).length) await chrome.storage.local.set({ messages: kept });
}

/** Stops the browser from loading our own pixel straight from the compose window. */
async function applyBlockRule() {
  const { settings } = await load();
  const addRules = settings.server
    ? [{
        id: BLOCK_RULE_ID,
        action: { type: "block" },
        condition: {
          regexFilter: `^${settings.server.replace(/[.]/g, "\\.")}/p/`,
          initiatorDomains: ["mail.google.com"],
          resourceTypes: ["image", "other"],
        },
      }]
    : [];
  await chrome.declarativeNetRequest.updateDynamicRules({ removeRuleIds: [BLOCK_RULE_ID], addRules });
}

const handlers = {
  async sent({ record }) {
    const { messages } = await load();
    messages[record.id] = { ...record, startsThread: !record.threadId };
    await chrome.storage.local.set({ messages });
    await enqueue("messages", record.id);
    await flushQueue();
  },
  async discard({ id }) {
    const { messages } = await load();
    delete messages[id];
    await chrome.storage.local.set({ messages });
  },
  async "own-view"({ id, threadId }) {
    const { messages } = await load();
    if (!messages[id]) return;
    if (threadId && !messages[id].threadId) await update(id, { threadId });
    await enqueue("self-views", id);
    await flushQueue();
  },
  link: ({ id, threadId }) => update(id, { threadId }),
  replied: ({ id }) => update(id, { repliedAt: Date.now() }),
  // Sent when the user comes back to Gmail, where the marks show the news.
  refresh: async () => {
    if (!chrome.notifications) await chrome.action.setBadgeText({ text: "" });
    await flushQueue();
    await refresh();
  },
  "open-options": () => chrome.runtime.openOptionsPage(),
};

chrome.runtime.onMessage.addListener((message, _sender, respond) => {
  const handler = handlers[message.type];
  if (!handler) return false;
  exclusive(() => handler(message)).catch(() => {}).finally(() => respond());
  return true;
});

chrome.alarms.onAlarm.addListener(({ name }) => {
  exclusive(async () => {
    await flushQueue();
    await refresh({ all: name === "full" });
    if (name === "full") await prune();
  }).catch(() => {});
});

chrome.storage.onChanged.addListener((changes) => {
  if (changes.settings) exclusive(applyBlockRule).catch(() => {});
});

chrome.action.onClicked.addListener(() => chrome.runtime.openOptionsPage());

chrome.notifications?.onClicked.addListener(async (id) => {
  const { messages } = await load();
  const threadId = messages[id]?.threadId;
  chrome.notifications.clear(id);
  await chrome.tabs.create({ url: `https://mail.google.com/mail/#sent${threadId ? `/${threadId}` : ""}` });
});

// Checked on every start, because Safari forgets alarms when it quits.
for (const [name, periodInMinutes] of [["recent", 1], ["full", 30]]) {
  chrome.alarms.get(name).then((alarm) => alarm ?? chrome.alarms.create(name, { periodInMinutes }));
}

chrome.runtime.onInstalled.addListener(({ reason }) => {
  if (reason === "install") chrome.runtime.openOptionsPage();
});
