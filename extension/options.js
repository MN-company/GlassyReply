const $ = (id) => document.getElementById(id);
const t = (key) => chrome.i18n.getMessage(key);

document.documentElement.lang = chrome.i18n.getUILanguage();
for (const el of document.querySelectorAll("[data-i18n]")) el.textContent = t(el.dataset.i18n);
if (!chrome.notifications) document.querySelector('[data-i18n="notify_label"]').textContent = t("notify_label_badge");

chrome.storage.local.get("settings").then(({ settings = {} }) => {
  $("server").value = settings.server ?? "";
  $("key").value = settings.key ?? "";
  $("trackByDefault").checked = settings.trackByDefault ?? true;
  $("notify").checked = settings.notify ?? true;
});

function show(message, isError) {
  $("result").textContent = message;
  $("result").classList.toggle("error", isError);
}

async function testConnection(server, key) {
  let response;
  try {
    response = await fetch(`${server}/api/ping`, {
      headers: { authorization: `Bearer ${key}` },
      signal: AbortSignal.timeout(15_000),
    });
  } catch {
    return "error_unreachable";
  }
  if (response.status === 401) return "error_key";
  return response.ok ? null : "error_server";
}

$("form").addEventListener("submit", async (event) => {
  event.preventDefault();
  const server = new URL($("server").value).origin;
  const key = $("key").value.trim();
  // Must come first: Chrome only shows the prompt in direct response to the click.
  if (!(await chrome.permissions.request({ origins: [`${server}/*`] }))) return show(t("error_permission"), true);

  const error = await testConnection(server, key);
  if (error) return show(t(error), true);
  await chrome.storage.local.set({
    settings: { server, key, trackByDefault: $("trackByDefault").checked, notify: $("notify").checked },
  });
  $("server").value = server;
  show(t("saved"), false);
});
