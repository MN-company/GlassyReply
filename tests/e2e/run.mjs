// Real extension, real tracker (wrangler dev), fake Gmail page. Takes about a minute.
// With SAFARI_MODE=1 Chromium runs without the APIs that Safari lacks. It is not a test in Safari.
import assert from "node:assert/strict";
import { execFileSync, spawn } from "node:child_process";
import { cpSync, mkdtempSync, readFileSync, rmSync, writeFileSync } from "node:fs";
import { createRequire } from "node:module";
import { tmpdir } from "node:os";
import { join } from "node:path";

const { chromium } = createRequire(import.meta.url)("playwright");
const root = new URL("../..", import.meta.url).pathname;
const work = mkdtempSync(join(tmpdir(), "glassy-"));
const SAFARI = process.env.SAFARI_MODE === "1";
const PORT = SAFARI ? 8798 : 8799, SERVER = `http://localhost:${PORT}`, KEY = "e2e-key";
const GMAIL_OPEN = "Mozilla/5.0 (Windows NT 5.1; rv:11.0) Gecko Firefox/11.0 (via ggpht.com GoogleImageProxy)";
const GMAIL_PREFETCH = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/42.0.2311.135 Safari/537.36 Edge/12.246 Mozilla/5.0";
const sleep = (ms) => new Promise((r) => setTimeout(r, ms));
async function until(what, check, ms = 15000) {
  for (const end = Date.now() + ms; Date.now() < end; await sleep(200)) {
    const value = await check().catch(() => null);
    if (value) return value;
  }
  throw new Error(`timed out: ${what}`);
}
const ok = (name) => console.log(`ok - ${name}`);
const hit = (url, ua) => fetch(url, { headers: { "user-agent": ua } });
const events = async (id) =>
  (await (await fetch(`${SERVER}/api/events/${id}`, { headers: { authorization: `Bearer ${KEY}` } })).json()).events;

const state = join(work, "d1"), tracker = join(root, "tracker");
execFileSync("npx", ["wrangler", "d1", "migrations", "apply", "glassyreply-tracker", "--local", "--persist-to", state], { cwd: tracker, stdio: "pipe", env: { ...process.env, CI: "1" } });
const server = spawn("npx", ["wrangler", "dev", "--port", String(PORT), "--inspector-port", String(PORT + 100), "--persist-to", state, "--var", `API_KEY:${KEY}`], { cwd: tracker, stdio: "pipe", detached: true });
let context;
try {
  await until("server", async () => (await fetch(`${SERVER}/nothing`)).status === 404, 40000);
  assert.equal((await fetch(`${SERVER}/api/ping`)).status, 401);
  assert.equal((await fetch(`${SERVER}/api/ping`, { headers: { authorization: `Bearer ${KEY}` } })).status, 200);
  ok("server requires the key");

  // The permission prompt cannot be clicked in a test, so the copy has the host built in.
  const ext = join(work, "ext");
  cpSync(join(root, "extension"), ext, { recursive: true });
  const manifest = JSON.parse(readFileSync(join(ext, "manifest.json")));
  manifest.host_permissions.push("http://localhost/*");
  if (SAFARI) manifest.permissions = manifest.permissions.filter((p) => p !== "notifications");
  writeFileSync(join(ext, "manifest.json"), JSON.stringify(manifest));
  context = await chromium.launchPersistentContext(join(work, "profile"), {
    channel: "chromium", headless: true, args: [`--disable-extensions-except=${ext}`, `--load-extension=${ext}`],
  });
  const worker = context.serviceWorkers()[0] ?? (await context.waitForEvent("serviceworker"));
  const extensionId = new URL(worker.url()).host;
  const stored = () => worker.evaluate(async () => Object.values((await chrome.storage.local.get("messages")).messages ?? {}));

  const options = await context.newPage();
  await options.goto(`chrome-extension://${extensionId}/options.html`);
  await options.fill("#server", `${SERVER}/`);
  await options.fill("#key", "wrong");
  await options.click("button");
  await options.waitForSelector("#result.error:not(:empty)");
  await options.fill("#key", KEY);
  await options.click("button");
  await options.waitForSelector("#result:not(.error):not(:empty)");
  if (process.env.SHOTS) await options.screenshot({ path: join(process.env.SHOTS, "options.png") });
  ok("options reject a wrong key and accept the right one");

  await context.route("https://mail.google.com/**", (r) => r.fulfill({ contentType: "text/html", path: join(root, "tests/e2e/fake-gmail.html") }));
  // Google's image proxy: strips the fragment the browser never sends, so the test passes it on by hand.
  let proxied = null;
  await context.route("https://ci3.googleusercontent.com/**", async (r) => {
    if (proxied) await hit(proxied, GMAIL_OPEN);
    await r.fulfill({ contentType: "image/png", body: "" });
  });
  const page = await context.newPage();
  await page.goto("https://mail.google.com/mail/u/0/#sent");

  const count = () => page.evaluate(() => sent.length);
  const lastHtml = () => page.evaluate(() => sent.at(-1).html);
  const send = async (to, subject, how = "click") => {
    await page.evaluate(([a, b]) => compose(a, b), [to, subject]);
    await page.waitForSelector(".glassy-toggle");
    if (how === "off") await page.click(".glassy-toggle");
    if (how === "keyboard") { await page.click("[role=textbox]"); await page.keyboard.press("Control+Enter"); }
    else await page.click(".aoO");
    const n = await count();
    return n;
  };

  await send("mario@example.com", "Preventivo");
  const html = await lastHtml();
  const id = /\/p\/([\w-]{22})\/img\.png/.exec(html)?.[1];
  assert.ok(id && html.includes(`${id}/picture.png`) && html.includes(`${id}/bg.png`), "all layers present");
  assert.ok(!/glassy|sent with/i.test(html), "no visible trace");
  ok("click on Send adds the pixel, with no signature");

  await send("anna@example.com", "Contratto", "keyboard");
  assert.match(await lastHtml(), /\/p\/[\w-]{22}\/img\.png/);
  ok("Ctrl+Enter adds the pixel");
  await send("luca@example.com", "Privata", "off");
  assert.doesNotMatch(await lastHtml(), /\/p\//);
  ok("the toggle turns tracking off for one email");

  await page.evaluate(() => {
    compose("quote@example.com", "Re: Lunga");
    document.querySelector("[role=textbox]").insertAdjacentHTML("beforeend",
      '<div class="gmail_signature">Me</div><div class="gmail_quote">old text</div>');
  });
  await page.click(".aoO");
  const quoted = await lastHtml();
  assert.ok(quoted.indexOf("Hello") < quoted.indexOf("/p/") && quoted.lastIndexOf("/p/") < quoted.indexOf("gmail_signature"));
  await page.evaluate(() => { sent.pop(); list(); });
  const quotedId = /\/p\/([\w-]{22})\//.exec(quoted)[1];
  await until("quoted record", async () => (await stored()).some((r) => r.id === quotedId));
  await worker.evaluate(async (id) => {
    const { messages } = await chrome.storage.local.get("messages");
    delete messages[id];
    await chrome.storage.local.set({ messages });
  }, quotedId);
  ok("in a reply the pixel sits above the signature and the quote");

  await page.evaluate(() => { compose("x@example.com", "Blocked"); document.querySelector(".compose").dataset.blockSend = "1"; });
  await page.click(".aoO");
  await until("pixel removed", () => page.evaluate(() => !document.querySelector("[role=textbox]").innerHTML.includes("/p/")), 8000);
  await until("record dropped", async () => (await stored()).length === 2);
  await page.evaluate(() => document.querySelector(".compose").remove());
  ok("a send that does not go through leaves nothing behind");

  const records = await stored();
  const mario = records.find((r) => r.to[0] === "mario@example.com"), anna = records.find((r) => r.to[0] === "anna@example.com");
  assert.equal(mario.id, id);
  assert.equal(mario.account, "me@example.com");
  assert.equal((await events(id)).length, 0);
  ok("composing does not trigger the pixel");
  await until("rows linked", async () => (await stored()).every((r) => r.threadId));
  assert.equal(await page.locator(".glassy-badge").count(), 2);
  assert.equal(await page.locator('.glassy-badge[data-status="none"]').count(), 2);
  ok("Sent shows a mark on tracked emails only");

  // Mario's Gmail prefetches, then he opens it. Anna's only prefetches, and I look at my own copy.
  // The server ignores the first 5 seconds, when Gmail has not delivered the message yet.
  await sleep(Math.max(0, anna.sentAt + 6000 - Date.now()));
  const pixel = (r, layer) => `${SERVER}/p/${r.id}/${layer}.png`;
  await hit(pixel(mario, "img"), GMAIL_PREFETCH);
  await hit(pixel(mario, "img"), GMAIL_OPEN);
  await hit(pixel(mario, "picture"), GMAIL_OPEN);
  await hit(pixel(anna, "img"), GMAIL_PREFETCH);
  proxied = pixel(anna, "img");
  await page.evaluate(() => openThread(1));
  await until("own view stored", async () => (await events(anna.id)).some((e) => e.kind === "proxy_open"));
  proxied = null;
  await page.evaluate(() => list());
  await sleep(31000);
  await options.evaluate(() => chrome.runtime.sendMessage({ type: "refresh" }));
  await page.waitForSelector('.glassy-badge[data-status="opened"]', { timeout: 10000 });
  await page.waitForSelector('.glassy-badge[data-status="prefetched"]', { timeout: 10000 });
  const after = await stored();
  assert.equal(after.find((r) => r.id === mario.id).verdict.opens, 1);
  assert.equal(after.find((r) => r.id === anna.id).verdict.status, "prefetched");
  ok("a real open counts once; prefetch and my own view do not");
  if (SAFARI) {
    assert.equal(await worker.evaluate(() => chrome.action.getBadgeText({})), "1");
    await page.evaluate(() => dispatchEvent(new Event("focus")));
    await until("badge cleared", async () => (await worker.evaluate(() => chrome.action.getBadgeText({}))) === "");
    ok("the toolbar icon counts one opened email, then clears");
  } else {
    const notices = await worker.evaluate(() => chrome.notifications.getAll());
    assert.deepEqual(Object.keys(notices), [mario.id]);
    ok("one notification, for the opened email");
  }

  await page.evaluate(() => { reply(1); openThread(1); });
  await until("reply", async () => (await stored()).find((r) => r.id === anna.id).repliedAt);
  await page.evaluate(() => list());
  await page.waitForSelector('.glassy-badge[data-status="replied"]');
  if (process.env.SHOTS) {
    await page.evaluate(() => compose("sara@example.com", "Nuova"));
    await page.waitForSelector(".glassy-toggle");
    await page.screenshot({ path: join(process.env.SHOTS, "gmail.png") });
  }
  ok("a reply is recognised");
  console.log("all passed");
} finally {
  await context?.close();
  process.kill(-server.pid);
  rmSync(work, { recursive: true, force: true });
}
