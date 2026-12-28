import assert from "node:assert/strict";
import { test } from "node:test";
import { classify, type Kind } from "../src/classify.ts";
import { verdict, type TrackEvent } from "../src/verdict.ts";

const WIN = "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) ";
const LINUX = "Mozilla/5.0 (X11; Linux x86_64) AppleWebKit/537.36 (KHTML, like Gecko) ";
const kind = (userAgent: string, rest: object = {}) =>
  classify({ userAgent, referer: "", fetchDest: "", purpose: "", asn: null, ...rest });

// Header strings from Chand et al., USENIX Security 2025, tables 7-9, unless noted.
test("classifies documented requests", () => {
  const gmailOpen = "Mozilla/5.0 (Windows NT 5.1; rv:11.0) Gecko Firefox/11.0 (via ggpht.com GoogleImageProxy)";
  const gmailPrefetch = `${WIN}Chrome/42.0.2311.135 Safari/537.36 Edge/12.246 Mozilla/5.0`;
  assert.equal(kind(gmailOpen), "proxy_open");
  assert.equal(kind(gmailPrefetch), "automated");
  assert.equal(kind(gmailPrefetch, { referer: "http://mail.google.com/" }), "automated");
  assert.equal(kind(`${LINUX}HeadlessChrome/128.0.6613.18 Safari/537.36`, { fetchDest: "iframe" }), "automated");
  assert.equal(kind("GoogleOther"), "automated");
  assert.equal(kind(`${WIN}Chrome/130.0.0.0 Safari/537.36`, { referer: "https://outlook.live.com/", fetchDest: "image" }), "direct");
  assert.equal(kind(`${WIN}Chrome/130.0.0.0 Safari/537.36`, { asn: 8075 }), "automated");
  assert.equal(kind(`${LINUX}Chrome/125.0.0.0 Safari/537.36`), "ambiguous_proxy");
  // Apple Mail Privacy Protection, observed by Word to the Wise.
  assert.equal(kind("Mozilla/5.0"), "preload_proxy");
  assert.equal(kind("YahooMailProxy; https://help.yahoo.com/kb/yahoo-mail-proxy-SLN28749.html"), "proxy_open");
  assert.equal(kind(""), "unknown");
  assert.equal(kind("curl/8.0"), "unknown");
});

const SENT = 1_800_000_000_000;
const S = 1000, MIN = 60 * S, HOUR = 60 * MIN;
const ev = (after: number, k: Kind): TrackEvent => ({ at: SENT + after, kind: k });
const run = (events: TrackEvent[], self: number[] = [], now = SENT + 48 * HOUR) =>
  verdict({ sentAt: SENT, events, selfViews: self.map((s) => SENT + s), now });

test("no events means no signal", () => {
  assert.deepEqual(run([]), { status: "none", opens: 0, firstOpenAt: null, lastOpenAt: null });
});

test("a Gmail prefetch alone is not an open, and a later proxy fetch is", () => {
  assert.equal(run([ev(5 * S, "automated")]).status, "prefetched");
  const both = run([ev(5 * S, "automated"), ev(HOUR, "proxy_open")]);
  assert.equal(both.status, "opened");
  assert.equal(both.opens, 1);
  assert.equal(both.firstOpenAt, SENT + HOUR);
});

test("several layers and refetches in one sitting count once", () => {
  const r = run([ev(HOUR, "proxy_open"), ev(HOUR + S, "proxy_open"), ev(HOUR + 9 * MIN, "proxy_open"), ev(5 * HOUR, "proxy_open")]);
  assert.equal(r.opens, 2);
  assert.equal(r.lastOpenAt, SENT + 5 * HOUR);
});

test("Apple preload stays undeterminable, a real open elsewhere wins", () => {
  assert.equal(run([ev(MIN, "preload_proxy")]).status, "undeterminable");
  assert.equal(run([ev(MIN, "preload_proxy"), ev(HOUR, "direct")]).status, "opened");
});

test("direct hits seconds after sending are treated as gateway scans", () => {
  assert.equal(run([ev(8 * S, "direct")]).status, "prefetched");
  assert.equal(run([ev(5 * MIN, "direct")]).status, "opened");
});

test("the ambiguous proxy counts only well after delivery", () => {
  assert.equal(run([ev(MIN, "ambiguous_proxy")]).status, "undeterminable");
  assert.equal(run([ev(HOUR, "ambiguous_proxy")]).status, "opened");
});

test("the sender's own views are discarded", () => {
  assert.equal(run([ev(HOUR, "proxy_open")], [HOUR + 2 * S]).status, "none");
  assert.equal(run([ev(HOUR, "proxy_open"), ev(3 * HOUR, "proxy_open")], [HOUR]).opens, 1);
  // A view of one's own copy says nothing about the recipient's prefetch.
  assert.equal(run([ev(5 * S, "automated"), ev(8 * S, "proxy_open")], [8 * S]).status, "prefetched");
});

test("fresh events wait until a self-view report could have arrived", () => {
  const events = [ev(HOUR, "proxy_open")];
  assert.equal(run(events, [], SENT + HOUR + 5 * S).status, "none");
  assert.equal(run(events, [], SENT + HOUR + 31 * S).status, "opened");
});

test("fetches before the message can have been delivered are ignored", () => {
  // Live Gmail test, 28 December 2026: two fetches while composing, the open 54 seconds after sending.
  const live = run([ev(-13 * S, "proxy_open"), ev(-10 * S, "proxy_open"), ev(54 * S, "proxy_open")]);
  assert.equal(live.opens, 1);
  assert.equal(live.firstOpenAt, SENT + 54 * S);
  assert.equal(run([ev(2 * S, "proxy_open")]).status, "none");
});
