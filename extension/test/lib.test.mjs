import assert from "node:assert/strict";
import { createRequire } from "node:module";
import { test } from "node:test";

const lib = createRequire(import.meta.url)("../lib.js");
const SERVER = "https://t.example.dev";
const HOUR = 3_600_000;
const T0 = 1_800_000_000_000;
const id = (time) => ((BigInt(time) << 20n) + 7n).toString(16);

test("tokens are unique, URL-safe and found in direct, proxied and encoded URLs", () => {
  const token = lib.newToken();
  assert.match(token, /^[A-Za-z0-9_-]{22}$/);
  assert.notEqual(token, lib.newToken());
  const url = `${SERVER}/p/${token}/img.png`;
  assert.equal(lib.tokenFromUrl(url, SERVER), token);
  assert.equal(lib.tokenFromUrl(`https://ci3.googleusercontent.com/meips/abc=s0-d-e1-ft#${url}`, SERVER), token);
  assert.equal(lib.tokenFromUrl(`https://proxy.example/?u=${encodeURIComponent(url)}`, SERVER), token);
  assert.equal(lib.tokenFromUrl(`https://other.example/p/${token}/img.png`, SERVER), null);
  assert.equal(lib.tokenFromUrl(url, ""), null);
});

test("subjects ignore reply and forward prefixes", () => {
  assert.equal(lib.normalizeSubject("Re: R:  Preventivo  2026"), "preventivo 2026");
  assert.equal(lib.normalizeSubject("Report: Q4"), "report: q4");
});

const record = (over) => ({ id: "a", sentAt: T0, subject: "Preventivo", to: ["mario@x.it"], threadId: null, ...over });
const row = (over) => ({ threadId: id(T0 - 1000), subject: "Preventivo", emails: ["mario@x.it"], ...over });

test("a row matches by thread id anywhere, by content only in Sent", () => {
  const linked = record({ threadId: id(T0 - 1000), subject: "changed" });
  assert.equal(lib.matchRow(row(), [linked], false), linked);
  const loose = record();
  assert.equal(lib.matchRow(row(), [loose], true), loose);
  assert.equal(lib.matchRow(row(), [loose], false), null);
  assert.equal(lib.matchRow(row({ emails: ["anna@x.it"] }), [loose], true), null);
  assert.equal(lib.matchRow(row({ subject: "Altro" }), [loose], true), null);
});

test("identical emails go to the nearest row in time", () => {
  const first = record({ id: "first" });
  const second = record({ id: "second", sentAt: T0 + 5 * HOUR });
  assert.equal(lib.matchRow(row({ threadId: id(T0 + 5 * HOUR - 2000) }), [first, second], true).id, "second");
  assert.equal(lib.matchRow(row(), [first, second], true).id, "first");
});

test("an empty subject matches Gmail's placeholder only", () => {
  const empty = record({ subject: "" });
  assert.equal(lib.matchRow(row({ subject: "(nessun oggetto)" }), [empty], true), empty);
  assert.equal(lib.matchRow(row(), [empty], true), null);
});

test("a reply must come from a recipient and after the message", () => {
  assert.equal(lib.hasReply(record(), [{ id: id(T0 + HOUR), from: "mario@x.it" }]), true);
  assert.equal(lib.hasReply(record(), [{ id: id(T0 - HOUR), from: "mario@x.it" }]), false);
  assert.equal(lib.hasReply(record(), [{ id: id(T0 + HOUR), from: "anna@x.it" }]), false);
});
