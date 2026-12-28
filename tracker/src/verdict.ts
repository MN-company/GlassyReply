import type { Kind } from "./classify.ts";

export interface TrackEvent {
  at: number;
  kind: Kind;
}

export type Status = "opened" | "undeterminable" | "prefetched" | "none";

export interface Verdict {
  status: Status;
  opens: number;
  firstOpenAt: number | null;
  lastOpenAt: number | null;
}

const SECOND = 1000;
const MINUTE = 60 * SECOND;

/** Wait this long before judging an event, so the extension can report "that was me". */
const SETTLE = 30 * SECOND;
/**
 * Gmail's proxy also fetches images while a message is being written (seen in a live test), and
 * its shortest "Undo send" delay is 5 seconds, so nobody can have opened the message before this.
 */
const DELIVERY_DELAY = 5 * SECOND;
/** Possible opens this close to one of the sender's own views belong to the sender. */
const SELF_BEFORE = 20 * SECOND;
const SELF_AFTER = 60 * SECOND;
/** Mail gateways fetch right after delivery; people do not. */
const SCANNER_WINDOW = 15 * SECOND;
/** Proton may prefetch around delivery with the same headers as an open. */
const AMBIGUOUS_WINDOW = 10 * MINUTE;
/** Fetches closer than this are one sitting. */
const SESSION_GAP = 10 * MINUTE;

function meaning(event: TrackEvent, sentAt: number): Exclude<Status, "none"> {
  const age = event.at - sentAt;
  switch (event.kind) {
    case "proxy_open":
      return "opened";
    case "direct":
      return age < SCANNER_WINDOW ? "prefetched" : "opened";
    case "ambiguous_proxy":
      return age < AMBIGUOUS_WINDOW ? "undeterminable" : "opened";
    case "automated":
      return "prefetched";
    case "preload_proxy":
    case "unknown":
      return "undeterminable";
  }
}

export function verdict(input: { sentAt: number; events: TrackEvent[]; selfViews: number[]; now: number }): Verdict {
  const { sentAt, selfViews, now } = input;
  const usable = input.events
    .filter((e) => now - e.at >= SETTLE)
    .filter((e) => e.kind === "automated" || e.at - sentAt >= DELIVERY_DELAY)
    .filter((e) => e.kind === "automated" || !selfViews.some((view) => e.at >= view - SELF_BEFORE && e.at <= view + SELF_AFTER))
    .sort((a, b) => a.at - b.at);

  const seen = new Set(usable.map((e) => meaning(e, sentAt)));
  const openTimes = usable.filter((e) => meaning(e, sentAt) === "opened").map((e) => e.at);
  const opens = openTimes.filter((at, i) => i === 0 || at - openTimes[i - 1] > SESSION_GAP).length;

  const status = (["opened", "undeterminable", "prefetched"] as const).find((s) => seen.has(s)) ?? "none";
  return { status, opens, firstOpenAt: openTimes[0] ?? null, lastOpenAt: openTimes.at(-1) ?? null };
}
