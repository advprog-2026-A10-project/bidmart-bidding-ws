import assert from "node:assert/strict";
import test from "node:test";

import {
  asNumber,
  isTerminalStatus,
  parseAuctionId,
  parseIncomingMessage,
  snapshotsEqual,
  toIsoString,
} from "../src/realtime-utils.mjs";

test("parseAuctionId trims valid values and rejects empty/non-string", () => {
  assert.equal(parseAuctionId("  auction-1 "), "auction-1");
  assert.equal(parseAuctionId(""), null);
  assert.equal(parseAuctionId("   "), null);
  assert.equal(parseAuctionId(null), null);
  assert.equal(parseAuctionId(123), null);
});

test("asNumber converts finite values and falls back to zero", () => {
  assert.equal(asNumber("42"), 42);
  assert.equal(asNumber(3.14), 3.14);
  assert.equal(asNumber("not-a-number"), 0);
  assert.equal(asNumber(Number.NaN), 0);
  assert.equal(asNumber(Number.POSITIVE_INFINITY), 0);
});

test("toIsoString returns ISO string from Date and parseable timestamp", () => {
  const date = new Date("2026-01-01T00:00:00.000Z");
  assert.equal(toIsoString(date), "2026-01-01T00:00:00.000Z");
  assert.equal(toIsoString("2026-01-01T00:00:00.000Z"), "2026-01-01T00:00:00.000Z");
});

test("snapshotsEqual compares only realtime-relevant fields", () => {
  const base = {
    id: "a1",
    currentPrice: 1200,
    bidCount: 8,
    status: "ACTIVE",
    endsAt: "2026-01-01T00:00:00.000Z",
    extensionCount: 1,
    winnerId: null,
    winnerName: null,
    highestBidderAlias: "ANON",
    listingId: "l1",
  };
  const same = { ...base, listingId: "different-but-ignored" };
  const changed = { ...base, bidCount: 9 };

  assert.equal(snapshotsEqual(base, same), true);
  assert.equal(snapshotsEqual(base, changed), false);
});

test("isTerminalStatus recognizes terminal lifecycle values", () => {
  assert.equal(isTerminalStatus("WON"), true);
  assert.equal(isTerminalStatus("UNSOLD"), true);
  assert.equal(isTerminalStatus("CLOSED"), true);
  assert.equal(isTerminalStatus("ACTIVE"), false);
});

test("parseIncomingMessage returns object payload or null for invalid input", () => {
  assert.deepEqual(parseIncomingMessage('{"type":"ping"}'), { type: "ping" });
  assert.equal(parseIncomingMessage("[]"), null);
  assert.equal(parseIncomingMessage('"hello"'), null);
  assert.equal(parseIncomingMessage("not json"), null);
  assert.equal(parseIncomingMessage(Buffer.from("x")), null);
});
