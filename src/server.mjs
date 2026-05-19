import { createServer } from "node:http";
import process from "node:process";

import dotenv from "dotenv";
import pg from "pg";
import { WebSocketServer } from "ws";
import {
  asNumber,
  isTerminalStatus,
  parseAuctionId,
  parseIncomingMessage,
  snapshotsEqual,
  toIsoString,
} from "./realtime-utils.mjs";

dotenv.config();

const { Pool } = pg;

const config = {
  host: process.env.WS_SERVER_HOST?.trim() || "0.0.0.0",
  port: Number(process.env.WS_SERVER_PORT || "8080"),
  pollIntervalMs: Number(process.env.WS_POLL_INTERVAL_MS || "2000"),
  heartbeatMs: Number(process.env.WS_HEARTBEAT_MS || "30000"),
  databaseUrl:
    process.env.CORE_DATABASE_URL?.trim() || process.env.APP_DATABASE_URL?.trim() || "",
};

if (!config.databaseUrl) {
  console.error(
    "[bidmart-bidding-ws] Missing CORE_DATABASE_URL (or APP_DATABASE_URL) in environment.",
  );
  process.exit(1);
}

if (!Number.isFinite(config.port) || config.port <= 0) {
  console.error("[bidmart-bidding-ws] WS_SERVER_PORT must be a valid positive number.");
  process.exit(1);
}

const pool = new Pool({
  connectionString: config.databaseUrl,
});

const httpServer = createServer((req, res) => {
  res.writeHead(200, { "content-type": "application/json" });
  res.end(
    JSON.stringify({
      service: "bidmart-bidding-ws",
      status: "ok",
      uptimeSeconds: Math.floor(process.uptime()),
      now: new Date().toISOString(),
    }),
  );
});

const wss = new WebSocketServer({ server: httpServer });

/** @typedef {{event: string, data: unknown}} OutboundEnvelope */

/**
 * @typedef AuctionSnapshot
 * @property {string} id
 * @property {string} listingId
 * @property {string} sellerId
 * @property {string} sellerName
 * @property {string} title
 * @property {string} description
 * @property {string} imageUrl
 * @property {number} startPrice
 * @property {number} currentPrice
 * @property {number | null} reservePrice
 * @property {number} bidIncrement
 * @property {number} bidCount
 * @property {string} status
 * @property {string | null} winnerId
 * @property {string | null} winnerName
 * @property {string} startsAt
 * @property {string} endsAt
 * @property {string} originalEndsAt
 * @property {number} extensionCount
 * @property {string} createdAt
 * @property {string | null} highestBidderAlias
 * @property {number | null} myLatestBid
 */

/**
 * @typedef AuctionWatch
 * @property {string} auctionId
 * @property {Set<import("ws").WebSocket>} clients
 * @property {AuctionSnapshot | null} previousSnapshot
 * @property {NodeJS.Timeout} timer
 */

/** @type {Map<string, AuctionWatch>} */
const auctionWatches = new Map();

/** @type {WeakMap<import("ws").WebSocket, Set<string>>} */
const clientSubscriptions = new WeakMap();

const OPEN = 1;

function sendEnvelope(ws, event, data) {
  if (ws.readyState !== OPEN) {
    return;
  }

  /** @type {OutboundEnvelope} */
  const envelope = { event, data };
  ws.send(JSON.stringify(envelope));
}

function broadcastToAuction(auctionId, event, data) {
  const watch = auctionWatches.get(auctionId);
  if (!watch) {
    return;
  }

  for (const ws of watch.clients) {
    sendEnvelope(ws, event, data);
  }
}

async function loadAuctionSnapshot(auctionId) {
  const auctionQuery = `
    SELECT
      a.id::text AS id,
      a.listing_id::text AS listing_id,
      a.seller_id::text AS seller_id,
      a.seller_name,
      a.title,
      a.description,
      a.image_url,
      a.start_price,
      a.current_price,
      a.reserve_price,
      a.bid_increment,
      a.bid_count,
      a.status::text AS status,
      a.winner_id::text AS winner_id,
      a.winner_name,
      a.starts_at,
      a.ends_at,
      a.original_ends_at,
      a.extension_count,
      a.created_at
    FROM auctions a
    WHERE a.id = $1
    LIMIT 1
  `;

  const { rows } = await pool.query(auctionQuery, [auctionId]);
  if (rows.length === 0) {
    return null;
  }

  const auctionRow = rows[0];

  const topBidderQuery = `
    SELECT b.bidder_name
    FROM bids b
    WHERE b.auction_id = $1
    ORDER BY b.amount DESC, b.created_at ASC, b.id ASC
    LIMIT 1
  `;
  const topBidderResult = await pool.query(topBidderQuery, [auctionId]);
  const highestBidderAlias =
    topBidderResult.rows.length > 0
      ? String(topBidderResult.rows[0].bidder_name || "")
      : null;

  /** @type {AuctionSnapshot} */
  return {
    id: String(auctionRow.id),
    listingId: String(auctionRow.listing_id),
    sellerId: String(auctionRow.seller_id),
    sellerName: String(auctionRow.seller_name || ""),
    title: String(auctionRow.title || ""),
    description: String(auctionRow.description || ""),
    imageUrl: String(auctionRow.image_url || ""),
    startPrice: asNumber(auctionRow.start_price),
    currentPrice: asNumber(auctionRow.current_price),
    reservePrice:
      auctionRow.reserve_price === null || auctionRow.reserve_price === undefined
        ? null
        : asNumber(auctionRow.reserve_price),
    bidIncrement: asNumber(auctionRow.bid_increment),
    bidCount: asNumber(auctionRow.bid_count),
    status: String(auctionRow.status || ""),
    winnerId: auctionRow.winner_id ? String(auctionRow.winner_id) : null,
    winnerName: auctionRow.winner_name ? String(auctionRow.winner_name) : null,
    startsAt: toIsoString(auctionRow.starts_at),
    endsAt: toIsoString(auctionRow.ends_at),
    originalEndsAt: toIsoString(auctionRow.original_ends_at),
    extensionCount: asNumber(auctionRow.extension_count),
    createdAt: toIsoString(auctionRow.created_at),
    highestBidderAlias,
    myLatestBid: null,
  };
}

async function runAuctionWatchTick(watch) {
  try {
    const snapshot = await loadAuctionSnapshot(watch.auctionId);

    if (!snapshot) {
      broadcastToAuction(watch.auctionId, "error", {
        message: "auction not found",
        auctionId: watch.auctionId,
      });
      stopAuctionWatch(watch.auctionId);
      return;
    }

    let finalizedEmitted = false;
    const previous = watch.previousSnapshot;
    if (previous) {
      const bidChanged =
        snapshot.currentPrice !== previous.currentPrice || snapshot.bidCount !== previous.bidCount;
      if (bidChanged) {
        broadcastToAuction(watch.auctionId, "bidPlaced", {
          auctionId: snapshot.id,
          currentPrice: snapshot.currentPrice,
          bidCount: snapshot.bidCount,
          minimumNextBid: snapshot.currentPrice + snapshot.bidIncrement,
          highestBidderAlias: snapshot.highestBidderAlias,
          at: new Date().toISOString(),
        });
      }

      const extended =
        snapshot.extensionCount > previous.extensionCount ||
        new Date(snapshot.endsAt).getTime() > new Date(previous.endsAt).getTime();
      if (extended) {
        broadcastToAuction(watch.auctionId, "auctionExtended", {
          auctionId: snapshot.id,
          endsAt: snapshot.endsAt,
          extensionCount: snapshot.extensionCount,
          at: new Date().toISOString(),
        });
      }

      if (snapshot.status !== previous.status && isTerminalStatus(snapshot.status)) {
        broadcastToAuction(watch.auctionId, "finalized", {
          auctionId: snapshot.id,
          status: snapshot.status,
          winnerId: snapshot.winnerId,
          winnerName: snapshot.winnerName,
          finalPrice: snapshot.currentPrice,
          endedAt: new Date().toISOString(),
        });
        finalizedEmitted = true;
      }
    }

    if (!previous || !snapshotsEqual(previous, snapshot)) {
      broadcastToAuction(watch.auctionId, "snapshot", snapshot);
    }

    watch.previousSnapshot = snapshot;

    if (isTerminalStatus(snapshot.status)) {
      if (!finalizedEmitted) {
        broadcastToAuction(watch.auctionId, "finalized", {
          auctionId: snapshot.id,
          status: snapshot.status,
          winnerId: snapshot.winnerId,
          winnerName: snapshot.winnerName,
          finalPrice: snapshot.currentPrice,
          endedAt: new Date().toISOString(),
        });
      }

      broadcastToAuction(watch.auctionId, "closed", {
        closed: true,
        auctionId: snapshot.id,
      });
      stopAuctionWatch(watch.auctionId);
    }
  } catch (error) {
    const message = error instanceof Error ? error.message : "stream interrupted";
    broadcastToAuction(watch.auctionId, "error", { message, auctionId: watch.auctionId });
  }
}

function startAuctionWatch(auctionId) {
  if (auctionWatches.has(auctionId)) {
    return auctionWatches.get(auctionId);
  }

  /** @type {AuctionWatch} */
  const watch = {
    auctionId,
    clients: new Set(),
    previousSnapshot: null,
    timer: setInterval(() => {
      void runAuctionWatchTick(watch);
    }, config.pollIntervalMs),
  };

  auctionWatches.set(auctionId, watch);
  void runAuctionWatchTick(watch);
  return watch;
}

function stopAuctionWatch(auctionId) {
  const watch = auctionWatches.get(auctionId);
  if (!watch) {
    return;
  }

  clearInterval(watch.timer);
  auctionWatches.delete(auctionId);

  for (const ws of watch.clients) {
    const subscriptions = clientSubscriptions.get(ws);
    subscriptions?.delete(auctionId);
  }
}

function subscribeClientToAuction(ws, auctionId) {
  const watch = startAuctionWatch(auctionId);
  watch.clients.add(ws);

  let subscriptions = clientSubscriptions.get(ws);
  if (!subscriptions) {
    subscriptions = new Set();
    clientSubscriptions.set(ws, subscriptions);
  }
  subscriptions.add(auctionId);
}

function unsubscribeClientFromAuction(ws, auctionId) {
  const watch = auctionWatches.get(auctionId);
  if (watch) {
    watch.clients.delete(ws);
    if (watch.clients.size === 0) {
      stopAuctionWatch(auctionId);
    }
  }

  const subscriptions = clientSubscriptions.get(ws);
  subscriptions?.delete(auctionId);
}

function cleanupClientSubscriptions(ws) {
  const subscriptions = clientSubscriptions.get(ws);
  if (!subscriptions) {
    return;
  }

  for (const auctionId of subscriptions) {
    unsubscribeClientFromAuction(ws, auctionId);
  }
}

wss.on("connection", (ws, request) => {
  ws.isAlive = true;
  ws.on("pong", () => {
    ws.isAlive = true;
  });

  const requestUrl = new URL(request.url || "/", `http://${request.headers.host || "localhost"}`);
  const queryAuctionId = parseAuctionId(requestUrl.searchParams.get("auctionId"));
  const topic = requestUrl.searchParams.get("topic");

  if (queryAuctionId && (!topic || topic === "auction")) {
    subscribeClientToAuction(ws, queryAuctionId);
  }

  ws.on("message", (rawMessage) => {
    const rawAsString =
      typeof rawMessage === "string" ? rawMessage : Buffer.from(rawMessage).toString("utf8");
    const message = parseIncomingMessage(rawAsString);
    if (!message) {
      sendEnvelope(ws, "error", { message: "invalid json message" });
      return;
    }

    const type = typeof message.type === "string" ? message.type.trim().toLowerCase() : "";
    if (type === "subscribe") {
      const auctionId = parseAuctionId(message.auctionId);
      const subscriptionTopic =
        typeof message.topic === "string" ? message.topic.trim().toLowerCase() : "auction";
      if (!auctionId || subscriptionTopic !== "auction") {
        sendEnvelope(ws, "error", {
          message: "subscribe requires { type: 'subscribe', topic: 'auction', auctionId }",
        });
        return;
      }

      subscribeClientToAuction(ws, auctionId);
      sendEnvelope(ws, "subscribed", { auctionId });
      return;
    }

    if (type === "unsubscribe") {
      const auctionId = parseAuctionId(message.auctionId);
      if (!auctionId) {
        sendEnvelope(ws, "error", {
          message: "unsubscribe requires { type: 'unsubscribe', auctionId }",
        });
        return;
      }

      unsubscribeClientFromAuction(ws, auctionId);
      sendEnvelope(ws, "unsubscribed", { auctionId });
      return;
    }

    if (type === "ping") {
      sendEnvelope(ws, "pong", { at: new Date().toISOString() });
      return;
    }

    sendEnvelope(ws, "error", {
      message: "unknown message type",
      receivedType: type || null,
    });
  });

  ws.on("close", () => {
    cleanupClientSubscriptions(ws);
  });

  ws.on("error", () => {
    cleanupClientSubscriptions(ws);
  });
});

const heartbeatTimer = setInterval(() => {
  wss.clients.forEach((ws) => {
    if (ws.isAlive === false) {
      ws.terminate();
      return;
    }

    ws.isAlive = false;
    ws.ping();
  });
}, config.heartbeatMs);

httpServer.listen(config.port, config.host, () => {
  console.log(
    `[bidmart-bidding-ws] listening on ws://${config.host}:${config.port} (poll=${config.pollIntervalMs}ms)`,
  );
});

async function shutdown() {
  clearInterval(heartbeatTimer);
  for (const watch of auctionWatches.values()) {
    clearInterval(watch.timer);
  }
  auctionWatches.clear();

  wss.close();
  httpServer.close(async () => {
    await pool.end();
    process.exit(0);
  });
}

process.on("SIGINT", () => {
  void shutdown();
});
process.on("SIGTERM", () => {
  void shutdown();
});
