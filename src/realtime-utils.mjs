export function parseAuctionId(value) {
  if (typeof value !== "string") {
    return null;
  }
  const trimmed = value.trim();
  return trimmed.length > 0 ? trimmed : null;
}

export function asNumber(value) {
  const next = Number(value);
  return Number.isFinite(next) ? next : 0;
}

export function toIsoString(value) {
  if (value instanceof Date) {
    return value.toISOString();
  }
  return new Date(value).toISOString();
}

export function snapshotsEqual(left, right) {
  return (
    left.id === right.id &&
    left.currentPrice === right.currentPrice &&
    left.bidCount === right.bidCount &&
    left.status === right.status &&
    left.endsAt === right.endsAt &&
    left.extensionCount === right.extensionCount &&
    left.winnerId === right.winnerId &&
    left.winnerName === right.winnerName &&
    left.highestBidderAlias === right.highestBidderAlias
  );
}

export function isTerminalStatus(status) {
  return status === "WON" || status === "UNSOLD" || status === "CLOSED";
}

export function parseIncomingMessage(payload) {
  if (typeof payload !== "string") {
    return null;
  }

  try {
    const parsed = JSON.parse(payload);
    if (!parsed || typeof parsed !== "object" || Array.isArray(parsed)) {
      return null;
    }
    return parsed;
  } catch {
    return null;
  }
}
