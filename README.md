# BidMart Bidding WS Gateway

Gateway WebSocket untuk realtime modul bidding BidMart.

Server ini menyesuaikan format event yang sekarang dipakai `bidmart-core-fe`:

- `snapshot`
- `bidPlaced`
- `auctionExtended`
- `finalized`
- `closed`
- `error`

Event dikirim dalam envelope:

```json
{
  "event": "snapshot",
  "data": { "...": "..." }
}
```

## 1) Setup

```bash
cd /home/kims/adpro/bidmart-bidding-ws
cp .env.example .env
pnpm install
```

## 2) Konfigurasi

`.env`:

```env
WS_SERVER_HOST=0.0.0.0
WS_SERVER_PORT=8080
WS_POLL_INTERVAL_MS=2000
WS_HEARTBEAT_MS=30000
CORE_DATABASE_URL=postgres://postgres:password@localhost:5432/bidmart_core
```

Catatan:

- `WS_SERVER_PORT=8080` mengikuti default FE (`VITE_BIDDING_WS_URL=ws://localhost:8080`).
- Jika `bidmart-auth-be` juga berjalan di `8080`, ubah salah satu port agar tidak conflict.

## 3) Run

```bash
pnpm dev
```

atau:

```bash
pnpm start
```

## 4) Quality Gates

```bash
pnpm run check
pnpm run test
pnpm run build
```

Catatan:

- `build` di gateway ini adalah validasi runtime (`check`) + unit test (`test`) karena tidak ada proses transpile terpisah.

## 4.1) Docker & GHCR

Build image lokal:

```bash
docker build -t bidmart-bidding-ws:local .
```

Run container:

```bash
docker run --rm -p 8080:8080 \
  -e CORE_DATABASE_URL=postgres://postgres:password@host.docker.internal:5432/bidmart_core \
  bidmart-bidding-ws:local
```

Workflow `.github/workflows/cd-docker.yml` akan push image ke GHCR saat branch `staging` atau `main` di-push, dengan tag branch dan `sha-*`.

## 5) Subscription Protocol

Klien bisa subscribe melalui query param:

`ws://localhost:8080?topic=auction&auctionId=<auction-id>`

atau melalui message:

```json
{
  "type": "subscribe",
  "topic": "auction",
  "auctionId": "uuid-auction"
}
```

Unsubscribe:

```json
{
  "type": "unsubscribe",
  "auctionId": "uuid-auction"
}
```

## 6) Data Source

Gateway membaca langsung database `bidmart_core` (table `auctions` + `bids`) per interval polling, lalu mengeluarkan perubahan sebagai event realtime.
