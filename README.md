# Lattice

Local-first collaborative workspace in TypeScript with CRDTs, IndexedDB storage, and a WebSocket delta-sync server.

## Quick start

On Windows PowerShell where `npm.ps1` is blocked, use `npm.cmd`:

```powershell
npm.cmd run build
npm.cmd run start          # http://127.0.0.1:3000
npm.cmd run dev:server     # local dev
npm.cmd run dev:client
```

## Access

The server listens on `127.0.0.1` and needs no setup there. To listen on another address, set `HOST` and `ROOM_TOKEN`; without a token the server refuses to start on a non-loopback address. Open the app as `http://<host>:3000/#token=<token>` (URL-encode special characters). The token protects the WebSocket (all rooms); traffic is not encrypted, so put a TLS proxy in front on untrusted networks. With a wrong or missing token the app shows an error and stops retrying; correct the address to connect.

WebSocket connections from browsers are accepted from the server's own origin and the Vite dev server (`http://localhost:5173`). Set `ALLOWED_ORIGINS` to a comma-separated list for any other origin, for example when a reverse proxy serves the app under a public name while the server stays on loopback.

## Storage and limits

- Room names are case-sensitive. Each room has one log in `DATA_DIR`; capitals in new file names are written as `~` plus the lower-case letter (`Room` → `~room.ndjson`), because Windows and macOS ignore case. Existing files keep their names. Older versions on Windows wrote rooms that differ only by case into one file; such a log stays with the room it is named after.
- The server compacts a room's log after 5,000 new edits (in large rooms, after half as many as the last compaction kept), and at startup if that is due. It drops overwritten titles, accents and task fields, the content of deleted documents, and the text of deleted characters. It keeps the position of every character, so a client that was offline for a long time can still merge its edits. The new file replaces the old one in a single step.
- Logs of older versions load as they are. Older server versions cannot read a compacted log, so back up `DATA_DIR` before upgrading if you may want to go back.
- The browser compacts its stored log in the same way, after 5,000 new edits that the server has confirmed (more in large rooms). Edits that are not confirmed yet are left alone, so the log keeps growing while a browser stays offline. If compaction is interrupted or the storage is full, the log stays as it was. Databases of older versions open as they are; an older version that opens a compacted database downloads the missing edits from the server, and shows an incomplete workspace until it is online.
- A client that connects gets text typed or deleted in a row as one entry instead of one per character. Older clients and servers keep using one entry per character.
- If a server loses its data, the browsers that connect fill the room again from their stored logs. Edits that compaction dropped stay missing, so both sides then tell each other which later edits they already have. With an older client or server, those edits are sent again on every connect, which is harmless.
- A new tab continues with the replica ID of a tab that was closed normally. A crashed tab's ID is not used again. If a browser profile was copied or restored from a backup, edits made in it before it reaches the server may be refused; they stay on that device and are reported in the top bar.
- A single edit, such as a very long title, may be up to 32 Mi characters as JSON. Edits over 240 KiB are sent in parts, which servers of older versions may not support. The Cloudflare Worker stores edits of up to 2 MB. Larger edits stay on the device and are reported in the top bar.
- Edits and cursor moves made within a fraction of a second are sent together, so a client sends about five messages per second at most while typing.
- If the browser's local database does not open within 5 seconds, the app runs from memory, warns that edits are not being saved on this device, and keeps trying.
- `npm run build` writes the list of built files into `sw.js`, so the app loads offline after one visit.

## Layout

- `src/shared/crdt/` — `hlc`, `lww-register`, `or-set`, `rga-text`, and `workspace-crdt`.
- `src/shared/protocol/` — typed op union, WebSocket messages, version vector helpers, validation.
- `src/shared/sync/` — pure, runtime-agnostic room state (`RoomOpState`) shared by Node and Cloudflare Workers.
- `src/server/` — Node HTTP + WebSocket sync server (`ws`) with NDJSON room persistence (`DATA_DIR`).
- `src/worker/` — Cloudflare Workers + SQLite-backed Durable Object (`RoomDurableObject`) with hibernating WebSockets.
- `src/client/` — React + Vite app with IndexedDB offline outbox, presence, 2-peer split demo, network simulator, and inspector.

## Deploying to Cloudflare Workers (Free plan)

The Worker port runs entirely on the **Cloudflare Free plan** (no credit card required): SQLite-backed Durable Objects, hibernating WebSockets with static `{"type":"ping"}` / `{"type":"pong"}` auto-response, zero R2, zero KV, and zero Queues.

```powershell
npm.cmd run build:client
npm.cmd run deploy:cf
```

Optional environment variables / secrets:

- `ROOM_TOKEN` — set via `npx wrangler secret put ROOM_TOKEN` to require `#token=<token>` on `/ws` and `/api/access`.
- `ALLOWED_ORIGINS` — comma-separated list of extra allowed browser origins besides the Worker's own origin and `http://localhost:5173`.

Built-in Free-plan safety limits in `RoomDurableObject`:

- Max 32 concurrent WebSocket clients per room (`429` when full).
- Max 256 KiB per WebSocket message.
- Max 60 messages per 10 seconds per socket (`RATE_LIMITED`; closes after three refused messages within 10 seconds).
- Max 120 cursor updates per 10 seconds per socket, counted separately. More are dropped; a flood closes the socket.
- Max 2 MB per edit. Larger ones are refused and reported in the top bar.
- Max 20,000 stored ops per room (with automatic compaction). A full room accepts edits again only if compaction frees at least 500 ops.

## Testing

```powershell
npm.cmd run typecheck
npm.cmd test
```

## License

Apache-2.0. See [LICENSE](LICENSE) and [NOTICE](NOTICE).
