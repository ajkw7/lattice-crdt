# Lattice

Local-first collaborative workspace in TypeScript with CRDTs, IndexedDB storage, and a WebSocket delta-sync server.

- `src/shared/crdt/` — `hlc`, `lww-register`, `or-set`, `rga-text`, and `workspace-crdt`.
- `src/shared/protocol/` — typed op union, WebSocket messages, version vector helpers, validation.
- `src/server/` — Node HTTP + WebSocket sync server (`ws`) with NDJSON room persistence (`DATA_DIR`).
- `src/client/` — React + Vite app with IndexedDB offline outbox, presence, 2-peer split demo, network simulator, and inspector.

On Windows PowerShell where `npm.ps1` is blocked, use `npm.cmd`:

```powershell
npm.cmd run typecheck
npm.cmd test
npm.cmd run build
npm.cmd run start          # http://127.0.0.1:3000
npm.cmd run dev:server     # local dev
npm.cmd run dev:client
```
