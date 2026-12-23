import { resolve } from 'node:path';
import { createSyncServer } from './sync-server.js';

const port = Number(process.env.PORT ?? 3000);
const host = process.env.HOST ?? '127.0.0.1';
const dataDir = resolve(process.env.DATA_DIR ?? './data');
const staticDir = resolve(process.env.STATIC_DIR ?? './dist/client');
const roomToken = process.env.ROOM_TOKEN;
const allowedOrigins = (process.env.ALLOWED_ORIGINS ?? '')
  .split(',')
  .map((origin) => origin.trim())
  .filter(Boolean);

const server = createSyncServer({ port, host, dataDir, staticDir, roomToken, allowedOrigins });

async function main(): Promise<void> {
  await server.start();
  const info = server.address();
  console.log(`Lattice sync server listening at ${info.httpUrl} (WS: ${info.wsUrl})`);
  console.log(`Persisting room op logs to ${dataDir}`);
}

for (const signal of ['SIGINT', 'SIGTERM'] as const) {
  process.on(signal, async () => {
    console.log(`\nReceived ${signal}, shutting down Lattice server...`);
    await server.stop();
    process.exit(0);
  });
}

main().catch((err) => {
  console.error('Failed to start Lattice server:', err);
  process.exit(1);
});
