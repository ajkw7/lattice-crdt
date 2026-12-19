import { mkdtempSync, rmSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import WebSocket from 'ws';
import { afterEach, describe, expect, it } from 'vitest';
import { createSyncServer, type SyncServerInstance } from '../src/server/sync-server.js';
import { MemoryStorageAdapter } from '../src/client/storage/adapter.js';
import { SyncEngine } from '../src/client/sync/sync-engine.js';
import type { WebSocketLike } from '../src/client/sync/ws-transport.js';

function createNodeWs(url: string): WebSocketLike {
  return new WebSocket(url) as unknown as WebSocketLike;
}

async function waitFor(condition: () => boolean, timeoutMs = 4000): Promise<void> {
  const start = Date.now();
  while (Date.now() - start < timeoutMs) {
    if (condition()) return;
    await new Promise((r) => setTimeout(r, 25));
  }
  throw new Error(`Timed out after ${timeoutMs}ms waiting for condition`);
}

describe('SyncServer + SyncEngine WebSocket integration', () => {
  const tempDirs: string[] = [];
  let server: SyncServerInstance | null = null;
  const engines: SyncEngine[] = [];

  afterEach(async () => {
    for (const e of engines.splice(0)) {
      e.dispose();
    }
    if (server) {
      await server.stop();
      server = null;
    }
    for (const dir of tempDirs.splice(0)) {
      rmSync(dir, { recursive: true, force: true });
    }
  });

  it('syncs real-time edits, merges concurrent offline edits, and survives server restart', async () => {
    const dataDir = mkdtempSync(join(tmpdir(), 'lattice-test-'));
    tempDirs.push(dataDir);

    server = createSyncServer({ port: 0, host: '127.0.0.1', dataDir, staticDir: null });
    await server.start();
    const { wsUrl } = server.address();

    const roomId = 'integration-room';
    const clientA = new SyncEngine({
      roomId,
      namespace: `${roomId}::a`,
      replicaId: 'peer-a',
      displayName: 'Alice',
      color: '#38bdf8',
      wsUrl,
      storage: new MemoryStorageAdapter(),
      webSocketFactory: createNodeWs,
      disableBroadcastChannel: true
    });
    const clientB = new SyncEngine({
      roomId,
      namespace: `${roomId}::b`,
      replicaId: 'peer-b',
      displayName: 'Bob',
      color: '#34d399',
      wsUrl,
      storage: new MemoryStorageAdapter(),
      webSocketFactory: createNodeWs,
      disableBroadcastChannel: true
    });
    engines.push(clientA, clientB);

    await Promise.all([clientA.init(), clientB.init()]);

    await waitFor(
      () =>
        clientA.getSnapshot().syncStatus === 'synced' &&
        clientB.getSnapshot().syncStatus === 'synced' &&
        clientA.getSnapshot().peers.some((p) => p.replicaId === 'peer-b') &&
        clientB.getSnapshot().peers.some((p) => p.replicaId === 'peer-a')
    );

    // Real-time edit from A reaches B
    const docId = clientA.createDocument('Shared Spec');
    clientA.updateDocumentText(docId, 'Initial shared line.');

    await waitFor(() => clientB.crdt.getDocument(docId)?.text === 'Initial shared line.');
    expect(clientB.crdt.getDocument(docId)?.title).toBe('Shared Spec');

    // Go offline on both clients and perform divergent concurrent edits
    clientA.setNetworkMode('offline');
    clientB.setNetworkMode('offline');

    clientA.setDocumentTitle(docId, 'Shared Spec (Alice)');
    clientA.addTag(docId, 'alice-tag');
    clientA.updateDocumentText(docId, 'Initial shared line. [Alice]');
    clientA.addTask(docId, 'Review CRDT math', 'high');

    clientB.setDocumentTitle(docId, 'Shared Spec (Bob)');
    clientB.addTag(docId, 'bob-tag');
    clientB.updateDocumentText(docId, 'Initial shared line. [Bob]');
    const bobTaskId = clientB.addTask(docId, 'Test offline reconnect', 'medium');
    clientB.setTaskDone(docId, bobTaskId, true);

    expect(clientA.getSnapshot().outboxCount).toBeGreaterThan(0);
    expect(clientB.getSnapshot().outboxCount).toBeGreaterThan(0);

    // Bring both clients back online and assert convergence
    clientA.setNetworkMode('online');
    clientB.setNetworkMode('online');

    await waitFor(
      () =>
        clientA.getSnapshot().syncStatus === 'synced' &&
        clientB.getSnapshot().syncStatus === 'synced' &&
        clientA.getSnapshot().outboxCount === 0 &&
        clientB.getSnapshot().outboxCount === 0 &&
        clientA.crdt.getDocument(docId)?.text === clientB.crdt.getDocument(docId)?.text &&
        clientA.crdt.getDocument(docId)?.tags.length === 2 &&
        clientB.crdt.getDocument(docId)?.tags.length === 2
    );

    const finalA = clientA.crdt.getDocument(docId)!;
    const finalB = clientB.crdt.getDocument(docId)!;
    expect(finalA).toEqual(finalB);
    expect(finalA.tags).toEqual(['alice-tag', 'bob-tag']);
    expect(finalA.tasks).toHaveLength(2);

    // Restart server against the same NDJSON dataDir and hydrate a brand new Client C
    await server.stop();
    server = createSyncServer({ port: 0, host: '127.0.0.1', dataDir, staticDir: null });
    await server.start();
    const restartedWsUrl = server.address().wsUrl;

    const clientC = new SyncEngine({
      roomId,
      namespace: `${roomId}::c`,
      replicaId: 'peer-c',
      displayName: 'Carol',
      color: '#fbbf24',
      wsUrl: restartedWsUrl,
      storage: new MemoryStorageAdapter(),
      webSocketFactory: createNodeWs,
      disableBroadcastChannel: true,
      seedIfEmpty: false
    });
    engines.push(clientC);

    await clientC.init();

    await waitFor(
      () =>
        clientC.getSnapshot().syncStatus === 'synced' &&
        clientC.crdt.getDocument(docId)?.text === finalA.text
    );

    expect(clientC.crdt.getDocument(docId)).toEqual(finalA);
  });
});
