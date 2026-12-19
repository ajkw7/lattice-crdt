import { describe, expect, it } from 'vitest';
import { MemoryStorageAdapter } from '../src/client/storage/adapter.js';
import { SyncEngine } from '../src/client/sync/sync-engine.js';
import type { WebSocketLike } from '../src/client/sync/ws-transport.js';

function createOfflineFakeSocket(): WebSocketLike {
  return {
    readyState: 3, // CLOSED
    send() {},
    close() {},
    onopen: null,
    onclose: null,
    onerror: null,
    onmessage: null
  };
}

describe('SyncEngine local persistence', () => {
  it('reloads persisted CRDT ops and unacknowledged offline outbox after restart', async () => {
    const storage = new MemoryStorageAdapter();

    const engine1 = new SyncEngine({
      roomId: 'room-persist',
      namespace: 'room-persist::peer-1',
      replicaId: 'peer-1',
      displayName: 'Peer 1',
      color: '#38bdf8',
      wsUrl: 'ws://127.0.0.1:1/ws',
      storage,
      webSocketFactory: createOfflineFakeSocket,
      disableBroadcastChannel: true
    });

    await engine1.init();
    engine1.setNetworkMode('offline');

    const docId = engine1.createDocument('Offline Journal');
    engine1.updateDocumentText(docId, 'Written entirely offline!');
    engine1.addTag(docId, 'flight-mode');
    engine1.addTask(docId, 'Sync when back online', 'high');

    // Allow microtasks for async storage adapter writes
    await new Promise((r) => setTimeout(r, 20));
    const snap1 = engine1.getSnapshot();
    expect(snap1.outboxCount).toBeGreaterThan(0);
    engine1.dispose();

    // Create a brand new SyncEngine instance against the same storage namespace
    const engine2 = new SyncEngine({
      roomId: 'room-persist',
      namespace: 'room-persist::peer-1',
      replicaId: 'peer-1',
      displayName: 'Peer 1',
      color: '#38bdf8',
      wsUrl: 'ws://127.0.0.1:1/ws',
      storage,
      webSocketFactory: createOfflineFakeSocket,
      disableBroadcastChannel: true
    });

    await engine2.init();
    const reloadedDoc = engine2.crdt.getDocument(docId);
    expect(reloadedDoc).not.toBeNull();
    expect(reloadedDoc!.title).toBe('Offline Journal');
    expect(reloadedDoc!.text).toBe('Written entirely offline!');
    expect(reloadedDoc!.tags).toEqual(['flight-mode']);
    expect(reloadedDoc!.tasks).toHaveLength(1);
    expect(reloadedDoc!.tasks[0].title).toBe('Sync when back online');
    expect(engine2.getSnapshot().outboxCount).toBe(snap1.outboxCount);

    engine2.dispose();
  });
});
