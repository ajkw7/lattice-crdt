import { useEffect, useMemo, useState, useSyncExternalStore } from 'react';
import { IndexedDBStorageAdapter } from './storage/indexeddb.js';
import { MemoryStorageAdapter, type StorageAdapter } from './storage/adapter.js';
import { SyncEngine } from './sync/sync-engine.js';
import { TopBar } from './components/TopBar.js';
import { Sidebar } from './components/Sidebar.js';
import { DocumentEditor } from './components/DocumentEditor.js';
import { InspectorDrawer } from './components/InspectorDrawer.js';

const PEER_COLORS = ['#38bdf8', '#34d399', '#fbbf24', '#fb7185', '#a78bfa', '#818cf8'];

function pickColor(replicaId: string): string {
  let hash = 0;
  for (let i = 0; i < replicaId.length; i++) {
    hash = (hash * 31 + replicaId.charCodeAt(i)) >>> 0;
  }
  return PEER_COLORS[hash % PEER_COLORS.length];
}

function getOrCreateTabReplicaId(peerParam: string | null, roomId: string): string {
  if (peerParam) {
    return `${roomId}-${peerParam}`;
  }
  try {
    const key = `lattice_replica_${roomId}`;
    const existing = window.localStorage.getItem(key);
    if (existing) return existing;
    const generated = `peer-${Math.random().toString(36).slice(2, 7)}`;
    window.localStorage.setItem(key, generated);
    return generated;
  } catch {
    return `peer-${Math.random().toString(36).slice(2, 7)}`;
  }
}

function buildWsUrl(): string {
  const protocol = window.location.protocol === 'https:' ? 'wss:' : 'ws:';
  return `${protocol}//${window.location.host}/ws`;
}

function createStorageAdapter(): StorageAdapter {
  if (typeof indexedDB !== 'undefined') {
    return new IndexedDBStorageAdapter();
  }
  return new MemoryStorageAdapter();
}

export function App() {
  const config = useMemo(() => {
    const params = new URLSearchParams(window.location.search);
    const roomId = params.get('room')?.trim() || 'workspace-main';
    const peerParam = params.get('peer')?.trim() || null;
    const isEmbed = params.get('embed') === '1';
    const replicaId = getOrCreateTabReplicaId(peerParam, roomId);
    const namespace = peerParam ? `${roomId}::${peerParam}` : `${roomId}::default`;

    const displayName =
      peerParam === 'peer-a'
        ? 'Peer A'
        : peerParam === 'peer-b'
          ? 'Peer B'
          : peerParam
            ? peerParam
            : `Peer ${replicaId.slice(-4).toUpperCase()}`;

    const color =
      peerParam === 'peer-a'
        ? '#38bdf8'
        : peerParam === 'peer-b'
          ? '#34d399'
          : pickColor(replicaId);

    return { roomId, peerParam, isEmbed, replicaId, namespace, displayName, color };
  }, []);

  const engine = useMemo(
    () =>
      new SyncEngine({
        roomId: config.roomId,
        namespace: config.namespace,
        replicaId: config.replicaId,
        displayName: config.displayName,
        color: config.color,
        wsUrl: buildWsUrl(),
        storage: createStorageAdapter(),
        // Embedded split-demo iframes communicate purely over WebSockets so
        // toggling one iframe Offline genuinely partitions it from the other.
        disableBroadcastChannel: config.isEmbed
      }),
    [config]
  );

  useEffect(() => {
    void engine.init();
    return () => {
      engine.dispose();
    };
  }, [engine]);

  const snapshot = useSyncExternalStore(
    (cb) => engine.subscribe(cb),
    () => engine.getSnapshot()
  );

  const [splitDemo, setSplitDemo] = useState(false);
  const [inspectorOpen, setInspectorOpen] = useState(false);

  const handleExportSnapshot = () => {
    const json = JSON.stringify(engine.exportDebugSnapshot(), null, 2);
    const blob = new Blob([json], { type: 'application/json' });
    const url = URL.createObjectURL(blob);
    const a = document.createElement('a');
    a.href = url;
    a.download = `lattice-${snapshot.roomId}-${snapshot.profile.replicaId}.json`;
    a.click();
    URL.revokeObjectURL(url);
  };

  const handleResetLocal = async () => {
    await engine.resetLocalState();
    window.location.reload();
  };

  const embedUrlA = `/?room=${encodeURIComponent(config.roomId)}&peer=peer-a&embed=1`;
  const embedUrlB = `/?room=${encodeURIComponent(config.roomId)}&peer=peer-b&embed=1`;

  return (
    <div className="app-shell">
      <TopBar
        snapshot={snapshot}
        isEmbed={config.isEmbed}
        splitDemo={splitDemo}
        inspectorOpen={inspectorOpen}
        onToggleSplitDemo={() => setSplitDemo((prev) => !prev)}
        onToggleInspector={() => setInspectorOpen((prev) => !prev)}
        onNetworkModeChange={(mode) => engine.setNetworkMode(mode)}
        onDisplayNameChange={(name) => engine.setDisplayName(name)}
      />

      {splitDemo && !config.isEmbed ? (
        <div className="split-demo-grid">
          <div className="split-demo-pane">
            <div className="split-demo-label">
              <span>Peer A (Independent IndexedDB + WebSocket)</span>
              <span style={{ color: '#38bdf8' }}>room:{config.roomId}</span>
            </div>
            <iframe className="split-demo-iframe" src={embedUrlA} title="Peer A replica" />
          </div>
          <div className="split-demo-pane">
            <div className="split-demo-label">
              <span>Peer B (Independent IndexedDB + WebSocket)</span>
              <span style={{ color: '#34d399' }}>room:{config.roomId}</span>
            </div>
            <iframe className="split-demo-iframe" src={embedUrlB} title="Peer B replica" />
          </div>
        </div>
      ) : (
        <div className="workspace-body">
          <Sidebar
            documents={snapshot.documents}
            activeDocId={snapshot.activeDocId}
            totalOps={snapshot.stats.totalOps}
            outboxCount={snapshot.outboxCount}
            compact={config.isEmbed}
            onSelectDoc={(id) => engine.setActiveDoc(id)}
            onCreateDoc={() => engine.createDocument('Untitled Note')}
            onDeleteDoc={(id) => engine.deleteDocument(id)}
          />

          {snapshot.activeDoc ? (
            <DocumentEditor
              doc={snapshot.activeDoc}
              engine={engine}
              peers={snapshot.peers}
              lastRemoteEditAt={snapshot.lastRemoteEditAt}
            />
          ) : (
            <div className="editor-empty">
              <p>No document selected.</p>
              <button
                type="button"
                className="new-doc-btn"
                style={{ width: 'auto', padding: '8px 16px' }}
                onClick={() => engine.createDocument('Welcome Note')}
              >
                + Create First Document
              </button>
            </div>
          )}

          {inspectorOpen && (
            <InspectorDrawer
              snapshot={snapshot}
              onClose={() => setInspectorOpen(false)}
              onExportSnapshot={handleExportSnapshot}
              onResetLocal={() => void handleResetLocal()}
            />
          )}
        </div>
      )}
    </div>
  );
}
