import { formatHlc } from '../../shared/crdt/hlc.js';
import type { SyncEngineSnapshot } from '../sync/sync-engine.js';

interface InspectorDrawerProps {
  snapshot: SyncEngineSnapshot;
  onClose: () => void;
  onExportSnapshot: () => void;
  onResetLocal: () => void;
}

export function InspectorDrawer({
  snapshot,
  onClose,
  onExportSnapshot,
  onResetLocal
}: InspectorDrawerProps) {
  const { stats } = snapshot;
  const rga = stats.activeDocRgaStats;

  return (
    <aside className="inspector" aria-label="CRDT and Sync Inspector">
      <div className="inspector-header">
        <h2>CRDT &amp; Sync Inspector</h2>
        <button type="button" className="toolbar-btn" onClick={onClose}>
          Close
        </button>
      </div>

      <div className="inspector-section">
        <h4>Replica State</h4>
        <div className="kv-grid">
          <div className="kv-card">
            <span className="kv-label">Replica ID</span>
            <span className="kv-value">{stats.replicaId}</span>
          </div>
          <div className="kv-card">
            <span className="kv-label">Total CRDT Ops</span>
            <span className="kv-value">{stats.totalOps}</span>
          </div>
          <div className="kv-card">
            <span className="kv-label">Outbox Queue</span>
            <span className="kv-value">{snapshot.outboxCount}</span>
          </div>
          <div className="kv-card">
            <span className="kv-label">Connected Peers</span>
            <span className="kv-value">{snapshot.peers.length}</span>
          </div>
        </div>
        <div className="kv-card">
          <span className="kv-label">Hybrid Logical Clock (HLC)</span>
          <span className="kv-value">{formatHlc(stats.hlc)}</span>
        </div>
      </div>

      {rga && (
        <div className="inspector-section">
          <h4>Active Doc RGA Metrics</h4>
          <div className="kv-grid">
            <div className="kv-card">
              <span className="kv-label">Visible Chars</span>
              <span className="kv-value">{rga.visibleCount}</span>
            </div>
            <div className="kv-card">
              <span className="kv-label">Tombstones</span>
              <span className="kv-value">{rga.tombstoneCount}</span>
            </div>
            <div className="kv-card">
              <span className="kv-label">Total Nodes</span>
              <span className="kv-value">{rga.totalNodes}</span>
            </div>
            <div className="kv-card">
              <span className="kv-label">Buffered Ops</span>
              <span className="kv-value">{rga.pendingInserts + rga.pendingDeletes}</span>
            </div>
          </div>
        </div>
      )}

      <div className="inspector-section">
        <h4>Version Vector (Local)</h4>
        <pre className="mono-box" style={{ margin: 0 }}>
          {JSON.stringify(stats.versionVector, null, 2)}
        </pre>
      </div>

      <div className="inspector-section">
        <h4>Pending Offline Outbox ({snapshot.outboxCount})</h4>
        <div className="mono-box">
          {snapshot.outboxOps.length === 0 ? (
            <span style={{ color: 'var(--text-muted)' }}>Queue empty — all ops acknowledged.</span>
          ) : (
            snapshot.outboxOps.slice(-15).map((op) => (
              <div key={op.opId}>
                {op.opId} · {op.type}
              </div>
            ))
          )}
        </div>
      </div>

      <div className="inspector-section">
        <h4>Sync Event Log</h4>
        <div className="mono-box" style={{ maxHeight: 190 }}>
          {snapshot.events.slice(-25).reverse().map((ev) => (
            <div key={ev.id} className="event-row">
              <span className={`event-dir ${ev.direction}`}>{ev.direction}</span>
              <span>{ev.summary}</span>
            </div>
          ))}
        </div>
      </div>

      <div className="inspector-actions">
        <button type="button" className="toolbar-btn" onClick={onExportSnapshot}>
          Export JSON
        </button>
        <button type="button" className="toolbar-btn danger-btn" onClick={onResetLocal}>
          Reset Local
        </button>
      </div>
    </aside>
  );
}
