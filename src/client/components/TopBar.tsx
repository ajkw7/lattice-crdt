import type { NetworkMode } from '../sync/ws-transport.js';
import type { SyncEngineSnapshot } from '../sync/sync-engine.js';

interface TopBarProps {
  snapshot: SyncEngineSnapshot;
  isEmbed: boolean;
  splitDemo: boolean;
  inspectorOpen: boolean;
  onToggleSplitDemo: () => void;
  onToggleInspector: () => void;
  onNetworkModeChange: (mode: NetworkMode) => void;
  onDisplayNameChange: (name: string) => void;
}

function initials(name: string): string {
  const parts = name.trim().split(/\s+/);
  if (parts.length >= 2) {
    return (parts[0][0] + parts[1][0]).toUpperCase();
  }
  return name.slice(0, 2).toUpperCase() || '?';
}

export function TopBar({
  snapshot,
  isEmbed,
  splitDemo,
  inspectorOpen,
  onToggleSplitDemo,
  onToggleInspector,
  onNetworkModeChange,
  onDisplayNameChange
}: TopBarProps) {
  let statusText: string;
  if (snapshot.syncStatus === 'offline') {
    statusText = snapshot.outboxCount > 0 ? `Offline · ${snapshot.outboxCount} queued` : 'Offline';
  } else if (snapshot.syncStatus === 'reconnecting') {
    statusText = 'Reconnecting…';
  } else if (snapshot.syncStatus === 'syncing') {
    statusText = `Syncing (${snapshot.outboxCount})…`;
  } else {
    statusText = 'Online · Synced';
  }

  return (
    <header className="topbar">
      <div className="topbar-left">
        <div className="brand">
          <span className="brand-mark">L</span>
          <span>Lattice</span>
        </div>
        {!isEmbed && <span className="room-badge">room:{snapshot.roomId}</span>}
        <label className="peer-name-pill" title="Your replica display name">
          <span className="peer-dot" style={{ background: snapshot.profile.color }} />
          <input
            className="peer-name-input"
            value={snapshot.profile.displayName}
            onChange={(e) => onDisplayNameChange(e.target.value)}
            aria-label="Peer display name"
          />
        </label>
      </div>

      <div className="topbar-center">
        <span className={`status-pill ${snapshot.syncStatus}`} title="Sync & connection state">
          <span className="status-dot" />
          <span>{statusText}</span>
        </span>

        <div className="segmented" role="group" aria-label="Network simulator">
          <button
            type="button"
            className={snapshot.networkMode === 'online' ? 'active online-btn' : ''}
            onClick={() => onNetworkModeChange('online')}
          >
            Online
          </button>
          <button
            type="button"
            className={snapshot.networkMode === 'slow' ? 'active slow-btn' : ''}
            onClick={() => onNetworkModeChange('slow')}
            title="Inject 400ms latency each way"
          >
            Slow 400ms
          </button>
          <button
            type="button"
            className={snapshot.networkMode === 'offline' ? 'active offline-btn' : ''}
            onClick={() => onNetworkModeChange('offline')}
          >
            Offline
          </button>
        </div>
      </div>

      <div className="topbar-right">
        {snapshot.peers.length > 0 && (
          <div className="avatar-stack" title={`${snapshot.peers.length} connected peer(s)`}>
            {snapshot.peers.slice(0, 4).map((peer) => (
              <span
                key={peer.replicaId}
                className="avatar"
                style={{ background: peer.color }}
                title={`${peer.displayName}${peer.isTyping ? ' (typing...)' : ''}`}
              >
                {initials(peer.displayName)}
              </span>
            ))}
          </div>
        )}

        {!isEmbed && (
          <button
            type="button"
            className={`toolbar-btn ${splitDemo ? 'active' : ''}`}
            onClick={onToggleSplitDemo}
          >
            {splitDemo ? 'Exit Split Demo' : 'Split Demo (2 Peers)'}
          </button>
        )}

        <button
          type="button"
          className={`toolbar-btn ${inspectorOpen ? 'active' : ''}`}
          onClick={onToggleInspector}
        >
          Inspector
        </button>
      </div>
    </header>
  );
}
