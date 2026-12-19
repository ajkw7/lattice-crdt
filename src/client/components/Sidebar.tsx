import { useState } from 'react';
import type { DocumentSummaryView } from '../../shared/crdt/workspace-crdt.js';

interface SidebarProps {
  documents: DocumentSummaryView[];
  activeDocId: string | null;
  totalOps: number;
  outboxCount: number;
  compact: boolean;
  onSelectDoc: (docId: string) => void;
  onCreateDoc: () => void;
  onDeleteDoc: (docId: string) => void;
}

export function Sidebar({
  documents,
  activeDocId,
  totalOps,
  outboxCount,
  compact,
  onSelectDoc,
  onCreateDoc,
  onDeleteDoc
}: SidebarProps) {
  const [query, setQuery] = useState('');
  const normalized = query.trim().toLowerCase();

  const filtered = normalized
    ? documents.filter(
        (doc) =>
          doc.title.toLowerCase().includes(normalized) ||
          doc.tags.some((t) => t.toLowerCase().includes(normalized))
      )
    : documents;

  return (
    <aside className={`sidebar ${compact ? 'sidebar-compact' : ''}`}>
      <div className="sidebar-header">
        <button type="button" className="new-doc-btn" onClick={onCreateDoc}>
          + New Doc
        </button>
        <input
          className="search-input"
          placeholder="Filter docs or tags…"
          value={query}
          onChange={(e) => setQuery(e.target.value)}
        />
      </div>

      <div className="doc-list">
        {filtered.length === 0 ? (
          <div style={{ padding: '12px', color: 'var(--text-muted)', fontSize: 12 }}>
            No matching documents.
          </div>
        ) : (
          filtered.map((doc) => (
            <div
              key={doc.id}
              className={`doc-item ${doc.id === activeDocId ? 'active' : ''}`}
              onClick={() => onSelectDoc(doc.id)}
              role="button"
              tabIndex={0}
              onKeyDown={(e) => {
                if (e.key === 'Enter' || e.key === ' ') {
                  e.preventDefault();
                  onSelectDoc(doc.id);
                }
              }}
            >
              <div className="doc-item-row">
                <div className="doc-item-title-wrap">
                  <span className="peer-dot" style={{ background: doc.accent }} />
                  <span className="doc-item-title">{doc.title || 'Untitled Note'}</span>
                </div>
                <button
                  type="button"
                  className="doc-delete-btn"
                  title="Delete document"
                  onClick={(e) => {
                    e.stopPropagation();
                    onDeleteDoc(doc.id);
                  }}
                >
                  ×
                </button>
              </div>
              <div className="doc-item-meta">
                <span>
                  {doc.taskTotal > 0 ? `${doc.taskDone}/${doc.taskTotal} tasks` : `${doc.charCount} chars`}
                </span>
                {doc.tags.slice(0, 2).map((tag) => (
                  <span key={tag} className="mini-tag">
                    #{tag}
                  </span>
                ))}
              </div>
            </div>
          ))
        )}
      </div>

      <div className="sidebar-footer">
        <span>Local Store: IndexedDB</span>
        <span>
          {totalOps} CRDT ops · {outboxCount} queued
        </span>
      </div>
    </aside>
  );
}
