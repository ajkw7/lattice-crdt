import { useLayoutEffect, useMemo, useRef, useState, type FormEvent, type ReactNode } from 'react';
import { DOC_ACCENT_COLORS, type DocumentView } from '../../shared/crdt/workspace-crdt.js';
import type { RgaId } from '../../shared/crdt/rga-text.js';
import type { PresenceState, TaskPriority } from '../../shared/protocol/types.js';
import type { SyncEngine } from '../sync/sync-engine.js';
import { TaskBoard } from './TaskBoard.js';

interface DocumentEditorProps {
  doc: DocumentView;
  engine: SyncEngine;
  peers: PresenceState[];
  lastRemoteEditAt: number;
}

type ViewMode = 'write' | 'preview' | 'split';

function renderInlineMarkdown(text: string): ReactNode[] {
  const parts: ReactNode[] = [];
  const regex = /(\*\*[^*]+\*\*|`[^`]+`|\*[^*]+\*)/g;
  let lastIndex = 0;
  let match: RegExpExecArray | null;
  let key = 0;

  while ((match = regex.exec(text)) !== null) {
    if (match.index > lastIndex) {
      parts.push(text.slice(lastIndex, match.index));
    }
    const token = match[0];
    if (token.startsWith('**') && token.endsWith('**')) {
      parts.push(<strong key={key++}>{token.slice(2, -2)}</strong>);
    } else if (token.startsWith('`') && token.endsWith('`')) {
      parts.push(<code key={key++}>{token.slice(1, -1)}</code>);
    } else if (token.startsWith('*') && token.endsWith('*')) {
      parts.push(<em key={key++}>{token.slice(1, -1)}</em>);
    }
    lastIndex = match.index + token.length;
  }

  if (lastIndex < text.length) {
    parts.push(text.slice(lastIndex));
  }
  return parts;
}

function SafeMarkdownPreview({ markdown }: { markdown: string }) {
  const blocks = useMemo(() => {
    const lines = markdown.split('\n');
    const nodes: ReactNode[] = [];
    let i = 0;
    let key = 0;

    while (i < lines.length) {
      const line = lines[i];

      if (line.startsWith('```')) {
        const codeLines: string[] = [];
        i += 1;
        while (i < lines.length && !lines[i].startsWith('```')) {
          codeLines.push(lines[i]);
          i += 1;
        }
        i += 1;
        nodes.push(
          <pre key={key++}>
            <code>{codeLines.join('\n')}</code>
          </pre>
        );
        continue;
      }

      if (line.startsWith('# ')) {
        nodes.push(<h1 key={key++}>{renderInlineMarkdown(line.slice(2))}</h1>);
        i += 1;
        continue;
      }
      if (line.startsWith('## ')) {
        nodes.push(<h2 key={key++}>{renderInlineMarkdown(line.slice(3))}</h2>);
        i += 1;
        continue;
      }
      if (line.startsWith('### ')) {
        nodes.push(<h3 key={key++}>{renderInlineMarkdown(line.slice(4))}</h3>);
        i += 1;
        continue;
      }

      if (line.startsWith('> ')) {
        nodes.push(<blockquote key={key++}>{renderInlineMarkdown(line.slice(2))}</blockquote>);
        i += 1;
        continue;
      }

      if (line.startsWith('- ') || line.startsWith('* ')) {
        const items: ReactNode[] = [];
        while (i < lines.length && (lines[i].startsWith('- ') || lines[i].startsWith('* '))) {
          items.push(<li key={key++}>{renderInlineMarkdown(lines[i].slice(2))}</li>);
          i += 1;
        }
        nodes.push(<ul key={key++}>{items}</ul>);
        continue;
      }

      if (!line.trim()) {
        i += 1;
        continue;
      }

      nodes.push(<p key={key++}>{renderInlineMarkdown(line)}</p>);
      i += 1;
    }

    return nodes;
  }, [markdown]);

  return <div className="markdown-preview">{blocks}</div>;
}

function offsetToLineCol(text: string, offset: number): { line: number; col: number } {
  const clamped = Math.max(0, Math.min(offset, text.length));
  let line = 1;
  let lastNewline = -1;
  for (let i = 0; i < clamped; i++) {
    if (text[i] === '\n') {
      line += 1;
      lastNewline = i;
    }
  }
  return { line, col: clamped - lastNewline };
}

export function DocumentEditor({ doc, engine, peers, lastRemoteEditAt }: DocumentEditorProps) {
  const [viewMode, setViewMode] = useState<ViewMode>('split');
  const [tagDraft, setTagDraft] = useState('');
  const textareaRef = useRef<HTMLTextAreaElement | null>(null);
  const anchorsRef = useRef<{ start: RgaId | null; end: RgaId | null } | null>(null);
  const typingTimerRef = useRef<ReturnType<typeof setTimeout> | null>(null);

  const peersInDoc = peers.filter((p) => p.activeDocId === doc.id);

  // Restore cursor/selection via RGA anchors after remote edits mutate doc.text.
  useLayoutEffect(() => {
    const textarea = textareaRef.current;
    if (!textarea || document.activeElement !== textarea || !anchorsRef.current) return;
    if (lastRemoteEditAt === 0) return;

    const nextStart = engine.resolveTextAnchor(doc.id, anchorsRef.current.start);
    const nextEnd = engine.resolveTextAnchor(doc.id, anchorsRef.current.end);
    if (textarea.selectionStart !== nextStart || textarea.selectionEnd !== nextEnd) {
      textarea.setSelectionRange(nextStart, nextEnd);
    }
  }, [doc.text, doc.id, engine, lastRemoteEditAt]);

  // The editor stays mounted when another document is opened; its cursor and timer belong to this one.
  useLayoutEffect(
    () => () => {
      if (typingTimerRef.current) clearTimeout(typingTimerRef.current);
      typingTimerRef.current = null;
      anchorsRef.current = null;
    },
    [doc.id]
  );

  const publishCursor = (isTyping: boolean) => {
    const textarea = textareaRef.current;
    if (!textarea) return;
    const start = textarea.selectionStart ?? 0;
    const end = textarea.selectionEnd ?? start;
    const startAnchor = engine.getTextAnchorAt(doc.id, start);
    const endAnchor = engine.getTextAnchorAt(doc.id, end);
    anchorsRef.current = { start: startAnchor, end: endAnchor };

    engine.updatePresence({
      activeDocId: doc.id,
      cursorAnchor: startAnchor,
      selectionEndAnchor: endAnchor,
      cursorIndex: start,
      isTyping
    });
  };

  const handleTextChange = (nextText: string) => {
    engine.updateDocumentText(doc.id, nextText);
    publishCursor(true);

    if (typingTimerRef.current) clearTimeout(typingTimerRef.current);
    typingTimerRef.current = setTimeout(() => {
      publishCursor(false);
    }, 900);
  };

  const handleAddTag = (e: FormEvent) => {
    e.preventDefault();
    const cleaned = tagDraft.trim();
    if (!cleaned) return;
    engine.addTag(doc.id, cleaned);
    setTagDraft('');
  };

  return (
    <main className="editor-column">
      <div className="doc-header">
        <div className="doc-title-row">
          <input
            className="doc-title-input"
            value={doc.title}
            onChange={(e) => engine.setDocumentTitle(doc.id, e.target.value)}
            placeholder="Untitled Note"
            aria-label="Document title"
          />
          <div className="accent-picker" role="group" aria-label="Accent color">
            {DOC_ACCENT_COLORS.map((color) => (
              <button
                key={color}
                type="button"
                className={`accent-swatch ${doc.accent === color ? 'active' : ''}`}
                style={{ background: color }}
                title={`Set accent ${color}`}
                onClick={() => engine.setDocumentAccent(doc.id, color)}
              />
            ))}
          </div>
        </div>

        <div className="doc-meta-bar">
          <div className="tags-wrap">
            {doc.tags.map((tag) => (
              <span key={tag} className="tag-chip">
                #{tag}
                <button
                  type="button"
                  title={`Remove tag ${tag}`}
                  onClick={() => engine.removeTag(doc.id, tag)}
                >
                  ×
                </button>
              </span>
            ))}
            <form onSubmit={handleAddTag}>
              <input
                className="tag-add-input"
                placeholder="+ add tag"
                value={tagDraft}
                onChange={(e) => setTagDraft(e.target.value)}
              />
            </form>
          </div>

          <div className="segmented" role="group" aria-label="Editor view mode">
            <button
              type="button"
              className={viewMode === 'write' ? 'active' : ''}
              onClick={() => setViewMode('write')}
            >
              Write
            </button>
            <button
              type="button"
              className={viewMode === 'split' ? 'active' : ''}
              onClick={() => setViewMode('split')}
            >
              Split
            </button>
            <button
              type="button"
              className={viewMode === 'preview' ? 'active' : ''}
              onClick={() => setViewMode('preview')}
            >
              Preview
            </button>
          </div>
        </div>
      </div>

      {peersInDoc.length > 0 && (
        <div className="presence-bar">
          {peersInDoc.map((peer) => {
            const resolvedOffset =
              peer.cursorAnchor !== null
                ? engine.resolveTextAnchor(doc.id, peer.cursorAnchor)
                : peer.cursorIndex ?? 0;
            const pos = offsetToLineCol(doc.text, resolvedOffset);
            return (
              <span key={peer.replicaId} className="presence-chip">
                <span className="peer-dot" style={{ background: peer.color }} />
                <span>
                  <strong>{peer.displayName}</strong> Ln {pos.line}, Col {pos.col}
                  {peer.isTyping ? ' · typing…' : ''}
                </span>
              </span>
            );
          })}
        </div>
      )}

      <div className={`editor-panes ${viewMode === 'split' ? 'split' : ''}`}>
        {(viewMode === 'write' || viewMode === 'split') && (
          <textarea
            ref={textareaRef}
            className="editor-textarea"
            value={doc.text}
            onChange={(e) => handleTextChange(e.target.value)}
            onSelect={() => publishCursor(false)}
            onFocus={() => publishCursor(false)}
            placeholder="Start typing… every character is stored as an RGA CRDT node."
            spellCheck={false}
          />
        )}
        {(viewMode === 'preview' || viewMode === 'split') && (
          <SafeMarkdownPreview markdown={doc.text} />
        )}
      </div>

      <TaskBoard
        tasks={doc.tasks}
        onAddTask={(title, priority) => engine.addTask(doc.id, title, priority)}
        onToggleDone={(taskId, done) => engine.setTaskDone(doc.id, taskId, done)}
        onUpdateTitle={(taskId, title) => engine.setTaskTitle(doc.id, taskId, title)}
        onCyclePriority={(taskId, next: TaskPriority) => engine.setTaskPriority(doc.id, taskId, next)}
        onDeleteTask={(taskId) => engine.deleteTask(doc.id, taskId)}
      />
    </main>
  );
}
