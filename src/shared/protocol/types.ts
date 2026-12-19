import type { HlcTimestamp } from '../crdt/hlc.js';
import type { RgaId } from '../crdt/rga-text.js';

export type VersionVector = Record<string, number>;

export type TaskPriority = 'low' | 'medium' | 'high';

export interface OpEnvelope {
  opId: string;
  replicaId: string;
  seq: number;
  hlc: HlcTimestamp;
}

export type CrdtOpPayload =
  | { type: 'doc:add'; docId: string; tag: string }
  | { type: 'doc:remove'; docId: string; observedTags: string[] }
  | { type: 'doc:set-title'; docId: string; title: string }
  | { type: 'doc:set-accent'; docId: string; accent: string }
  | { type: 'doc:tag-add'; docId: string; tagName: string; tag: string }
  | { type: 'doc:tag-remove'; docId: string; tagName: string; observedTags: string[] }
  | { type: 'doc:text-insert'; docId: string; id: RgaId; originLeft: RgaId | null; value: string }
  | { type: 'doc:text-delete'; docId: string; targetId: RgaId }
  | { type: 'task:add'; docId: string; taskId: string; tag: string; orderId: RgaId; originLeft: RgaId | null }
  | { type: 'task:remove'; docId: string; taskId: string; observedTags: string[] }
  | { type: 'task:set-title'; docId: string; taskId: string; title: string }
  | { type: 'task:set-done'; docId: string; taskId: string; done: boolean }
  | { type: 'task:set-priority'; docId: string; taskId: string; priority: TaskPriority };

export type CrdtOp = OpEnvelope & CrdtOpPayload;

export interface PeerProfile {
  replicaId: string;
  displayName: string;
  color: string;
}

export interface PresenceState extends PeerProfile {
  activeDocId: string | null;
  cursorAnchor: RgaId | null;
  selectionEndAnchor: RgaId | null;
  cursorIndex: number | null;
  isTyping: boolean;
  lastSeen: number;
}

export type ClientWsMessage =
  | {
      type: 'sync:hello';
      roomId: string;
      replicaId: string;
      versionVector: VersionVector;
      profile: PeerProfile;
    }
  | {
      type: 'sync:ops';
      roomId: string;
      ops: CrdtOp[];
    }
  | {
      type: 'presence:update';
      roomId: string;
      presence: PresenceState;
    }
  | {
      type: 'ping';
      ts: number;
    };

export type ServerWsMessage =
  | {
      type: 'sync:welcome';
      roomId: string;
      serverVersionVector: VersionVector;
      missingOps: CrdtOp[];
      peers: PresenceState[];
    }
  | {
      type: 'sync:ops';
      roomId: string;
      ops: CrdtOp[];
      serverVersionVector: VersionVector;
    }
  | {
      type: 'sync:ack';
      roomId: string;
      opIds: string[];
      serverVersionVector: VersionVector;
    }
  | {
      type: 'presence:state';
      roomId: string;
      peers: PresenceState[];
    }
  | {
      type: 'pong';
      ts: number;
    }
  | {
      type: 'error';
      code: string;
      message: string;
    };
