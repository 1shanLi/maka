/*
 * Licensed to the Apache Software Foundation (ASF) under one
 * or more contributor license agreements.  See the NOTICE file
 * distributed with this work for additional information
 * regarding copyright ownership.  The ASF licenses this file
 * to you under the Apache License, Version 2.0 (the
 * "License"); you may not use this file except in compliance
 * with the License.  You may obtain a copy of the License at
 *
 *     http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing,
 * software distributed under the License is distributed on an
 * "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
 * KIND, either express or implied.  See the License for the
 * specific language governing permissions and limitations
 * under the License.
 */

import { ErrorBoundary, mount, host as nshHost, signal, Storage, Text, View } from 'nsh';
import { Window } from 'nsh/desktop';
import type {
  AgentHistoryChunk,
  AgentObservation,
  AgentSession,
} from '../../../../../packages/plugin-sdk/src/index.js';
import {
  Conversation,
  type ConversationHandle,
} from '../../../../../plugins/agent/conversations/ui/Conversation';
import { createSessionHistoryCache } from '../../../../../plugins/agent/conversations/ui/sessionPoolCore';
import { createHost, HostProvider } from '../../../../../plugins/shared/ui/host';
import { loadConversationReadingPosition } from '../../../../../plugins/agent/conversations/ui/sessionScrollPosition';
import { DEFAULT_SCROLL_POSITION_KEY_PREFIX } from '../../../../../plugins/agent/conversations/ui/sessionScrollPositionCore';

type ScenarioMode =
  | 'cold-short'
  | 'cold-staging'
  | 'saved-clamped-bottom'
  | 'same-length-replace'
  | 'saved-clamped-stale-cache-blocked'
  | 'stale-cache-nav-cancel'
  | 'cached-preview-observe-fail'
  | 'tool-seeds-replay-eof'
  | 'watch-transcript-changed'
  | 'saved-above'
  | 'tall-unread';

function makeSession(id: string, overrides: Partial<AgentSession> = {}): AgentSession {
  return {
    id,
    kind: 'agent',
    revision: 5,
    title: 'Direct session ' + id,
    labels: [],
    updatedAt: 1_700_000_000_000,
    archived: false,
    pinned: false,
    parentSessionId: null,
    activity: 'idle',
    hasActiveChildren: false,
    hasUnread: true,
    unreadCount: 1,
    tailMessageId: 'msg-tail',
    lastReadMessageId: 'msg-prev',
    branch: null,
    permissions: { access: 'workspace_write', requestPermissions: true },
    boundaryRevision: 1,
    binding: { id: '47a24946-26e1-4451-9584-19e5120dfab8', permissionEpoch: 1 },
    dataSource: {
      stateDomain: '0'.repeat(64),
      deployment: '47a24946-26e1-4451-9584-19e5120dfab8',
      namespace: [],
    },
    workspace: { projectId: 'project-1', path: '/work/maka' },
    ...overrides,
  };
}

function makeHistoryChunks(
  turnCount: number,
  tailText: string,
  tailIdPrefix = 'msg-a',
): { chunks: AgentHistoryChunk[]; tailMessageId: string; prevMessageId: string; through: number } {
  const chunks: AgentHistoryChunk[] = [];
  let seq = 1;
  let prevMessageId = '';
  let tailMessageId = '';
  for (let t = 1; t <= turnCount; t++) {
    const turnId = `turn-${t}`;
    const userSeq = seq++;
    const userMsgId = `msg-u-${t}`;
    chunks.push({
      importedTurn: null,
      field: 'body',
      messageId: userMsgId,
      turnId,
      timestamp: 1_700_000_000_000 + userSeq * 1000,
      role: 'user',
      order: { path: [userSeq], itemIndex: 0 },
      position: { kind: 'live', sequence: userSeq, fact: `fact-${userSeq}`, itemIndex: 0 },
      offset: 0,
      totalBytes: 24,
      text: `User prompt number ${t}`,
      tool: null,
    });
    const asstSeq = seq++;
    const asstMsgId = t === turnCount ? `${tailIdPrefix}-${t}` : `msg-a-${t}`;
    const body = t === turnCount ? tailText : `Assistant reply number ${t}.`;
    chunks.push({
      importedTurn: null,
      field: 'body',
      messageId: asstMsgId,
      turnId,
      timestamp: 1_700_000_000_000 + asstSeq * 1000,
      role: 'assistant',
      order: { path: [asstSeq], itemIndex: 0 },
      position: { kind: 'live', sequence: asstSeq, fact: `fact-${asstSeq}`, itemIndex: 0 },
      offset: 0,
      totalBytes: body.length,
      text: body,
      tool: null,
      finalOutput: true,
    });
    if (t === turnCount - 1) prevMessageId = asstMsgId;
    if (t === turnCount) tailMessageId = asstMsgId;
  }
  return { chunks, tailMessageId, prevMessageId, through: seq };
}

function Fixture() {
  const mode = signal<ScenarioMode | null>(null);
  const sessionId = signal<string | null>(null);
  const visible = signal(true);
  const staging = signal(false);
  const slotDisplay = signal<'flex' | 'staging'>('flex');
  const markReadCalls = signal<string[]>([]);
  const savedCheck = signal('unchecked');
  const historyQueryCount = signal(0);
  const historyQueries = signal<string[]>([]);
  const observeQueryCount = signal(0);
  const historyGateState = signal<'open' | 'blocked'>('open');
  const watchState = signal<'idle' | 'live'>('idle');
  const watchSubCount = signal(0);
  const handle = signal<ConversationHandle | null>(null);
  const renderErr = signal('');

  const historyCache = createSessionHistoryCache<{
    kind: 'ready';
    through: number;
    chunks: AgentHistoryChunk[];
    before: null;
    after: null;
  }>();

  const sessions = new Map<string, AgentSession>();
  const histories = new Map<string, { chunks: AgentHistoryChunk[]; through: number }>();
  let observeDelayMs = 0;
  let blockNextHistoryCount = 0;
  let blockNextObserveCount = 0;
  let failNextObserveCount = 0;
  let historyWaiters: Array<() => void> = [];
  let observeWaiters: Array<() => void> = [];
  let watchQueue: unknown[] = [];
  let watchWaiter: ((v: unknown) => void) | null = null;
  let watchClosed = false;
  let toolSeedsReplayEof = false;

  const releaseHistoryGate = () => {
    const waiters = historyWaiters;
    historyWaiters = [];
    historyGateState.set('open');
    for (const resolve of waiters) resolve();
  };

  const releaseObserveGate = () => {
    const waiters = observeWaiters;
    observeWaiters = [];
    for (const resolve of waiters) resolve();
  };

  const pushWatchPage = (page: unknown) => {
    if (watchWaiter) {
      const resolve = watchWaiter;
      watchWaiter = null;
      resolve(page);
    } else {
      watchQueue.push(page);
    }
  };

  const setupScenario = async (nextMode: ScenarioMode, id: string) => {
    releaseHistoryGate();
    releaseObserveGate();
    blockNextHistoryCount = 0;
    blockNextObserveCount = 0;
    failNextObserveCount = 0;
    watchQueue = [];
    watchWaiter = null;
    watchClosed = false;
    toolSeedsReplayEof = false;
    renderErr.set('');
    savedCheck.set('unchecked');
    markReadCalls.set([]);
    historyQueryCount.set(0);
    historyQueries.set([]);
    observeQueryCount.set(0);
    historyGateState.set('open');
    watchState.set('idle');
    watchSubCount.set(0);
    sessionId.set(null);
    observeDelayMs = 0;

    if (nextMode === 'cold-short' || nextMode === 'cold-staging') {
      const h = makeHistoryChunks(12, 'Short unread reply at the bottom.');
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: h.prevMessageId,
        }),
      );
      histories.set(id, { chunks: h.chunks, through: h.through });
      if (nextMode === 'cold-staging') {
        visible.set(false);
        staging.set(true);
        slotDisplay.set('staging');
      } else {
        visible.set(true);
        staging.set(false);
        slotDisplay.set('flex');
      }
    } else if (nextMode === 'saved-clamped-bottom') {
      const h = makeHistoryChunks(12, 'Short unread reply after clamped restore.');
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: h.prevMessageId,
        }),
      );
      histories.set(id, { chunks: h.chunks, through: h.through });
      await Storage.setItem(
        DEFAULT_SCROLL_POSITION_KEY_PREFIX + id,
        JSON.stringify({
          kind: 'conversation',
          reading: 'chat',
          anchor: {
            kind: 'row',
            position: { kind: 'live', sequence: 21, fact: 'fact-21', itemIndex: 0 },
            field: 'body',
          },
          entryKey: 'live/21/body',
          turnKey: 'turn-11',
          offset: 0,
          fragmentOffset: 0,
          nearTail: true,
        }),
      );
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'same-length-replace') {
      const stale = makeHistoryChunks(12, 'Stale cached tail reply.', 'msg-stale');
      const fresh = makeHistoryChunks(
        12,
        'Fresh unread reply replacing tail in place.',
        'msg-fresh',
      );
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: fresh.tailMessageId,
          lastReadMessageId: fresh.prevMessageId,
        }),
      );
      histories.set(id, { chunks: fresh.chunks, through: fresh.through });
      await loadConversationReadingPosition(id);
      await historyCache.prefetch(
        id,
        'chat',
        async () => ({
          kind: 'ready',
          through: stale.through + 5,
          chunks: stale.chunks,
          before: null,
          after: null,
        }),
        () => 1000,
      );
      observeDelayMs = 80;
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'saved-clamped-stale-cache-blocked') {
      const stale = makeHistoryChunks(12, 'Stale cached tail reply.', 'msg-stale');
      const fresh = makeHistoryChunks(
        12,
        'Fresh unread reply replacing tail in place.',
        'msg-fresh',
      );
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: fresh.tailMessageId,
          lastReadMessageId: fresh.prevMessageId,
        }),
      );
      histories.set(id, { chunks: fresh.chunks, through: fresh.through });
      await Storage.setItem(
        DEFAULT_SCROLL_POSITION_KEY_PREFIX + id,
        JSON.stringify({
          kind: 'conversation',
          reading: 'chat',
          anchor: {
            kind: 'row',
            position: { kind: 'live', sequence: 21, fact: 'fact-21', itemIndex: 0 },
            field: 'body',
          },
          entryKey: 'live/21/body',
          turnKey: 'turn-11',
          offset: 0,
          fragmentOffset: 0,
          nearTail: true,
        }),
      );
      await loadConversationReadingPosition(id);
      await historyCache.prefetch(
        id,
        'chat',
        async () => ({
          kind: 'ready',
          through: stale.through + 5,
          chunks: stale.chunks,
          before: null,
          after: null,
        }),
        () => 1000,
      );
      observeDelayMs = 60;
      blockNextHistoryCount = 1;
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'stale-cache-nav-cancel') {
      const stale = makeHistoryChunks(12, 'Stale cached tail reply.', 'msg-stale');
      const fresh = makeHistoryChunks(
        12,
        'Fresh unread reply replacing tail in place.',
        'msg-fresh',
      );
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: fresh.tailMessageId,
          lastReadMessageId: fresh.prevMessageId,
        }),
      );
      histories.set(id, { chunks: fresh.chunks, through: fresh.through });
      await loadConversationReadingPosition(id);
      await historyCache.prefetch(
        id,
        'chat',
        async () => ({
          kind: 'ready',
          through: stale.through + 5,
          chunks: stale.chunks,
          before: null,
          after: null,
        }),
        () => 1000,
      );
      blockNextObserveCount = 2;
      blockNextHistoryCount = 2;
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'cached-preview-observe-fail') {
      const h = makeHistoryChunks(12, 'Cached unread reply recovered after observe retry.');
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: h.prevMessageId,
        }),
      );
      histories.set(id, { chunks: h.chunks, through: h.through });
      await Storage.setItem(
        DEFAULT_SCROLL_POSITION_KEY_PREFIX + id,
        JSON.stringify({
          kind: 'conversation',
          reading: 'chat',
          anchor: {
            kind: 'row',
            position: { kind: 'live', sequence: 21, fact: 'fact-21', itemIndex: 0 },
            field: 'body',
          },
          entryKey: 'live/21/body',
          turnKey: 'turn-11',
          offset: 0,
          fragmentOffset: 0,
          nearTail: true,
        }),
      );
      await loadConversationReadingPosition(id);
      await historyCache.prefetch(
        id,
        'chat',
        async () => ({
          kind: 'ready',
          through: h.through,
          chunks: h.chunks,
          before: null,
          after: null,
        }),
        () => 1000,
      );
      failNextObserveCount = 2;
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'tool-seeds-replay-eof') {
      const h = makeHistoryChunks(12, 'Already read reply with active executor tool.');
      sessions.set(
        id,
        makeSession(id, {
          revision: 5,
          hasUnread: false,
          unreadCount: 0,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: h.tailMessageId,
        }),
      );
      histories.set(id, { chunks: h.chunks, through: h.through });
      toolSeedsReplayEof = true;
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'watch-transcript-changed') {
      const h = makeHistoryChunks(12, 'Already read reply at the bottom.');
      sessions.set(
        id,
        makeSession(id, {
          revision: 5,
          hasUnread: false,
          unreadCount: 0,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: h.tailMessageId,
        }),
      );
      histories.set(id, { chunks: h.chunks, through: h.through });
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'saved-above') {
      const h = makeHistoryChunks(20, 'Short unread reply at the bottom.');
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: h.prevMessageId,
        }),
      );
      histories.set(id, { chunks: h.chunks, through: h.through });
      await Storage.setItem(
        DEFAULT_SCROLL_POSITION_KEY_PREFIX + id,
        JSON.stringify({
          kind: 'conversation',
          reading: 'chat',
          anchor: {
            kind: 'row',
            position: { kind: 'live', sequence: 1, fact: 'fact-1', itemIndex: 0 },
            field: 'body',
          },
          entryKey: 'live/1/body',
          turnKey: 'turn-1',
          offset: 0,
          fragmentOffset: 0,
          nearTail: false,
        }),
      );
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    } else if (nextMode === 'tall-unread') {
      const lines = Array.from(
        { length: 28 },
        (_, i) => `Paragraph ${i + 1}: long unread response extending below the viewport.`,
      ).join('\n\n');
      const h = makeHistoryChunks(8, lines);
      sessions.set(
        id,
        makeSession(id, {
          hasUnread: true,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: h.prevMessageId,
        }),
      );
      histories.set(id, { chunks: h.chunks, through: h.through });
      visible.set(true);
      staging.set(false);
      slotDisplay.set('flex');
    }

    mode.set(nextMode);
    sessionId.set(id);
  };

  const host = createHost({
    state: () => 'connected',
    rootId: 'local',
    assetUri: (uri: string) => uri,
    pathLabel: (p: unknown) => (typeof p === 'string' ? p : 'file'),
    hasService: () => true,
    hasMethod: () => true,
    recentModel: async () => null,
    setRecentModel: async () => {},
    recentWorkspaces: async () => [],
    setRecentWorkspace: async () => {},
    session: (id: string) => ({
      sessionId: id,
      draft: async () => ({ revision: 0, text: '', quotes: [], attachments: [] }),
      loadDraft: async () => ({ revision: 0, text: '', quotes: [], attachments: [] }),
      saveDraft: async () => ({ revision: 1 }),
      clearDraft: async () => {},
      pending: async () => [],
      pendingSends: async () => [],
      pendingAttachments: async () => [],
      interactions: async () => [],
    }),
    async query(endpoint: string, method: string, input: Record<string, unknown>) {
      const id = String(input.sessionId ?? '');
      if (endpoint === 'settings' && method === 'assistantPreferences') {
        return {
          revision: 1,
          language: 'auto',
          defaultSandboxMode: 'workspace-write',
          defaultWorkspaceDirectory: null,
          predictions: {
            enabled: false,
            ordinarySessionsOnly: false,
            liveSamplePercent: 100,
            catchUpSamplePercent: 100,
            prompt: null,
          },
        };
      }
      if (endpoint !== 'agent') return {};
      if (method === 'observe') {
        if (observeDelayMs > 0) await new Promise((r) => setTimeout(r, observeDelayMs));
        if (blockNextObserveCount > 0) {
          blockNextObserveCount -= 1;
          await new Promise<void>((resolve) => {
            observeWaiters.push(resolve);
          });
        }
        if (failNextObserveCount > 0) {
          failNextObserveCount -= 1;
          throw new Error('transient observe failure');
        }
        const s = sessions.get(id)!;
        const h = histories.get(id)!;
        queueMicrotask(() => observeQueryCount.set(observeQueryCount() + 1));
        const obs: AgentObservation = {
          session: s,
          lastCompletedTurnId: h.chunks.at(-1)?.turnId ?? null,
          compacting: null,
          through: h.through,
          run: null,
          parts: [],
          toolSeeds: toolSeedsReplayEof
            ? [{ toolUseId: 'tool-replay-1', startSequence: h.through }]
            : [],
        };
        return obs;
      }
      if (method === 'history') {
        const qDesc = `${input.through ?? 'null'}:${(input.position as { kind?: string })?.kind ?? '?'}`;
        queueMicrotask(() => {
          historyQueryCount.set(historyQueryCount() + 1);
          historyQueries.set([...historyQueries(), qDesc]);
        });
        if (blockNextHistoryCount > 0) {
          blockNextHistoryCount -= 1;
          queueMicrotask(() => historyGateState.set('blocked'));
          await new Promise<void>((resolve) => {
            historyWaiters.push(resolve);
          });
        }
        const h = histories.get(id)!;
        const requestedThrough = typeof input.through === 'number' ? input.through : h.through;
        if (requestedThrough > h.through) {
          const msg = `invalid-fence:${requestedThrough}>${h.through}`;
          queueMicrotask(() => renderErr.set(msg));
          throw new Error(msg);
        }
        const position = input.position as
          | { kind: 'after'; cursor?: { position?: { kind?: string; sequence?: number } } }
          | { kind: string }
          | undefined;
        let chunks = h.chunks.filter(
          (c) => c.position.kind !== 'live' || c.position.sequence <= requestedThrough,
        );
        if (position?.kind === 'after') {
          const afterSeq =
            position.cursor?.position?.kind === 'live'
              ? (position.cursor.position.sequence ?? 0)
              : 0;
          chunks = chunks.filter(
            (c) => c.position.kind === 'live' && c.position.sequence > afterSeq,
          );
        }
        return {
          kind: 'ready',
          through: requestedThrough,
          chunks,
          before: null,
          after: null,
        };
      }
      if (method === 'historyLandmarks') {
        const h = histories.get(id)!;
        return { through: h.through, landmarks: [] };
      }
      if (method === 'starredReplies') return { replies: [] };
      if (method === 'bakaOutbox') {
        return { isBaka: false, through: 0, readThrough: 0, items: [], nextBefore: null };
      }
      if (method === 'sessionWorkspaceAvailable') return true;
      if (method === 'pendingInteractions') return { revision: 0, entries: [] };
      if (method === 'projectMcp') return { kind: 'none' };
      if (method === 'execution') return { kind: 'empty' };
      return {};
    },
    async subscribe(endpoint: string, method: string) {
      if (endpoint !== 'agent' || method !== 'watch') {
        let end: ((v: null) => void) | undefined;
        return {
          next() {
            return new Promise((resolve) => {
              end = resolve;
            });
          },
          async close() {
            end?.(null);
          },
        };
      }
      queueMicrotask(() => watchSubCount.set(watchSubCount() + 1));
      if (toolSeedsReplayEof) {
        const through = histories.get(sessionId() ?? '')?.through ?? 25;
        let sentReplay = false;
        return {
          async next() {
            if (!sentReplay) {
              sentReplay = true;
              return {
                kind: 'events',
                through,
                nextAfter: through,
                events: [
                  {
                    sequence: through,
                    runId: 'run-replay',
                    turnId: 'turn-12',
                    fact: {
                      kind: 'executor_tool_start',
                      toolUseId: 'tool-replay-1',
                      name: 'Shell',
                    },
                  },
                ],
              };
            }
            return null;
          },
          async close() {},
        };
      }
      watchClosed = false;
      return {
        next() {
          if (watchClosed) return Promise.resolve(null);
          if (watchQueue.length > 0) return Promise.resolve(watchQueue.shift());
          queueMicrotask(() => watchState.set('live'));
          return new Promise((resolve) => {
            watchWaiter = resolve;
          });
        },
        async close() {
          watchClosed = true;
          const resolve = watchWaiter;
          watchWaiter = null;
          resolve?.(null);
        },
      };
    },
    async control(method: string, input: Record<string, unknown>) {
      if (method === 'markRead') {
        const id = String(input.sessionId ?? '');
        const messageId = String(input.messageId ?? '');
        markReadCalls.set([...markReadCalls(), `${id}:${messageId}`]);
        const prev = sessions.get(id)!;
        const next: AgentSession = {
          ...prev,
          hasUnread: false,
          unreadCount: 0,
          lastReadMessageId: messageId,
        };
        sessions.set(id, next);
        return {
          operationId: 'op-mark-read',
          reply: {
            receipt: {
              kind: 'recorded',
              outcome: {
                kind: 'returned',
                result: { kind: 'value', value: { kind: 'marked', session: next } },
              },
            },
          },
        };
      }
      return {
        operationId: 'op-other',
        reply: {
          receipt: {
            kind: 'recorded',
            outcome: { kind: 'returned', result: { kind: 'value', value: {} } },
          },
        },
      };
    },
  } as never);

  const shell = nshHost as unknown as { on(event: string, fn: (payload: unknown) => void): void };
  shell.on('start', (payload: unknown) => {
    const p = payload as { mode: ScenarioMode; id: string };
    void setupScenario(p.mode, p.id);
  });
  shell.on('jump-latest', () => {
    handle()?.jumpLatest(null);
  });
  shell.on('check-saved', (payload: unknown) => {
    const id = String(payload ?? '');
    void Storage.getItem(DEFAULT_SCROLL_POSITION_KEY_PREFIX + id).then((raw) => {
      savedCheck.set(raw ? 'present' : 'cleared');
    });
  });
  shell.on('switch-away', () => {
    visible.set(false);
    sessionId.set(null);
  });
  shell.on('release-history', () => {
    releaseHistoryGate();
  });
  shell.on('release-observe', () => {
    releaseObserveGate();
  });
  shell.on('start-reveal', () => {
    void handle()
      ?.reveal(
        {
          position: { kind: 'live', sequence: 1, fact: 'fact-1', itemIndex: 0 },
          messageId: 'msg-u-1',
          through: 25,
        } as never,
        () => true,
      )
      .catch(() => {});
  });
  shell.on('cancel-nav', () => {
    handle()?.focusHistory();
  });
  shell.on('advance-and-refresh', (payload: unknown) => {
    const p = payload as { id: string; turns: number };
    const h = makeHistoryChunks(p.turns, `Live unread reply turn ${p.turns}.`);
    const prev = sessions.get(p.id)!;
    sessions.set(
      p.id,
      makeSession(p.id, {
        revision: prev.revision + 1,
        hasUnread: true,
        unreadCount: 1,
        tailMessageId: h.tailMessageId,
        lastReadMessageId: prev.lastReadMessageId,
      }),
    );
    histories.set(p.id, { chunks: h.chunks, through: h.through });
    observeQueryCount.set(0);
    void handle()
      ?.refresh()
      .catch(() => {});
  });
  shell.on('push-watch-shared-through', (payload: unknown) => {
    const p = payload as { id: string; turns: number; blockHistory?: boolean; pages?: number };
    const h = makeHistoryChunks(p.turns, `Live unread reply turn ${p.turns}.`);
    const prev = sessions.get(p.id)!;
    const sameFence = histories.get(p.id)?.through === h.through;
    if (!sameFence) {
      sessions.set(
        p.id,
        makeSession(p.id, {
          revision: prev.revision + 1,
          hasUnread: true,
          unreadCount: 1,
          tailMessageId: h.tailMessageId,
          lastReadMessageId: prev.lastReadMessageId,
        }),
      );
      histories.set(p.id, { chunks: h.chunks, through: h.through });
    }
    observeQueryCount.set(0);
    if (p.blockHistory) blockNextHistoryCount = 1;
    if ((p.pages ?? 1) === 2) {
      pushWatchPage({
        kind: 'events',
        through: h.through,
        nextAfter: h.through - 1,
        events: [
          {
            sequence: h.through - 1,
            runId: 'run-1',
            turnId: `turn-${p.turns}`,
            fact: { kind: 'part_committed', messageId: `msg-u-${p.turns}`, partIndex: 0 },
          },
        ],
      });
      pushWatchPage({
        kind: 'events',
        through: h.through,
        nextAfter: h.through,
        events: [{ sequence: h.through, fact: { kind: 'transcript_changed' } }],
      });
    } else {
      pushWatchPage({
        kind: 'events',
        through: h.through,
        nextAfter: h.through,
        events: [{ sequence: h.through, fact: { kind: 'transcript_changed' } }],
      });
    }
  });
  shell.on('push-transcript-changed', (payload: unknown) => {
    const p = payload as {
      id: string;
      turns: number;
      observeTurns?: number;
      blockHistory?: boolean;
    };
    const observeTurns = p.observeTurns ?? p.turns;
    const h = makeHistoryChunks(observeTurns, `Live unread reply turn ${observeTurns}.`);
    const prev = sessions.get(p.id)!;
    sessions.set(
      p.id,
      makeSession(p.id, {
        revision: prev.revision + 1,
        hasUnread: true,
        unreadCount: 1,
        tailMessageId: h.tailMessageId,
        lastReadMessageId: prev.lastReadMessageId,
      }),
    );
    histories.set(p.id, { chunks: h.chunks, through: h.through });
    observeQueryCount.set(0);
    if (p.blockHistory) blockNextHistoryCount = 1;
    const eventThrough =
      observeTurns === p.turns ? h.through : makeHistoryChunks(p.turns, '').through;
    pushWatchPage({
      kind: 'events',
      through: eventThrough,
      nextAfter: eventThrough,
      events: [{ sequence: eventThrough, fact: { kind: 'transcript_changed' } }],
    });
  });

  const statusText = () =>
    `mode=${mode() ?? 'none'} reads=[${markReadCalls().join(',')}] saved=${savedCheck()} err=${renderErr()}`;
  const detailText = () =>
    `hist=${historyQueryCount()} obs=${observeQueryCount()} gate=${historyGateState()} watch=${watchState()}`;

  return (
    <HostProvider value={host}>
      <View style={{ flex: 1, flexDirection: 'column', minHeight: 0 }}>
        <If when={mode() === null}>
          <Text>fixture-ready</Text>
        </If>
        <Text>{statusText()}</Text>
        <Text>{detailText()}</Text>
        <Text>{`hlog=[${historyQueries().join(',')}]`}</Text>
        <Text>{`wsub=${watchSubCount()}`}</Text>
        <View style={{ flex: 1, minHeight: 0, position: 'relative' }}>
          <Each of={sessionId() ? [sessionId()!] : []} key={(id: string) => id}>
            {(id) => (
              <ErrorBoundary
                fallback={(err) => {
                  renderErr.set(String(err));
                  return <Text>{String(err)}</Text>;
                }}
              >
                <View
                  style={
                    slotDisplay() === 'flex'
                      ? { flex: 1, display: 'flex', flexDirection: 'column', minHeight: 0 }
                      : {
                          position: 'absolute',
                          top: 0,
                          right: 0,
                          bottom: 0,
                          left: 0,
                          display: 'flex',
                          flexDirection: 'column',
                          opacity: 0,
                          pointerEvents: 'none',
                        }
                  }
                >
                  <Conversation
                    client={host.session(id())}
                    forwardDestinations={{
                      projects: () => [],
                      bakaSession: () => null,
                      target: () => null,
                      create: async () => '',
                      open: () => {},
                    }}
                    control={async () => ({}) as never}
                    continuationPending={() => false}
                    bakaSession={() => null}
                    fork={async () => {}}
                    commands={() => {}}
                    connectionLost={() => false}
                    visible={visible}
                    foreground={() => true}
                    staging={staging}
                    historyCache={historyCache as never}
                    onVisualReady={(readyId) => {
                      if (mode() === 'cold-staging' && readyId === sessionId()) {
                        staging.set(false);
                        slotDisplay.set('flex');
                        visible.set(true);
                      }
                    }}
                    knownSession={(sid) => sessions.get(sid)}
                    browser={() =>
                      ({ available: false, open: false, toggle: () => {}, count: 0 }) as never
                    }
                    filesOpener={() => {}}
                    previewImage={() => {}}
                    openLink={async () => {}}
                    attach={(h) => handle.set(h)}
                    detach={() => handle.set(null)}
                    focusComposer={() => {}}
                    stopAction={() => () => {}}
                  />
                </View>
              </ErrorBoundary>
            )}
          </Each>
        </View>
      </View>
    </HostProvider>
  );
}

mount(() => (
  <Window id="main" title="Direct Unread Open Fixture">
    <Fixture />
  </Window>
));
