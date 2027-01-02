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

import { cleanup, effect, platform, signal, untracked } from 'nsh';
import type { ResourceUpdate } from '../../../../../packages/plugin-sdk/src/generated/runtime.js';
import type { Host } from '../../../../../plugins/shared/ui/host';
import { createScopedCatalog } from '../../../../../plugins/agent/conversations/ui/scopedCatalog';
import {
  completed,
  createAgentTerminalModel,
  terminalRunning,
  type TerminalModel,
} from '../../../../../plugins/workspace/workspace-files/ui/terminalState';
import {
  connectTerminalModelsToNook,
  createHostHandoverResponder,
} from '../../../../../plugins/workspace/workspace-files/ui/nook/liveNookBridges';
import type { LiveNookRegistry } from '../../../../../plugins/shared/ui/liveNookRegistry';

const INITIAL_RECONNECT_MS = 1000;
const MAX_RECONNECT_MS = 15_000;

type SessionTerminalWatcher = {
  sessionId: string;
  stop: () => void;
};

/**
 * Workbench-root background observer for all active Agent & Worker sessions.
 * Subscribes to terminal.watchList({ liveOnly: true }) backed directly by in-memory
 * Host ShellResources (zero historical SQLite scans, zero 64-row pagination truncation)
 * so background PTYs surface !ECHO and activeHandover metadata immediately.
 */
export function GlobalLiveNookSources(props: {
  host: () => Host | null;
  registry: LiveNookRegistry;
  enabled: () => boolean;
  openSessionTerminal?: (sessionId: string, processRef: string) => void;
}) {
  const models = signal<readonly TerminalModel[]>([]);
  const sessionTitles = new Map<string, string>();
  const watchers = new Map<string, SessionTerminalWatcher>();
  const modelsByKey = new Map<string, TerminalModel>();

  const publishModels = () => {
    untracked(() => {
      models.set([...modelsByKey.values()]);
    });
  };

  const modelKey = (sessionId: string, ref: string) => sessionId + ':' + ref;

  const activeCatalog = createScopedCatalog(
    {
      query: ((endpoint: string, method: string, input: unknown) => {
        const h = props.host();
        if (!h) return Promise.reject(new Error('Host unavailable'));
        return (h.query as (e: string, m: string, i: unknown) => Promise<unknown>)(
          endpoint,
          method,
          input,
        );
      }) as Host['query'],
      subscribe: ((endpoint: string, method: string, input: unknown) => {
        const h = props.host();
        if (!h) return Promise.reject(new Error('Host unavailable'));
        return (h.subscribe as (e: string, m: string, i: unknown) => Promise<unknown>)(
          endpoint,
          method,
          input,
        );
      }) as Host['subscribe'],
    },
    () =>
      props.enabled() && props.host() && platform.idiom !== 'terminal' ? { kind: 'all' } : null,
    { filter: 'active' },
  );

  const startSessionWatcher = (host: Host, sessionId: string): SessionTerminalWatcher => {
    let alive = true;
    let stream: Awaited<ReturnType<Host['subscribe']>> | null = null;
    let reconnectTimer: ReturnType<typeof setTimeout> | undefined;
    const ownedKeys = new Set<string>();

    const clearReconnect = () => {
      if (reconnectTimer !== undefined) {
        clearTimeout(reconnectTimer);
        reconnectTimer = undefined;
      }
    };

    const applyEntry = (entry: ResourceUpdate) => {
      if (!alive || entry.sessionId !== sessionId) return;
      if (entry.initiator !== 'agent' || entry.result.mode !== 'pty') return;
      const key = modelKey(sessionId, entry.result.ref);
      const keep = terminalRunning(entry) || Boolean(entry.result.awaitingInput);
      const existing = modelsByKey.get(key);
      if (!keep) {
        if (existing) {
          existing.dispose();
          modelsByKey.delete(key);
          ownedKeys.delete(key);
          publishModels();
        }
        return;
      }
      if (existing) {
        existing.update(entry);
      } else {
        const created = createAgentTerminalModel(host, entry, {
          admitted: () => alive,
          autoAcquire: false,
          onRemoved: () => {
            if (modelsByKey.get(key) === created) {
              modelsByKey.delete(key);
              ownedKeys.delete(key);
              publishModels();
            }
          },
        });
        modelsByKey.set(key, created);
        ownedKeys.add(key);
        publishModels();
      }
    };

    const reconcileLive = (resources: readonly ResourceUpdate[]) => {
      const activeKeys = new Set<string>();
      for (const item of resources) {
        if (item.sessionId !== sessionId) continue;
        if (item.initiator !== 'agent' || item.result.mode !== 'pty') continue;
        const keep = terminalRunning(item) || Boolean(item.result.awaitingInput);
        if (keep) activeKeys.add(modelKey(sessionId, item.result.ref));
        applyEntry(item);
      }
      let removedAny = false;
      for (const key of [...ownedKeys]) {
        if (!activeKeys.has(key)) {
          const existing = modelsByKey.get(key);
          if (existing) {
            existing.dispose();
            modelsByKey.delete(key);
            removedAny = true;
          }
          ownedKeys.delete(key);
        }
      }
      if (removedAny) publishModels();
    };

    const runLoop = async () => {
      let backoffMs = INITIAL_RECONNECT_MS;
      while (alive) {
        try {
          // liveOnly: true projects directly from in-memory Host ShellResources (never scans history).
          const opened = await host.subscribe('terminal', 'watchList', {
            sessionId,
            offset: 0,
            humanOnly: false,
            liveOnly: true,
          });
          if (!alive) {
            await opened.close().catch(() => {});
            return;
          }
          stream = opened;
          backoffMs = INITIAL_RECONNECT_MS;
          for (;;) {
            const update = await opened.next();
            if (!alive || !update) break;
            reconcileLive(completed(update).resources);
          }
        } catch {
          // Transient stream failure or session retirement; backoff if still active.
        } finally {
          if (stream) {
            const owned = stream;
            stream = null;
            await owned.close().catch(() => {});
          }
        }
        if (!alive) return;
        const delay = backoffMs;
        backoffMs = Math.min(backoffMs * 2, MAX_RECONNECT_MS);
        await new Promise<void>((resolve) => {
          clearReconnect();
          reconnectTimer = setTimeout(() => {
            reconnectTimer = undefined;
            resolve();
          }, delay);
        });
      }
    };

    void runLoop();

    return {
      sessionId,
      stop() {
        alive = false;
        clearReconnect();
        const owned = stream;
        stream = null;
        if (owned) void owned.close().catch(() => {});
        let removedAny = false;
        for (const key of ownedKeys) {
          const model = modelsByKey.get(key);
          if (model) {
            model.dispose();
            modelsByKey.delete(key);
            removedAny = true;
          }
        }
        ownedKeys.clear();
        if (removedAny) publishModels();
      },
    };
  };

  effect(() => {
    const host = props.host();
    const enabled = props.enabled() && platform.idiom !== 'terminal';
    const sessions = enabled && host ? activeCatalog() : [];
    const desiredIds = new Set<string>();
    for (const sess of sessions) {
      desiredIds.add(sess.id);
      if (sess.title) sessionTitles.set(sess.id, sess.title);
    }
    for (const [id, watcher] of [...watchers.entries()]) {
      if (!desiredIds.has(id)) {
        watcher.stop();
        watchers.delete(id);
        sessionTitles.delete(id);
      }
    }
    for (const id of [...sessionTitles.keys()]) {
      if (!desiredIds.has(id)) sessionTitles.delete(id);
    }
    if (host) {
      for (const id of desiredIds) {
        if (!watchers.has(id)) {
          watchers.set(id, startSessionWatcher(host, id));
        }
      }
    }
  });

  const responder = () => {
    const h = props.host();
    return h ? createHostHandoverResponder(h) : null;
  };

  connectTerminalModelsToNook(props.registry, {
    models: () => models(),
    sessionTitle: (sessionId) => sessionTitles.get(sessionId) || '',
    confirmHandover: (sessionId, processRef, requestId) =>
      responder()?.confirmHandover(sessionId, processRef, requestId) ?? Promise.resolve(false),
    cancelHandover: (sessionId, processRef, requestId) =>
      responder()?.cancelHandover(sessionId, processRef, requestId) ?? Promise.resolve(false),
    checkInteractionTimedOut: (sessionId, requestId) =>
      responder()?.checkInteractionTimedOut(sessionId, requestId) ?? Promise.resolve(false),
    ...(props.openSessionTerminal
      ? {
          openFull: (model) =>
            props.openSessionTerminal?.(model.target.sessionId, model.target.ref),
        }
      : {}),
  });

  cleanup(() => {
    for (const watcher of watchers.values()) watcher.stop();
    watchers.clear();
    sessionTitles.clear();
    for (const model of modelsByKey.values()) model.dispose();
    modelsByKey.clear();
  });

  return null;
}
