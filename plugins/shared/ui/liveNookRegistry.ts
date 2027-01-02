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

import { computed, context, signal, untracked, type JSX } from 'nsh';
import type { HandoverPhase, NookAttention, NookKind } from '../handBarState';
import type { NookCorner, NookSize } from '../liveNookGeometry';
import {
  MAX_LIVE_NOOK_SLOTS,
  activeNookSlot,
  createInitialLiveNookState,
  hasFloatingNookDemand,
  removeNookSlot,
  selectNookSlot,
  setNookActiveHost,
  setNookCorner,
  setNookTuckYRatio,
  shouldFloatingPanelTakeFocus,
  summarizeNookAttention,
  toggleNookDrawer,
  tuckNookStage,
  untuckNookStage,
  upsertNookSlot,
  type LiveNookAttentionSummary,
  type LiveNookRenderHost,
  type LiveNookState,
  type NookSlotMeta,
} from '../liveNookRegistryCore';

export type LiveNookSlotActions = {
  takeOver?(): void;
  handBack?(): void;
  releaseInput?(): void;
  cancel?(): void;
  retry?(): void;
  present?(): void;
  togglePin?(): void;
  follow?(): void;
  openFull?(): void;
  dismiss?(): void;
};

export type LiveNookSlotEntry = {
  id: string;
  kind: NookKind;
  sessionId: string;
  sessionTitle: () => string;
  title: () => string;
  phase: () => HandoverPhase;
  attention: () => NookAttention;
  live: () => boolean;
  holdingInput: () => boolean;
  secretPromptActive?: () => boolean;
  promptReason?: () => string | null;
  softTimeoutRemainingSec?: () => number | null;
  errorText?: () => string | null;
  mediaSize?: () => NookSize | null;
  pinned?: () => boolean;
  following?: () => boolean;
  canTakeOver?: () => boolean;
  canHandBack?: () => boolean;
  canCancel?: () => boolean;
  canRetry?: () => boolean;
  actions: LiveNookSlotActions;
  renderBody: (context: { compact: boolean; host: LiveNookRenderHost }) => JSX.Element;
};

export type LiveNookRegistry = {
  state: () => LiveNookState;
  entries: () => readonly LiveNookSlotEntry[];
  activeEntry: () => LiveNookSlotEntry | null;
  activeHost: () => LiveNookRenderHost;
  summary: () => LiveNookAttentionSummary;
  hasFloatingDemand: () => boolean;
  floatingPanelNeedsFocus: () => boolean;
  hasSlot(id: string): boolean;
  register(entry: LiveNookSlotEntry): () => void;
  sync(id: string): void;
  select(id: string, options?: { untuck?: boolean }): void;
  setActiveHost(host: LiveNookRenderHost): void;
  releaseActiveInput(): void;
  tuck(options?: { corner?: NookCorner; yRatio?: number }): void;
  untuck(corner?: NookCorner): void;
  toggleTuck(): void;
  setCorner(corner: NookCorner): void;
  setTuckYRatio(ratio: number): void;
  toggleDrawer(): void;
};

function slotMetaUnchanged(a: NookSlotMeta | undefined, b: NookSlotMeta): boolean {
  if (!a) return false;
  return (
    a.kind === b.kind &&
    a.sessionId === b.sessionId &&
    a.sessionTitle === b.sessionTitle &&
    a.title === b.title &&
    a.phase === b.phase &&
    a.attention === b.attention &&
    a.live === b.live &&
    a.holdingInput === b.holdingInput
  );
}

export function createLiveNookRegistry(initialCorner: NookCorner = 'top right'): LiveNookRegistry {
  const state = signal<LiveNookState>(createInitialLiveNookState(initialCorner));
  const entryMap = new Map<string, LiveNookSlotEntry>();
  const lastMetaById = new Map<string, NookSlotMeta>();
  const entryVersion = signal(0);
  let clock = 1;

  const snapshotMeta = (entry: LiveNookSlotEntry): NookSlotMeta =>
    untracked(() => ({
      id: entry.id,
      kind: entry.kind,
      sessionId: entry.sessionId,
      sessionTitle: entry.sessionTitle(),
      title: entry.title(),
      phase: entry.phase(),
      attention: entry.attention(),
      live: entry.live(),
      holdingInput: entry.holdingInput(),
      updatedAt: clock,
    }));

  const sync = (id: string) => {
    const entry = entryMap.get(id);
    if (!entry) return;
    untracked(() => {
      const prev = state();
      const meta = snapshotMeta(entry);
      const inState = prev.slots.some((slot) => slot.id === id);
      // Avoid pointless upsert/eviction churn and clock bumps for unchanged standby entries at capacity.
      if (
        !inState &&
        prev.slots.length >= MAX_LIVE_NOOK_SLOTS &&
        slotMetaUnchanged(lastMetaById.get(id), meta)
      ) {
        return;
      }
      lastMetaById.set(id, meta);
      const next = upsertNookSlot(prev, { ...meta, updatedAt: clock + 1 });
      if (next !== prev) {
        clock += 1;
        state.set(next);
      }
    });
  };

  const register = (entry: LiveNookSlotEntry) => {
    entryMap.set(entry.id, entry);
    untracked(() => {
      entryVersion.set(entryVersion() + 1);
    });
    sync(entry.id);
    return () => {
      if (entryMap.get(entry.id) !== entry) return;
      entryMap.delete(entry.id);
      lastMetaById.delete(entry.id);
      untracked(() => {
        entryVersion.set(entryVersion() + 1);
        const prev = state();
        let next = removeNookSlot(prev, entry.id);
        // When removing a slot frees capacity, promote standby registered entries back into state.slots.
        if (next.slots.length < MAX_LIVE_NOOK_SLOTS && entryMap.size > next.slots.length) {
          const present = new Set(next.slots.map((slot) => slot.id));
          for (const standby of entryMap.values()) {
            if (present.has(standby.id)) continue;
            const standbyMeta = snapshotMeta(standby);
            clock += 1;
            next = upsertNookSlot(next, { ...standbyMeta, updatedAt: clock });
            present.add(standby.id);
            if (next.slots.length >= MAX_LIVE_NOOK_SLOTS) break;
          }
        }
        if (next !== prev) state.set(next);
      });
    };
  };

  const entries = computed<readonly LiveNookSlotEntry[]>(() => {
    entryVersion();
    const list: LiveNookSlotEntry[] = [];
    for (const slot of state().slots) {
      const entry = entryMap.get(slot.id);
      if (entry) list.push(entry);
    }
    return list;
  });

  const activeEntry = computed<LiveNookSlotEntry | null>(() => {
    entryVersion();
    const active = activeNookSlot(state());
    return active ? (entryMap.get(active.id) ?? null) : null;
  });

  const activeHost = computed<LiveNookRenderHost>(() => state().activeHost);
  const summary = computed(() => summarizeNookAttention(state().slots));
  const hasFloatingDemand = computed(() => hasFloatingNookDemand(state()));
  const floatingPanelNeedsFocus = computed(() => shouldFloatingPanelTakeFocus(state()));

  return {
    state,
    entries,
    activeEntry,
    activeHost,
    summary,
    hasFloatingDemand,
    floatingPanelNeedsFocus,
    hasSlot(id) {
      return untracked(state).slots.some((slot) => slot.id === id);
    },
    register,
    sync,
    select(id, options) {
      untracked(() => {
        const prev = state();
        const next = selectNookSlot(prev, id, options);
        if (next !== prev) state.set(next);
      });
    },
    setActiveHost(host) {
      untracked(() => {
        const prev = state();
        const next = setNookActiveHost(prev, host);
        if (next !== prev) state.set(next);
      });
    },
    releaseActiveInput() {
      untracked(() => {
        const active = activeNookSlot(state());
        if (!active) return;
        const entry = entryMap.get(active.id);
        if (!entry) return;
        if (entry.actions.releaseInput) entry.actions.releaseInput();
        else if (entry.holdingInput()) entry.actions.handBack?.();
      });
    },
    tuck(options) {
      untracked(() => {
        state.set(tuckNookStage(state(), options));
      });
    },
    untuck(corner) {
      untracked(() => {
        state.set(untuckNookStage(state(), corner));
      });
    },
    toggleTuck() {
      untracked(() => {
        const prev = state();
        state.set(prev.tucked ? untuckNookStage(prev) : tuckNookStage(prev));
      });
    },
    setCorner(corner) {
      untracked(() => {
        const prev = state();
        const next = setNookCorner(prev, corner);
        if (next !== prev) state.set(next);
      });
    },
    setTuckYRatio(ratio) {
      untracked(() => {
        const prev = state();
        const next = setNookTuckYRatio(prev, ratio);
        if (next !== prev) state.set(next);
      });
    },
    toggleDrawer() {
      untracked(() => {
        const prev = state();
        const next = toggleNookDrawer(prev);
        if (next !== prev) state.set(next);
      });
    },
  };
}

// Workbench and workspace/conversation plugins compile into separate bundles;
// share context identity across bundles via Symbol.for (matching host.ts & bakaNavigation.ts).
export const LIVE_NOOK_CONTEXT_KEY = Symbol.for('maka.workbench.liveNookContext');
const sharedLiveNook = globalThis as {
  [LIVE_NOOK_CONTEXT_KEY]?: ReturnType<typeof context<LiveNookRegistry | null>>;
};

export const useLiveNookRegistry = (sharedLiveNook[LIVE_NOOK_CONTEXT_KEY] ??=
  context<LiveNookRegistry | null>(null));
export const LiveNookProvider = useLiveNookRegistry.Provider;
