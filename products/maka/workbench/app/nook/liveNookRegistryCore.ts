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

import {
  attentionPriority,
  type HandoverPhase,
  type NookAttention,
  type NookKind,
} from './handBarState.ts';
import { clamp01, type NookCorner } from './liveNookGeometry.ts';

export const MAX_LIVE_NOOK_SLOTS = 8;

export type LiveNookRenderHost = 'main' | 'floating';

export type NookSlotMeta = {
  id: string;
  kind: NookKind;
  sessionId: string;
  sessionTitle: string;
  title: string;
  phase: HandoverPhase;
  attention: NookAttention;
  live: boolean;
  holdingInput: boolean;
  updatedAt: number;
};

export type LiveNookState = {
  slots: readonly NookSlotMeta[];
  selectedId: string | null;
  activeHost: LiveNookRenderHost;
  tucked: boolean;
  corner: NookCorner;
  tuckYRatio: number | null;
  drawerOpen: boolean;
  attentionPeek: boolean;
};

export type LiveNookAttentionSummary = {
  highest: NookAttention;
  attentionCount: number;
  secretCount: number;
  humanControlCount: number;
  liveCount: number;
  totalCount: number;
  urgentSlotId: string | null;
};

export function slotMetaEqual(a: NookSlotMeta, b: NookSlotMeta): boolean {
  return (
    a.id === b.id &&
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

export function createInitialLiveNookState(corner: NookCorner = 'top right'): LiveNookState {
  return {
    slots: [],
    selectedId: null,
    activeHost: 'main',
    tucked: false,
    corner,
    tuckYRatio: null,
    drawerOpen: false,
    attentionPeek: false,
  };
}

export function summarizeNookAttention(slots: readonly NookSlotMeta[]): LiveNookAttentionSummary {
  let highest: NookAttention = 'none';
  let highestPriority = 0;
  let urgentSlotId: string | null = null;
  let attentionCount = 0;
  let secretCount = 0;
  let humanControlCount = 0;
  let liveCount = 0;

  for (const slot of slots) {
    if (slot.live) liveCount += 1;
    if (slot.phase === 'human_control' || slot.holdingInput) humanControlCount += 1;
    const priority = attentionPriority(slot.attention);
    if (priority > 0) {
      attentionCount += 1;
      if (slot.attention === 'secret') secretCount += 1;
      if (priority > highestPriority) {
        highestPriority = priority;
        highest = slot.attention;
        urgentSlotId = slot.id;
      }
    }
  }

  return {
    highest,
    attentionCount,
    secretCount,
    humanControlCount,
    liveCount,
    totalCount: slots.length,
    urgentSlotId,
  };
}

export function activeNookSlot(state: LiveNookState): NookSlotMeta | null {
  if (state.slots.length === 0) return null;
  if (state.selectedId) {
    const chosen = state.slots.find((slot) => slot.id === state.selectedId);
    if (chosen) return chosen;
  }
  const summary = summarizeNookAttention(state.slots);
  if (summary.urgentSlotId) {
    const urgent = state.slots.find((slot) => slot.id === summary.urgentSlotId);
    if (urgent) return urgent;
  }
  return state.slots.find((slot) => slot.live) ?? state.slots[0] ?? null;
}

/**
 * True whenever the cross-app floating panel must stay mounted: either an attention
 * prompt is pending OR the user is actively holding human control (so clicking
 * Take control / Type privately never unmounts the panel mid-takeover).
 */
export function hasFloatingNookDemand(state: LiveNookState): boolean {
  const summary = summarizeNookAttention(state.slots);
  return summary.attentionCount > 0 || summary.humanControlCount > 0;
}

/**
 * Floating non-activating panels stay non-focusable until the user actively takes
 * keyboard input on a PTY slot while the floating panel is the active render host.
 */
export function shouldFloatingPanelTakeFocus(state: LiveNookState): boolean {
  if (state.activeHost !== 'floating') return false;
  const active = activeNookSlot(state);
  return active !== null && active.kind === 'pty' && active.holdingInput;
}

export function upsertNookSlot(state: LiveNookState, next: NookSlotMeta): LiveNookState {
  const existingIndex = state.slots.findIndex((slot) => slot.id === next.id);
  const previous = existingIndex >= 0 ? state.slots[existingIndex]! : null;

  // Structural-equality short-circuit prevents reactive self-triggering loops.
  if (previous && slotMetaEqual(previous, next)) {
    const summary = summarizeNookAttention(state.slots);
    const expectedPeek = state.tucked && summary.attentionCount > 0;
    if (state.attentionPeek === expectedPeek && state.selectedId !== null) {
      return state;
    }
  }

  const updated =
    existingIndex >= 0
      ? state.slots.map((slot, index) => (index === existingIndex ? next : slot))
      : [...state.slots, next];

  // Keep slot capacity bounded without evicting selected, live-attention, or human-controlled slots.
  const trimmed = [...updated];
  while (trimmed.length > MAX_LIVE_NOOK_SLOTS) {
    let evictIndex = -1;
    let lowestScore = Number.POSITIVE_INFINITY;
    for (let i = 0; i < trimmed.length; i += 1) {
      const candidate = trimmed[i]!;
      if (candidate.id === next.id || candidate.id === state.selectedId) continue;
      if (candidate.holdingInput || candidate.attention !== 'none') continue;
      const score = (candidate.live ? 1000 : 0) + candidate.updatedAt;
      if (score < lowestScore) {
        lowestScore = score;
        evictIndex = i;
      }
    }
    if (evictIndex < 0) break;
    trimmed.splice(evictIndex, 1);
  }

  const prevPriority = previous ? attentionPriority(previous.attention) : 0;
  const nextPriority = attentionPriority(next.attention);
  const escalated = nextPriority > prevPriority && nextPriority > 0;

  const currentActive = activeNookSlot({ ...state, slots: trimmed });
  const activeHoldingInput = Boolean(currentActive?.holdingInput);

  let selectedId = state.selectedId;
  if (!selectedId || !trimmed.some((slot) => slot.id === selectedId)) {
    selectedId = next.id;
  } else if (escalated && !activeHoldingInput) {
    selectedId = next.id;
  }

  // Derive attentionPeek directly from live attention count so it retracts automatically when cleared.
  const summary = summarizeNookAttention(trimmed);
  const attentionPeek = state.tucked && summary.attentionCount > 0;

  return {
    ...state,
    slots: trimmed,
    selectedId,
    attentionPeek,
    drawerOpen: trimmed.length <= 1 ? false : state.drawerOpen,
  };
}

export function removeNookSlot(state: LiveNookState, id: string): LiveNookState {
  const remaining = state.slots.filter((slot) => slot.id !== id);
  if (remaining.length === state.slots.length) return state;

  let selectedId = state.selectedId === id ? null : state.selectedId;
  if (!selectedId && remaining.length > 0) {
    const summary = summarizeNookAttention(remaining);
    selectedId =
      summary.urgentSlotId ?? remaining.find((slot) => slot.live)?.id ?? remaining[0]!.id;
  }

  const summary = summarizeNookAttention(remaining);
  return {
    ...state,
    slots: remaining,
    selectedId,
    drawerOpen: remaining.length <= 1 ? false : state.drawerOpen,
    attentionPeek: state.tucked && summary.attentionCount > 0,
  };
}

export function selectNookSlot(
  state: LiveNookState,
  id: string,
  options?: { untuck?: boolean },
): LiveNookState {
  if (!state.slots.some((slot) => slot.id === id)) return state;
  const untuck = options?.untuck ?? false;
  const nextTucked = untuck ? false : state.tucked;
  const summary = summarizeNookAttention(state.slots);
  const nextPeek = nextTucked && summary.attentionCount > 0;
  if (
    state.selectedId === id &&
    state.tucked === nextTucked &&
    state.attentionPeek === nextPeek &&
    !state.drawerOpen
  ) {
    return state;
  }
  return {
    ...state,
    selectedId: id,
    tucked: nextTucked,
    attentionPeek: nextPeek,
    drawerOpen: false,
  };
}

export function setNookActiveHost(
  state: LiveNookState,
  activeHost: LiveNookRenderHost,
): LiveNookState {
  if (state.activeHost === activeHost) return state;
  return { ...state, activeHost };
}

export function tuckNookStage(
  state: LiveNookState,
  options?: { corner?: NookCorner; yRatio?: number },
): LiveNookState {
  const summary = summarizeNookAttention(state.slots);
  return {
    ...state,
    tucked: true,
    drawerOpen: false,
    attentionPeek: summary.attentionCount > 0,
    corner: options?.corner ?? state.corner,
    tuckYRatio: options?.yRatio !== undefined ? clamp01(options.yRatio) : state.tuckYRatio,
  };
}

export function untuckNookStage(state: LiveNookState, corner?: NookCorner): LiveNookState {
  return {
    ...state,
    tucked: false,
    attentionPeek: false,
    corner: corner ?? state.corner,
  };
}

export function setNookCorner(state: LiveNookState, corner: NookCorner): LiveNookState {
  if (state.corner === corner) return state;
  return { ...state, corner };
}

export function setNookTuckYRatio(state: LiveNookState, yRatio: number): LiveNookState {
  const clamped = clamp01(yRatio);
  if (state.tuckYRatio === clamped) return state;
  return { ...state, tuckYRatio: clamped };
}

export function toggleNookDrawer(state: LiveNookState): LiveNookState {
  if (state.slots.length <= 1 || state.tucked) {
    return state.drawerOpen ? { ...state, drawerOpen: false } : state;
  }
  return { ...state, drawerOpen: !state.drawerOpen };
}
