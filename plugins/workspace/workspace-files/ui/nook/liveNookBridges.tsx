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

import { cleanup, computed, effect, signal, untracked, type JSX } from 'nsh';
import type { InteractionRecord } from '../../../../../packages/plugin-sdk/src/generated/runtime.js';
import type {
  LiveNookBridge,
  LiveNookComputerRegistration,
} from '../../../../../packages/plugin-sdk/src/workbench-views.js';
import {
  computeSoftTimeoutState,
  deriveAttentionFromPhase,
  deriveComputerHandoverPhase,
  derivePtyHandoverPhase,
  formatTerminalTitle,
  isComputerOwnedHandover,
  isControlReplySettled,
  type ExpectedHandoverAnswer,
  type SoftTimeoutSnapshot,
} from '../../../../shared/handBarState';
import type { LiveNookRegistry, LiveNookSlotEntry } from '../../../../shared/ui/liveNookRegistry';
import { LiveNookTerminalBody } from './LiveNookTerminalBody';
import type { Host } from '../../../../shared/ui/host';
import { terminalRunning, type TerminalModel, type TerminalsModel } from '../terminalState';
import { tr } from '../../../../shared/ui/locale';

export {
  computeSoftTimeoutState,
  formatTerminalTitle,
  isComputerOwnedHandover,
  isControlReplySettled,
  type ExpectedHandoverAnswer,
  type SoftTimeoutSnapshot,
};

export function ptyNookSlotId(sessionId: string, processRef: string): string {
  return 'pty:' + sessionId + ':' + processRef;
}

export function computerNookSlotId(sessionId: string): string {
  return 'computer:' + sessionId;
}

export type HostHandoverResponder = {
  confirmHandover(
    sessionId: string,
    processRef: string,
    knownRequestId?: string | null,
  ): Promise<boolean>;
  cancelHandover(
    sessionId: string,
    processRef: string,
    knownRequestId?: string | null,
  ): Promise<boolean>;
  checkInteractionTimedOut(sessionId: string, requestId: string): Promise<boolean>;
};

async function findMatchingHandoverInteraction(
  host: Pick<Host, 'query'>,
  sessionId: string,
  processRef: string,
): Promise<InteractionRecord | null> {
  try {
    const list = await host.query('agent', 'pendingInteractions', { sessionId });
    for (const entry of list.entries) {
      if (entry.kind !== 'human_handover') continue;
      const record = await host.query('agent', 'interaction', {
        sessionId,
        requestId: entry.requestId,
      });
      if (record.request.kind === 'human_handover' && record.request.processRef === processRef) {
        return record;
      }
    }
  } catch {
    // Non-fatal if the session has no open interactions or disconnected.
  }
  return null;
}

/**
 * Connects HandBar confirm/cancel actions directly to the Host agent.respond RPC
 * using the Wave 1B human_handover_confirm / human_handover_cancel contract,
 * verifying both OperationReply receipt and recorded InteractionOutcome.
 */
export function createHostHandoverResponder(
  host: Pick<Host, 'query' | 'control'>,
): HostHandoverResponder {
  const submit = async (
    sessionId: string,
    processRef: string,
    kind: ExpectedHandoverAnswer,
    knownRequestId?: string | null,
  ): Promise<boolean> => {
    let requestId = knownRequestId ?? null;
    if (!requestId) {
      const record = await findMatchingHandoverInteraction(host, sessionId, processRef);
      if (!record || record.outcome !== null) return false;
      requestId = record.requestId;
    }
    try {
      const response = await host.control('respond', {
        sessionId,
        requestId,
        answer: { kind },
      });
      return isControlReplySettled(response?.reply, kind);
    } catch {
      return false;
    }
  };

  return {
    confirmHandover: (sessionId, processRef, knownRequestId) =>
      submit(sessionId, processRef, 'human_handover_confirm', knownRequestId),
    cancelHandover: (sessionId, processRef, knownRequestId) =>
      submit(sessionId, processRef, 'human_handover_cancel', knownRequestId),
    async checkInteractionTimedOut(sessionId, requestId) {
      try {
        const record = await host.query('agent', 'interaction', { sessionId, requestId });
        return record.outcome?.kind === 'closure' && record.outcome.reason === 'timed_out';
      } catch {
        return false;
      }
    },
  };
}

/**
 * Creates the ConversationShell -> Workbench global LiveNookRegistry bridge.
 * Keeps conversation plugins decoupled from Workbench internals while unifying all
 * Desktop/Browser PiP feeds into the single Workbench-global LiveNookStage.
 */
export function createConversationNookBridge(registry: LiveNookRegistry): LiveNookBridge {
  return {
    registerComputer(input: LiveNookComputerRegistration) {
      const interacting = signal(false);
      const phase = computed(() =>
        deriveComputerHandoverPhase({
          live: input.live(),
          finished: input.finished(),
          humanControl: interacting(),
          needsAttention: input.needsAttention(),
          hasError: input.hasError(),
        }),
      );
      const attention = computed(() => deriveAttentionFromPhase(phase()));
      const entry: LiveNookSlotEntry = {
        id: input.id,
        kind: input.kind(),
        sessionId: input.sessionId,
        sessionTitle: input.sessionTitle,
        title: input.title,
        phase,
        attention,
        live: input.live,
        holdingInput: () => interacting(),
        errorText: input.errorText,
        mediaSize: input.mediaSize,
        pinned: input.pinned,
        following: input.following,
        canTakeOver: () => input.live() && !interacting(),
        canHandBack: () => interacting() || input.needsAttention(),
        canCancel: () => Boolean(input.cancel && (input.canCancel?.() ?? input.needsAttention())),
        canRetry: input.hasError,
        actions: {
          takeOver() {
            interacting.set(true);
            input.takeOver();
            registry.sync(input.id);
          },
          handBack() {
            interacting.set(false);
            input.handBack();
            registry.sync(input.id);
          },
          releaseInput() {
            if (!untracked(interacting)) return;
            interacting.set(false);
            registry.sync(input.id);
          },
          ...(input.cancel
            ? {
                cancel() {
                  interacting.set(false);
                  input.cancel?.();
                  registry.sync(input.id);
                },
              }
            : {}),
          retry: input.retry,
          ...(input.togglePin ? { togglePin: input.togglePin } : {}),
          ...(input.follow ? { follow: input.follow } : {}),
        },
        renderBody: () => input.renderBody() as JSX.Element,
      };
      const unregister = registry.register(entry);
      // Sync metadata changes without ever subscribing to registry.state.
      effect(() => {
        input.kind();
        input.title();
        input.sessionTitle();
        input.live();
        input.finished();
        input.needsAttention();
        input.hasError();
        input.errorText?.();
        interacting();
        phase();
        attention();
        registry.sync(input.id);
      });
      return unregister;
    },
    sync(id: string) {
      registry.sync(id);
    },
    focusSessionTerminal(sessionId: string, processRef?: string) {
      if (processRef) {
        const exactId = ptyNookSlotId(sessionId, processRef);
        if (!registry.hasSlot(exactId)) return false;
        registry.select(exactId, { untuck: true });
        return true;
      }
      const match = registry
        .entries()
        .find((entry) => entry.kind === 'pty' && entry.sessionId === sessionId);
      if (!match) return false;
      registry.select(match.id, { untuck: true });
      return true;
    },
  };
}

export type TerminalModelsNookOptions = {
  models: (isMounted: (id: string) => boolean) => readonly TerminalModel[];
  sessionTitle?: (sessionId: string) => string;
  openFull?: (model: TerminalModel) => void;
  confirmHandover?: (
    sessionId: string,
    processRef: string,
    knownRequestId?: string | null,
  ) => Promise<boolean> | boolean | void;
  cancelHandover?: (
    sessionId: string,
    processRef: string,
    knownRequestId?: string | null,
  ) => Promise<boolean> | boolean | void;
  checkInteractionTimedOut?: (sessionId: string, requestId: string) => Promise<boolean>;
  /** Optional clock provider (defaults to Date.now) for deterministic timeout testing. */
  now?: () => number;
  /** Skip models whose slot ID is already registered by a higher-precedence global source. */
  skipExisting?: boolean;
};

type MountedPtyRecord = {
  id: string;
  model: TerminalModel;
  holdingInput: ReturnType<typeof signal<boolean>>;
  focusToken: ReturnType<typeof signal<number>>;
  blurToken: ReturnType<typeof signal<number>>;
  timedOutByInteraction: ReturnType<typeof signal<boolean>>;
  handoverError: ReturnType<typeof signal<string | null>>;
  lastRequestId: string | null;
  checkedDeadlineRequestId: string | null;
  checkedClearedRequestId: string | null;
  phase: () => ReturnType<typeof derivePtyHandoverPhase>;
  attention: () => ReturnType<typeof deriveAttentionFromPhase>;
  unregister: () => void;
};

/**
 * Connects a reactive list of running Agent PTY TerminalModels into the Workbench-global
 * LiveNookRegistry using three flat, non-nested effects:
 *   1. Reconcile mounted model set (mount/unmount without nested child effects).
 *   2. Push live Host terminal observations & Host-deadline countdowns to registry
 *      (single time source from Host activeHandover.deadlineAt; zero per-second RPC polling).
 *   3. Activate passive PTY streams only when visible or actively held (never acquires lease passively).
 */
export function connectTerminalModelsToNook(
  registry: LiveNookRegistry | null,
  options: TerminalModelsNookOptions,
): void {
  if (!registry) return;
  const nowFn = options.now ?? (() => Date.now());
  const mounted = new Map<string, MountedPtyRecord>();
  const mountedVersion = signal(0);
  const clockNow = signal(nowFn());
  let tickTimer: ReturnType<typeof setInterval> | undefined;
  let deadlineTimer: ReturnType<typeof setTimeout> | undefined;

  const stopTimers = () => {
    if (tickTimer !== undefined) {
      clearInterval(tickTimer);
      tickTimer = undefined;
    }
    if (deadlineTimer !== undefined) {
      clearTimeout(deadlineTimer);
      deadlineTimer = undefined;
    }
  };

  const mountModel = (model: TerminalModel): MountedPtyRecord => {
    const target = model.target;
    const id = ptyNookSlotId(target.sessionId, target.ref);
    const holdingInput = signal(false);
    const focusToken = signal(0);
    const blurToken = signal(0);
    const timedOutByInteraction = signal(false);
    const handoverError = signal<string | null>(null);

    const softTimeout = () => {
      const res = model.entry().result;
      return computeSoftTimeoutState({
        awaitingInput: res.awaitingInput ?? null,
        handoverDeadlineAt: res.activeHandover?.deadlineAt ?? null,
        nowMs: clockNow(),
        timedOutByInteraction: timedOutByInteraction(),
      });
    };

    const phase = () => {
      const entry = model.entry();
      const st = softTimeout();
      return derivePtyHandoverPhase({
        running: terminalRunning(entry),
        awaitingInput: entry.result.awaitingInput ?? null,
        humanControl: holdingInput(),
        softTimedOut: st.softTimedOut,
        error: handoverError() || model.error() || null,
      });
    };
    const attention = () => deriveAttentionFromPhase(phase());
    const secretPromptActive = () => model.entry().result.awaitingInput?.kind === 'secret_prompt';
    const promptReason = () => {
      const awaiting = model.entry().result.awaitingInput;
      if (!awaiting || awaiting.kind === 'secret_prompt') return null;
      if (awaiting.kind === 'explicit_handover') return awaiting.reason;
      return awaiting.prompt ?? null;
    };

    const settleHandoverAction = (
      action:
        | ((
            sessionId: string,
            processRef: string,
            knownRequestId?: string | null,
          ) => Promise<boolean> | boolean | void)
        | undefined,
      failureMessage: string,
    ) => {
      const activeHandover = untracked(model.entry).result.activeHandover ?? null;
      holdingInput.set(false);
      blurToken.set(untracked(blurToken) + 1);
      model.release();
      if (!action) {
        timedOutByInteraction.set(false);
        handoverError.set(null);
        registry.sync(id);
        return;
      }
      void Promise.resolve(action(target.sessionId, target.ref, activeHandover?.requestId ?? null))
        .then((settled) => {
          if (!mounted.has(id)) return;
          if (settled === false) {
            if (activeHandover) {
              handoverError.set(failureMessage);
              registry.sync(id);
            }
            return;
          }
          timedOutByInteraction.set(false);
          handoverError.set(null);
          registry.sync(id);
        })
        .catch((reason) => {
          console.warn(failureMessage, reason);
          if (mounted.has(id) && activeHandover) {
            handoverError.set(failureMessage);
            registry.sync(id);
          }
        });
      registry.sync(id);
    };

    const unregister = registry.register({
      id,
      kind: 'pty',
      sessionId: target.sessionId,
      sessionTitle: () => options.sessionTitle?.(target.sessionId) || tr('Terminal'),
      title: () => formatTerminalTitle(model.oscTitle(), model.entry().result.cmd, tr('Terminal')),
      phase,
      attention,
      live: () => terminalRunning(model.entry()),
      holdingInput,
      secretPromptActive,
      promptReason,
      softTimeoutRemainingSec: () => softTimeout().remainingSec,
      errorText: () => handoverError() || model.error() || null,
      canTakeOver: () => {
        if (holdingInput()) return false;
        if (model.controllable()) return true;
        const entry = model.entry();
        return (
          entry.ownership.kind === 'local' &&
          entry.result.mode === 'pty' &&
          entry.result.status === 'running' &&
          Boolean(entry.result.awaitingInput)
        );
      },
      canHandBack: () =>
        holdingInput() || Boolean(model.entry().result.awaitingInput) || softTimeout().softTimedOut,
      canCancel: () =>
        Boolean(options.cancelHandover) &&
        (Boolean(model.entry().result.awaitingInput) || softTimeout().softTimedOut),
      canRetry: () => Boolean(handoverError()) || model.canRetry(),
      actions: {
        takeOver() {
          handoverError.set(null);
          model.activate();
          model.focusRequested.set(true);
          model.takeControl();
          holdingInput.set(true);
          focusToken.set(untracked(focusToken) + 1);
          registry.sync(id);
        },
        handBack() {
          settleHandoverAction(options.confirmHandover, tr('Could not control the terminal.'));
        },
        releaseInput() {
          if (!untracked(holdingInput)) return;
          holdingInput.set(false);
          blurToken.set(untracked(blurToken) + 1);
          model.release();
          registry.sync(id);
        },
        cancel() {
          settleHandoverAction(options.cancelHandover, tr('Could not control the terminal.'));
        },
        retry() {
          handoverError.set(null);
          model.retry();
          registry.sync(id);
        },
        ...(options.openFull ? { openFull: () => options.openFull?.(model) } : {}),
      },
      renderBody: ({ host }) => (
        <LiveNookTerminalBody
          model={model}
          host={host}
          active={() =>
            registry.activeHost() === host &&
            (host === 'floating' ? registry.hasFloatingDemand() : !registry.state().tucked) &&
            registry.activeEntry()?.id === id
          }
          focusToken={focusToken}
          blurToken={blurToken}
          onInputFocusChange={(focused) => {
            if (untracked(holdingInput) === focused) return;
            holdingInput.set(focused);
            registry.sync(id);
          }}
        />
      ),
    });

    return {
      id,
      model,
      holdingInput,
      focusToken,
      blurToken,
      timedOutByInteraction,
      handoverError,
      lastRequestId: null,
      checkedDeadlineRequestId: null,
      checkedClearedRequestId: null,
      phase,
      attention,
      unregister,
    };
  };

  // Effect 1 (flat): reconcile mounted TerminalModel set without nested effects.
  effect(() => {
    const isMounted = (id: string) => mounted.has(id);
    const desired = new Map<string, TerminalModel>();
    for (const model of options.models(isMounted)) {
      const entry = model.entry();
      if (
        !model.agentOwned() ||
        entry.result.mode !== 'pty' ||
        (!terminalRunning(entry) && !entry.result.awaitingInput)
      ) {
        continue;
      }
      const id = ptyNookSlotId(model.target.sessionId, model.target.ref);
      if (options.skipExisting && !mounted.has(id) && registry.hasSlot(id)) {
        continue;
      }
      desired.set(id, model);
    }

    let changed = false;
    for (const [id, rec] of [...mounted.entries()]) {
      if (desired.get(id) !== rec.model) {
        rec.unregister();
        mounted.delete(id);
        changed = true;
      }
    }
    for (const [id, model] of desired) {
      if (!mounted.has(id)) {
        mounted.set(id, mountModel(model));
        changed = true;
      }
    }
    if (changed) {
      untracked(() => mountedVersion.set(mountedVersion() + 1));
    }
  });

  // Effect 2 (flat): push live Host terminal observations & Host-deadline countdowns.
  // Single time source from Host activeHandover.deadlineAt; zero per-second RPC polling.
  effect(() => {
    mountedVersion();
    let needCountdownTick = false;
    let soonestShortDeadlineMs: number | null = null;

    // Refresh clockNow immediately when waking from idle or when a new activeHandover arrives
    // so short custom deadlines (e.g. 250ms) never read a stale pre-idle timestamp.
    let needFreshClock = false;
    for (const rec of mounted.values()) {
      const res = rec.model.entry().result;
      if (
        res.awaitingInput &&
        res.activeHandover &&
        (tickTimer === undefined || rec.lastRequestId !== res.activeHandover.requestId)
      ) {
        needFreshClock = true;
        break;
      }
    }
    if (needFreshClock) {
      const liveNow = nowFn();
      if (untracked(clockNow) !== liveNow) {
        untracked(() => clockNow.set(liveNow));
      }
    }

    for (const rec of mounted.values()) {
      const entry = rec.model.entry();
      rec.phase();
      rec.attention();
      rec.model.oscTitle();
      rec.holdingInput();
      rec.handoverError();
      const timedOut = rec.timedOutByInteraction();
      const awaiting = entry.result.awaitingInput ?? null;
      const activeHandover = entry.result.activeHandover ?? null;

      if (!awaiting) {
        rec.lastRequestId = null;
        rec.checkedDeadlineRequestId = null;
        rec.checkedClearedRequestId = null;
        untracked(() => {
          if (rec.timedOutByInteraction()) rec.timedOutByInteraction.set(false);
          if (rec.handoverError() !== null) rec.handoverError.set(null);
        });
      } else if (activeHandover) {
        if (rec.lastRequestId !== activeHandover.requestId) {
          rec.lastRequestId = activeHandover.requestId;
          rec.checkedDeadlineRequestId = null;
          rec.checkedClearedRequestId = null;
          untracked(() => {
            if (rec.timedOutByInteraction()) rec.timedOutByInteraction.set(false);
            if (rec.handoverError() !== null) rec.handoverError.set(null);
          });
        }
        if (!timedOut) {
          needCountdownTick = true;
          const now = clockNow();
          const remainingMs = activeHandover.deadlineAt - now;
          if (remainingMs > 0 && remainingMs < 1000) {
            soonestShortDeadlineMs =
              soonestShortDeadlineMs === null
                ? remainingMs
                : Math.min(soonestShortDeadlineMs, remainingMs);
          }
          if (
            remainingMs <= 0 &&
            rec.checkedDeadlineRequestId !== activeHandover.requestId &&
            options.checkInteractionTimedOut
          ) {
            rec.checkedDeadlineRequestId = activeHandover.requestId;
            const target = rec.model.target;
            const reqId = activeHandover.requestId;
            void options
              .checkInteractionTimedOut(target.sessionId, reqId)
              .then((expired) => {
                if (mounted.get(rec.id) !== rec || rec.lastRequestId !== reqId) return;
                if (expired && !untracked(rec.timedOutByInteraction)) {
                  rec.timedOutByInteraction.set(true);
                }
              })
              .catch(() => {});
          }
        }
      } else if (
        rec.lastRequestId &&
        rec.checkedClearedRequestId !== rec.lastRequestId &&
        options.checkInteractionTimedOut
      ) {
        // activeHandover cleared while awaitingInput remains (Host has now settled the handover):
        // verify the exact settled requestId once so ClosureReason::TimedOut is never dropped
        // even if an earlier deadline check raced ahead of Host commit.
        rec.checkedClearedRequestId = rec.lastRequestId;
        const target = rec.model.target;
        const reqId = rec.lastRequestId;
        void options
          .checkInteractionTimedOut(target.sessionId, reqId)
          .then((expired) => {
            if (mounted.get(rec.id) !== rec || rec.lastRequestId !== reqId) return;
            if (expired && !untracked(rec.timedOutByInteraction)) {
              rec.timedOutByInteraction.set(true);
            }
          })
          .catch(() => {});
      }
      registry.sync(rec.id);
    }

    if (needCountdownTick && tickTimer === undefined) {
      tickTimer = setInterval(() => clockNow.set(nowFn()), 1000);
    } else if (!needCountdownTick && tickTimer !== undefined) {
      clearInterval(tickTimer);
      tickTimer = undefined;
    }

    if (deadlineTimer !== undefined) {
      clearTimeout(deadlineTimer);
      deadlineTimer = undefined;
    }
    if (soonestShortDeadlineMs !== null) {
      deadlineTimer = setTimeout(
        () => {
          deadlineTimer = undefined;
          clockNow.set(nowFn());
        },
        Math.max(16, soonestShortDeadlineMs + 8),
      );
    }
  });

  // Effect 3 (flat): activate passive PTY output streams ONLY when visible or actively held.
  // Never activates tucked background PTYs and never acquires exclusive terminal lease passively.
  effect(() => {
    mountedVersion();
    const st = registry.state();
    const activeId = registry.activeEntry()?.id ?? null;
    const floatingActive = st.activeHost === 'floating' && registry.hasFloatingDemand();
    const mainVisible = st.activeHost === 'main' && !st.tucked;
    for (const rec of mounted.values()) {
      const visible = (mainVisible || floatingActive) && activeId === rec.id;
      const held = rec.holdingInput();
      if (visible || held) {
        untracked(() => rec.model.activate());
      }
    }
  });

  cleanup(() => {
    stopTimers();
    for (const rec of mounted.values()) rec.unregister();
    mounted.clear();
  });
}

export type AgentTerminalNookBindingOptions = {
  terminals: TerminalsModel;
  sessionTitle?: (sessionId: string) => string;
  openFull?: (model: TerminalModel) => void;
  confirmHandover?: (
    sessionId: string,
    processRef: string,
    knownRequestId?: string | null,
  ) => Promise<boolean> | boolean | void;
  cancelHandover?: (
    sessionId: string,
    processRef: string,
    knownRequestId?: string | null,
  ) => Promise<boolean> | boolean | void;
  checkInteractionTimedOut?: (sessionId: string, requestId: string) => Promise<boolean>;
  skipExisting?: boolean;
};

export function connectAgentTerminalsToNook(
  registry: LiveNookRegistry | null,
  options: AgentTerminalNookBindingOptions,
): void {
  connectTerminalModelsToNook(registry, {
    models: (isMounted) => {
      const list: TerminalModel[] = [];
      const seen = new Set<string>();
      for (const row of options.terminals.entries()) {
        const entry = row.value();
        if (entry.initiator !== 'agent' || entry.result.mode !== 'pty') continue;
        // Never allocate a TerminalModel / native TerminalGrid for finished historical commands.
        if (!terminalRunning(entry) && !entry.result.awaitingInput) continue;
        const id = ptyNookSlotId(entry.sessionId, entry.result.ref);
        // Check skipExisting before resolving a TerminalModel, while never self-evicting
        // slots that this bridge itself mounted.
        if (options.skipExisting && !isMounted(id) && registry?.hasSlot(id)) continue;
        const model = options.terminals.agentModelFor(entry);
        if (model && !seen.has(model.target.ref)) {
          seen.add(model.target.ref);
          list.push(model);
        }
      }
      const selected = options.terminals.selected();
      if (selected && selected.agentOwned() && !seen.has(selected.target.ref)) {
        const entry = selected.entry();
        if (entry.result.mode === 'pty' && (terminalRunning(entry) || entry.result.awaitingInput)) {
          const id = ptyNookSlotId(selected.target.sessionId, selected.target.ref);
          if (!options.skipExisting || isMounted(id) || !registry?.hasSlot(id)) {
            list.push(selected);
          }
        }
      }
      return list;
    },
    sessionTitle: options.sessionTitle,
    openFull: options.openFull,
    confirmHandover: options.confirmHandover,
    cancelHandover: options.cancelHandover,
    checkInteractionTimedOut: options.checkInteractionTimedOut,
    skipExisting: options.skipExisting,
  });
}
