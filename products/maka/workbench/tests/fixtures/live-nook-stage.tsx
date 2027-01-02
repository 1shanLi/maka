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

import { computed, mount, signal, Text, View, type JSX } from 'nsh';
import {
  Button,
  createUiThemeAdapter,
  FONT_SIZES,
  MakaUiProvider,
  presetLooks,
  resolveTheme,
  UI_RUNTIME_CONTRACT_VERSION,
} from '@maka-agent/ui';
import type { UiToolkit } from '@maka-agent/plugin-sdk';
import type {
  InteractionRecord,
  ResourceUpdate,
} from '../../../../../packages/plugin-sdk/src/generated/runtime.js';
import type { Host } from '../../../../../plugins/shared/ui/host';
import { installWorkbenchLocaleCatalog } from '../../app/localeCatalog';
import {
  createAgentTerminalModel,
  createTerminals,
  type TerminalModel,
} from '../../../../../plugins/workspace/workspace-files/ui/terminalState';
import { LiveNookFloatingCard, LiveNookStage } from '../../app/nook/LiveNookStage';
import {
  connectAgentTerminalsToNook,
  connectTerminalModelsToNook,
  createConversationNookBridge,
  createHostHandoverResponder,
  ptyNookSlotId,
} from '../../../../../plugins/workspace/workspace-files/ui/nook/liveNookBridges';
import type { TerminalsModel } from '../../../../../plugins/workspace/workspace-files/ui/terminalState';
import {
  LIVE_NOOK_CONTEXT_KEY,
  LiveNookProvider,
  createLiveNookRegistry,
  useLiveNookRegistry,
} from '../../../../../plugins/shared/ui/liveNookRegistry';

installWorkbenchLocaleCatalog();

type LookMode = 'defaultLight' | 'dark' | 'bauhaus' | 'brutalist' | 'highContrast';

function makeRuntime(mode: () => LookMode): UiToolkit<JSX.Element> {
  const resolved = () => {
    const current = mode();
    const look =
      current === 'bauhaus'
        ? presetLooks.bauhaus
        : current === 'brutalist'
          ? presetLooks.brutalist
          : current === 'highContrast'
            ? presetLooks.contrast
            : presetLooks.default;
    return resolveTheme({
      look,
      environment: {
        systemColorScheme: current === 'dark' ? 'dark' : 'light',
        highContrast: current === 'highContrast',
        os: 'macos',
        idiom: 'desktop',
      },
    });
  };
  return {
    contractVersion: UI_RUNTIME_CONTRACT_VERSION,
    theme: createUiThemeAdapter(resolved),
    icon: (name) => <Text>{name}</Text>,
    toast: () => {},
    overlays: {
      toast: () => {},
      hasOpenModal: () => false,
      trackModalSurface: () => () => {},
      holdHoverSidebar: () => () => {},
    },
    shared: {
      locale: () => 'en',
      isRtl: () => false,
      highContrast: () => mode() === 'highContrast',
      reducedMotion: () => true,
      uiScale: () => 1,
      isTouchIdiom: () => false,
    },
  };
}

function makeMockTerminalModel(input: {
  sessionId: string;
  ref: string;
  cmd: string;
  onRelease?: () => void;
}) {
  const entry = signal<ResourceUpdate>({
    sessionId: input.sessionId,
    ownership: { kind: 'local' },
    correlation: { toolUseId: 'tu-' + input.ref },
    initiator: 'agent',
    visibility: 'agent',
    result: {
      ref: input.ref,
      status: 'running',
      mode: 'pty',
      cwd: '/workspace',
      cmd: input.cmd,
      startedAt: Date.now(),
      updatedAt: Date.now(),
      revision: 1,
      output: {
        mode: 'pipes',
        stdout: '$ ' + input.cmd + '\n[sudo] password for deploy: ',
        stderr: '',
      },
    },
  } as ResourceUpdate);
  const focusRequested = signal(false);
  const activated = signal(0);
  const model = {
    target: { sessionId: input.sessionId, ref: input.ref, humanOnly: false },
    entry,
    oscTitle: signal(''),
    oscCwd: signal('/workspace'),
    liveCwd: () => '/workspace',
    commandRunning: signal(true),
    lastExitCode: signal<number | null>(null),
    present: () => () => {},
    grid: null,
    state: signal<'idle' | 'loading' | 'live' | 'closed' | 'unavailable' | 'failed'>('live'),
    error: () => '',
    stopping: signal(false),
    running: () => entry().result.status === 'running',
    agentOwned: () => true,
    canStop: () => true,
    focusRequested,
    controllable: () => true,
    canRetry: () => false,
    update(next: ResourceUpdate) {
      entry.set(next);
    },
    activate() {
      activated.set(activated() + 1);
    },
    suspend() {},
    takeControl() {},
    release() {
      input.onRelease?.();
    },
    data() {},
    action() {},
    resize() {},
    retry() {},
    stop: async () => {},
    dispose() {},
  } as unknown as TerminalModel;
  return { model, entry, activated };
}

function CrossBundleConsumer(props: {
  models: () => readonly TerminalModel[];
  responder: ReturnType<typeof createHostHandoverResponder>;
  skipTerminals: TerminalsModel;
  onSeen: (ok: boolean) => void;
}) {
  // Reads LiveNookRegistry through the shared Symbol.for cross-bundle context identity.
  const registry = useLiveNookRegistry();
  const sharedCtx = (globalThis as Record<symbol, unknown>)[LIVE_NOOK_CONTEXT_KEY];
  props.onSeen(registry !== null && Boolean(sharedCtx));
  connectTerminalModelsToNook(registry, {
    models: () => props.models(),
    sessionTitle: (sid) => (sid === 'sess-deploy' ? 'Deploy Worker' : 'Build Worker'),
    confirmHandover: (sid, ref, reqId) => props.responder.confirmHandover(sid, ref, reqId),
    cancelHandover: (sid, ref, reqId) => props.responder.cancelHandover(sid, ref, reqId),
    checkInteractionTimedOut: (sid, reqId) => props.responder.checkInteractionTimedOut(sid, reqId),
  });
  // Secondary ResourcePane-style bridge with skipExisting: true must never touch agentModelFor
  // when the slot is already registered by the global source.
  connectAgentTerminalsToNook(registry, {
    terminals: props.skipTerminals,
    skipExisting: true,
  });
  return null;
}

function FixtureApp() {
  const lookMode = signal<LookMode>('defaultLight');
  const viewport = signal({ width: 1000, height: 700 });
  const registry = createLiveNookRegistry('top right');
  const bridge = createConversationNookBridge(registry);

  const crossBundleOk = signal(false);
  const exactMatchOk = signal(false);
  const evictionOk = signal(false);
  const paneReg = createLiveNookRegistry('top right');
  const remotePty = makeMockTerminalModel({
    sessionId: 'sess-remote',
    ref: 'ref-remote-1',
    cmd: 'ssh prod',
  });
  const paneRows = signal([{ value: remotePty.entry }]);
  const paneTerminals = {
    entries: () => paneRows(),
    selected: () => null,
    agentModelFor: () => remotePty.model,
  } as unknown as TerminalsModel;
  connectAgentTerminalsToNook(paneReg, {
    terminals: paneTerminals,
    skipExisting: true,
  });
  const paneFirstCount = signal(0);
  const skipSelfOk = computed(() => paneFirstCount() === 1 && paneReg.entries().length === 1);

  // R4 Probe 1: Real createAgentTerminalModel(autoAcquire: false) tucked background PTY must NOT
  // request terminal.acquire when awaitingInput arrives; only explicit takeOver() requests acquire.
  const acquireProbeReg = createLiveNookRegistry('top right');
  acquireProbeReg.tuck({ corner: 'top right', yRatio: 0.25 });
  const requestedSubscribeMethods: string[] = [];
  const probeHost = {
    session: () => ({
      mutate: async () => ({ kind: 'completed', value: { released: true } }),
    }),
    query: async () => ({ kind: 'completed', value: {} }),
    subscribe: async (_endpoint: string, method: string) => {
      requestedSubscribeMethods.push(method);
      return {
        next: () => new Promise(() => {}),
        close: async () => {},
      };
    },
  } as unknown as Host;
  const probeInitial: ResourceUpdate = {
    sessionId: 'sess-probe-acq',
    ownership: { kind: 'local' },
    correlation: {},
    visibility: 'model',
    initiator: 'agent',
    result: {
      kind: 'shell_run',
      ref: 'ref-probe-acq-1',
      mode: 'pty',
      status: 'running',
      cwd: '/workspace',
      cmd: 'sudo echo ok',
      startedAt: 1000,
      updatedAt: 1000,
      revision: 1,
    },
  };
  const acquireProbeModel = createAgentTerminalModel(probeHost, probeInitial, {
    autoAcquire: false,
  });
  connectTerminalModelsToNook(acquireProbeReg, {
    models: () => [acquireProbeModel],
  });
  const acquireGuardOk = signal(false);

  // R5 Probe: Real createTerminals() -> agentModelFor()/modelFor() path:
  // Expand LiveNook (activates model), then tuck, then deliver !ECHO password prompt ->
  // focusRequested MUST stay false and terminal.acquire MUST NOT fire until explicit takeOver().
  const paneAcqReg = createLiveNookRegistry('top right');
  const paneRequestedMethods: string[] = [];
  let pushPaneWatchList: ((page: unknown) => void) | null = null;
  let pushPaneWatch: ((update: unknown) => void) | null = null;
  const paneEntryV1: ResourceUpdate = {
    sessionId: 'sess-pane-acq',
    ownership: { kind: 'local' },
    correlation: {},
    visibility: 'model',
    initiator: 'agent',
    result: {
      kind: 'shell_run',
      ref: 'ref-pane-acq-1',
      mode: 'pty',
      status: 'running',
      cwd: '/workspace',
      cmd: 'sudo systemctl status',
      startedAt: 2000,
      updatedAt: 2000,
      revision: 1,
    },
  };
  const paneProbeHost = {
    pendingOperations: async () => [],
    session: (sessionId: string) => ({
      sessionId,
      pendingTerminals: async () => [],
      mutate: async () => ({ kind: 'completed', value: { released: true } }),
    }),
    query: async (_endpoint: string, method: string) => {
      if (method === 'list') {
        return {
          kind: 'completed',
          value: { resources: [paneEntryV1], revision: '1', total: 1, nextOffset: null },
        };
      }
      return { kind: 'completed', value: {} };
    },
    subscribe: async (_endpoint: string, method: string) => {
      paneRequestedMethods.push(method);
      const queue: unknown[] = [];
      let waiter: ((value: unknown) => void) | null = null;
      const push = (item: unknown) => {
        if (waiter) {
          const resolve = waiter;
          waiter = null;
          resolve(item);
        } else {
          queue.push(item);
        }
      };
      if (method === 'watchList') {
        pushPaneWatchList = push;
        push({
          kind: 'completed',
          value: { resources: [paneEntryV1], revision: '1', total: 1, nextOffset: null },
        });
      } else if (method === 'watch') {
        pushPaneWatch = push;
      }
      return {
        next: () =>
          queue.length > 0
            ? Promise.resolve(queue.shift())
            : new Promise((resolve) => {
                waiter = resolve;
              }),
        close: async () => {},
      };
    },
  } as unknown as Host;
  const realPaneTerminals = createTerminals(paneProbeHost, {
    sessionId: () => 'sess-pane-acq',
    sessions: () => ['sess-pane-acq'],
    active: () => 'agent-terminals',
    empty: () => {},
    report: () => {},
  });
  connectAgentTerminalsToNook(paneAcqReg, {
    terminals: realPaneTerminals,
  });
  const paneAcquireGuardOk = signal(false);

  // R4 Probe 2: 60s idle bridge receives 250ms custom timeout -> remainingSec === 1 (not 61);
  // first deadline check returns false (Host uncommitted), then Host clears activeHandover while
  // awaitingInput persists -> post-clear check returns true -> phase stabilizes at soft_timeout!
  let fakeNowMs = 1_000_000;
  let hostSettledTimedOut = false;
  const shortTimeoutReg = createLiveNookRegistry('top right');
  const shortTimeoutPty = makeMockTerminalModel({
    sessionId: 'sess-short',
    ref: 'ref-short-1',
    cmd: 'sudo deploy',
  });
  connectTerminalModelsToNook(shortTimeoutReg, {
    models: () => [shortTimeoutPty.model],
    now: () => fakeNowMs,
    checkInteractionTimedOut: async (_sid, reqId) =>
      reqId === 'req-short-250' && hostSettledTimedOut,
  });
  const shortTimeoutOk = signal(false);
  const notExecutedRejectedOk = signal(false);
  const skipAgentLookups = signal(0);
  const deadHistoryLookups = signal(0);
  const pendingQueries = signal(0);
  const respondedAnswers = signal<string[]>([]);
  const handoverRecord = signal<InteractionRecord | null>(null);
  const nextControlMode = signal<'ok' | 'not_executed' | 'timed_out'>('ok');
  const browserTakeovers = signal(0);
  const browserHandBacks = signal(0);

  const mockHost = {
    query: async (_endpoint: string, method: string) => {
      const rec = handoverRecord();
      if (method === 'pendingInteractions') {
        pendingQueries.set(pendingQueries() + 1);
        return {
          entries:
            rec && rec.outcome === null
              ? [{ requestId: rec.requestId, kind: 'human_handover' }]
              : [],
        };
      }
      if (method === 'interaction' && rec) return rec;
      return { entries: [] };
    },
    control: async (_method: string, input: { answer?: { kind?: string } }) => {
      const mode = nextControlMode();
      nextControlMode.set('ok');
      if (mode === 'not_executed') {
        return {
          reply: {
            receipt: { kind: 'recorded', outcome: { kind: 'not_executed' } },
          },
        };
      }
      const rec = handoverRecord();
      if (mode === 'timed_out') {
        return {
          reply: {
            receipt: {
              kind: 'recorded',
              outcome: {
                kind: 'returned',
                result: {
                  kind: 'success',
                  value: {
                    kind: 'recorded',
                    record: {
                      ...(rec ?? {}),
                      outcome: { kind: 'closure', reason: 'timed_out', committedAt: Date.now() },
                    },
                  },
                },
              },
            },
          },
        };
      }
      const kind = input?.answer?.kind ?? 'unknown';
      respondedAnswers.set([...respondedAnswers(), kind]);
      const settledOutcome =
        kind === 'human_handover_cancel'
          ? ({ kind: 'closure', reason: 'producer_cancelled', committedAt: Date.now() } as const)
          : ({ kind: 'human_handover_completed', committedAt: Date.now() } as const);
      const updated = rec ? { ...rec, outcome: settledOutcome } : { outcome: settledOutcome };
      if (rec) handoverRecord.set(updated as InteractionRecord);
      return {
        reply: {
          receipt: {
            kind: 'recorded',
            outcome: {
              kind: 'returned',
              result: { kind: 'success', value: { kind: 'recorded', record: updated } },
            },
          },
        },
      };
    },
  } as unknown as Pick<Host, 'query' | 'control'>;

  const responder = createHostHandoverResponder(mockHost);

  const pty1 = makeMockTerminalModel({
    sessionId: 'sess-deploy',
    ref: 'ref-deploy-1',
    cmd: 'sudo systemctl reload nginx',
  });
  const pty2 = makeMockTerminalModel({
    sessionId: 'sess-build',
    ref: 'ref-build-2',
    cmd: 'cargo test --workspace',
  });
  const activeModels = signal<readonly TerminalModel[]>([pty1.model]);
  const deadHistEntry = signal<ResourceUpdate>({
    ...pty1.entry(),
    result: {
      ...pty1.entry().result,
      ref: 'ref-hist-finished',
      status: 'completed',
      awaitingInput: undefined,
    },
  });
  const skipTerminals = {
    entries: () => [{ value: pty1.entry }, { value: deadHistEntry }],
    selected: () => pty1.model,
    agentModelFor: (entry: ResourceUpdate) => {
      if (entry.result.ref === 'ref-hist-finished') {
        deadHistoryLookups.set(deadHistoryLookups() + 1);
      } else {
        skipAgentLookups.set(skipAgentLookups() + 1);
      }
      return pty1.model;
    },
  } as unknown as TerminalsModel;

  // Register Browser PiP slot through real createConversationNookBridge.
  bridge.registerComputer({
    id: 'computer:sess-research',
    sessionId: 'sess-research',
    sessionTitle: () => 'Research Worker',
    title: () => 'Safari · Release Notes',
    kind: () => 'browser',
    live: () => true,
    finished: () => false,
    needsAttention: () => false,
    hasError: () => false,
    errorText: () => null,
    mediaSize: () => ({ width: 800, height: 500 }),
    pinned: () => false,
    following: () => true,
    takeOver() {
      browserTakeovers.set(browserTakeovers() + 1);
    },
    handBack() {
      browserHandBacks.set(browserHandBacks() + 1);
    },
    retry() {},
    togglePin() {},
    follow() {},
    renderBody: () => (
      <View
        testID="mock-browser-live-image"
        style={{ flex: 1, padding: 12, justifyContent: 'center' }}
      >
        <Text style={{ fontSize: FONT_SIZES.caption }}>Live Browser Surface (LiveImage)</Text>
      </View>
    ),
  });

  const setPtySecret = (enabled: boolean) => {
    const now = Date.now();
    const cur = pty1.entry();
    pty1.entry.set({
      ...cur,
      result: {
        ...cur.result,
        revision: cur.result.revision + 1,
        updatedAt: now,
        timeoutMs: undefined,
        awaitingInput: enabled ? { kind: 'secret_prompt' } : undefined,
        activeHandover: enabled
          ? { requestId: 'req-pty-secret-1', deadlineAt: now + 180_000 }
          : undefined,
      },
    });
    handoverRecord.set(
      enabled
        ? {
            requestId: 'req-pty-secret-1',
            execution: { sessionId: 'sess-deploy', turnId: 't-1', runId: 'r-1' },
            createdAt: Date.now(),
            outcome: null,
            request: {
              kind: 'human_handover',
              toolUseId: 'tu-ref-deploy-1',
              processRef: 'ref-deploy-1',
              reason: 'Enter sudo password',
              promptKind: 'secret_prompt',
            },
          }
        : null,
    );
  };

  const status = computed(
    () =>
      'tucked=' +
      registry.state().tucked +
      '|host=' +
      registry.activeHost() +
      '|active=' +
      (registry.activeEntry()?.id ?? 'none') +
      '|peek=' +
      registry.state().attentionPeek +
      '|demand=' +
      registry.hasFloatingDemand() +
      '|focusable=' +
      registry.floatingPanelNeedsFocus() +
      '|slots=' +
      registry.entries().length +
      '|xBundle=' +
      crossBundleOk() +
      '|exact=' +
      exactMatchOk() +
      '|evict=' +
      evictionOk() +
      '|skipSelf=' +
      skipSelfOk() +
      '|acqGuard=' +
      acquireGuardOk() +
      '|paneAcqGuard=' +
      paneAcquireGuardOk() +
      '|shortTo=' +
      shortTimeoutOk() +
      '|notExec=' +
      notExecutedRejectedOk() +
      '|skipLookups=' +
      skipAgentLookups() +
      '|deadLookups=' +
      deadHistoryLookups() +
      '|pq=' +
      pendingQueries() +
      '|answers=' +
      respondedAnswers().join(',') +
      '|look=' +
      lookMode(),
  );

  const runtime = makeRuntime(lookMode);

  return (
    <MakaUiProvider runtime={runtime}>
      <LiveNookProvider value={registry}>
        <CrossBundleConsumer
          models={activeModels}
          responder={responder}
          skipTerminals={skipTerminals}
          onSeen={(ok) => crossBundleOk.set(ok)}
        />
        <View style={{ width: viewport().width, height: viewport().height, position: 'relative' }}>
          <View style={{ flexDirection: 'row', gap: 6, padding: 8, flexWrap: 'wrap', width: 420 }}>
            <Button
              testID="add-pty-2"
              size="sm"
              onPress={() => activeModels.set([pty1.model, pty2.model])}
            >
              AddPty2
            </Button>
            <Button testID="remove-pty-2" size="sm" onPress={() => activeModels.set([pty1.model])}>
              RemPty2
            </Button>
            <Button
              testID="check-not-executed"
              size="sm"
              onPress={() => {
                void (async () => {
                  nextControlMode.set('not_executed');
                  const r1 = await responder.confirmHandover(
                    'sess-deploy',
                    'ref-deploy-1',
                    'req-pty-secret-1',
                  );
                  nextControlMode.set('timed_out');
                  const r2 = await responder.confirmHandover(
                    'sess-deploy',
                    'ref-deploy-1',
                    'req-pty-secret-1',
                  );
                  nextControlMode.set('timed_out');
                  const r3 = await responder.cancelHandover(
                    'sess-deploy',
                    'ref-deploy-1',
                    'req-pty-secret-1',
                  );
                  notExecutedRejectedOk.set(r1 === false && r2 === false && r3 === false);
                })();
              }}
            >
              NotExec
            </Button>
            <Button
              testID="check-skip-self"
              size="sm"
              onPress={() => {
                // ResourcePane (skipExisting: true) registered remotePty on mount (paneFirst === 1);
                // after a watch update (revision bump + entries array refresh), it MUST NOT self-evict.
                paneFirstCount.set(paneReg.entries().length);
                const cur = remotePty.entry();
                remotePty.entry.set({
                  ...cur,
                  result: { ...cur.result, revision: cur.result.revision + 1 },
                });
                paneRows.set([{ value: remotePty.entry }]);
              }}
            >
              CheckSkipSelf
            </Button>
            <Button
              testID="check-eviction"
              size="sm"
              onPress={() => {
                // 1 Computer + 8 PTY (w0..w7) evicts w0 -> hasSlot/focus=false ->
                // removing Computer promotes w0 back -> w0 enters !ECHO -> secretCount === 1.
                const tempReg = createLiveNookRegistry('top right');
                const tempBridge = createConversationNookBridge(tempReg);
                const unregComputer = tempReg.register({
                  id: 'computer:sess-evict',
                  kind: 'browser',
                  sessionId: 'sess-evict',
                  sessionTitle: () => 'Browser',
                  title: () => 'Safari',
                  phase: () => 'observing',
                  attention: () => 'none',
                  live: () => true,
                  holdingInput: () => false,
                  actions: {},
                  renderBody: () => <View />,
                });
                const w0Secret = signal(false);
                for (let i = 0; i < 8; i += 1) {
                  const id = ptyNookSlotId('sess-evict', 'w' + i);
                  const isW0 = i === 0;
                  tempReg.register({
                    id,
                    kind: 'pty',
                    sessionId: 'sess-evict',
                    sessionTitle: () => 'Worker ' + i,
                    title: () => 'cmd-' + i,
                    phase: () => (isW0 && w0Secret() ? 'awaiting_secret' : 'observing'),
                    attention: () => (isW0 && w0Secret() ? 'secret' : 'none'),
                    live: () => true,
                    holdingInput: () => false,
                    actions: {},
                    renderBody: () => <View />,
                  });
                }
                const w0Id = ptyNookSlotId('sess-evict', 'w0');
                const evictedBefore = !tempReg.hasSlot(w0Id);
                const focusBlocked =
                  (tempBridge.focusSessionTerminal?.('sess-evict', 'w0') ?? true) === false;
                // Remove Computer -> w0 recovers automatically, then escalates to !ECHO.
                unregComputer();
                const restoredOnFree = tempReg.hasSlot(w0Id);
                w0Secret.set(true);
                tempReg.sync(w0Id);
                const secretOk = tempReg.summary().secretCount === 1;
                evictionOk.set(evictedBefore && focusBlocked && restoredOnFree && secretOk);
              }}
            >
              CheckEvict
            </Button>
            <Button
              testID="check-pane-acquire-guard"
              size="sm"
              onPress={() => {
                void (async () => {
                  // Wait briefly so initial watchList mounts & expanded Effect 3 activates the model.
                  await new Promise((resolve) => setTimeout(resolve, 25));
                  const model = realPaneTerminals.agentModelFor(paneEntryV1);
                  // Tuck the stage AFTER the model was activated while expanded.
                  paneAcqReg.tuck({ corner: 'top right', yRatio: 0.25 });
                  await new Promise((resolve) => setTimeout(resolve, 15));
                  // Deliver !ECHO password prompt via both watchList and watch while tucked.
                  const secretEntry: ResourceUpdate = {
                    ...paneEntryV1,
                    result: {
                      ...paneEntryV1.result,
                      revision: 2,
                      awaitingInput: { kind: 'secret_prompt' },
                    },
                  };
                  pushPaneWatchList?.({
                    kind: 'completed',
                    value: { resources: [secretEntry], revision: '2', total: 1, nextOffset: null },
                  });
                  pushPaneWatch?.({ kind: 'completed', value: secretEntry });
                  await new Promise((resolve) => setTimeout(resolve, 25));
                  const focusStayedFalse = model ? model.focusRequested() === false : false;
                  const noAcquireBefore = !paneRequestedMethods.includes('acquire');
                  // Explicit user takeOver() -> NOW requests terminal.acquire.
                  paneAcqReg.activeEntry()?.actions.takeOver?.();
                  await new Promise((resolve) => setTimeout(resolve, 15));
                  const hasAcquireAfter = paneRequestedMethods.includes('acquire');
                  paneAcquireGuardOk.set(focusStayedFalse && noAcquireBefore && hasAcquireAfter);
                })();
              }}
            >
              PaneAcqGuard
            </Button>
            <Button
              testID="check-acquire-guard"
              size="sm"
              onPress={() => {
                // Escalate tucked background PTY to !ECHO -> MUST NOT request terminal.acquire.
                acquireProbeModel.update({
                  ...probeInitial,
                  result: {
                    ...probeInitial.result,
                    revision: 2,
                    awaitingInput: { kind: 'secret_prompt' },
                  },
                });
                const noAcquireBefore = !requestedSubscribeMethods.includes('acquire');
                // Explicit user takeOver() -> NOW requests terminal.acquire.
                const slot = acquireProbeReg.activeEntry();
                slot?.actions.takeOver?.();
                const hasAcquireAfter = requestedSubscribeMethods.includes('acquire');
                acquireGuardOk.set(noAcquireBefore && hasAcquireAfter);
              }}
            >
              AcqGuard
            </Button>
            <Button
              testID="check-short-timeout"
              size="sm"
              onPress={() => {
                void (async () => {
                  // Simulate 60s idle before 250ms handover arrives.
                  fakeNowMs += 60_000;
                  const cur = shortTimeoutPty.entry();
                  shortTimeoutPty.entry.set({
                    ...cur,
                    result: {
                      ...cur.result,
                      revision: cur.result.revision + 1,
                      awaitingInput: { kind: 'secret_prompt' },
                      activeHandover: {
                        requestId: 'req-short-250',
                        deadlineAt: fakeNowMs + 250,
                      },
                    },
                  });
                  await new Promise((resolve) => setTimeout(resolve, 20));
                  const slot = shortTimeoutReg.activeEntry();
                  const remInitial = slot?.softTimeoutRemainingSec?.();
                  // Advance past 250ms while Host hasn't committed TimedOut yet (returns false).
                  fakeNowMs += 300;
                  const cur2 = shortTimeoutPty.entry();
                  shortTimeoutPty.entry.set({
                    ...cur2,
                    result: { ...cur2.result, revision: cur2.result.revision + 1 },
                  });
                  await new Promise((resolve) => setTimeout(resolve, 20));
                  // Now Host commits ClosureReason::TimedOut and clears activeHandover while !ECHO remains.
                  hostSettledTimedOut = true;
                  const cur3 = shortTimeoutPty.entry();
                  shortTimeoutPty.entry.set({
                    ...cur3,
                    result: {
                      ...cur3.result,
                      revision: cur3.result.revision + 1,
                      activeHandover: undefined,
                    },
                  });
                  await new Promise((resolve) => setTimeout(resolve, 30));
                  const finalPhase = slot?.phase();
                  shortTimeoutOk.set(remInitial === 1 && finalPhase === 'soft_timeout');
                })();
              }}
            >
              ShortTo
            </Button>
            <Button testID="trigger-secret" size="sm" onPress={() => setPtySecret(true)}>
              SecretOn
            </Button>
            <Button testID="clear-secret" size="sm" onPress={() => setPtySecret(false)}>
              SecretOff
            </Button>
            <Button
              testID="trigger-soft-timeout"
              size="sm"
              onPress={() => {
                // Host-authoritative activeHandover.deadlineAt drives countdown directly (zero pendingInteractions RPCs).
                const now = Date.now();
                const cur = pty1.entry();
                pty1.entry.set({
                  ...cur,
                  result: {
                    ...cur.result,
                    revision: cur.result.revision + 1,
                    updatedAt: now,
                    timeoutMs: 999_000,
                    awaitingInput: { kind: 'explicit_handover', reason: 'Confirm deploy' },
                    activeHandover: {
                      requestId: 'req-pty-handover-timeout',
                      deadlineAt: now + 25_000,
                    },
                  },
                });
              }}
            >
              SoftTimeout
            </Button>
            <Button
              testID="host-floating"
              size="sm"
              onPress={() => registry.setActiveHost('floating')}
            >
              HostFloat
            </Button>
            <Button testID="host-main" size="sm" onPress={() => registry.setActiveHost('main')}>
              HostMain
            </Button>
            <Button testID="blur-floating" size="sm" onPress={() => registry.releaseActiveInput()}>
              BlurFloat
            </Button>
            <Button
              testID="check-exact-ref"
              size="sm"
              onPress={() => {
                const miss = bridge.focusSessionTerminal?.('sess-deploy', 'ref-missing') ?? true;
                const hit = bridge.focusSessionTerminal?.('sess-deploy', 'ref-deploy-1') ?? false;
                exactMatchOk.set(!miss && hit);
              }}
            >
              CheckRef
            </Button>
            <Button testID="look-dark" size="sm" onPress={() => lookMode.set('dark')}>
              Dark
            </Button>
            <Button testID="look-bauhaus" size="sm" onPress={() => lookMode.set('bauhaus')}>
              Bauhaus
            </Button>
            <Button testID="look-brutalist" size="sm" onPress={() => lookMode.set('brutalist')}>
              Brutalist
            </Button>
            <Button testID="look-contrast" size="sm" onPress={() => lookMode.set('highContrast')}>
              Contrast
            </Button>
            <Text testID="nook-status">{status()}</Text>
          </View>

          <LiveNookStage registry={registry} viewport={viewport} />

          <View style={{ position: 'absolute', left: 16, bottom: 16, width: 340 }}>
            <LiveNookFloatingCard registry={registry} />
          </View>
        </View>
      </LiveNookProvider>
    </MakaUiProvider>
  );
}

mount(() => <FixtureApp />);
