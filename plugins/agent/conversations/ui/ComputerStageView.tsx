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

import { cleanup, computed, effect, signal, untracked, View } from 'nsh';
import { currentWindow, isAvailable as desktopAvailable } from 'nsh/desktop';
import { LiveImage } from '../../../shared/ui/LiveImage';
import { ComputerStage } from './ComputerStage';
import {
  createComputerFrames,
  type ComputerFrame,
  type ComputerFrameSource,
} from './computerFrames';
import type { LiveNookBridge } from '../../../../packages/plugin-sdk/src/workbench-views.js';
import type { ComputerStageController, ComputerTarget } from './computerStageController';
import { tr } from '../../../shared/ui/locale';

function frameAuthority(value: ComputerFrame): string {
  return JSON.stringify([value.sessionId, value.bindingId, value.targetId, value.revision]);
}

function LiveFrame(props: {
  frame(): ComputerFrame | undefined;
  error(): string | undefined;
  ready(value: boolean): void;
  failed(message: string | null): void;
  report(reason: unknown): void;
}) {
  const frame = computed(props.frame);
  let alive = true;
  cleanup(() => {
    alive = false;
    props.ready(false);
    props.failed(null);
  });
  // Keep decoded readiness across ordinary frame updates; never across an authority change.
  const authority = computed(() => {
    const value = frame();
    return value ? frameAuthority(value) : null;
  });
  effect(() => {
    authority();
    untracked(() => {
      props.ready(false);
      props.failed(null);
    });
  });
  effect(() => {
    if (props.error()) untracked(() => props.ready(false));
  });
  return (
    <View style={{ flexGrow: 1, minHeight: 0, position: 'relative' }}>
      <Each of={authority() === null ? [] : [authority()!]} key={(identity) => identity}>
        {(identity) => {
          let current = true;
          cleanup(() => {
            current = false;
          });
          return (
            <LiveImage
              frame={frame()}
              onLoad={() => {
                const value = frame();
                if (!alive || !current || authority() !== identity() || !value || props.error())
                  return;
                props.failed(null);
                props.ready(true);
              }}
              onError={(event) => {
                if (!alive || !current || !frame() || authority() !== identity()) return;
                props.ready(false);
                props.failed(event.message);
                props.report(new Error(event.message));
              }}
              style={{ width: '100%', height: '100%' }}
            />
          );
        }}
      </Each>
    </View>
  );
}

export function ComputerStageView(props: {
  controller: ComputerStageController;
  source(): ComputerFrameSource | null;
  visible(): boolean;
  needsAttention?(): boolean;
  liveNook?: LiveNookBridge;
  sessionTitle?(): string;
  onTakeOver?(): void;
  onHandBack?(): void;
  onCancel?(): void;
  canCancel?(): boolean;
  viewport: { width: number; height: number };
  report(reason: unknown): void;
}) {
  const parent = desktopAvailable ? currentWindow() : null;
  const visible = computed(() => {
    if (!parent) return props.visible();
    const state = parent.state();
    return props.visible() && state !== null && state.visible && !state.minimized;
  });
  const live = createComputerFrames({
    source: props.source,
    stage: props.controller,
    visible,
    report: props.report,
  });
  const hasContent = computed(
    () => props.controller.targets().length > 0 || props.controller.fault() !== null,
  );
  const presentTarget = (target: ComputerTarget) => {
    if (!parent || !live.canPresent(target)) return;
    const state = parent.state();
    const content = state?.contentBounds;
    const area = !state?.nativeContentBounds
      ? undefined
      : target.kind === 'browser' && content
        ? {
            x: content.origin.x,
            y: content.origin.y,
            width: content.size.width,
            height: content.size.height,
          }
        : state?.nativeContentBounds;
    const action = area
      ? live.present(target, {
          x: area.x + 24,
          y: area.y + 24,
          width: area.width - 48,
          height: area.height - 48,
        })
      : Promise.reject(new Error(tr('computer.window_placement_unavailable')));
    void action.catch(props.report);
  };

  // Track LiveFrame decode failures so errors surface cleanly in HandBar instead of being swallowed.
  const decodeFailures = signal<ReadonlyMap<string, string>>(new Map());
  const decodeReady = signal<ReadonlyMap<string, string>>(new Map());

  // When hosted in Workbench, publish this session's live Desktop/Browser feed into the
  // Workbench-global LiveNookStage without tying registration to pane visibility.
  effect(() => {
    const bridge = props.liveNook;
    const source = props.source();
    if (!bridge || !source || !hasContent()) return;
    const slotId = 'computer:' + source.sessionId;
    const activeTarget = () => {
      const selectedId = props.controller.selected();
      return (
        props.controller.targets().find((item) => item.id === selectedId) ??
        props.controller.targets()[0] ??
        null
      );
    };
    const activeFrame = () => {
      const target = activeTarget();
      const snapshot = props.controller.snapshot();
      if (!target || !snapshot) return undefined;
      const value = live.frames().get(target.id);
      return value &&
        value.sessionId === source.sessionId &&
        value.bindingId === snapshot.bindingId &&
        value.targetId === target.id &&
        value.revision === target.revision
        ? value
        : undefined;
    };
    const activeError = () => {
      const fault = props.controller.fault();
      if (fault !== null) return String(fault);
      const target = activeTarget();
      if (!target) return null;
      return decodeFailures().get(target.id) ?? live.errors().get(target.id) ?? null;
    };
    const unregister = bridge.registerComputer({
      id: slotId,
      sessionId: source.sessionId,
      sessionTitle: () => props.sessionTitle?.() || tr('computer.title'),
      title: () => activeTarget()?.title ?? tr('computer.title'),
      kind: () => (activeTarget()?.kind === 'browser' ? 'browser' : 'desktop'),
      live: props.controller.live,
      finished: props.controller.finished,
      needsAttention: () => Boolean(props.needsAttention?.()),
      hasError: () => activeError() !== null,
      errorText: activeError,
      mediaSize: () => {
        const frame = activeFrame();
        return frame ? { width: frame.width, height: frame.height } : null;
      },
      pinned: props.controller.pinned,
      following: props.controller.following,
      canCancel: props.canCancel,
      takeOver() {
        props.onTakeOver?.();
        const target = activeTarget();
        if (target && props.controller.live()) presentTarget(target);
      },
      handBack() {
        props.onHandBack?.();
        parent?.focus();
      },
      ...(props.onCancel ? { cancel: () => props.onCancel?.() } : {}),
      retry: props.controller.retry,
      togglePin: props.controller.togglePin,
      follow: props.controller.follow,
      renderBody: () => (
        <View style={{ flex: 1, minHeight: 0, position: 'relative' }}>
          <LiveFrame
            frame={activeFrame}
            error={() => activeError() ?? undefined}
            ready={(value) => {
              const target = activeTarget();
              const frame = activeFrame();
              if (!target) return;
              const identity = value && frame ? frameAuthority(frame) : undefined;
              if (untracked(decodeReady).get(target.id) === identity) return;
              const next = new Map(untracked(decodeReady));
              if (identity === undefined) next.delete(target.id);
              else next.set(target.id, identity);
              decodeReady.set(next);
            }}
            failed={(message) => {
              const target = activeTarget();
              if (!target) return;
              if ((untracked(decodeFailures).get(target.id) ?? null) === message) return;
              const next = new Map(untracked(decodeFailures));
              if (message === null) next.delete(target.id);
              else next.set(target.id, message);
              decodeFailures.set(next);
            }}
            report={props.report}
          />
        </View>
      ),
    });
    cleanup(unregister);
  });

  effect(() => {
    const bridge = props.liveNook;
    const source = props.source();
    if (!bridge || !source || !hasContent()) return;
    props.controller.targets();
    props.controller.selected();
    props.controller.live();
    props.controller.finished();
    props.controller.pinned();
    props.controller.following();
    props.controller.fault();
    props.needsAttention?.();
    live.frames();
    live.errors();
    decodeFailures();
    bridge.sync('computer:' + source.sessionId);
  });

  if (props.liveNook) return null;

  return (
    <If when={visible() && hasContent()}>
      <Each of={props.source() ? [props.source()!] : []} key={(owner) => owner}>
        {() =>
          untracked(() => {
            const ready = signal<ReadonlyMap<string, string>>(new Map());
            const failures = signal<ReadonlyMap<string, string>>(new Map());
            const frameFor = (target: ComputerTarget) => {
              const value = live.frames().get(target.id);
              const source = props.source();
              const snapshot = props.controller.snapshot();
              return value &&
                value.sessionId === source?.sessionId &&
                value.bindingId === snapshot?.bindingId &&
                value.targetId === target.id &&
                value.revision === target.revision
                ? value
                : undefined;
            };
            return (
              <ComputerStage
                controller={props.controller}
                needsAttention={props.needsAttention}
                viewport={props.viewport}
                frameSize={(id) => {
                  const target = props.controller.targets().find((target) => target.id === id);
                  return target ? frameFor(target) : undefined;
                }}
                frameReady={(id) => {
                  const target = props.controller.targets().find((target) => target.id === id);
                  const value = target && frameFor(target);
                  return !!value && ready().get(id) === frameAuthority(value);
                }}
                frameError={(id) => failures().get(id) ?? live.errors().get(id)}
                onPresent={(target) => {
                  if (!parent || !live.canPresent(target)) return;
                  const state = parent.state();
                  const content = state?.contentBounds;
                  const area = !state?.nativeContentBounds
                    ? undefined
                    : target.kind === 'browser' && content
                      ? {
                          x: content.origin.x,
                          y: content.origin.y,
                          width: content.size.width,
                          height: content.size.height,
                        }
                      : state?.nativeContentBounds;
                  const action = area
                    ? live.present(target, {
                        x: area.x + 24,
                        y: area.y + 24,
                        width: area.width - 48,
                        height: area.height - 48,
                      })
                    : Promise.reject(new Error(tr('computer.window_placement_unavailable')));
                  void action.catch(props.report);
                }}
                renderFrame={(target) => {
                  const id = target().id;
                  return (
                    <LiveFrame
                      frame={() => frameFor(target())}
                      error={() => live.errors().get(id)}
                      ready={(value) => {
                        const frame = frameFor(target());
                        const identity = value && frame ? frameAuthority(frame) : undefined;
                        if (ready().get(id) === identity) return;
                        const next = new Map(ready());
                        if (identity === undefined) next.delete(id);
                        else next.set(id, identity);
                        ready.set(next);
                      }}
                      failed={(message) => {
                        if ((failures().get(id) ?? null) === message) return;
                        const next = new Map(failures());
                        if (message === null) next.delete(id);
                        else next.set(id, message);
                        failures.set(next);
                      }}
                      report={props.report}
                    />
                  );
                }}
              />
            );
          })
        }
      </Each>
    </If>
  );
}
