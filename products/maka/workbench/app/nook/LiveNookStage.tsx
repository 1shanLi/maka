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
  cleanup,
  computed,
  createAnimatedValue,
  effect,
  inputAction,
  reduceMotion,
  Scroll,
  signal,
  Text,
  untracked,
  View,
  type PanEvent,
  type ViewStyle,
} from 'nsh';
import {
  Button,
  FONT_SIZES,
  FONT_WEIGHTS,
  MOTION_TOKENS,
  StatusDot,
  Surface,
  concentricRadius,
  resolveFloatingElevation,
  resolveFocusRingStyle,
  resolveOpaqueLayer,
  resolveReadableToneAcross,
  resolveStatusDotColor,
  resolveSurfaceStyle,
  resolveThemeNominalRadius,
  resolveTopHighlightStyle,
  useResolvedTheme,
  withAlpha,
} from '@maka-agent/ui';
import { Icon, type IconName } from '../Icon';
import { tr } from '../../../../../plugins/shared/ui/locale';
import { HandBar } from './HandBar';
import type {
  HandBarActionId,
  NookAttention,
  NookKind,
} from '../../../../../plugins/shared/handBarState';
import {
  NOOK_DRAWER_MAX_HEIGHT,
  NOOK_HEADER_HEIGHT,
  NOOK_SWITCHER_HEIGHT,
  TUCK_TAB_HEIGHT,
  TUCK_TAB_WIDTH,
  clamp,
  clampNookHome,
  cornerForTuckedTab,
  defaultTuckYRatio,
  edgeForCorner,
  resolveExpandedPanEnd,
  resolveNookShellSize,
  resolveTuckHandleWidth,
  resolveTuckedPanEnd,
  tuckTabPosition,
  type NookCorner,
  type NookSize,
} from '../../../../../plugins/shared/liveNookGeometry';
import type {
  LiveNookRegistry,
  LiveNookSlotEntry,
} from '../../../../../plugins/shared/ui/liveNookRegistry';

const SHELL_OUTER_RADIUS = 16;
const VIEWPORT_INSET = 8;

function kindIcon(kind: NookKind): IconName {
  if (kind === 'pty') return 'terminal';
  if (kind === 'browser') return 'globe';
  return 'computer';
}

function attentionDotTone(
  attention: NookAttention,
  phase: string,
  live: boolean,
): 'danger' | 'warning' | 'success' | 'accent' | 'muted' {
  if (attention === 'error') return 'danger';
  if (attention === 'secret' || attention === 'waiting' || attention === 'soft_timeout') {
    return 'warning';
  }
  if (phase === 'human_control') return 'success';
  if (live) return 'accent';
  return 'muted';
}

function dispatchHandBarAction(entry: LiveNookSlotEntry, action: HandBarActionId): void {
  if (action === 'take_over' || action === 'type_privately') {
    entry.actions.takeOver?.();
    return;
  }
  if (action === 'hand_back' || action === 'continue_run') {
    entry.actions.handBack?.();
    return;
  }
  if (action === 'retry') {
    entry.actions.retry?.();
  }
}

function gpuPulseStyle(
  durationMs: number,
  enabled: boolean,
  reduced: boolean,
): ViewStyle | undefined {
  if (!enabled || reduced) return undefined;
  return {
    animationName: 'pulse',
    animationDuration: durationMs,
    animationTimingFunction: 'ease-in-out',
    animationIterationCount: 'infinite',
    animationFrameRate: 24,
  };
}

export type LiveNookStageProps = {
  registry: LiveNookRegistry;
  viewport: () => NookSize;
  visible?: () => boolean;
};

/**
 * Workbench-global LiveNookStage unifying Desktop/Browser PiP (<LiveImage>) and background
 * Agent PTY terminals (<TerminalView>) with 120Hz corner snapping, edge tucking, auto-peek
 * attention cues, multi-slot switching, and unified HandBar control.
 */
export function LiveNookStage(props: LiveNookStageProps) {
  const theme = () => useResolvedTheme();
  const registry = props.registry;
  const hovered = signal(false);
  const focused = signal(false);

  const stageState = () => registry.state();
  const entries = () => registry.entries();
  const active = () => registry.activeEntry();
  const summary = () => registry.summary();

  const present = computed(
    () =>
      (props.visible ? props.visible() : true) &&
      registry.activeHost() === 'main' &&
      entries().length > 0 &&
      active() !== null,
  );
  const tucked = computed(() => present() && stageState().tucked);
  const corner = () => stageState().corner;
  const tuckEdge = computed(() => edgeForCorner(corner()));
  const left = () => corner().endsWith('left');

  const hasUrgentAttention = computed(() => summary().highest !== 'none');
  const tuckVisibleWidth = computed(() =>
    resolveTuckHandleWidth({
      attention: hasUrgentAttention() || stageState().attentionPeek,
      hovered: hovered(),
      focused: focused(),
    }),
  );

  const shellMetrics = computed(() => {
    const slot = active();
    if (!slot) {
      return {
        shell: { width: 360, height: 240 },
        body: { width: 360, height: 160 },
      };
    }
    return resolveNookShellSize({
      kind: slot.kind,
      mediaSize: slot.mediaSize?.() ?? null,
      viewport: props.viewport(),
      slotCount: entries().length,
      drawerOpen: stageState().drawerOpen,
      hasError: slot.phase() === 'error',
    });
  });

  const effectiveTuckYRatio = computed(
    () =>
      stageState().tuckYRatio ??
      defaultTuckYRatio(corner(), props.viewport(), shellMetrics().shell, TUCK_TAB_HEIGHT),
  );

  const tabPosition = computed(() =>
    tuckTabPosition(tuckEdge(), effectiveTuckYRatio(), props.viewport(), {
      width: TUCK_TAB_WIDTH,
      height: TUCK_TAB_HEIGHT,
    }),
  );

  const expandedHome = (targetCorner: NookCorner) =>
    clampNookHome(targetCorner, props.viewport(), shellMetrics().shell);

  // 120Hz physics spring channels using @maka-agent/ui MOTION_TOKENS.springs.
  const offsetX = createAnimatedValue(0);
  const offsetY = createAnimatedValue(0);
  const enterScale = createAnimatedValue(1);
  const enterOpacity = createAnimatedValue(1);
  const slotShiftX = createAnimatedValue(0);
  const slotOpacity = createAnimatedValue(1);

  let wasExpanded = false;
  let wasTucked = false;
  effect(() => {
    const nowExpanded = present() && !tucked();
    const nowTucked = present() && tucked();
    if (nowExpanded && !wasExpanded) {
      if (reduceMotion()) {
        enterScale.set(1);
        enterOpacity.set(1);
      } else {
        enterScale.set(0.91);
        enterOpacity.set(0.28);
        void enterScale.spring(1, MOTION_TOKENS.springs.enter);
        void enterOpacity.timing(1, { duration: 150, easing: 'easeOut' });
      }
    } else if (nowTucked && !wasTucked) {
      if (reduceMotion()) {
        enterScale.set(1);
        enterOpacity.set(1);
      } else {
        enterScale.set(0.94);
        enterOpacity.set(0.35);
        void enterScale.spring(1, MOTION_TOKENS.springs.control);
        void enterOpacity.timing(1, { duration: 120, easing: 'easeOut' });
      }
    }
    wasExpanded = nowExpanded;
    wasTucked = nowTucked;
  });

  // Spatial continuity micro-spring when switching between multi-slot workers.
  let lastSlotId: string | null = null;
  effect(() => {
    const id = active()?.id ?? null;
    if (lastSlotId !== null && id !== null && id !== lastSlotId && !reduceMotion()) {
      slotShiftX.set(6);
      slotOpacity.set(0.74);
      void slotShiftX.spring(0, MOTION_TOKENS.springs.control);
      void slotOpacity.timing(1, { duration: 140, easing: 'easeOut' });
    }
    lastSlotId = id;
  });

  const settleOffset = (
    velocity?: { x?: number; y?: number },
    spring: {
      readonly stiffness: number;
      readonly damping: number;
      readonly mass: number;
    } = MOTION_TOKENS.springs.move,
  ) => {
    if (reduceMotion()) {
      offsetX.set(0);
      offsetY.set(0);
      return;
    }
    void offsetX.spring(0, {
      ...spring,
      ...(velocity?.x !== undefined ? { velocity: velocity.x } : {}),
    });
    void offsetY.spring(0, {
      ...spring,
      ...(velocity?.y !== undefined ? { velocity: velocity.y } : {}),
    });
  };

  cleanup(() => {
    void offsetX.stop();
    void offsetY.stop();
    void enterScale.stop();
    void enterOpacity.stop();
    void slotShiftX.stop();
    void slotOpacity.stop();
  });

  const tuckFromButton = () => {
    const currentCorner = corner();
    const edge = edgeForCorner(currentCorner);
    const yRatio = defaultTuckYRatio(
      currentCorner,
      props.viewport(),
      shellMetrics().shell,
      TUCK_TAB_HEIGHT,
    );
    hovered.set(false);
    focused.set(false);
    registry.tuck({ corner: currentCorner, yRatio });
    if (reduceMotion()) {
      offsetX.set(0);
      offsetY.set(0);
      return;
    }
    offsetX.set(edge === 'left' ? -20 : 20);
    offsetY.set(0);
    settleOffset(undefined, MOTION_TOKENS.springs.control);
  };

  const untuckFromTab = () => {
    const prevTab = tabPosition();
    const edge = tuckEdge();
    const targetCorner = cornerForTuckedTab(edge, effectiveTuckYRatio(), props.viewport(), {
      width: TUCK_TAB_WIDTH,
      height: TUCK_TAB_HEIGHT,
    });
    hovered.set(false);
    focused.set(false);
    const urgent = summary().urgentSlotId;
    if (urgent) registry.select(urgent, { untuck: true });
    else registry.untuck(targetCorner);
    registry.setCorner(targetCorner);
    if (reduceMotion()) {
      offsetX.set(0);
      offsetY.set(0);
      return;
    }
    const nextSize = shellMetrics().shell;
    const nextHome = expandedHome(targetCorner);
    const slideX = Math.min(nextSize.width * 0.28, 92);
    offsetX.set(edge === 'left' ? -slideX : slideX);
    offsetY.set(
      clamp(prevTab.y + TUCK_TAB_HEIGHT / 2 - (nextHome.y + nextSize.height / 2), -56, 56),
    );
    settleOffset(undefined, MOTION_TOKENS.springs.control);
  };

  const handleExpandedPanEnd = (event: PanEvent) => {
    if (event.cancelled) {
      settleOffset(undefined, MOTION_TOKENS.springs.move);
      return;
    }
    const panOffset = { x: event.value?.x ?? 0, y: event.value?.y ?? 0 };
    const prevCorner = corner();
    const prevSize = shellMetrics().shell;
    const prevHome = expandedHome(prevCorner);
    const outcome = resolveExpandedPanEnd({
      corner: prevCorner,
      viewport: props.viewport(),
      shellSize: prevSize,
      panOffset,
      translation: event.translation,
      velocity: event.velocity,
    });

    if (outcome.kind === 'tuck') {
      const releaseCenterY = prevHome.y + panOffset.y + prevSize.height / 2;
      hovered.set(false);
      focused.set(false);
      registry.tuck({ corner: outcome.corner, yRatio: outcome.yRatio });
      const nextTab = tuckTabPosition(outcome.edge, outcome.yRatio, props.viewport(), {
        width: TUCK_TAB_WIDTH,
        height: TUCK_TAB_HEIGHT,
      });
      offsetX.set(outcome.edge === 'left' ? -TUCK_TAB_WIDTH * 0.65 : TUCK_TAB_WIDTH * 0.65);
      offsetY.set(clamp(releaseCenterY - (nextTab.y + TUCK_TAB_HEIGHT / 2), -48, 48));
      settleOffset(
        {
          x: clamp(event.velocity.x * 0.25, -450, 450),
          y: clamp(event.velocity.y * 0.25, -450, 450),
        },
        MOTION_TOKENS.springs.control,
      );
      return;
    }

    registry.setCorner(outcome.corner);
    const nextHome = expandedHome(outcome.corner);
    offsetX.set(panOffset.x + prevHome.x - nextHome.x);
    offsetY.set(panOffset.y + prevHome.y - nextHome.y);
    settleOffset(
      {
        x: clamp(event.velocity.x, -1200, 1200),
        y: clamp(event.velocity.y, -1200, 1200),
      },
      MOTION_TOKENS.springs.move,
    );
  };

  const handleTuckedPanEnd = (event: PanEvent) => {
    if (event.cancelled) {
      settleOffset(undefined, MOTION_TOKENS.springs.control);
      return;
    }
    const panOffset = { x: event.value?.x ?? 0, y: event.value?.y ?? 0 };
    const prevTab = tabPosition();
    const edge = tuckEdge();
    const outcome = resolveTuckedPanEnd({
      corner: corner(),
      yRatio: effectiveTuckYRatio(),
      viewport: props.viewport(),
      tabSize: { width: TUCK_TAB_WIDTH, height: TUCK_TAB_HEIGHT },
      panOffset,
      translation: event.translation,
      velocity: event.velocity,
    });

    if (outcome.kind === 'untuck') {
      hovered.set(false);
      focused.set(false);
      registry.untuck(outcome.corner);
      const nextSize = shellMetrics().shell;
      const nextHome = expandedHome(outcome.corner);
      offsetX.set(
        clamp(
          edge === 'left'
            ? prevTab.x + panOffset.x - nextHome.x
            : prevTab.x + panOffset.x + TUCK_TAB_WIDTH - (nextHome.x + nextSize.width),
          -120,
          120,
        ),
      );
      offsetY.set(
        clamp(
          prevTab.y + TUCK_TAB_HEIGHT / 2 + panOffset.y - (nextHome.y + nextSize.height / 2),
          -72,
          72,
        ),
      );
      settleOffset(
        {
          x: clamp(event.velocity.x, -900, 900),
          y: clamp(event.velocity.y, -900, 900),
        },
        MOTION_TOKENS.springs.control,
      );
      return;
    }

    registry.setCorner(outcome.corner);
    registry.setTuckYRatio(outcome.yRatio);
    const nextTab = tuckTabPosition(edge, outcome.yRatio, props.viewport(), {
      width: TUCK_TAB_WIDTH,
      height: TUCK_TAB_HEIGHT,
    });
    offsetX.set(panOffset.x);
    offsetY.set(prevTab.y + panOffset.y - nextTab.y);
    settleOffset(
      {
        x: clamp(event.velocity.x * 0.25, -300, 300),
        y: clamp(event.velocity.y * 0.5, -500, 500),
      },
      MOTION_TOKENS.springs.control,
    );
  };

  const floatingTone = (
    role: 'text' | 'secondary' | 'accentText' | 'warning' | 'danger' | 'success',
  ) => {
    const t = theme();
    const bg = t.surfaces.floating.background;
    const raw =
      role === 'warning'
        ? t.colors.warning
        : role === 'danger'
          ? t.colors.danger
          : role === 'success'
            ? t.colors.success
            : t.surfaces.floating.foregrounds[role];
    return resolveReadableToneAcross(
      raw,
      [
        bg,
        resolveOpaqueLayer(t.surfaces.floating.states.hover, bg),
        resolveOpaqueLayer(t.surfaces.floating.states.press, bg),
      ],
      { dark: t.dark, highContrast: t.highContrast },
    );
  };

  const tuckAppearance = computed(() => {
    const t = theme();
    const sum = summary();
    const urgentTone =
      sum.highest === 'error'
        ? 'danger'
        : sum.highest !== 'none'
          ? 'warning'
          : sum.liveCount > 0
            ? 'accent'
            : 'muted';
    const dotColor = resolveStatusDotColor(t, urgentTone, 'floating');
    const isUrgent = sum.highest !== 'none';
    const surfaceBg = isUrgent
      ? resolveOpaqueLayer(
          withAlpha(dotColor, t.dark ? 0.16 : 0.11),
          t.surfaces.floating.background,
        )
      : t.surfaces.floating.background;
    const hoverBg = resolveOpaqueLayer(t.surfaces.floating.states.hover, surfaceBg);
    return {
      dotTone: urgentTone as 'danger' | 'warning' | 'accent' | 'muted',
      isUrgent,
      dotColor,
      backgroundColor: surfaceBg,
      hoverBackground: hoverBg,
      borderColor: isUrgent
        ? withAlpha(dotColor, t.dark ? 0.52 : 0.44)
        : t.surfaces.floating.border,
      arrowColor: resolveReadableToneAcross(
        t.surfaces.floating.foregrounds.secondary,
        [surfaceBg, hoverBg],
        { dark: t.dark, highContrast: t.highContrast },
      ),
      accentBarColor: isUrgent ? dotColor : null,
      label:
        sum.secretCount > 0
          ? tr('nook.tuck.attention_secret')
          : sum.highest === 'error'
            ? tr('nook.tuck.attention_error')
            : isUrgent
              ? tr('nook.tuck.attention_waiting')
              : tr('nook.tuck.expand'),
    };
  });

  const outerFrameStyle = (): ViewStyle => {
    if (tucked()) {
      const tab = tabPosition();
      const width = tuckVisibleWidth();
      return {
        position: 'absolute',
        left: tuckEdge() === 'left' ? 0 : Math.max(0, props.viewport().width - width),
        top: tab.y,
        width,
        height: TUCK_TAB_HEIGHT,
        opacity: enterOpacity,
        transform: [{ translateX: offsetX }, { translateY: offsetY }, { scale: enterScale }],
        pointerEvents: 'auto',
      };
    }
    const home = expandedHome(corner());
    const size = shellMetrics().shell;
    return {
      position: 'absolute',
      left: home.x,
      top: home.y,
      width: size.width,
      height: size.height,
      opacity: enterOpacity,
      transform: [{ translateX: offsetX }, { translateY: offsetY }, { scale: enterScale }],
      pointerEvents: 'auto',
    };
  };

  const iconBtnStyle = (): ViewStyle => ({
    width: 24,
    height: 24,
    minWidth: 24,
    minHeight: 24,
    paddingHorizontal: 0,
    paddingVertical: 0,
    borderRadius: resolveThemeNominalRadius(theme(), 6),
    borderCurve: 'continuous',
    alignItems: 'center',
    justifyContent: 'center',
  });

  const shellOuterRadius = () => resolveThemeNominalRadius(theme(), SHELL_OUTER_RADIUS);
  const viewportWellRadius = () => concentricRadius(shellOuterRadius(), VIEWPORT_INSET);

  const combinedTuckShadow = () => {
    const t = theme();
    const parts: string[] = [];
    const top = resolveTopHighlightStyle(t).boxShadow;
    const elev = resolveFloatingElevation(t);
    if (top) parts.push(top);
    if (elev) parts.push(elev);
    return parts.length > 0 ? parts.join(', ') : undefined;
  };

  return (
    <View
      style={{
        position: 'absolute',
        top: 0,
        right: 0,
        bottom: 0,
        left: 0,
        pointerEvents: 'none',
      }}
    >
      <If when={present()}>
        <View
          testID="live-nook-stage"
          pan={tucked() ? { x: offsetX, y: offsetY } : undefined}
          onPanEnd={tucked() ? handleTuckedPanEnd : undefined}
          onMouseEnter={() => hovered.set(true)}
          onMouseLeave={() => hovered.set(false)}
          onFocus={() => focused.set(true)}
          onBlur={() => focused.set(false)}
          style={outerFrameStyle()}
        >
          <If when={tucked()}>
            <Button
              testID="live-nook-tuck-handle"
              emphasis="quiet"
              surface="floating"
              accessibilityLabel={tuckAppearance().label}
              tooltip={tuckAppearance().label}
              tooltipPlacement={tuckEdge() === 'left' ? 'right' : 'left'}
              hitSlop={{
                top: 10,
                bottom: 10,
                left: tuckEdge() === 'right' ? 12 : 0,
                right: tuckEdge() === 'left' ? 12 : 0,
              }}
              onPress={inputAction(untuckFromTab, null)}
              style={{
                width: tuckVisibleWidth(),
                minWidth: TUCK_TAB_WIDTH,
                height: TUCK_TAB_HEIGHT,
                minHeight: TUCK_TAB_HEIGHT,
                paddingHorizontal: 4,
                paddingVertical: 8,
                flexDirection: 'column',
                alignItems: 'center',
                justifyContent: 'center',
                gap: 4,
                backgroundColor: tuckAppearance().backgroundColor,
                borderTopWidth: theme().geometry.lineWidth,
                borderBottomWidth: theme().geometry.lineWidth,
                borderLeftWidth: tuckEdge() === 'left' ? 0 : theme().geometry.lineWidth,
                borderRightWidth: tuckEdge() === 'right' ? 0 : theme().geometry.lineWidth,
                borderColor: tuckAppearance().borderColor,
                borderTopLeftRadius:
                  tuckEdge() === 'right' ? resolveThemeNominalRadius(theme(), 14) : 0,
                borderBottomLeftRadius:
                  tuckEdge() === 'right' ? resolveThemeNominalRadius(theme(), 14) : 0,
                borderTopRightRadius:
                  tuckEdge() === 'left' ? resolveThemeNominalRadius(theme(), 14) : 0,
                borderBottomRightRadius:
                  tuckEdge() === 'left' ? resolveThemeNominalRadius(theme(), 14) : 0,
                borderCurve: 'continuous',
                transitionProperty: 'width',
                transitionDuration: reduceMotion() ? 0 : MOTION_TOKENS.indicatorIn,
                transitionTimingFunction: 'ease-out',
                ...(combinedTuckShadow() ? { boxShadow: combinedTuckShadow() } : {}),
              }}
              hoverStyle={{ backgroundColor: tuckAppearance().hoverBackground }}
              activeStyle={{ transform: [{ scale: theme().motion.pressScale }] }}
              focusStyle={resolveFocusRingStyle(theme())}
            >
              {/* Spatial anchor bar: warm semantic accent when urgent, quiet hairline grip when calm */}
              <View
                testID="live-nook-tuck-accent-bar"
                style={{
                  position: 'absolute',
                  top: tuckAppearance().isUrgent ? 10 : 18,
                  bottom: tuckAppearance().isUrgent ? 10 : 18,
                  left: tuckEdge() === 'left' ? 0 : undefined,
                  right: tuckEdge() === 'right' ? 0 : undefined,
                  width: tuckAppearance().isUrgent ? 3 : 2,
                  borderRadius: resolveThemeNominalRadius(theme(), 2),
                  backgroundColor:
                    tuckAppearance().accentBarColor ??
                    withAlpha(tuckAppearance().arrowColor, theme().dark ? 0.28 : 0.22),
                  pointerEvents: 'none',
                }}
              />
              <View
                style={{
                  alignItems: 'center',
                  justifyContent: 'center',
                  gap: 4,
                }}
              >
                <View
                  style={{
                    width: 14,
                    height: 14,
                    alignItems: 'center',
                    justifyContent: 'center',
                  }}
                >
                  <If when={tuckAppearance().isUrgent}>
                    <View
                      style={[
                        {
                          position: 'absolute',
                          width: 14,
                          height: 14,
                          borderRadius: 7,
                          backgroundColor: withAlpha(
                            tuckAppearance().dotColor,
                            theme().dark ? 0.28 : 0.2,
                          ),
                          pointerEvents: 'none',
                        },
                        gpuPulseStyle(theme().motion.pulse, true, reduceMotion()),
                      ]}
                    />
                  </If>
                  <View
                    style={gpuPulseStyle(
                      tuckAppearance().isUrgent
                        ? theme().motion.pulse
                        : Math.round(theme().motion.pulse * 1.45),
                      tuckAppearance().isUrgent || summary().liveCount > 0,
                      reduceMotion(),
                    )}
                  >
                    <StatusDot
                      testID="live-nook-tuck-dot"
                      surface="floating"
                      tone={tuckAppearance().dotTone}
                    />
                  </View>
                </View>
                <If when={summary().secretCount > 0}>
                  <Icon name="lock" size={12} color={floatingTone('warning')} />
                </If>
              </View>
              <If when={summary().totalCount > 1}>
                <Text
                  testID="live-nook-tuck-count"
                  style={{
                    fontSize: FONT_SIZES.micro,
                    fontWeight: FONT_WEIGHTS.semibold,
                    fontVariant: ['tabular-nums'],
                    color: floatingTone('text'),
                    numberOfLines: 1,
                  }}
                >
                  {String(summary().totalCount)}
                </Text>
              </If>
              <Icon
                name={tuckEdge() === 'left' ? 'right' : 'back'}
                size={13}
                color={tuckAppearance().arrowColor}
              />
            </Button>
          </If>

          <If when={!tucked() && active() !== null}>
            <View
              onWheel={() => {
                // Consume scroll events over the floating nook so the main canvas behind it stays steady.
              }}
              style={{ flex: 1, minHeight: 0 }}
            >
              <Surface
                level="floating"
                lifted
                bordered
                radius={SHELL_OUTER_RADIUS}
                style={{
                  flex: 1,
                  minHeight: 0,
                  overflow: 'hidden',
                  flexDirection: 'column',
                  borderCurve: 'continuous',
                  borderColor:
                    active()!.attention() === 'error'
                      ? withAlpha(
                          resolveStatusDotColor(theme(), 'danger', 'floating'),
                          theme().dark ? 0.44 : 0.36,
                        )
                      : active()!.attention() !== 'none'
                        ? withAlpha(
                            resolveStatusDotColor(theme(), 'warning', 'floating'),
                            theme().dark ? 0.44 : 0.34,
                          )
                        : theme().surfaces.floating.border,
                }}
              >
                {/* Frameless draggable header directly on floating chrome (no heavy divider line) */}
                <View
                  testID="live-nook-header"
                  pan={{ x: offsetX, y: offsetY }}
                  onPanEnd={handleExpandedPanEnd}
                  style={{
                    height: NOOK_HEADER_HEIGHT,
                    minHeight: NOOK_HEADER_HEIGHT,
                    flexDirection: 'row',
                    alignItems: 'center',
                    justifyContent: 'space-between',
                    gap: 8,
                    paddingHorizontal: 12,
                  }}
                >
                  <View
                    style={{
                      flex: 1,
                      minWidth: 0,
                      flexDirection: 'row',
                      alignItems: 'center',
                      gap: 6,
                    }}
                  >
                    <View
                      style={gpuPulseStyle(
                        active()!.attention() !== 'none'
                          ? theme().motion.pulse
                          : Math.round(theme().motion.pulse * 1.45),
                        active()!.live() || active()!.attention() !== 'none',
                        reduceMotion(),
                      )}
                    >
                      <StatusDot
                        surface="floating"
                        tone={attentionDotTone(
                          active()!.attention(),
                          active()!.phase(),
                          active()!.live(),
                        )}
                        ring={!active()!.live()}
                      />
                    </View>
                    <Icon
                      name={kindIcon(active()!.kind)}
                      size={13}
                      color={floatingTone('secondary')}
                    />
                    <Text
                      testID="live-nook-title"
                      style={{
                        fontSize: FONT_SIZES.caption,
                        fontWeight: FONT_WEIGHTS.medium,
                        color: floatingTone('text'),
                        numberOfLines: 1,
                        textOverflow: 'ellipsis',
                        flex: 1,
                        minWidth: 0,
                      }}
                    >
                      {(() => {
                        const slot = active()!;
                        const title = slot.title().trim();
                        const sess = slot.sessionTitle().trim();
                        if (!title) return sess;
                        if (!sess || title === sess || entries().length > 1) return title;
                        return title;
                      })()}
                    </Text>
                  </View>

                  <View
                    style={{ flexDirection: 'row', alignItems: 'center', gap: 2, flexShrink: 0 }}
                  >
                    <If when={entries().length > 1}>
                      <Button
                        testID="live-nook-drawer-toggle"
                        emphasis="quiet"
                        surface="floating"
                        accessibilityLabel={tr('nook.action.toggle_drawer')}
                        tooltip={tr('nook.action.toggle_drawer')}
                        onPress={inputAction(() => registry.toggleDrawer(), null)}
                        style={{
                          height: 24,
                          minHeight: 24,
                          paddingHorizontal: 6,
                          borderRadius: resolveThemeNominalRadius(theme(), 6),
                          borderCurve: 'continuous',
                          flexDirection: 'row',
                          alignItems: 'center',
                          gap: 4,
                          backgroundColor: stageState().drawerOpen
                            ? theme().surfaces.floating.states.selected
                            : 'transparent',
                        }}
                        focusStyle={resolveFocusRingStyle(theme())}
                      >
                        <Text
                          style={{
                            fontSize: FONT_SIZES.micro,
                            fontWeight: FONT_WEIGHTS.semibold,
                            fontVariant: ['tabular-nums'],
                            color: floatingTone('text'),
                          }}
                        >
                          {String(entries().length)}
                        </Text>
                        <Icon
                          name={stageState().drawerOpen ? 'up' : 'down'}
                          size={11}
                          color={floatingTone('secondary')}
                        />
                      </Button>
                    </If>

                    <If when={Boolean(active()!.actions.togglePin) && active()!.live()}>
                      <Button
                        testID="live-nook-pin-button"
                        emphasis="quiet"
                        surface="floating"
                        accessibilityLabel={tr(
                          active()!.pinned?.() ? 'computer.unpin_target' : 'computer.pin_target',
                        )}
                        tooltip={tr(
                          active()!.pinned?.() ? 'computer.unpin_target' : 'computer.pin_target',
                        )}
                        onPress={inputAction(() => active()!.actions.togglePin?.(), null)}
                        style={iconBtnStyle()}
                        focusStyle={resolveFocusRingStyle(theme())}
                      >
                        <Icon
                          name="pin"
                          size={13}
                          color={
                            active()!.pinned?.()
                              ? floatingTone('accentText')
                              : floatingTone('secondary')
                          }
                        />
                      </Button>
                    </If>

                    <If
                      when={
                        Boolean(active()!.actions.follow) &&
                        active()!.live() &&
                        active()!.following?.() === false
                      }
                    >
                      <Button
                        testID="live-nook-follow-button"
                        emphasis="quiet"
                        surface="floating"
                        accessibilityLabel={tr('computer.follow_agent')}
                        tooltip={tr('computer.follow_agent')}
                        onPress={inputAction(() => active()!.actions.follow?.(), null)}
                        style={iconBtnStyle()}
                        focusStyle={resolveFocusRingStyle(theme())}
                      >
                        <Icon name="play" size={13} color={floatingTone('secondary')} />
                      </Button>
                    </If>

                    <If when={Boolean(active()!.actions.openFull)}>
                      <Button
                        testID="live-nook-expand-button"
                        emphasis="quiet"
                        surface="floating"
                        accessibilityLabel={tr('nook.action.open_full')}
                        tooltip={tr('nook.action.open_full')}
                        onPress={inputAction(() => active()!.actions.openFull?.(), null)}
                        style={iconBtnStyle()}
                        focusStyle={resolveFocusRingStyle(theme())}
                      >
                        <Icon name="expand" size={13} color={floatingTone('secondary')} />
                      </Button>
                    </If>

                    <Button
                      testID="live-nook-tuck-button"
                      emphasis="quiet"
                      surface="floating"
                      accessibilityLabel={tr('computer.tuck_to_edge')}
                      tooltip={tr('computer.tuck_to_edge')}
                      onPress={inputAction(tuckFromButton, null)}
                      style={iconBtnStyle()}
                      focusStyle={resolveFocusRingStyle(theme())}
                    >
                      <Icon
                        name={left() ? 'sidebarCollapse' : 'panelRightClose'}
                        size={13}
                        color={floatingTone('secondary')}
                      />
                    </Button>
                  </View>
                </View>

                {/* Recessed segmented well rail for multi-slot switching (zero extra horizontal dividers) */}
                <If when={entries().length > 1}>
                  <LiveNookSwitcherStrip registry={registry} />
                </If>

                {/* Articulated recessed worker drawer */}
                <If when={entries().length > 1 && stageState().drawerOpen}>
                  <LiveNookSlotDrawer registry={registry} />
                </If>

                {/* Concentric inset live content well (<LiveImage> for Desktop/Browser, <TerminalView> for PTY) */}
                <View
                  testID="live-nook-content"
                  style={(() => {
                    const well = resolveSurfaceStyle(theme(), {
                      level: 'floating',
                      variant: 'well',
                      radius: viewportWellRadius(),
                    });
                    return {
                      flex: 1,
                      minHeight: 0,
                      marginHorizontal: VIEWPORT_INSET,
                      borderRadius: viewportWellRadius(),
                      borderCurve: 'continuous',
                      position: 'relative',
                      backgroundColor: well.backgroundColor,
                      ...(theme().highContrast
                        ? {
                            borderWidth: theme().geometry.lineWidth,
                            borderColor: theme().colors.line,
                          }
                        : { borderWidth: 0 }),
                      ...(well.boxShadow ? { boxShadow: well.boxShadow } : {}),
                      overflow: 'hidden',
                    };
                  })()}
                >
                  <View
                    style={{
                      flex: 1,
                      minHeight: 0,
                      opacity: slotOpacity,
                      transform: [{ translateX: slotShiftX }],
                    }}
                  >
                    <Each of={active() ? [active()!] : []} key={(slot) => slot.id}>
                      {(slot) =>
                        untracked(() => slot().renderBody({ compact: false, host: 'main' }))
                      }
                    </Each>
                  </View>
                </View>

                {/* Seamless unified HandBar on floating chrome */}
                <HandBar
                  kind={() => active()!.kind}
                  phase={() => active()!.phase()}
                  secretPromptActive={() => active()!.secretPromptActive?.() ?? false}
                  promptReason={() => active()!.promptReason?.() ?? null}
                  softTimeoutRemainingSec={() => active()!.softTimeoutRemainingSec?.() ?? null}
                  errorText={() => active()!.errorText?.() ?? null}
                  canTakeOver={() =>
                    active()!.canTakeOver?.() ?? Boolean(active()!.actions.takeOver)
                  }
                  canHandBack={() =>
                    active()!.canHandBack?.() ?? Boolean(active()!.actions.handBack)
                  }
                  canCancel={() => active()!.canCancel?.() ?? Boolean(active()!.actions.cancel)}
                  canRetry={() => active()!.canRetry?.() ?? Boolean(active()!.actions.retry)}
                  onAction={(action) => {
                    const slot = active();
                    if (slot) dispatchHandBarAction(slot, action);
                  }}
                  onCancel={
                    active()!.actions.cancel
                      ? () => {
                          active()?.actions.cancel?.();
                        }
                      : undefined
                  }
                />
              </Surface>
            </View>
          </If>
        </View>
      </If>
    </View>
  );
}

function LiveNookSwitcherStrip(props: { registry: LiveNookRegistry; compact?: boolean }) {
  const theme = () => useResolvedTheme();
  const entries = () => props.registry.entries();
  const activeId = () => props.registry.activeEntry()?.id ?? null;
  const trackRadius = () => resolveThemeNominalRadius(theme(), 10);
  const pillRadius = () => concentricRadius(trackRadius(), 2);
  // Differentiate multiple live workers spawned within the same conversation session.
  const duplicateSessionTitles = () => {
    const counts = new Map<string, number>();
    for (const item of entries()) {
      const key = item.sessionTitle();
      counts.set(key, (counts.get(key) ?? 0) + 1);
    }
    return counts;
  };
  const pillLabel = (slot: LiveNookSlotEntry) => {
    const sess = slot.sessionTitle();
    if ((duplicateSessionTitles().get(sess) ?? 0) > 1) {
      const detail = slot.title().trim();
      if (detail && detail !== sess) return detail;
    }
    return sess;
  };

  return (
    <View
      style={{
        paddingHorizontal: VIEWPORT_INSET,
        paddingBottom: 6,
      }}
    >
      <Surface
        variant="well"
        radius={10}
        testID="live-nook-switcher"
        style={{
          height: NOOK_SWITCHER_HEIGHT,
          minHeight: NOOK_SWITCHER_HEIGHT,
          borderWidth: 0,
          borderRadius: trackRadius(),
          borderCurve: 'continuous',
          paddingHorizontal: 3,
          justifyContent: 'center',
        }}
      >
        <Scroll horizontal style={{ flex: 1 }}>
          <View
            style={{
              flexDirection: 'row',
              alignItems: 'center',
              gap: 3,
              paddingVertical: 3,
            }}
          >
            <Each of={entries()} key={(slot) => slot.id}>
              {(slot) => {
                const isSelected = () => activeId() === slot().id;
                const tone = () =>
                  attentionDotTone(slot().attention(), slot().phase(), slot().live());
                const isSecret = () => slot().attention() === 'secret';
                return (
                  <Button
                    testID={'live-nook-tab-' + slot().id}
                    emphasis="quiet"
                    surface="floating"
                    accessibilityLabel={slot().sessionTitle() + ' ' + slot().title()}
                    onPress={inputAction(() => props.registry.select(slot().id), null)}
                    focusStyle={resolveFocusRingStyle(theme())}
                    style={{
                      height: 24,
                      minHeight: 24,
                      paddingHorizontal: 8,
                      borderRadius: pillRadius(),
                      borderCurve: 'continuous',
                      flexDirection: 'row',
                      alignItems: 'center',
                      gap: 5,
                      maxWidth: props.compact ? 140 : 168,
                      ...(isSelected()
                        ? (() => {
                            const tile = resolveSurfaceStyle(theme(), {
                              level: 'floating',
                              variant: 'tile',
                              radius: pillRadius(),
                            });
                            return {
                              backgroundColor: tile.backgroundColor,
                              ...(tile.borderWidth > 0 && tile.borderColor
                                ? {
                                    borderWidth: tile.borderWidth,
                                    borderColor: tile.borderColor,
                                  }
                                : {}),
                              ...(tile.boxShadow ? { boxShadow: tile.boxShadow } : {}),
                            };
                          })()
                        : { backgroundColor: 'transparent' }),
                      transitionProperty: 'background-color',
                      transitionDuration: reduceMotion() ? 0 : MOTION_TOKENS.indicatorIn,
                      transitionTimingFunction: 'ease-out',
                    }}
                  >
                    <View
                      style={gpuPulseStyle(
                        theme().motion.pulse,
                        slot().attention() !== 'none',
                        reduceMotion(),
                      )}
                    >
                      <StatusDot surface="floating" tone={tone()} ring={!slot().live()} />
                    </View>
                    <Icon
                      name={isSecret() ? 'lock' : kindIcon(slot().kind)}
                      size={12}
                      color={
                        isSecret()
                          ? resolveStatusDotColor(theme(), 'warning', 'floating')
                          : isSelected()
                            ? theme().surfaces.floating.foregrounds.text
                            : theme().surfaces.floating.foregrounds.secondary
                      }
                    />
                    <Text
                      style={{
                        fontSize: FONT_SIZES.micro,
                        fontWeight: isSelected() ? FONT_WEIGHTS.medium : FONT_WEIGHTS.regular,
                        color: isSelected()
                          ? theme().surfaces.floating.foregrounds.text
                          : theme().surfaces.floating.foregrounds.secondary,
                        numberOfLines: 1,
                        textOverflow: 'ellipsis',
                        flexShrink: 1,
                      }}
                    >
                      {pillLabel(slot())}
                    </Text>
                  </Button>
                );
              }}
            </Each>
          </View>
        </Scroll>
      </Surface>
    </View>
  );
}

function LiveNookSlotDrawer(props: { registry: LiveNookRegistry }) {
  const theme = () => useResolvedTheme();
  const entries = () => props.registry.entries();
  const activeId = () => props.registry.activeEntry()?.id ?? null;

  const drawerY = createAnimatedValue(reduceMotion() ? 0 : -6);
  const drawerOpacity = createAnimatedValue(reduceMotion() ? 1 : 0);

  effect(() => {
    if (reduceMotion()) {
      drawerY.set(0);
      drawerOpacity.set(1);
      return;
    }
    void drawerY.spring(0, MOTION_TOKENS.springs.control);
    void drawerOpacity.timing(1, { duration: 140, easing: 'easeOut' });
  });

  cleanup(() => {
    void drawerY.stop();
    void drawerOpacity.stop();
  });

  const drawerRadius = () => resolveThemeNominalRadius(theme(), 10);
  const rowRadius = () => concentricRadius(drawerRadius(), 4);

  return (
    <View
      style={{
        paddingHorizontal: VIEWPORT_INSET,
        paddingBottom: 6,
        opacity: drawerOpacity,
        transform: [{ translateY: drawerY }],
      }}
    >
      <Surface
        variant="well"
        radius={10}
        testID="live-nook-drawer"
        style={{
          maxHeight: NOOK_DRAWER_MAX_HEIGHT,
          borderWidth: 0,
          borderRadius: drawerRadius(),
          borderCurve: 'continuous',
          padding: 4,
        }}
      >
        <Scroll style={{ maxHeight: NOOK_DRAWER_MAX_HEIGHT - 8 }}>
          <View style={{ gap: 2 }}>
            <Each of={entries()} key={(slot) => slot.id}>
              {(slot) => {
                const isSelected = () => activeId() === slot().id;
                const tone = () =>
                  attentionDotTone(slot().attention(), slot().phase(), slot().live());
                return (
                  <Button
                    testID={'live-nook-drawer-row-' + slot().id}
                    emphasis="quiet"
                    surface="floating"
                    accessibilityLabel={slot().sessionTitle() + ' - ' + slot().title()}
                    onPress={inputAction(
                      () => props.registry.select(slot().id, { untuck: true }),
                      null,
                    )}
                    focusStyle={resolveFocusRingStyle(theme())}
                    style={{
                      height: 32,
                      minHeight: 32,
                      paddingHorizontal: 8,
                      borderRadius: rowRadius(),
                      borderCurve: 'continuous',
                      flexDirection: 'row',
                      alignItems: 'center',
                      justifyContent: 'space-between',
                      gap: 8,
                      backgroundColor: isSelected()
                        ? theme().surfaces.floating.background
                        : 'transparent',
                    }}
                  >
                    <View
                      style={{
                        flex: 1,
                        minWidth: 0,
                        flexDirection: 'row',
                        alignItems: 'center',
                        gap: 6,
                      }}
                    >
                      <View
                        style={gpuPulseStyle(
                          theme().motion.pulse,
                          slot().attention() !== 'none',
                          reduceMotion(),
                        )}
                      >
                        <StatusDot surface="floating" tone={tone()} ring={!slot().live()} />
                      </View>
                      <Icon
                        name={slot().attention() === 'secret' ? 'lock' : kindIcon(slot().kind)}
                        size={13}
                        color={
                          slot().attention() === 'secret'
                            ? resolveStatusDotColor(theme(), 'warning', 'floating')
                            : theme().surfaces.floating.foregrounds.secondary
                        }
                      />
                      <Text
                        style={{
                          fontSize: FONT_SIZES.caption,
                          fontWeight: isSelected() ? FONT_WEIGHTS.medium : FONT_WEIGHTS.regular,
                          color: theme().surfaces.floating.foregrounds.text,
                          numberOfLines: 1,
                          textOverflow: 'ellipsis',
                          flex: 1,
                          minWidth: 0,
                        }}
                      >
                        {slot().title().trim() || slot().sessionTitle()}
                      </Text>
                      <If
                        when={
                          Boolean(slot().sessionTitle().trim()) &&
                          Boolean(slot().title().trim()) &&
                          slot().sessionTitle().trim() !== slot().title().trim()
                        }
                      >
                        <Text
                          style={{
                            fontSize: FONT_SIZES.micro,
                            color: theme().surfaces.floating.foregrounds.secondary,
                            numberOfLines: 1,
                            textOverflow: 'ellipsis',
                            flexShrink: 0,
                            maxWidth: 96,
                          }}
                        >
                          {slot().sessionTitle()}
                        </Text>
                      </If>
                    </View>
                  </Button>
                );
              }}
            </Each>
          </View>
        </Scroll>
      </Surface>
    </View>
  );
}

/**
 * Compact embedded LiveNook surface for BakaCapsuleWindow's capture={false} floating panel.
 * Reuses the same native content renderer and unified HandBar; PTY input focus dynamically
 * flips the host panel window's focusable={true} and restores focusable={false} on handback.
 */
export function LiveNookFloatingCard(props: { registry: LiveNookRegistry }) {
  const theme = () => useResolvedTheme();
  const registry = props.registry;
  const active = () => registry.activeEntry();
  const entries = () => registry.entries();
  const visible = () =>
    registry.activeHost() === 'floating' && registry.hasFloatingDemand() && active() !== null;
  const cardRadius = () => resolveThemeNominalRadius(theme(), SHELL_OUTER_RADIUS);
  const wellRadius = () => concentricRadius(cardRadius(), VIEWPORT_INSET);

  return (
    <If when={visible()}>
      {/* Outer BakaCapsuleWindow glass owns the border; keep this inner card borderless with concentric radius. */}
      <Surface
        level="floating"
        radius={SHELL_OUTER_RADIUS}
        testID="live-nook-floating-card"
        style={{
          overflow: 'hidden',
          flexDirection: 'column',
          paddingTop: VIEWPORT_INSET,
          borderWidth: 0,
          borderRadius: cardRadius(),
          borderCurve: 'continuous',
        }}
      >
        <If when={entries().length > 1}>
          <LiveNookSwitcherStrip registry={registry} compact />
        </If>
        <View
          testID="live-nook-floating-body"
          style={(() => {
            const well = resolveSurfaceStyle(theme(), {
              level: 'floating',
              variant: 'well',
              radius: wellRadius(),
            });
            return {
              height: active()!.kind === 'pty' ? 176 : 164,
              marginHorizontal: VIEWPORT_INSET,
              borderRadius: wellRadius(),
              borderCurve: 'continuous',
              backgroundColor: well.backgroundColor,
              ...(theme().highContrast
                ? {
                    borderWidth: theme().geometry.lineWidth,
                    borderColor: theme().colors.line,
                  }
                : { borderWidth: 0 }),
              ...(well.boxShadow ? { boxShadow: well.boxShadow } : {}),
              overflow: 'hidden',
            };
          })()}
        >
          <Each of={active() ? [active()!] : []} key={(slot) => slot.id}>
            {(slot) => untracked(() => slot().renderBody({ compact: true, host: 'floating' }))}
          </Each>
        </View>
        <HandBar
          compact
          kind={() => active()!.kind}
          phase={() => active()!.phase()}
          secretPromptActive={() => active()!.secretPromptActive?.() ?? false}
          promptReason={() => active()!.promptReason?.() ?? null}
          softTimeoutRemainingSec={() => active()!.softTimeoutRemainingSec?.() ?? null}
          errorText={() => active()!.errorText?.() ?? null}
          canTakeOver={() => active()!.canTakeOver?.() ?? Boolean(active()!.actions.takeOver)}
          canHandBack={() => active()!.canHandBack?.() ?? Boolean(active()!.actions.handBack)}
          canCancel={() => active()!.canCancel?.() ?? Boolean(active()!.actions.cancel)}
          canRetry={() => active()!.canRetry?.() ?? Boolean(active()!.actions.retry)}
          onAction={(action) => {
            const slot = active();
            if (slot) dispatchHandBarAction(slot, action);
          }}
          onCancel={
            active()!.actions.cancel
              ? () => {
                  active()?.actions.cancel?.();
                }
              : undefined
          }
        />
      </Surface>
    </If>
  );
}
