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
  Text,
  View,
  type ViewStyle,
} from 'nsh';
import {
  Button,
  FONT_SIZES,
  FONT_WEIGHTS,
  MOTION_TOKENS,
  StatusDot,
  resolveButtonRecipe,
  resolveFocusRingStyle,
  resolveOpaqueLayer,
  resolveReadableToneAcross,
  resolveStatusDotColor,
  resolveThemeNominalRadius,
  useResolvedTheme,
  withAlpha,
} from '@maka-agent/ui';
import { Icon } from '../Icon';
import { tr } from '../../../../../plugins/shared/ui/locale';
import {
  resolveHandBarViewModel,
  type HandBarActionId,
  type HandoverPhase,
  type NookKind,
} from '../../../../../plugins/shared/handBarState';
import { NOOK_HANDBAR_HEIGHT } from '../../../../../plugins/shared/liveNookGeometry';

export type HandBarProps = {
  kind: () => NookKind;
  phase: () => HandoverPhase;
  secretPromptActive?: () => boolean;
  promptReason?: () => string | null;
  softTimeoutRemainingSec?: () => number | null;
  errorText?: () => string | null;
  canTakeOver?: () => boolean;
  canHandBack?: () => boolean;
  canCancel?: () => boolean;
  canRetry?: () => boolean;
  compact?: boolean;
  onAction: (action: HandBarActionId) => void;
  onCancel?: () => void;
};

export function HandBar(props: HandBarProps) {
  const theme = () => useResolvedTheme();
  const model = computed(() =>
    resolveHandBarViewModel({
      kind: props.kind(),
      phase: props.phase(),
      secretPromptActive: props.secretPromptActive?.(),
      promptReason: props.promptReason?.(),
      softTimeoutRemainingSec: props.softTimeoutRemainingSec?.(),
      errorText: props.errorText?.(),
      canTakeOver: props.canTakeOver?.(),
      canHandBack: props.canHandBack?.(),
      canCancel: props.canCancel?.() && Boolean(props.onCancel),
      canRetry: props.canRetry?.(),
    }),
  );

  // Subtle elastic vertical settle when escalating into human attention or takeover.
  const barShiftY = createAnimatedValue(0);
  let lastPhase: HandoverPhase | null = null;

  effect(() => {
    const nextPhase = model().phase;
    if (lastPhase !== null && lastPhase !== nextPhase && !reduceMotion()) {
      const escalated =
        nextPhase === 'awaiting_secret' ||
        nextPhase === 'awaiting_confirm' ||
        nextPhase === 'soft_timeout' ||
        nextPhase === 'human_control' ||
        nextPhase === 'error';
      if (escalated) {
        barShiftY.set(4);
        void barShiftY.spring(0, MOTION_TOKENS.springs.control);
      }
    }
    lastPhase = nextPhase;
  });

  cleanup(() => {
    void barShiftY.stop();
  });

  const ambientWashColor = () => {
    const t = theme();
    const m = model();
    if (m.phase === 'observing' || m.phase === 'finished') return 'transparent';
    const semanticTone =
      m.tone === 'danger' || m.tone === 'warning' || m.tone === 'success' ? m.tone : null;
    if (!semanticTone) return 'transparent';
    const raw = resolveStatusDotColor(t, semanticTone, 'floating');
    const alpha = semanticTone === 'success' ? (t.dark ? 0.1 : 0.065) : t.dark ? 0.12 : 0.075;
    return withAlpha(raw, alpha);
  };

  const effectiveBackground = () => {
    const t = theme();
    const baseBg = t.surfaces.floating.background;
    const wash = ambientWashColor();
    return wash === 'transparent' ? baseBg : resolveOpaqueLayer(wash, baseBg);
  };

  const toneColor = (role: 'text' | 'secondary' | 'warning' | 'danger' | 'success' | 'accent') => {
    const t = theme();
    const bg = effectiveBackground();
    const raw =
      role === 'warning'
        ? t.colors.warning
        : role === 'danger'
          ? t.colors.danger
          : role === 'success'
            ? t.colors.success
            : role === 'accent'
              ? t.surfaces.floating.foregrounds.accentText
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

  const statusTextColor = () => {
    const m = model();
    if (m.tone === 'danger') return toneColor('danger');
    if (m.tone === 'warning') return toneColor('warning');
    if (m.tone === 'success') return toneColor('success');
    return toneColor('text');
  };

  const countdownLabel = () => {
    const sec = model().softTimeoutSeconds;
    if (sec === null) return null;
    return tr('nook.detail.soft_timeout_seconds', { seconds: String(sec) });
  };

  const barStyle = (): ViewStyle => {
    const t = theme();
    return {
      flexDirection: 'row',
      alignItems: 'center',
      justifyContent: 'space-between',
      gap: props.compact ? 8 : 12,
      minHeight: NOOK_HANDBAR_HEIGHT,
      paddingHorizontal: props.compact ? 8 : 12,
      paddingVertical: 6,
      backgroundColor: ambientWashColor(),
      transitionProperty: 'background-color',
      transitionDuration: reduceMotion() ? 0 : MOTION_TOKENS.overlayEnter,
      transitionTimingFunction: 'ease-out',
      transform: [{ translateY: barShiftY }],
    };
  };

  const dotRingColor = () => {
    const t = theme();
    const m = model();
    if (!m.breathing) return 'transparent';
    const base = resolveStatusDotColor(t, m.tone, 'floating');
    return withAlpha(base, t.dark ? 0.26 : 0.18);
  };

  const dotPulseStyle = (): ViewStyle | undefined => {
    if (reduceMotion()) return undefined;
    const m = model();
    if (m.breathing) {
      return {
        animationName: 'pulse',
        animationDuration: theme().motion.pulse,
        animationTimingFunction: 'ease-in-out',
        animationIterationCount: 'infinite',
        animationFrameRate: 24,
      };
    }
    if (m.phase === 'observing') {
      return {
        animationName: 'pulse',
        animationDuration: Math.round(theme().motion.pulse * 1.45),
        animationTimingFunction: 'ease-in-out',
        animationIterationCount: 'infinite',
        animationFrameRate: 24,
      };
    }
    return undefined;
  };

  return (
    <View testID="live-nook-handbar" style={barStyle()}>
      <View
        style={{
          flex: 1,
          minWidth: 0,
          flexDirection: 'row',
          alignItems: 'center',
          gap: 8,
        }}
      >
        {/* Living status anchor: GPU-animated halo when waiting for human input, calm pulse while running */}
        <View
          style={{
            width: 16,
            height: 16,
            alignItems: 'center',
            justifyContent: 'center',
            flexShrink: 0,
          }}
        >
          <If when={model().breathing}>
            <View
              style={[
                {
                  position: 'absolute',
                  width: 16,
                  height: 16,
                  borderRadius: 8,
                  backgroundColor: dotRingColor(),
                  pointerEvents: 'none',
                },
                dotPulseStyle(),
              ]}
            />
          </If>
          <View style={dotPulseStyle()}>
            <StatusDot
              testID="live-nook-handbar-dot"
              surface="floating"
              tone={model().tone}
              ring={model().phase === 'finished'}
            />
          </View>
        </View>

        <View style={{ flex: 1, minWidth: 0, gap: 2 }}>
          <View style={{ flexDirection: 'row', alignItems: 'center', gap: 6, minWidth: 0 }}>
            <Text
              testID="live-nook-handbar-status"
              style={{
                fontSize: FONT_SIZES.caption,
                fontWeight: FONT_WEIGHTS.medium,
                color: statusTextColor(),
                numberOfLines: 1,
                textOverflow: 'ellipsis',
                flexShrink: 1,
                minWidth: 0,
              }}
            >
              {tr(model().statusKey)}
            </Text>
            <If when={countdownLabel() !== null}>
              <Text
                testID="live-nook-handbar-countdown"
                style={{
                  fontSize: FONT_SIZES.micro,
                  color: toneColor('secondary'),
                  fontVariant: ['tabular-nums'],
                  numberOfLines: 1,
                  flexShrink: 0,
                }}
              >
                {'· ' + countdownLabel()!}
              </Text>
            </If>
          </View>
          <If when={model().detailText !== null}>
            <Text
              testID="live-nook-handbar-detail"
              style={{
                fontSize: FONT_SIZES.micro,
                color: toneColor('secondary'),
                numberOfLines: 1,
                textOverflow: 'ellipsis',
              }}
            >
              {model().detailText!}
            </Text>
          </If>
        </View>
      </View>

      <View
        style={{
          flexDirection: 'row',
          alignItems: 'center',
          gap: 6,
          flexShrink: 0,
        }}
      >
        <If when={model().secondaryCancel && Boolean(props.onCancel)}>
          <Button
            testID="live-nook-handbar-cancel"
            emphasis="quiet"
            size="sm"
            surface="floating"
            accessibilityLabel={tr('Cancel')}
            onPress={inputAction(() => props.onCancel?.(), null)}
            focusStyle={resolveFocusRingStyle(theme())}
            style={{
              minHeight: 28,
              height: 28,
              paddingHorizontal: 8,
              borderRadius: resolveThemeNominalRadius(theme(), 8),
              borderCurve: 'continuous',
            }}
          >
            <Text
              style={{
                fontSize: FONT_SIZES.caption,
                fontWeight: FONT_WEIGHTS.medium,
                color: toneColor('secondary'),
                numberOfLines: 1,
              }}
            >
              {tr('Cancel')}
            </Text>
          </Button>
        </If>

        <If when={model().primaryAction !== null}>
          <View
            testID="live-nook-handbar-primary-slot"
            style={{
              width: props.compact ? 118 : model().primaryMinWidth,
              flexShrink: 0,
              alignItems: 'stretch',
            }}
          >
            <Button
              testID="live-nook-handbar-primary"
              emphasis={model().primaryAction!.emphasis}
              size="sm"
              surface="floating"
              accessibilityLabel={tr(model().primaryAction!.labelKey)}
              onPress={inputAction(() => {
                const action = model().primaryAction;
                if (action) props.onAction(action.id);
              }, null)}
              focusStyle={resolveFocusRingStyle(theme())}
              style={{
                minHeight: 28,
                height: 28,
                paddingHorizontal: 10,
                borderRadius: resolveThemeNominalRadius(theme(), 8),
                borderCurve: 'continuous',
                flexDirection: 'row',
                alignItems: 'center',
                justifyContent: 'center',
                gap: 5,
              }}
            >
              <Icon
                name={model().primaryAction!.icon}
                size={13}
                color={
                  resolveButtonRecipe(theme(), {
                    emphasis: model().primaryAction!.emphasis,
                    surface: 'floating',
                  }).iconColor
                }
              />
              <Text
                style={{
                  fontSize: FONT_SIZES.caption,
                  fontWeight: FONT_WEIGHTS.medium,
                  color: resolveButtonRecipe(theme(), {
                    emphasis: model().primaryAction!.emphasis,
                    surface: 'floating',
                  }).foregroundColor,
                  numberOfLines: 1,
                  textOverflow: 'ellipsis',
                  flexShrink: 1,
                }}
              >
                {tr(model().primaryAction!.labelKey)}
              </Text>
            </Button>
          </View>
        </If>
      </View>
    </View>
  );
}
