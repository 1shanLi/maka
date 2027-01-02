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

import { TerminalView, type TerminalViewRef } from 'maka/host';
import { cleanup, computed, effect, platform, Scroll, Text, View } from 'nsh';
import { FONT_SIZES, resolveSurfaceStyle, useResolvedTheme } from '@maka-agent/ui';
import { tr } from '../../../../shared/ui/locale';
import { mouseAction } from '../terminalInput';
import { usePowerShellQuoting } from '../terminalLayout';
import type { TerminalModel } from '../terminalState';
import type { LiveNookRenderHost } from '../../../../shared/liveNookRegistryCore';

function nookTerminalPalette() {
  const t = useResolvedTheme();
  const c = t.colors;
  const dark = t.dark;
  const surface = t.surfaces.group;
  const wellBg = resolveSurfaceStyle(t, { level: 'floating', variant: 'well' }).backgroundColor;
  return {
    foreground: surface.foregrounds.text,
    background: wellBg,
    ansi: [
      dark ? c.pressed : surface.foregrounds.text,
      c.danger,
      dark ? '#a3d7a5' : '#126333',
      c.warning,
      surface.foregrounds.accentText,
      dark ? '#cf9ee8' : '#803599',
      dark ? '#8dd7d2' : '#076865',
      dark ? surface.foregrounds.secondary : c.pressed,
      surface.foregrounds.muted,
      ...(dark
        ? ['#ff9999', '#b3e5b0', '#f2cf86', '#9cbdff', '#dfb6f4', '#a6e8e3']
        : ['#a82031', '#087342', '#885400', '#125fc0', '#9b3280', '#006e79']),
      dark ? surface.foregrounds.text : c.surface,
    ],
  };
}

export type LiveNookTerminalBodyProps = {
  model: TerminalModel;
  host: LiveNookRenderHost;
  active: () => boolean;
  focusToken: () => number;
  blurToken: () => number;
  onInputFocusChange: (focused: boolean) => void;
};

/**
 * Native PTY surface for LiveNookStage. Always mounts TerminalView directly against the
 * host terminal grid (never rasterized to images) and never echoes or logs secret input.
 * Only one LiveNookTerminalBody is mounted per activeHost, and cleanup releases only
 * its own repaint callback and lease ownership.
 */
export function LiveNookTerminalBody(props: LiveNookTerminalBodyProps) {
  const model = props.model;
  const palette = computed(nookTerminalPalette);
  const result = () => model.entry().result;
  const powershellQuoting = () => usePowerShellQuoting(platform.os === 'windows', result().cmd);
  const ready = model.controllable;

  let view: TerminalViewRef | undefined;
  let stopPresent: (() => void) | undefined;
  let focusFrameA: number | undefined;
  let focusFrameB: number | undefined;
  let localFocused = false;
  let leaseOwned = false;
  let lastFocusToken = props.focusToken();
  let lastBlurToken = props.blurToken();

  const cancelPendingFocus = () => {
    if (focusFrameA !== undefined) cancelAnimationFrame(focusFrameA);
    if (focusFrameB !== undefined) cancelAnimationFrame(focusFrameB);
    focusFrameA = undefined;
    focusFrameB = undefined;
  };

  const releaseLocal = () => {
    cancelPendingFocus();
    if (!localFocused && !leaseOwned) return;
    const wasFocused = localFocused;
    localFocused = false;
    leaseOwned = false;
    model.release();
    if (wasFocused) props.onInputFocusChange(false);
  };

  const requestNativeFocus = () => {
    cancelPendingFocus();
    if (!props.active()) return;
    model.focusRequested.set(false);
    leaseOwned = true;
    model.takeControl();
    if (props.host === 'floating') {
      // Allow BakaCapsuleWindow to promote focusable={true} and order the panel key first.
      focusFrameA = requestAnimationFrame(() => {
        focusFrameA = undefined;
        focusFrameB = requestAnimationFrame(() => {
          focusFrameB = undefined;
          if (props.active()) view?.focus();
        });
      });
      return;
    }
    view?.focus();
  };

  effect(() => {
    const token = props.focusToken();
    if (token <= lastFocusToken) return;
    lastFocusToken = token;
    requestNativeFocus();
  });

  effect(() => {
    const token = props.blurToken();
    if (token <= lastBlurToken) return;
    lastBlurToken = token;
    view?.blur();
    releaseLocal();
  });

  effect(() => {
    if (!props.active()) {
      view?.blur();
      releaseLocal();
    }
  });

  cleanup(() => {
    cancelPendingFocus();
    stopPresent?.();
    stopPresent = undefined;
    releaseLocal();
  });

  const fallbackOutput = () => {
    const out = result().output;
    if (!out) return '';
    return out.mode === 'pipes' ? out.stdout + out.stderr : out.scrollback + out.screen;
  };

  return (
    <View
      testID="live-nook-terminal-surface"
      style={{
        flex: 1,
        minHeight: 0,
        backgroundColor: resolveSurfaceStyle(useResolvedTheme(), {
          level: 'floating',
          variant: 'well',
        }).backgroundColor,
        overflow: 'hidden',
      }}
    >
      <If
        when={Boolean(model.grid)}
        else={
          <Scroll style={{ flex: 1, minHeight: 0, paddingHorizontal: 10, paddingVertical: 6 }}>
            <View selectable>
              <Text
                style={{
                  fontFamily: 'monospace',
                  fontSize: FONT_SIZES.secondary,
                  lineHeight: useResolvedTheme().terminal ? 16 : 20,
                  color: useResolvedTheme().surfaces.group.foregrounds.text,
                  userSelect: 'text',
                }}
              >
                {fallbackOutput()}
              </Text>
            </View>
          </Scroll>
        }
      >
        <TerminalView
          grid={model.grid!}
          ref={(node) => {
            stopPresent?.();
            view = node;
            stopPresent = model.present(() => node.refresh());
            if (props.active() && model.focusRequested() && ready()) {
              requestNativeFocus();
            }
          }}
          accessibilityLabel={tr('Terminal')}
          palette={palette()}
          accent={useResolvedTheme().colors.accent}
          fontSize={13}
          lineHeight={1.38}
          paddingX={10}
          paddingY={6}
          optionAsAlt={platform.os === 'macos'}
          readOnly={!ready()}
          powershellQuoting={powershellQuoting()}
          onData={({ data }) => model.data(data)}
          onPaste={({ text }) => model.action({ type: 'paste', text })}
          onMouse={(mouse) => model.action(mouseAction(mouse))}
          onResize={model.resize}
          onFocus={() => {
            if (!props.active()) {
              view?.blur();
              return;
            }
            localFocused = true;
            leaseOwned = true;
            model.takeControl();
            props.onInputFocusChange(true);
          }}
          onBlur={() => {
            releaseLocal();
          }}
          style={{ flex: 1, minHeight: 0 }}
        />
      </If>
    </View>
  );
}
