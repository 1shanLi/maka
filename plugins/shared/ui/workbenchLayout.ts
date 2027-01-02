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

import { platform, safeArea } from 'nsh';
import { resolveThemeNominalRadius, useResolvedTheme } from '@maka-agent/ui';
import {
  BROWSER_MIN,
  DEFAULT_SIDEBAR_WIDTH,
  insetLayout,
  MOBILE_BREAKPOINT,
  SIDE_CARD_WIDTH,
  terminalWorkbenchLayout,
  WORKBENCH_CELL,
} from '../sideCardLayout';
import {
  controlsLeft,
  inlineTitleBar,
  inlineToggleStart,
  isCompactViewport,
  PANEL_INSET,
  sidebarToggleSize,
  topChromeEdgePadding,
  usableWidth,
  windowTitleBarHeight,
} from './chrome';
import { acquireSidebarHoverHold, holdSidebarHover } from './sidebarHoverHold';

const CELL = WORKBENCH_CELL;
const terminal = platform.idiom === 'terminal';

export { DEFAULT_SIDEBAR_WIDTH, MOBILE_BREAKPOINT, SIDE_CARD_WIDTH, isCompactViewport };
export { acquireSidebarHoverHold, holdSidebarHover };

export const inlineSidebarTitle = () => inlineTitleBar && !isCompactViewport();
export const sidebarTopInset = () => (terminal ? 12 : inlineTitleBar ? 0 : safeArea().top);
export const sidebarTitleHeight = () => windowTitleBarHeight() + sidebarTopInset();
export const titleButtonSize = 28;
export const sidebarActionGap = 2;
export const brandWidth = 36;
export const titleGap = 8;

export const sidebarTitleButtonStyle = () =>
  ({
    width: titleButtonSize,
    height: titleButtonSize,
    flexShrink: 0,
    alignItems: 'center',
    justifyContent: 'center',
    borderRadius: resolveThemeNominalRadius(useResolvedTheme(), 8),
  }) as const;

export const titleStart = () =>
  inlineSidebarTitle() ? inlineToggleStart() : topChromeEdgePadding(controlsLeft(true), 16);

export const sidebarMin = () => {
  if (terminal) return BROWSER_MIN;
  const leading =
    titleStart() + (inlineSidebarTitle() ? 0 : brandWidth + titleGap) + sidebarToggleSize();
  return Math.max(
    BROWSER_MIN,
    leading + titleGap + 3 * titleButtonSize + 2 * sidebarActionGap + PANEL_INSET,
  );
};

const inset = () => (terminal ? 0 : PANEL_INSET);
const available = () => usableWidth() - 2 * inset();

/** Clamped on narrow windows so the floating card fits comfortably inside the viewport. */
export const sideCardWidth = () =>
  Math.max(0, Math.min(SIDE_CARD_WIDTH, Math.floor(available() * 0.48)));

export function workbenchLayout(sidebar: number, sides: number, preview: boolean) {
  if (!terminal) {
    return insetLayout(usableWidth(), sidebar, sides, preview, sidebarMin());
  }
  return terminalWorkbenchLayout(available(), sidebar, preview);
}

export const isBrowserDocked = (options: {
  expanded: boolean;
  previewShown?: boolean;
  previewFullscreen?: boolean;
}) =>
  options.expanded &&
  workbenchLayout(
    DEFAULT_SIDEBAR_WIDTH,
    0,
    Boolean(options.previewShown) && !options.previewFullscreen,
  ).canDock;

export const canDockPreview = () => workbenchLayout(DEFAULT_SIDEBAR_WIDTH, 0, true).previewDocked;

export function createPreviewDialog(props: { shown(): boolean; suppressed(): boolean }) {
  return () => props.shown() && !canDockPreview() && !props.suppressed();
}

export const workbenchGap = platform.idiom === 'terminal' ? CELL : 0;
