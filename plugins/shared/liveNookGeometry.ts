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

export type NookCorner = 'top left' | 'top right' | 'bottom left' | 'bottom right';
export type NookTuckEdge = 'left' | 'right';
export type NookSize = { width: number; height: number };
export type NookPoint = { x: number; y: number };

export const NOOK_INSET = 12;
export const NOOK_HEADER_HEIGHT = 36;
export const NOOK_SWITCHER_HEIGHT = 32;
export const NOOK_HANDBAR_HEIGHT = 44;
export const NOOK_DRAWER_ROW_HEIGHT = 34;
export const NOOK_DRAWER_MAX_HEIGHT = 176;

export const PTY_DEFAULT_WIDTH = 480;
export const PTY_DEFAULT_HEIGHT = 256;
export const PTY_MIN_WIDTH = 300;
export const PTY_MIN_HEIGHT = 168;

export const MEDIA_DEFAULT_WIDTH = 384;
export const MEDIA_DEFAULT_HEIGHT = 228;
export const MEDIA_MIN_WIDTH = 280;
export const MEDIA_MIN_HEIGHT = 152;
export const MEDIA_MAX_WIDTH = 468;
export const MEDIA_MAX_HEIGHT = 300;

export const TUCK_TAB_WIDTH = 28;
export const TUCK_TAB_HEIGHT = 72;
export const TUCK_TAB_PEEK = 6;
export const TUCK_TAB_ATTENTION_PEEK = 10;
export const TUCK_EDGE_MARGIN_Y = 16;

const TUCK_OVERHANG_MAX = 48;
const TUCK_OVERHANG_MIN = 24;
const TUCK_OVERHANG_RATIO = 0.25;
const TUCK_FLING_VELOCITY = 650;
const TUCK_FLING_MIN_DRAG = 24;
const TUCK_FLING_PROJECTION_SEC = 0.12;
const TUCK_FLING_OVERHANG_PX = 16;
const TUCK_FLING_AXIS_RATIO = 1.15;
const SNAP_PROJECTION_SEC = 0.08;
const SNAP_PROJECTION_CAP = 160;
const UNTUCK_DRAG_PX = 40;
const UNTUCK_FLING_VELOCITY = 450;
const UNTUCK_FLING_MIN_DRAG = 12;

export type NookExpandedDropOutcome =
  | { kind: 'snap'; corner: NookCorner }
  | { kind: 'tuck'; corner: NookCorner; edge: NookTuckEdge; yRatio: number };

export type NookTuckedDropOutcome =
  | { kind: 'stay'; corner: NookCorner; yRatio: number }
  | { kind: 'untuck'; corner: NookCorner };

export function clamp(value: number, min: number, max: number): number {
  if (!Number.isFinite(value)) return min;
  if (max < min) return min;
  return Math.min(max, Math.max(min, value));
}

export function clamp01(value: number): number {
  return clamp(value, 0, 1);
}

export function edgeForCorner(corner: NookCorner): NookTuckEdge {
  return corner.endsWith('left') ? 'left' : 'right';
}

export function cornerForEdge(edge: NookTuckEdge, vertical: 'top' | 'bottom'): NookCorner {
  return vertical === 'bottom'
    ? edge === 'left'
      ? 'bottom left'
      : 'bottom right'
    : edge === 'left'
      ? 'top left'
      : 'top right';
}

export function resolveTuckHandleWidth(input: {
  attention: boolean;
  hovered: boolean;
  focused: boolean;
}): number {
  const base = TUCK_TAB_WIDTH + (input.attention ? TUCK_TAB_ATTENTION_PEEK : 0);
  return base + (input.hovered || input.focused ? TUCK_TAB_PEEK : 0);
}

export function resolveNookShellSize(input: {
  kind: 'desktop' | 'browser' | 'pty';
  mediaSize?: NookSize | null;
  viewport: NookSize;
  slotCount: number;
  drawerOpen: boolean;
  hasError: boolean;
  compact?: boolean;
}): { shell: NookSize; body: NookSize } {
  const maxWidth =
    input.viewport.width > 0
      ? Math.max(240, input.viewport.width - (input.viewport.width >= 380 ? NOOK_INSET * 2 : 8))
      : PTY_DEFAULT_WIDTH;
  const maxHeight =
    input.viewport.height > 0
      ? Math.max(180, input.viewport.height - (input.viewport.height >= 260 ? NOOK_INSET * 2 : 8))
      : 420;

  const chromeHeight =
    NOOK_HEADER_HEIGHT +
    (input.slotCount > 1 ? NOOK_SWITCHER_HEIGHT : 0) +
    (input.drawerOpen && input.slotCount > 1
      ? Math.min(NOOK_DRAWER_MAX_HEIGHT, input.slotCount * NOOK_DRAWER_ROW_HEIGHT + 8)
      : 0) +
    NOOK_HANDBAR_HEIGHT;

  const maxBodyHeight = Math.max(112, maxHeight - chromeHeight);

  let bodyWidth: number;
  let bodyHeight: number;

  if (input.kind === 'pty') {
    const targetW = input.compact ? 360 : PTY_DEFAULT_WIDTH;
    const targetH = input.compact ? 200 : PTY_DEFAULT_HEIGHT;
    const viewportCapW =
      input.viewport.width > 0
        ? Math.min(maxWidth, Math.max(PTY_MIN_WIDTH, input.viewport.width * 0.48))
        : targetW;
    bodyWidth = Math.round(
      clamp(targetW, Math.min(PTY_MIN_WIDTH, maxWidth), Math.min(maxWidth, viewportCapW)),
    );
    bodyHeight = Math.round(clamp(targetH, Math.min(PTY_MIN_HEIGHT, maxBodyHeight), maxBodyHeight));
  } else if (
    input.hasError ||
    !input.mediaSize ||
    input.mediaSize.width <= 0 ||
    input.mediaSize.height <= 0
  ) {
    bodyWidth = Math.round(
      clamp(input.compact ? 320 : 360, Math.min(MEDIA_MIN_WIDTH, maxWidth), maxWidth),
    );
    bodyHeight = Math.round(
      clamp(input.compact ? 148 : 172, Math.min(MEDIA_MIN_HEIGHT, maxBodyHeight), maxBodyHeight),
    );
  } else {
    const capW = Math.min(input.compact ? 360 : MEDIA_MAX_WIDTH, maxWidth);
    const capH = Math.min(input.compact ? 220 : MEDIA_MAX_HEIGHT, maxBodyHeight);
    const scale = Math.min(capW / input.mediaSize.width, capH / input.mediaSize.height, 1);
    const scaledW = input.mediaSize.width * scale;
    const scaledH = input.mediaSize.height * scale;
    bodyWidth = Math.round(clamp(scaledW, Math.min(MEDIA_MIN_WIDTH, maxWidth), capW));
    bodyHeight = Math.round(clamp(scaledH, Math.min(MEDIA_MIN_HEIGHT, maxBodyHeight), capH));
  }

  return {
    shell: {
      width: Math.min(bodyWidth, maxWidth),
      height: Math.min(bodyHeight + chromeHeight, maxHeight),
    },
    body: {
      width: Math.min(bodyWidth, maxWidth),
      height: bodyHeight,
    },
  };
}

export function clampNookHome(
  corner: NookCorner,
  viewport: NookSize,
  shellSize: NookSize,
): NookPoint {
  const usableWidth = Math.max(0, viewport.width);
  const usableHeight = Math.max(0, viewport.height);
  const maxX = Math.max(0, usableWidth - shellSize.width);
  const maxY = Math.max(0, usableHeight - shellSize.height);
  const insetX =
    usableWidth >= shellSize.width + NOOK_INSET * 2 ? NOOK_INSET : Math.floor(maxX / 2);
  const insetY =
    usableHeight >= shellSize.height + NOOK_INSET * 2 ? NOOK_INSET : Math.floor(maxY / 2);
  const left = corner.endsWith('left');
  const bottom = corner.startsWith('bottom');
  return {
    x: left ? clamp(insetX, 0, maxX) : clamp(usableWidth - shellSize.width - insetX, 0, maxX),
    y: bottom ? clamp(usableHeight - shellSize.height - insetY, 0, maxY) : clamp(insetY, 0, maxY),
  };
}

function tuckTrackY(viewportHeight: number, tabHeight: number): { minY: number; maxY: number } {
  const usableHeight = Math.max(0, viewportHeight);
  const spare = Math.max(0, usableHeight - tabHeight);
  const minY = Math.min(TUCK_EDGE_MARGIN_Y, Math.floor(spare / 2));
  const maxY = Math.max(minY, spare - minY);
  return { minY, maxY };
}

export function yRatioFromCenter(
  centerY: number,
  viewportHeight: number,
  tabHeight = TUCK_TAB_HEIGHT,
): number {
  const { minY, maxY } = tuckTrackY(viewportHeight, tabHeight);
  if (maxY <= minY) return 0.5;
  return clamp01((centerY - tabHeight / 2 - minY) / (maxY - minY));
}

export function defaultTuckYRatio(
  corner: NookCorner,
  viewport: NookSize,
  shellSize: NookSize,
  tabHeight = TUCK_TAB_HEIGHT,
): number {
  if (viewport.height <= 0 || shellSize.height <= 0) {
    return corner.startsWith('bottom') ? 0.82 : 0.18;
  }
  const origin = clampNookHome(corner, viewport, shellSize);
  return yRatioFromCenter(origin.y + shellSize.height / 2, viewport.height, tabHeight);
}

export function tuckTabPosition(
  edge: NookTuckEdge,
  yRatio: number,
  viewport: NookSize,
  tabSize: NookSize = { width: TUCK_TAB_WIDTH, height: TUCK_TAB_HEIGHT },
): NookPoint {
  const { minY, maxY } = tuckTrackY(viewport.height, tabSize.height);
  const y = Math.round(minY + clamp01(yRatio) * (maxY - minY));
  const x = edge === 'left' ? 0 : Math.max(0, Math.round(viewport.width - tabSize.width));
  return { x, y };
}

export function cornerForTuckedTab(
  edge: NookTuckEdge,
  yRatio: number,
  viewport: NookSize,
  tabSize: NookSize = { width: TUCK_TAB_WIDTH, height: TUCK_TAB_HEIGHT },
): NookCorner {
  const pos = tuckTabPosition(edge, yRatio, viewport, tabSize);
  const vertical = pos.y + tabSize.height / 2 > viewport.height / 2 ? 'bottom' : 'top';
  return cornerForEdge(edge, vertical);
}

export function resolveExpandedPanEnd(input: {
  corner: NookCorner;
  viewport: NookSize;
  shellSize: NookSize;
  panOffset: NookPoint;
  translation: NookPoint;
  velocity: NookPoint;
}): NookExpandedDropOutcome {
  const { corner, viewport, shellSize, panOffset, translation, velocity } = input;
  const origin = clampNookHome(corner, viewport, shellSize);
  const rectX = origin.x + panOffset.x;
  const rectY = origin.y + panOffset.y;
  const overhangThreshold = Math.min(
    TUCK_OVERHANG_MAX,
    Math.max(TUCK_OVERHANG_MIN, shellSize.width * TUCK_OVERHANG_RATIO),
  );
  const horizontalDominant = Math.abs(velocity.x) > Math.abs(velocity.y) * TUCK_FLING_AXIS_RATIO;
  const projectedLeft = rectX + velocity.x * TUCK_FLING_PROJECTION_SEC;
  const projectedRight = rectX + shellSize.width + velocity.x * TUCK_FLING_PROJECTION_SEC;

  const movingLeft = translation.x < 0 || panOffset.x < 0;
  const movingRight = translation.x > 0 || panOffset.x > 0;
  const overhangLeft = movingLeft && rectX <= -overhangThreshold;
  const overhangRight =
    movingRight && rectX + shellSize.width >= viewport.width + overhangThreshold;
  const flingLeft =
    horizontalDominant &&
    velocity.x <= -TUCK_FLING_VELOCITY &&
    translation.x <= -TUCK_FLING_MIN_DRAG &&
    projectedLeft <= -TUCK_FLING_OVERHANG_PX;
  const flingRight =
    horizontalDominant &&
    velocity.x >= TUCK_FLING_VELOCITY &&
    translation.x >= TUCK_FLING_MIN_DRAG &&
    projectedRight >= viewport.width + TUCK_FLING_OVERHANG_PX;

  const tuckLeft = overhangLeft || flingLeft;
  const tuckRight = overhangRight || flingRight;
  if (tuckLeft || tuckRight) {
    const edge: NookTuckEdge =
      tuckLeft && tuckRight
        ? translation.x < 0 || (translation.x === 0 && velocity.x < 0)
          ? 'left'
          : 'right'
        : tuckLeft
          ? 'left'
          : 'right';
    const centerY = rectY + shellSize.height / 2 + clamp(velocity.y * 0.04, -48, 48);
    const yRatio = yRatioFromCenter(centerY, viewport.height, TUCK_TAB_HEIGHT);
    const vertical = centerY > viewport.height / 2 ? 'bottom' : 'top';
    return {
      kind: 'tuck',
      edge,
      corner: cornerForEdge(edge, vertical),
      yRatio,
    };
  }

  const projCenterX =
    rectX +
    shellSize.width / 2 +
    clamp(velocity.x * SNAP_PROJECTION_SEC, -SNAP_PROJECTION_CAP, SNAP_PROJECTION_CAP);
  const projCenterY =
    rectY +
    shellSize.height / 2 +
    clamp(velocity.y * SNAP_PROJECTION_SEC, -SNAP_PROJECTION_CAP, SNAP_PROJECTION_CAP);
  const edge: NookTuckEdge = projCenterX < viewport.width / 2 ? 'left' : 'right';
  const vertical = projCenterY > viewport.height / 2 ? 'bottom' : 'top';
  return { kind: 'snap', corner: cornerForEdge(edge, vertical) };
}

export function resolveTuckedPanEnd(input: {
  corner: NookCorner;
  yRatio: number;
  viewport: NookSize;
  tabSize?: NookSize;
  panOffset: NookPoint;
  translation: NookPoint;
  velocity: NookPoint;
}): NookTuckedDropOutcome {
  const { corner, yRatio, viewport, panOffset, translation, velocity } = input;
  const tabSize = input.tabSize ?? { width: TUCK_TAB_WIDTH, height: TUCK_TAB_HEIGHT };
  const edge = edgeForCorner(corner);
  const origin = tuckTabPosition(edge, yRatio, viewport, tabSize);
  const centerY = origin.y + panOffset.y + tabSize.height / 2 + clamp(velocity.y * 0.05, -48, 48);
  const nextYRatio = yRatioFromCenter(centerY, viewport.height, tabSize.height);
  const nextCorner = cornerForTuckedTab(edge, nextYRatio, viewport, tabSize);

  const inward = edge === 'left' ? 1 : -1;
  const inwardDrag = Math.max(translation.x * inward, panOffset.x * inward);
  const inwardVelocity = velocity.x * inward;
  const horizontalDominant = Math.abs(velocity.x) > Math.abs(velocity.y) * TUCK_FLING_AXIS_RATIO;
  const shouldUntuck =
    inwardDrag >= UNTUCK_DRAG_PX ||
    (horizontalDominant &&
      inwardVelocity >= UNTUCK_FLING_VELOCITY &&
      inwardDrag >= UNTUCK_FLING_MIN_DRAG);

  if (shouldUntuck) {
    return { kind: 'untuck', corner: nextCorner };
  }
  return { kind: 'stay', corner: nextCorner, yRatio: nextYRatio };
}
