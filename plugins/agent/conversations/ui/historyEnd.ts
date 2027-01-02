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

import type { ScrollEvent, Size } from 'nsh';
import { historyEndZone } from '../../../shared/ui/turnNavigationCore.ts';

export const historyEndTolerance = 1;
const reboundTolerance = 0.5;

export function historyScrollMovement(offset: number, delta: number, maxOffset: number) {
  // UIKit and Safari report elastic offsets. A pull from the edge can be the
  // only direction signal, but its rebound isn't a new gesture.
  const previous = offset - delta;
  if (previous < 0) return offset <= reboundTolerance ? 0 : offset;
  if (previous > maxOffset) return offset >= maxOffset - reboundTolerance ? 0 : offset - maxOffset;
  return delta;
}

export function historyJumpDirection(
  beforeOffset: number,
  afterOffset: number,
): 'before' | 'after' | null {
  const delta = afterOffset - beforeOffset;
  if (Math.abs(delta) <= reboundTolerance) return null;
  return delta > 0 ? 'after' : 'before';
}

export function createHistoryPagingJump() {
  let originOffset: number | null = null;
  let token = 0;
  return {
    begin(offset: number): number {
      token += 1;
      originOffset = offset;
      return token;
    },
    clear(expectedToken?: number) {
      if (expectedToken !== undefined && expectedToken !== token) return;
      originOffset = null;
    },
    resolve(offset: number): 'before' | 'after' | null {
      if (originOffset === null) return null;
      const direction = historyJumpDirection(originOffset, offset);
      if (direction !== null) originOffset = null;
      return direction;
    },
    active() {
      return originOffset !== null;
    },
  };
}

export type ReportedViewableRange = {
  readonly first: number;
  readonly last: number;
  readonly count: number;
  readonly keys: readonly string[];
};

// NSH <List> deduplicates onViewableItemsChange by numeric (first, last) range,
// so same-length in-place replacements must re-project keys from the live source.
export function resolveVisibleKeys(
  report: ReportedViewableRange | null,
  source: { readonly length: number; at(index: number): string | undefined },
): ReadonlySet<string> {
  if (!report || report.keys.length === 0) return new Set();
  if (source.length !== report.count) return new Set(report.keys);
  const keys = new Set<string>();
  const start = Math.max(0, report.first);
  const end = Math.min(report.last, source.length - 1);
  for (let index = start; index <= end; index += 1) {
    const key = source.at(index);
    if (key !== undefined) keys.add(key);
  }
  return keys;
}

export function createHistoryEnd({
  signal,
  untracked,
}: Pick<typeof import('nsh'), 'signal' | 'untracked'>) {
  const readingSize = signal({ width: 640, height: 192 });
  const readingSizeMeasured = signal(false);
  const historyBelow = signal(false);
  const historyZone = signal(historyEndZone(0));
  let historyContentHeight: number | null = null;
  let lastMeasuredDistance: number | null = null;

  const measureEnd = (contentHeight: number, viewportHeight: number) => {
    historyEnd.maxOffset = Math.max(0, contentHeight - viewportHeight);
    lastMeasuredDistance = historyEnd.maxOffset - historyEnd.offset;
    return lastMeasuredDistance;
  };

  // Layout can reach the end without a scroll. Streaming growth arrives before
  // the native follow scroll, so only a scroll may show the indicators.
  const settleHistoryEnd = (): number | null => {
    if (!untracked(readingSizeMeasured) || historyContentHeight === null) return null;
    const distance = measureEnd(historyContentHeight, untracked(readingSize).height);
    if (distance <= historyEndTolerance) historyBelow.set(false);
    const zone = historyEndZone(distance);
    if (zone === 'near' || untracked(historyZone) === 'showLatest') historyZone.set(zone);
    return distance;
  };

  const historyEnd = {
    readingSize,
    readingSizeMeasured,
    historyBelow,
    historyZone,
    historyAwayFromEnd: () => historyZone() !== 'near',
    fillEdge(hasNewer: boolean) {
      if (!untracked(readingSizeMeasured) || historyContentHeight === null) return null;
      const height = untracked(readingSize).height;
      if (height <= 0 || historyContentHeight > height) return null;
      return hasNewer ? 'after' : 'before';
    },
    offset: 0,
    maxOffset: 0,
    measuredDistance(): number | null {
      return lastMeasuredDistance;
    },
    onLayout(size: Size): number | null {
      if (untracked(readingSizeMeasured) && untracked(readingSize).width !== size.width) {
        historyContentHeight = null;
        lastMeasuredDistance = null;
      }
      readingSize.set(size);
      readingSizeMeasured.set(true);
      return settleHistoryEnd();
    },
    onContentSizeChange(height: number): number | null {
      historyContentHeight = height;
      return settleHistoryEnd();
    },
    onScroll(event: ScrollEvent) {
      historyEnd.offset = event.offset.y;
      historyContentHeight = event.contentSize.height;
      const distance = measureEnd(historyContentHeight, event.size.height);
      historyBelow.set(distance > historyEndTolerance);
      historyZone.set(historyEndZone(distance));
      return distance;
    },
  };
  return historyEnd;
}
