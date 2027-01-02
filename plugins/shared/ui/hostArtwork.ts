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

import { signal, type ImageAsset, type Signal } from 'nsh';

export type HostImageSource = string | ImageAsset;

export interface HostBrandMark {
  readonly src: string;
  readonly tint?: string;
}

export interface HostArtworkRegistry {
  readonly logo?: HostImageSource;
  readonly tray?: Readonly<Record<'line' | 'bold' | 'tile', HostImageSource>>;
  fileIcon?(filename: string): string | undefined;
  brandMark?(
    id: string,
    options?: { readonly agent?: boolean; readonly foreground: string },
  ): HostBrandMark | undefined;
}

const HOST_ARTWORK_KEY = Symbol.for('maka.workbench.hostArtwork');

function getHostArtworkSignal(): Signal<HostArtworkRegistry> {
  const globals = globalThis as unknown as Record<symbol, Signal<HostArtworkRegistry> | undefined>;
  let slot = globals[HOST_ARTWORK_KEY];
  if (!slot) {
    slot = signal<HostArtworkRegistry>({});
    globals[HOST_ARTWORK_KEY] = slot;
  }
  return slot;
}

/**
 * Registers desktop/web host artwork (app logo, tray icons, file-type icons, and provider brand
 * marks) from a full UI package root so first-party plugins consume it reactively without pulling
 * binary assets into asset-free bootstrap surfaces or polluting the generic @maka-agent/ui SDK.
 */
export function registerHostArtwork(artwork: HostArtworkRegistry): void {
  getHostArtworkSignal().set(artwork);
}

/** Reads the reactive first-party host artwork registry for the current isolate. */
export function useHostArtwork(): HostArtworkRegistry {
  return getHostArtworkSignal()();
}
