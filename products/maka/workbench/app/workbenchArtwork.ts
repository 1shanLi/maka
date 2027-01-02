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

import type { HostArtworkRegistry } from '../../../../plugins/shared/ui/hostArtwork';
import logoAsset from './assets/maka.png';
import trayBoldAsset from './assets/tray-bold.svg';
import trayLineAsset from './assets/tray-line.svg';
import trayTileAsset from './assets/tray-tile.svg';
import { brandMark, brandSource, brandTint } from './brandIcons';
import { fileIcon } from './pierreIcons.js';

/** Full desktop/web Workbench artwork bundle; imported only by asset-capable UI package roots. */
export const workbenchArtwork: HostArtworkRegistry = {
  logo: logoAsset,
  tray: {
    line: trayLineAsset,
    bold: trayBoldAsset,
    tile: trayTileAsset,
  },
  fileIcon,
  brandMark(id, options) {
    const mark = brandMark(id, options?.agent ?? false);
    return {
      src: brandSource(mark),
      tint: options?.foreground ? brandTint(mark, options.foreground) : undefined,
    };
  },
};
