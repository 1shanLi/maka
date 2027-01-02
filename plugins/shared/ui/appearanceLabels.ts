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

import type { LookId } from '@maka-agent/ui/tokens';
import { tr } from './locale';

export const lookLabel = (id: LookId) =>
  ({
    default: tr('Default'),
    mono: tr('Monochrome'),
    paper: tr('Rice paper'),
    morandi: tr('Morandi'),
    terminal: tr('Retro terminal'),
    blueprint: tr('Blueprint'),
    bauhaus: tr('Bauhaus'),
    brutalist: tr('Neo-brutalism'),
    contrast: tr('High contrast'),
  })[id];

export const themeLabel = (theme: 'system' | 'light' | 'dark') =>
  ({ system: tr('Match system'), light: tr('Light'), dark: tr('Dark') })[theme];
