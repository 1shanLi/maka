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

import { Image, platform } from 'nsh';
import { UiIcon, useResolvedTheme } from '@maka-agent/ui';
import type { AgentModelChoice } from '../../../packages/plugin-sdk/src/generated/runtime';
import { useHostArtwork } from './hostArtwork';

export function BrandIcon(props: { id: string; agent?: boolean; muted?: boolean; size?: number }) {
  const theme = () => useResolvedTheme();
  const size = () => props.size ?? 18;
  const color = () =>
    props.muted
      ? theme().surfaces.panel.foregrounds.secondary
      : theme().surfaces.panel.foregrounds.text;
  const resolved = () =>
    useHostArtwork().brandMark?.(props.id, { agent: props.agent, foreground: color() });
  if (platform.idiom === 'terminal')
    return <UiIcon name={props.agent ? 'bot' : 'link'} color={color()} size={16} />;
  return (
    <If
      when={resolved()}
      else={<UiIcon name={props.agent ? 'bot' : 'link'} color={color()} size={size()} />}
    >
      {(mark) => (
        <Image
          accessibilityElementsHidden
          src={mark().src}
          style={{
            width: size(),
            height: size(),
            objectFit: 'contain',
            flexShrink: 0,
            pointerEvents: 'none',
            tintColor: mark().tint,
          }}
        />
      )}
    </If>
  );
}

export function ModelSourceIcon(props: { choice: AgentModelChoice; size?: number }) {
  const id = () => {
    const backend = props.choice.selection;
    return backend.kind === 'executor'
      ? (backend.selection.settings.runtime ?? '')
      : (props.choice.providerId ?? '');
  };
  return (
    <BrandIcon
      agent={props.choice.selection.kind === 'executor'}
      id={id()}
      size={props.size ?? 16}
    />
  );
}
