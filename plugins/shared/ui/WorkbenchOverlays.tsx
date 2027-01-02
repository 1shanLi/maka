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

import { signal, split } from 'nsh';
import { ContextMenu as BaseContextMenu } from 'nsh/base';
import { dropdownMotionConfig, useResolvedTheme } from '@maka-agent/ui';
import {
  holdSidebarHover,
  sidebarHoverHoldContext,
  sidebarHoverSupported,
} from './sidebarHoverHold';
import { WorkbenchInput as BaseInput } from './WorkbenchInput';

export { Menu, Popover } from '@maka-agent/ui';

/** `ContextMenu` that automatically holds a floating hover-peek sidebar open while open. */
export function ContextMenu(props: Parameters<typeof BaseContextMenu>[0]) {
  const motion = () => dropdownMotionConfig(useResolvedTheme(), 'bottom', 'start');
  if (!sidebarHoverSupported || !sidebarHoverHoldContext()()) {
    return <BaseContextMenu {...motion()} {...props} />;
  }
  const [own, rest] = split(props, ['onOpenChange']);
  const open = signal(false);
  holdSidebarHover(() => rest.open ?? open());
  return (
    <BaseContextMenu
      {...motion()}
      {...rest}
      onOpenChange={(event) => {
        open.set(event.open);
        own.onOpenChange?.(event);
      }}
    />
  );
}

/** `Input` that automatically holds a floating hover-peek sidebar open while focused. */
export function Input(props: Parameters<typeof BaseInput>[0]) {
  if (!sidebarHoverSupported || !sidebarHoverHoldContext()()) return <BaseInput {...props} />;
  const [own, rest] = split(props, ['onFocus', 'onBlur']);
  const focused = signal(Boolean(rest.autoFocus));
  holdSidebarHover(focused);
  return (
    <BaseInput
      {...rest}
      onFocus={() => {
        focused.set(true);
        own.onFocus?.();
      }}
      onBlur={() => {
        focused.set(false);
        own.onBlur?.();
      }}
    />
  );
}
