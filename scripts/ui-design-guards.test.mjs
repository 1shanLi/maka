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

import assert from 'node:assert/strict';
import { mkdirSync, mkdtempSync, rmSync, writeFileSync } from 'node:fs';
import { tmpdir } from 'node:os';
import { join } from 'node:path';
import test from 'node:test';
import {
  countFlatTextAlphaCalls,
  countRawCubicBezier,
  countSmallFontSizes,
  findBareNshBaseControls,
  hasSharedToFeaturePluginImport,
  hasWorkbenchAppImport,
  runDesignGuards,
} from './ui-design-guards.mjs';

test('hasWorkbenchAppImport catches static, re-export, and dynamic imports while ignoring type-only and strings', () => {
  const rel = 'plugins/application/demo/ui/Panel.tsx';
  assert.equal(
    hasWorkbenchAppImport(
      "import { foo } from '../../../../products/maka/workbench/app/host'; export const x = foo;",
      rel,
    ),
    true,
  );
  assert.equal(
    hasWorkbenchAppImport(
      "export { foo } from '../../../../products/maka/workbench/app/host';",
      rel,
    ),
    true,
  );
  assert.equal(
    hasWorkbenchAppImport(
      "export async function load() { return import('../../../../products/maka/workbench/app/host'); }",
      rel,
    ),
    true,
  );
  assert.equal(
    hasWorkbenchAppImport(
      "import type { Host } from '../../../../products/maka/workbench/app/host'; export type H = Host;",
      rel,
    ),
    false,
  );
  assert.equal(
    hasWorkbenchAppImport(
      [
        "// import { foo } from '../../../../products/maka/workbench/app/host'",
        'export const s = "import(\'../../../../products/maka/workbench/app/host\')";',
      ].join('\n'),
      rel,
    ),
    false,
  );
});

test('hasSharedToFeaturePluginImport catches plugins/shared/** importing any feature plugin while allowing sibling shared imports and type-only imports', () => {
  const rel = 'plugins/shared/ui/Card.tsx';
  assert.equal(
    hasSharedToFeaturePluginImport(
      "import { foo } from '../../agent/conversations/ui/Conversation'; export const x = foo;",
      rel,
    ),
    true,
  );
  assert.equal(
    hasSharedToFeaturePluginImport(
      "export { foo } from '../../settings/settings/ui/ThemeEditor';",
      rel,
    ),
    true,
  );
  assert.equal(
    hasSharedToFeaturePluginImport(
      "export async function load() { return import('../../workspace/workspace-files/ui/ChangesStudio'); }",
      rel,
    ),
    true,
  );
  assert.equal(
    hasSharedToFeaturePluginImport(
      "import { helper } from '../pathUtils'; export const x = helper;",
      rel,
    ),
    false,
  );
  assert.equal(
    hasSharedToFeaturePluginImport(
      "import type { Conv } from '../../agent/conversations/ui/Conversation'; export type C = Conv;",
      rel,
    ),
    false,
  );
});

test('findBareNshBaseControls detects all 7 guarded controls and ignores type-only imports or unrelated symbols', () => {
  assert.deepEqual(
    findBareNshBaseControls(
      "import { Dialog as BaseDialog, Popover, Input, type TooltipProps } from 'nsh/base'; export const x = [BaseDialog, Popover, Input];",
    ),
    ['Dialog', 'Popover'],
  );
  assert.deepEqual(
    findBareNshBaseControls(
      "import type { Dialog, Switch, Select, Tabs, Tooltip, Popover, Menu } from 'nsh/base'; export type X = Dialog;",
    ),
    [],
  );
  assert.deepEqual(
    findBareNshBaseControls("import { Input, TextView } from 'nsh/base'; export const x = Input;"),
    [],
  );
  assert.deepEqual(
    findBareNshBaseControls('export const doc = "import { Dialog } from \'nsh/base\';";'),
    [],
  );
  assert.deepEqual(
    findBareNshBaseControls(
      "import * as Base from 'nsh/base'; const { Menu } = Base; export const x = [Base.Dialog, Base['Popover'], Menu, Base.Input];",
    ),
    ['Dialog', 'Menu', 'Popover'],
  );
  assert.deepEqual(
    findBareNshBaseControls(
      "export { Dialog as ModalDialog, type Popover } from 'nsh/base'; export type { Menu } from 'nsh/base';",
    ),
    ['Dialog'],
  );
});

test('countSmallFontSizes flags numeric fontSize < 12 and ignores >= 12, comments, and strings', () => {
  assert.equal(
    countSmallFontSizes('export const s = { fontSize: 10, nested: { fontSize: 11.5 } };'),
    2,
  );
  assert.equal(
    countSmallFontSizes('export const s = { fontSize: 12, other: { fontSize: 14 } };'),
    0,
  );
  assert.equal(
    countSmallFontSizes(['// fontSize: 9', 'export const note = "fontSize: 10";'].join('\n')),
    0,
  );
  assert.equal(countSmallFontSizes('export const s = { fontSize: 2 * FONT_SIZES.small };'), 0);
  assert.equal(
    countSmallFontSizes(
      'export const C = () => <><Text fontSize={9} /><Text fontSize={12} /><Text fontSize={2 * base} /></>;',
    ),
    1,
  );
});

test('countFlatTextAlphaCalls catches withAlpha(*.text, 0.0x) including ternaries while ignoring accent/higher alphas/comments', () => {
  assert.equal(
    countFlatTextAlphaCalls(
      'export const a = withAlpha(c.text, 0.06); export const b = withAlpha(t.colors.text, t.dark ? 0.075 : 0.05);',
    ),
    2,
  );
  assert.equal(
    countFlatTextAlphaCalls(
      'export const a = withAlpha(c.accent, 0.08); export const b = withAlpha(c.text, 0.14); // withAlpha(c.text, 0.05)',
    ),
    0,
  );
  assert.equal(countFlatTextAlphaCalls('export const s = "withAlpha(c.text, 0.05)";'), 0);
  assert.equal(countFlatTextAlphaCalls('export const a = withAlpha(c.text, 1 - 0.05);'), 0);
});

test('countRawCubicBezier catches curves in strings and ignores comments', () => {
  assert.equal(
    countRawCubicBezier(
      "export const a = 'transition-opacity ease-[cubic-bezier(0.22,1,0.36,1)]'; export const b = `cubic-bezier(0, 0, 0.2, 1)`;",
    ),
    2,
  );
  assert.equal(
    countRawCubicBezier(
      ['// cubic-bezier(0.22, 1, 0.36, 1)', 'export const ok = MOTION_TW.ease;'].join('\n'),
    ),
    0,
  );
});

test('runDesignGuards enforces zero-tolerance hard blocks across all 6 rules and 5 scanned roots', () => {
  const dir = mkdtempSync(join(tmpdir(), 'maka-ui-design-guards-'));
  try {
    mkdirSync(join(dir, 'packages/maka-ui/src/tokens'), { recursive: true });
    mkdirSync(join(dir, 'packages/maka-ui/src/components'), { recursive: true });
    mkdirSync(join(dir, 'plugins/shared/ui'), { recursive: true });
    mkdirSync(join(dir, 'plugins/demo/ui'), { recursive: true });
    mkdirSync(join(dir, 'products/maka/workbench/app'), { recursive: true });
    mkdirSync(join(dir, 'products/maka/web-nsh'), { recursive: true });
    mkdirSync(join(dir, 'products/maka/mobile-core/app'), { recursive: true });

    // Allowed canonical wrapper and motion token file
    writeFileSync(
      join(dir, 'packages/maka-ui/src/tokens/theme.ts'),
      "export const ease = 'cubic-bezier(0.22, 1, 0.36, 1)';\n",
    );
    writeFileSync(
      join(dir, 'packages/maka-ui/src/components/Tooltip.tsx'),
      "import { Tooltip } from 'nsh/base'; export const T = Tooltip;\n",
    );

    // Violations across each hard-blocked rule and root
    writeFileSync(
      join(dir, 'packages/maka-ui/src/components/BadComponent.tsx'),
      [
        "import { Popover } from 'nsh/base';",
        "export const bad = { Popover, fontSize: 10, ease: 'cubic-bezier(0.2, 0, 0, 1)' };",
      ].join('\n'),
    );
    writeFileSync(
      join(dir, 'plugins/shared/ui/BadShared.tsx'),
      "import { x } from '../../demo/ui/BadPlugin'; export const bad = x;\n",
    );
    writeFileSync(
      join(dir, 'plugins/demo/ui/BadPlugin.tsx'),
      [
        "import { Select } from 'nsh/base';",
        "import { host } from '../../../products/maka/workbench/app/host';",
        'export const bad = { Select, host, bg: withAlpha(theme.colors.text, 0.06) };',
      ].join('\n'),
    );
    writeFileSync(
      join(dir, 'products/maka/workbench/app/BadWorkbench.tsx'),
      "import { Popover } from 'nsh/base';\nexport const x = [Popover, { fontSize: 10 }, withAlpha(theme.colors.text, 0.05), 'cubic-bezier(0.22, 1, 0.36, 1)'];\n",
    );
    writeFileSync(
      join(dir, 'products/maka/web-nsh/BadWeb.tsx'),
      "import { Dialog } from 'nsh/base'; export const D = Dialog;\n",
    );
    writeFileSync(
      join(dir, 'products/maka/mobile-core/app/BadMobile.tsx'),
      [
        "import { Dialog } from 'nsh/base';",
        "import { x } from '../../workbench/app/foo';",
        "export const bad = { Dialog, x, fontSize: 11, ease: 'cubic-bezier(0.22, 1, 0.36, 1)' };",
      ].join('\n'),
    );
    // Test directories and *.test.* files must be skipped by walk().
    mkdirSync(join(dir, 'plugins/demo/tests'), { recursive: true });
    writeFileSync(
      join(dir, 'plugins/demo/tests/fixture.tsx'),
      "import { Dialog } from 'nsh/base'; export const s = { fontSize: 9 };\n",
    );
    writeFileSync(
      join(dir, 'plugins/demo/ui/Demo.test.tsx'),
      "import { Menu } from 'nsh/base'; export const s = { fontSize: 8 };\n",
    );

    const { violations } = runDesignGuards(dir);
    assert.deepEqual(violations.workbenchAppImports.sort(), [
      'plugins/demo/ui/BadPlugin.tsx',
      'products/maka/mobile-core/app/BadMobile.tsx',
    ]);
    assert.deepEqual(violations.sharedToFeaturePluginImports, ['plugins/shared/ui/BadShared.tsx']);
    assert.deepEqual(violations.nshBaseControls.sort(), [
      'packages/maka-ui/src/components/BadComponent.tsx: Popover',
      'plugins/demo/ui/BadPlugin.tsx: Select',
      'products/maka/mobile-core/app/BadMobile.tsx: Dialog',
      'products/maka/web-nsh/BadWeb.tsx: Dialog',
      'products/maka/workbench/app/BadWorkbench.tsx: Popover',
    ]);
    assert.deepEqual(violations.smallFontSizes.sort(), [
      'packages/maka-ui/src/components/BadComponent.tsx (1)',
      'products/maka/mobile-core/app/BadMobile.tsx (1)',
      'products/maka/workbench/app/BadWorkbench.tsx (1)',
    ]);
    assert.deepEqual(violations.flatTextAlpha.sort(), [
      'plugins/demo/ui/BadPlugin.tsx (1)',
      'products/maka/workbench/app/BadWorkbench.tsx (1)',
    ]);
    assert.deepEqual(violations.rawCubicBezier.sort(), [
      'packages/maka-ui/src/components/BadComponent.tsx (1)',
      'products/maka/mobile-core/app/BadMobile.tsx (1)',
      'products/maka/workbench/app/BadWorkbench.tsx (1)',
    ]);
  } finally {
    rmSync(dir, { recursive: true, force: true });
  }
});

test('repository passes all 6 UI design guards with zero violations and no legacy ratchets', () => {
  const { violations } = runDesignGuards();
  assert.deepEqual(violations, {
    workbenchAppImports: [],
    sharedToFeaturePluginImports: [],
    nshBaseControls: [],
    smallFontSizes: [],
    flatTextAlpha: [],
    rawCubicBezier: [],
  });
});
