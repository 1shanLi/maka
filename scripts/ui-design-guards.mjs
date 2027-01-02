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

import { existsSync, readdirSync, readFileSync } from 'node:fs';
import { dirname, join, relative, resolve } from 'node:path';
import { fileURLToPath, pathToFileURL } from 'node:url';
import { SyntaxKind } from 'typescript/ast';
import * as is from 'typescript/ast/is';
import { API, ScriptKind } from 'typescript/sync';

const root = fileURLToPath(new URL('../', import.meta.url));

const SCAN_DIRS = [
  'packages/maka-ui/src',
  'products/maka/workbench/app',
  'products/maka/web-nsh',
  'products/maka/mobile-core/app',
  'plugins',
];

const SKIP_DIRS = new Set(['node_modules', 'dist', 'target', 'tests', '__tests__']);
const TEST_FILE_RE = /\.(?:test|spec)\.tsx?$/u;

export const GUARDED_NSH_BASE_CONTROLS = new Set([
  'Dialog',
  'Switch',
  'Select',
  'Tabs',
  'Tooltip',
  'Popover',
  'Menu',
]);

/** Canonical Layer 3 wrappers in @maka-agent/ui allowed to bind their corresponding nsh/base primitive. */
const MAKA_UI_BASE_WRAPPERS = new Map([
  ['packages/maka-ui/src/components/ModalDialog.tsx', new Set(['Dialog'])],
  ['packages/maka-ui/src/components/Overlays.tsx', new Set(['Menu', 'Popover'])],
  ['packages/maka-ui/src/components/Selection.tsx', new Set(['Select', 'Switch', 'Tabs'])],
  ['packages/maka-ui/src/components/Tooltip.tsx', new Set(['Tooltip'])],
]);

/** Authoritative token files allowed to define raw cubic-bezier(...) curves. */
const MOTION_TOKEN_FILES = new Set(['packages/maka-ui/src/tokens/theme.ts']);

function walk(dir, out = []) {
  if (!existsSync(dir)) return out;
  for (const entry of readdirSync(dir, { withFileTypes: true })) {
    if (SKIP_DIRS.has(entry.name)) continue;
    const full = join(dir, entry.name);
    if (entry.isDirectory()) {
      walk(full, out);
    } else if (
      /\.tsx?$/u.test(entry.name) &&
      !entry.name.endsWith('.d.ts') &&
      !TEST_FILE_RE.test(entry.name)
    ) {
      out.push(full);
    }
  }
  return out;
}

const isStringLiteralLike = (node) =>
  is.isStringLiteral(node) || is.isNoSubstitutionTemplateLiteral(node);

function unwrapExpr(expr) {
  let current = expr;
  while (
    is.isParenthesizedExpression(current) ||
    is.isAsExpression(current) ||
    is.isSatisfiesExpression(current)
  ) {
    current = current.expression;
  }
  return current;
}

function isLowAlphaLiteral(expr) {
  const current = unwrapExpr(expr);
  if (is.isNumericLiteral(current)) {
    const n = Number(current.text);
    return Number.isFinite(n) && n > 0 && n < 0.1;
  }
  if (is.isConditionalExpression(current)) {
    return isLowAlphaLiteral(current.whenTrue) || isLowAlphaLiteral(current.whenFalse);
  }
  return false;
}

function isSmallFontLiteral(expr) {
  const current = unwrapExpr(expr);
  if (!is.isNumericLiteral(current)) return false;
  const n = Number(current.text);
  return Number.isFinite(n) && n > 0 && n < 12;
}

function analyzeSourceFile(sf, relPath) {
  const fileDir = dirname(resolve('/', relPath));
  let hasWbImport = false;
  let hasSharedToFeatureImport = false;
  const bareControls = new Set();
  const baseNamespaces = new Set();
  let smallFontCount = 0;
  let flatAlphaCount = 0;
  let cubicBezierCount = 0;

  const checkBoundarySpecifier = (spec) => {
    if (!spec || !spec.startsWith('.')) return;
    const resolved = relative('/', resolve(fileDir, spec)).replace(/\\/gu, '/');
    if (resolved.startsWith('products/maka/workbench/app/')) {
      hasWbImport = true;
    }
    if (
      relPath.startsWith('plugins/shared/') &&
      resolved.startsWith('plugins/') &&
      !resolved.startsWith('plugins/shared/')
    ) {
      hasSharedToFeatureImport = true;
    }
  };

  for (const stmt of sf.statements) {
    if (is.isImportDeclaration(stmt) && is.isStringLiteral(stmt.moduleSpecifier)) {
      const clause = stmt.importClause;
      if (clause?.isTypeOnly) continue;
      const spec = stmt.moduleSpecifier.text;
      let hasRuntimeBinding = !clause;
      if (clause?.name) hasRuntimeBinding = true;
      if (clause?.namedBindings) {
        if (is.isNamespaceImport(clause.namedBindings)) {
          hasRuntimeBinding = true;
          if (spec === 'nsh/base') {
            baseNamespaces.add(clause.namedBindings.name.text);
          }
        } else if (is.isNamedImports(clause.namedBindings)) {
          for (const el of clause.namedBindings.elements) {
            if (el.isTypeOnly) continue;
            hasRuntimeBinding = true;
            if (spec === 'nsh/base') {
              const imported = (el.propertyName ?? el.name).text;
              if (GUARDED_NSH_BASE_CONTROLS.has(imported)) {
                bareControls.add(imported);
              }
            }
          }
        }
      }
      if (hasRuntimeBinding) checkBoundarySpecifier(spec);
    } else if (
      is.isExportDeclaration(stmt) &&
      stmt.moduleSpecifier &&
      is.isStringLiteral(stmt.moduleSpecifier)
    ) {
      if (stmt.isTypeOnly) continue;
      const spec = stmt.moduleSpecifier.text;
      let hasRuntimeExport = !stmt.exportClause || is.isNamespaceExport(stmt.exportClause);
      if (stmt.exportClause && is.isNamedExports(stmt.exportClause)) {
        for (const el of stmt.exportClause.elements) {
          if (el.isTypeOnly) continue;
          hasRuntimeExport = true;
          if (spec === 'nsh/base') {
            const exported = (el.propertyName ?? el.name).text;
            if (GUARDED_NSH_BASE_CONTROLS.has(exported)) {
              bareControls.add(exported);
            }
          }
        }
      }
      if (hasRuntimeExport) checkBoundarySpecifier(spec);
    }
  }

  const visit = (node) => {
    if (
      is.isCallExpression(node) &&
      node.expression.kind === SyntaxKind.ImportKeyword &&
      node.arguments.length >= 1 &&
      isStringLiteralLike(node.arguments[0])
    ) {
      checkBoundarySpecifier(node.arguments[0].text);
    }

    if (baseNamespaces.size > 0) {
      if (
        is.isPropertyAccessExpression(node) &&
        is.isIdentifier(node.expression) &&
        baseNamespaces.has(node.expression.text) &&
        GUARDED_NSH_BASE_CONTROLS.has(node.name.text)
      ) {
        bareControls.add(node.name.text);
      } else if (
        is.isElementAccessExpression(node) &&
        is.isIdentifier(node.expression) &&
        baseNamespaces.has(node.expression.text) &&
        node.argumentExpression &&
        isStringLiteralLike(node.argumentExpression) &&
        GUARDED_NSH_BASE_CONTROLS.has(node.argumentExpression.text)
      ) {
        bareControls.add(node.argumentExpression.text);
      } else if (
        is.isVariableDeclaration(node) &&
        is.isObjectBindingPattern(node.name) &&
        node.initializer &&
        is.isIdentifier(node.initializer) &&
        baseNamespaces.has(node.initializer.text)
      ) {
        for (const el of node.name.elements) {
          const prop = el.propertyName
            ? is.isIdentifier(el.propertyName) || is.isStringLiteral(el.propertyName)
              ? el.propertyName.text
              : null
            : is.isIdentifier(el.name)
              ? el.name.text
              : null;
          if (prop && GUARDED_NSH_BASE_CONTROLS.has(prop)) {
            bareControls.add(prop);
          }
        }
      }
    }

    if (is.isPropertyAssignment(node)) {
      const propName =
        is.isIdentifier(node.name) || is.isStringLiteral(node.name) ? node.name.text : null;
      if (propName === 'fontSize' && isSmallFontLiteral(node.initializer)) {
        smallFontCount += 1;
      }
    } else if (
      is.isJsxAttribute(node) &&
      is.isIdentifier(node.name) &&
      node.name.text === 'fontSize' &&
      node.initializer &&
      is.isJsxExpression(node.initializer) &&
      node.initializer.expression &&
      isSmallFontLiteral(node.initializer.expression)
    ) {
      smallFontCount += 1;
    }

    if (is.isCallExpression(node) && node.arguments.length >= 2) {
      const callee = node.expression;
      const isWithAlpha =
        (is.isIdentifier(callee) && callee.text === 'withAlpha') ||
        (is.isPropertyAccessExpression(callee) && callee.name.text === 'withAlpha');
      if (isWithAlpha) {
        const arg0 = unwrapExpr(node.arguments[0]);
        if (is.isPropertyAccessExpression(arg0) && arg0.name.text === 'text') {
          if (isLowAlphaLiteral(node.arguments[1])) {
            flatAlphaCount += 1;
          }
        }
      }
    }

    if (
      isStringLiteralLike(node) ||
      is.isTemplateHead(node) ||
      is.isTemplateMiddle(node) ||
      is.isTemplateTail(node)
    ) {
      const matches = node.text.match(/cubic-bezier\s*\(/giu);
      if (matches) cubicBezierCount += matches.length;
    }

    node.forEachChild(visit);
  };

  visit(sf);

  return {
    hasWbImport,
    hasSharedToFeatureImport,
    bareControls: [...bareControls].sort(),
    smallFontCount,
    flatAlphaCount,
    cubicBezierCount,
  };
}

function analyzeSingleSource(source, relPath = 'input.tsx', loader = 'tsx') {
  const api = new API();
  try {
    const fileName =
      relPath.endsWith('.ts') || relPath.endsWith('.tsx') ? relPath : `${relPath}.${loader}`;
    const retained = api.createSourceFile(fileName, source, {
      scriptKind: loader === 'ts' ? ScriptKind.TS : ScriptKind.TSX,
    });
    try {
      return analyzeSourceFile(retained.sourceFile ?? retained, relPath);
    } finally {
      retained.dispose?.();
    }
  } finally {
    api.close();
  }
}

/** Returns true if source at relPath imports or dynamically imports products/maka/workbench/app/*. */
export function hasWorkbenchAppImport(source, relPath, loader = 'tsx') {
  return analyzeSingleSource(source, relPath, loader).hasWbImport;
}

/**
 * Returns true if source under plugins/shared/** imports or dynamically imports any specific
 * feature plugin (plugins/<domain>/<plugin>/**), preventing plugin -> shared -> plugin cycles.
 */
export function hasSharedToFeaturePluginImport(source, relPath, loader = 'tsx') {
  return analyzeSingleSource(source, relPath, loader).hasSharedToFeatureImport;
}

/** Returns sorted guarded bare control symbols imported or accessed from nsh/base (value imports only). */
export function findBareNshBaseControls(source, loader = 'tsx') {
  return analyzeSingleSource(source, `input.${loader}`, loader).bareControls;
}

/** Counts hardcoded fontSize numeric literals strictly below 12 in AST PropertyAssignments. */
export function countSmallFontSizes(source, loader = 'tsx') {
  return analyzeSingleSource(source, `input.${loader}`, loader).smallFontCount;
}

/** Counts business-layer withAlpha(<expr>.text, <0.0x literal or ternary>) calls in AST. */
export function countFlatTextAlphaCalls(source, loader = 'tsx') {
  return analyzeSingleSource(source, `input.${loader}`, loader).flatAlphaCount;
}

/** Counts raw cubic-bezier(...) occurrences inside string and template literals in AST. */
export function countRawCubicBezier(source, loader = 'tsx') {
  return analyzeSingleSource(source, `input.${loader}`, loader).cubicBezierCount;
}

export function runDesignGuards(repoRoot = root) {
  const violations = {
    workbenchAppImports: [],
    sharedToFeaturePluginImports: [],
    nshBaseControls: [],
    smallFontSizes: [],
    flatTextAlpha: [],
    rawCubicBezier: [],
  };

  const api = new API();
  try {
    for (const dir of SCAN_DIRS) {
      for (const file of walk(join(repoRoot, dir))) {
        const rel = relative(repoRoot, file).replace(/\\/gu, '/');
        const source = readFileSync(file, 'utf8');
        const retained = api.createSourceFile(rel, source, {
          scriptKind: file.endsWith('.tsx') ? ScriptKind.TSX : ScriptKind.TS,
        });
        let analysis;
        try {
          analysis = analyzeSourceFile(retained.sourceFile ?? retained, rel);
        } finally {
          retained.dispose?.();
        }

        if (
          (rel.startsWith('plugins/') || rel.startsWith('products/maka/mobile-core/app/')) &&
          analysis.hasWbImport
        ) {
          violations.workbenchAppImports.push(rel);
        }

        if (rel.startsWith('plugins/shared/') && analysis.hasSharedToFeatureImport) {
          violations.sharedToFeaturePluginImports.push(rel);
        }

        const bareControls = analysis.bareControls.filter(
          (sym) => !MAKA_UI_BASE_WRAPPERS.get(rel)?.has(sym),
        );
        if (bareControls.length > 0) {
          violations.nshBaseControls.push(`${rel}: ${bareControls.join(', ')}`);
        }

        if (analysis.smallFontCount > 0) {
          violations.smallFontSizes.push(`${rel} (${analysis.smallFontCount})`);
        }

        if (!rel.startsWith('packages/maka-ui/src/') && analysis.flatAlphaCount > 0) {
          violations.flatTextAlpha.push(`${rel} (${analysis.flatAlphaCount})`);
        }

        if (!MOTION_TOKEN_FILES.has(rel) && analysis.cubicBezierCount > 0) {
          violations.rawCubicBezier.push(`${rel} (${analysis.cubicBezierCount})`);
        }
      }
    }
  } finally {
    api.close();
  }

  return { violations };
}

if (process.argv[1] && import.meta.url === pathToFileURL(resolve(process.argv[1])).href) {
  const { violations } = runDesignGuards();
  const sections = [
    [
      'plugins/** and mobile-core/app/** imports from products/maka/workbench/app/* are forbidden (use @maka-agent/ui, @maka-agent/plugin-sdk, or plugins/shared/*):',
      violations.workbenchAppImports,
    ],
    [
      'plugins/shared/** imports from specific feature plugins (plugins/<domain>/<plugin>/*) are forbidden (keep plugins/shared strictly acyclic):',
      violations.sharedToFeaturePluginImports,
    ],
    [
      'Direct nsh/base control imports (Dialog/Switch/Select/Tabs/Tooltip/Popover/Menu) are forbidden (import from @maka-agent/ui):',
      violations.nshBaseControls,
    ],
    [
      'Hardcoded fontSize < 12 literals are forbidden (use theme.typography.fontSizes / FONT_SIZES):',
      violations.smallFontSizes,
    ],
    [
      'Business-layer withAlpha(*.text, 0.0x) flat grey washes are forbidden (use Surface well/tile or theme.states):',
      violations.flatTextAlpha,
    ],
    [
      'Raw cubic-bezier(...) curves outside motion token files are forbidden (use MOTION_TOKENS / MOTION_TW):',
      violations.rawCubicBezier,
    ],
  ];

  let failed = false;
  for (const [header, entries] of sections) {
    if (entries.length > 0) {
      failed = true;
      console.error([header, ...entries.map((item) => `  - ${item}`)].join('\n'));
    }
  }
  if (failed) process.exit(1);
}
