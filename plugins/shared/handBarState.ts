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

export type NookKind = 'desktop' | 'browser' | 'pty';

export type NookAttention = 'none' | 'waiting' | 'secret' | 'soft_timeout' | 'error';

export type HandoverPhase =
  | 'observing'
  | 'awaiting_secret'
  | 'awaiting_confirm'
  | 'soft_timeout'
  | 'human_control'
  | 'finished'
  | 'error';

export type HandBarTone = 'accent' | 'warning' | 'success' | 'danger' | 'muted';

export type HandBarActionId =
  | 'take_over'
  | 'type_privately'
  | 'hand_back'
  | 'continue_run'
  | 'retry';

export type HandBarIconName = 'approval' | 'lock' | 'play' | 'refresh';

export type HandBarActionLabelKey =
  | 'nook.action.take_over'
  | 'nook.action.take_control'
  | 'nook.action.type_privately'
  | 'nook.action.hand_back'
  | 'nook.action.continue_agent'
  | 'nook.action.retry';

export type HandBarStatusKey =
  | 'nook.status.desktop_running'
  | 'nook.status.browser_running'
  | 'nook.status.pty_running'
  | 'nook.status.computer_waiting'
  | 'nook.status.pty_waiting'
  | 'nook.status.pty_secret_waiting'
  | 'nook.status.pty_soft_timeout'
  | 'nook.status.browser_human_control'
  | 'nook.status.desktop_human_control'
  | 'nook.status.pty_human_control'
  | 'nook.status.pty_human_secret'
  | 'nook.status.computer_finished'
  | 'nook.status.pty_finished'
  | 'nook.status.computer_error'
  | 'nook.status.pty_error';

export type HandBarPrimaryAction = {
  id: HandBarActionId;
  labelKey: HandBarActionLabelKey;
  icon: HandBarIconName;
  emphasis: 'primary' | 'default';
};

export type HandBarViewModel = {
  kind: NookKind;
  phase: HandoverPhase;
  attention: NookAttention;
  tone: HandBarTone;
  breathing: boolean;
  privacyLocked: boolean;
  statusKey: HandBarStatusKey;
  detailText: string | null;
  softTimeoutSeconds: number | null;
  primaryAction: HandBarPrimaryAction | null;
  secondaryCancel: boolean;
  primaryMinWidth: number;
};

/** Fixed primary action width prevents layout shift when swapping handover labels. */
export const HANDBAR_PRIMARY_MIN_WIDTH = 128;

export type PtyAwaitingInputSignal =
  | { kind: 'secret_prompt' }
  | { kind: 'suspected_prompt'; prompt?: string | null }
  | { kind: 'explicit_handover'; reason: string };

export function derivePtyHandoverPhase(input: {
  running: boolean;
  awaitingInput?: PtyAwaitingInputSignal | null;
  humanControl: boolean;
  softTimedOut?: boolean;
  error?: string | null;
}): HandoverPhase {
  if (input.error && input.running) return 'error';
  if (!input.running) return 'finished';
  if (input.humanControl) return 'human_control';
  if (input.softTimedOut) return 'soft_timeout';
  if (input.awaitingInput?.kind === 'secret_prompt') return 'awaiting_secret';
  if (
    input.awaitingInput?.kind === 'suspected_prompt' ||
    input.awaitingInput?.kind === 'explicit_handover'
  ) {
    return 'awaiting_confirm';
  }
  return 'observing';
}

export function deriveComputerHandoverPhase(input: {
  live: boolean;
  finished: boolean;
  humanControl: boolean;
  needsAttention: boolean;
  hasError: boolean;
}): HandoverPhase {
  if (input.hasError) return 'error';
  if (input.finished) return 'finished';
  if (input.humanControl) return 'human_control';
  if (input.needsAttention) return 'awaiting_confirm';
  return input.live ? 'observing' : 'finished';
}

export function deriveAttentionFromPhase(phase: HandoverPhase): NookAttention {
  switch (phase) {
    case 'error':
      return 'error';
    case 'awaiting_secret':
      return 'secret';
    case 'soft_timeout':
      return 'soft_timeout';
    case 'awaiting_confirm':
      return 'waiting';
    default:
      return 'none';
  }
}

export function attentionPriority(attention: NookAttention): number {
  switch (attention) {
    case 'error':
      return 5;
    case 'secret':
      return 4;
    case 'soft_timeout':
      return 3;
    case 'waiting':
      return 2;
    case 'none':
      return 0;
  }
}

/**
 * Resolves the unified HandBar presentation model across Desktop, Browser, and PTY slots.
 * Enforces single primary CTA, width lock, and zero secret echo in secret-prompt states.
 */
export function resolveHandBarViewModel(input: {
  kind: NookKind;
  phase: HandoverPhase;
  secretPromptActive?: boolean;
  promptReason?: string | null;
  softTimeoutRemainingSec?: number | null;
  canTakeOver?: boolean;
  canHandBack?: boolean;
  canCancel?: boolean;
  canRetry?: boolean;
  errorText?: string | null;
}): HandBarViewModel {
  const { kind, phase } = input;
  const attention = deriveAttentionFromPhase(phase);
  const isPty = kind === 'pty';
  const privacyLocked =
    isPty &&
    (phase === 'awaiting_secret' ||
      (phase === 'human_control' && Boolean(input.secretPromptActive)));

  const safeSoftTimeoutSec =
    typeof input.softTimeoutRemainingSec === 'number' &&
    Number.isFinite(input.softTimeoutRemainingSec)
      ? Math.max(0, Math.ceil(input.softTimeoutRemainingSec))
      : null;

  if (phase === 'error') {
    return {
      kind,
      phase,
      attention,
      tone: 'danger',
      breathing: true,
      privacyLocked: false,
      statusKey: isPty ? 'nook.status.pty_error' : 'nook.status.computer_error',
      detailText: input.errorText?.trim() || null,
      softTimeoutSeconds: null,
      primaryAction: input.canRetry
        ? {
            id: 'retry',
            labelKey: 'nook.action.retry',
            icon: 'refresh',
            emphasis: 'default',
          }
        : null,
      secondaryCancel: false,
      primaryMinWidth: HANDBAR_PRIMARY_MIN_WIDTH,
    };
  }

  if (phase === 'awaiting_secret') {
    // Never surface prompt text or typed content during secret password prompts.
    return {
      kind,
      phase,
      attention,
      tone: 'warning',
      breathing: true,
      privacyLocked: true,
      statusKey: 'nook.status.pty_secret_waiting',
      detailText: null,
      softTimeoutSeconds: safeSoftTimeoutSec,
      primaryAction:
        input.canTakeOver !== false
          ? {
              id: 'type_privately',
              labelKey: 'nook.action.type_privately',
              icon: 'lock',
              emphasis: 'default',
            }
          : null,
      secondaryCancel: Boolean(input.canCancel),
      primaryMinWidth: HANDBAR_PRIMARY_MIN_WIDTH,
    };
  }

  if (phase === 'soft_timeout') {
    return {
      kind,
      phase,
      attention,
      tone: 'warning',
      breathing: true,
      privacyLocked: Boolean(input.secretPromptActive),
      statusKey: 'nook.status.pty_soft_timeout',
      detailText: null,
      softTimeoutSeconds: safeSoftTimeoutSec,
      primaryAction:
        input.canHandBack !== false
          ? {
              id: 'continue_run',
              labelKey: 'nook.action.continue_agent',
              icon: 'play',
              emphasis: 'primary',
            }
          : null,
      secondaryCancel: Boolean(input.canCancel),
      primaryMinWidth: HANDBAR_PRIMARY_MIN_WIDTH,
    };
  }

  if (phase === 'awaiting_confirm') {
    const safeDetail = privacyLocked ? null : input.promptReason?.trim() || null;
    return {
      kind,
      phase,
      attention,
      tone: 'warning',
      breathing: true,
      privacyLocked,
      statusKey: isPty ? 'nook.status.pty_waiting' : 'nook.status.computer_waiting',
      detailText: safeDetail,
      softTimeoutSeconds: isPty ? safeSoftTimeoutSec : null,
      primaryAction:
        input.canTakeOver !== false
          ? {
              id: 'take_over',
              labelKey: isPty ? 'nook.action.take_control' : 'nook.action.take_over',
              icon: 'approval',
              emphasis: 'default',
            }
          : null,
      secondaryCancel: Boolean(input.canCancel),
      primaryMinWidth: HANDBAR_PRIMARY_MIN_WIDTH,
    };
  }

  if (phase === 'human_control') {
    return {
      kind,
      phase,
      attention: 'none',
      tone: 'success',
      breathing: false,
      privacyLocked,
      statusKey: isPty
        ? privacyLocked
          ? 'nook.status.pty_human_secret'
          : 'nook.status.pty_human_control'
        : kind === 'browser'
          ? 'nook.status.browser_human_control'
          : 'nook.status.desktop_human_control',
      detailText: null,
      softTimeoutSeconds: safeSoftTimeoutSec,
      primaryAction:
        input.canHandBack !== false
          ? {
              id: 'hand_back',
              labelKey: 'nook.action.hand_back',
              icon: 'play',
              emphasis: 'primary',
            }
          : null,
      secondaryCancel: Boolean(input.canCancel),
      primaryMinWidth: HANDBAR_PRIMARY_MIN_WIDTH,
    };
  }

  if (phase === 'finished') {
    return {
      kind,
      phase,
      attention: 'none',
      tone: 'muted',
      breathing: false,
      privacyLocked: false,
      statusKey: isPty ? 'nook.status.pty_finished' : 'nook.status.computer_finished',
      detailText: null,
      softTimeoutSeconds: null,
      primaryAction: null,
      secondaryCancel: false,
      primaryMinWidth: HANDBAR_PRIMARY_MIN_WIDTH,
    };
  }

  // Observing live Agent activity.
  return {
    kind,
    phase: 'observing',
    attention: 'none',
    tone: 'accent',
    breathing: false,
    privacyLocked: false,
    statusKey: isPty
      ? 'nook.status.pty_running'
      : kind === 'browser'
        ? 'nook.status.browser_running'
        : 'nook.status.desktop_running',
    detailText: null,
    softTimeoutSeconds: null,
    primaryAction:
      input.canTakeOver !== false
        ? {
            id: 'take_over',
            labelKey: isPty ? 'nook.action.take_control' : 'nook.action.take_over',
            icon: 'approval',
            emphasis: 'default',
          }
        : null,
    secondaryCancel: false,
    primaryMinWidth: HANDBAR_PRIMARY_MIN_WIDTH,
  };
}

export type SoftTimeoutSnapshot = {
  softTimedOut: boolean;
  remainingSec: number | null;
};

/**
 * Pure derivation of PTY handover soft-timeout state from Host ActiveHandover.deadlineAt
 * (single source of truth for default and custom timeout_ms handovers) plus
 * Wave 1B ClosureReason::TimedOut outcomes.
 */
export function computeSoftTimeoutState(input: {
  awaitingInput?: PtyAwaitingInputSignal | null;
  handoverDeadlineAt?: number | null;
  nowMs: number;
  timedOutByInteraction?: boolean;
}): SoftTimeoutSnapshot {
  if (input.timedOutByInteraction) {
    return { softTimedOut: true, remainingSec: null };
  }
  if (!input.awaitingInput) {
    return { softTimedOut: false, remainingSec: null };
  }
  if (
    typeof input.handoverDeadlineAt === 'number' &&
    Number.isFinite(input.handoverDeadlineAt) &&
    input.handoverDeadlineAt > 0
  ) {
    const remainingMs = input.handoverDeadlineAt - input.nowMs;
    if (remainingMs <= 0) {
      return { softTimedOut: true, remainingSec: 0 };
    }
    return { softTimedOut: false, remainingSec: Math.ceil(remainingMs / 1000) };
  }
  return { softTimedOut: false, remainingSec: null };
}

export type ExpectedHandoverAnswer = 'human_handover_confirm' | 'human_handover_cancel';

/**
 * Validates the Host OperationReply receipt AND recorded InteractionRecord.outcome
 * against plugins/agent/facts/src/interaction.rs:
 * - human_handover_confirm requires outcome.kind === 'human_handover_completed'
 * - human_handover_cancel requires outcome.kind === 'closure' && reason === 'producer_cancelled'
 * Rejects not_executed, unknown, pending, failure, rejected, and already-timed-out closures.
 */
export function isControlReplySettled(
  reply: unknown,
  expectedAnswer?: ExpectedHandoverAnswer,
): boolean {
  const receipt = (reply as { receipt?: Record<string, unknown> } | null | undefined)?.receipt;
  if (!receipt || receipt.kind !== 'recorded') return false;
  const outcome = receipt.outcome as
    | { kind?: string; result?: Record<string, unknown> }
    | undefined;
  if (!outcome || outcome.kind !== 'returned') return false;
  const result = outcome.result as
    | {
        kind?: string;
        value?: {
          kind?: string;
          record?: { outcome?: { kind?: string; reason?: string } | null };
        };
      }
    | undefined;
  if (!result || result.kind === 'failure') return false;
  const value = result.value;
  if (!value || value.kind !== 'recorded') return false;
  if (!expectedAnswer) return true;
  const recordOutcome = value.record?.outcome;
  if (!recordOutcome) return false;
  if (expectedAnswer === 'human_handover_confirm') {
    return recordOutcome.kind === 'human_handover_completed';
  }
  return recordOutcome.kind === 'closure' && recordOutcome.reason === 'producer_cancelled';
}

/**
 * Ensures a Computer (Desktop/Browser) stage never settles a PTY-scoped human_handover
 * that carries a processRef belonging to a background terminal.
 */
export function isComputerOwnedHandover(
  record:
    | {
        outcome: unknown;
        request: { kind: string; processRef?: string | null };
      }
    | null
    | undefined,
): boolean {
  if (!record || record.outcome !== null) return false;
  if (record.request.kind !== 'human_handover') return false;
  return !record.request.processRef || record.request.processRef.trim().length === 0;
}

const REAL_ANSI_ESCAPE_RE =
  /\u001b(?:\[[0-9;?]*[ -/]*[@-~]|\][^\u0007\u001b]*(?:\u0007|\u001b\\))/g;
const LITERAL_ANSI_ESCAPE_RE =
  /(?:\\033|\\x1b|\\u001b|\\e)(?:\[[0-9;?]*[ -/]*[@-~]|\][^\n'"]*(?:\\007|\\x07|\\a|\\033\\\\|\\x1b\\\\))/gi;
const ENV_ASSIGN_PREFIX_RE = /^(?:[A-Za-z_][A-Za-z0-9_]*=(?:'[^']*'|"[^"]*"|\S*)\s+)+/;
const PURE_ENV_ASSIGN_RE = /^[A-Za-z_][A-Za-z0-9_]*=(?:'[^']*'|"[^"]*"|\S*)$/;
const BOILERPLATE_CMD_WORD_RE =
  /^(?:printf|echo|sleep|stty|read|while|for|if|export|cd|set|true|false)(?:\s|$)/;

function stripAnsiSequences(value: string): string {
  return value.replace(REAL_ANSI_ESCAPE_RE, '').replace(LITERAL_ANSI_ESCAPE_RE, '');
}

function splitShellSegments(command: string): string[] {
  const segments: string[] = [];
  let current = '';
  let quote: "'" | '"' | null = null;

  for (let i = 0; i < command.length; i += 1) {
    const ch = command[i]!;
    const next = command[i + 1];

    if (quote === "'") {
      current += ch;
      if (ch === "'") quote = null;
      continue;
    }

    if (quote === '"') {
      if (ch === '\\' && next !== undefined && (next === '"' || next === '\\')) {
        current += ch + next;
        i += 1;
        continue;
      }
      current += ch;
      if (ch === '"') quote = null;
      continue;
    }

    if (
      ch === '\\' &&
      next !== undefined &&
      (next === ';' || next === '&' || next === '|' || next === '"' || next === "'")
    ) {
      current += ch + next;
      i += 1;
      continue;
    }

    if (ch === "'" || ch === '"') {
      quote = ch;
      current += ch;
      continue;
    }

    if (ch === ';' || ch === '\n' || ch === '\r') {
      if (current.trim()) segments.push(current.trim());
      current = '';
      continue;
    }

    if ((ch === '&' && next === '&') || (ch === '|' && next === '|')) {
      if (current.trim()) segments.push(current.trim());
      current = '';
      i += 1;
      continue;
    }

    current += ch;
  }

  if (current.trim()) segments.push(current.trim());
  return segments;
}

function isBoilerplateSegment(segment: string): boolean {
  if (PURE_ENV_ASSIGN_RE.test(segment)) return true;
  const withoutEnv = segment.replace(ENV_ASSIGN_PREFIX_RE, '');
  return BOILERPLATE_CMD_WORD_RE.test(withoutEnv);
}

function clampLabel(text: string): string {
  return text.length > 48 ? text.slice(0, 47).trimEnd() + '…' : text;
}

/**
 * Derive a clean, short human label for a live terminal slot.
 * Strips ANSI/CSI/OSC escapes before quote-aware command splitting, preserves Windows
 * backslashes in paths, and filters shell boilerplate so headers stay concise.
 */
export function formatTerminalTitle(
  oscTitle: string | null | undefined,
  rawCmd: string | null | undefined,
  fallback: string,
): string {
  const collapse = (value: string) => stripAnsiSequences(value).replace(/\s+/g, ' ').trim();

  const osc = oscTitle ? collapse(oscTitle) : '';
  if (osc) return clampLabel(osc);
  if (!rawCmd) return fallback;

  const cleanedCmd = stripAnsiSequences(rawCmd);
  const segments = splitShellSegments(cleanedCmd)
    .map((segment) => segment.replace(/\s+/g, ' ').trim())
    .filter(Boolean);

  // Prefer the first substantive command over shell framing boilerplate (printf/sleep/stty/IFS= read).
  const substantive = segments.find((segment) => !isBoilerplateSegment(segment));
  if (substantive) return clampLabel(substantive);

  // If the script is purely echo/printf framing, extract the first clean message string.
  for (const segment of segments) {
    const quoted = segment.match(/^(?:printf|echo)\s+(['"])([\s\S]*?)\1/);
    if (quoted?.[2]) {
      const label = quoted[2]
        .replace(/\\[nr]/g, ' ')
        .replace(/\s+/g, ' ')
        .replace(/^[=>$#\s]+/, '')
        .trim();
      if (label) return clampLabel(label);
    }
  }

  return fallback;
}
