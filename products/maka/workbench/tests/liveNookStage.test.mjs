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
import test from 'node:test';
import {
  TUCK_TAB_ATTENTION_PEEK,
  TUCK_TAB_PEEK,
  TUCK_TAB_WIDTH,
  clampNookHome,
  resolveExpandedPanEnd,
  resolveNookShellSize,
  resolveTuckHandleWidth,
  resolveTuckedPanEnd,
} from '../../../../plugins/shared/liveNookGeometry.ts';
import {
  HANDBAR_PRIMARY_MIN_WIDTH,
  computeSoftTimeoutState,
  deriveAttentionFromPhase,
  deriveComputerHandoverPhase,
  derivePtyHandoverPhase,
  formatTerminalTitle,
  isComputerOwnedHandover,
  isControlReplySettled,
  resolveHandBarViewModel,
} from '../../../../plugins/shared/handBarState.ts';
import {
  MAX_LIVE_NOOK_SLOTS,
  activeNookSlot,
  createInitialLiveNookState,
  hasFloatingNookDemand,
  removeNookSlot,
  selectNookSlot,
  setNookActiveHost,
  shouldFloatingPanelTakeFocus,
  summarizeNookAttention,
  toggleNookDrawer,
  tuckNookStage,
  untuckNookStage,
  upsertNookSlot,
} from '../../../../plugins/shared/liveNookRegistryCore.ts';

const VIEWPORT = { width: 1200, height: 800 };

test('LiveNook geometry snaps across 4 corners and tucks/untucks on edge drag or fling', () => {
  const shellSize = { width: 420, height: 320 };
  const topRight = clampNookHome('top right', VIEWPORT, shellSize);
  assert.equal(topRight.x, 1200 - 420 - 12);
  assert.equal(topRight.y, 12);

  const snapBottomLeft = resolveExpandedPanEnd({
    corner: 'top right',
    viewport: VIEWPORT,
    shellSize,
    panOffset: { x: -620, y: 420 },
    translation: { x: -620, y: 420 },
    velocity: { x: -80, y: 60 },
  });
  assert.deepEqual(snapBottomLeft, { kind: 'snap', corner: 'bottom left' });

  const tuckRight = resolveExpandedPanEnd({
    corner: 'top right',
    viewport: VIEWPORT,
    shellSize,
    panOffset: { x: 84, y: 20 },
    translation: { x: 84, y: 20 },
    velocity: { x: 120, y: 0 },
  });
  assert.equal(tuckRight.kind, 'tuck');
  assert.equal(tuckRight.edge, 'right');

  const untuckPull = resolveTuckedPanEnd({
    corner: 'top right',
    yRatio: 0.25,
    viewport: VIEWPORT,
    panOffset: { x: -52, y: 0 },
    translation: { x: -52, y: 0 },
    velocity: { x: -120, y: 0 },
  });
  assert.equal(untuckPull.kind, 'untuck');
});

test('LiveNook tucked handle widens automatically on attention auto-peek and hover', () => {
  assert.equal(
    resolveTuckHandleWidth({ attention: false, hovered: false, focused: false }),
    TUCK_TAB_WIDTH,
  );
  assert.equal(
    resolveTuckHandleWidth({ attention: true, hovered: false, focused: false }),
    TUCK_TAB_WIDTH + TUCK_TAB_ATTENTION_PEEK,
  );
  assert.equal(
    resolveTuckHandleWidth({ attention: true, hovered: true, focused: false }),
    TUCK_TAB_WIDTH + TUCK_TAB_ATTENTION_PEEK + TUCK_TAB_PEEK,
  );
});

test('LiveNook shell sizing clamps PTY and media sizes cleanly inside compact viewports', () => {
  const pty = resolveNookShellSize({
    kind: 'pty',
    viewport: { width: 1280, height: 800 },
    slotCount: 2,
    drawerOpen: false,
    hasError: false,
  });
  assert.ok(pty.shell.width <= 480 && pty.shell.width >= 300);
  assert.ok(pty.body.height >= 168);

  const small = resolveNookShellSize({
    kind: 'browser',
    mediaSize: { width: 1920, height: 1080 },
    viewport: { width: 420, height: 360 },
    slotCount: 1,
    drawerOpen: false,
    hasError: false,
  });
  assert.ok(small.shell.width <= 420);
  assert.ok(small.shell.height <= 360);
});

test('HandBar derives Wave 1B PTY handover phases and enforces zero-leak !ECHO contract', () => {
  const secretPhase = derivePtyHandoverPhase({
    running: true,
    awaitingInput: { kind: 'secret_prompt' },
    humanControl: false,
  });
  assert.equal(secretPhase, 'awaiting_secret');
  assert.equal(deriveAttentionFromPhase(secretPhase), 'secret');

  const secretVm = resolveHandBarViewModel({
    kind: 'pty',
    phase: secretPhase,
    promptReason: 'TOP_SECRET_PASSWORD_MUST_NOT_APPEAR',
    canTakeOver: true,
    canCancel: true,
  });
  assert.equal(secretVm.privacyLocked, true);
  assert.equal(secretVm.detailText, null);
  assert.equal(secretVm.primaryAction?.id, 'type_privately');
  assert.equal(secretVm.primaryMinWidth, HANDBAR_PRIMARY_MIN_WIDTH);
  assert.equal(secretVm.breathing, true);

  const humanVm = resolveHandBarViewModel({
    kind: 'pty',
    phase: 'human_control',
    secretPromptActive: true,
    canHandBack: true,
  });
  assert.equal(humanVm.privacyLocked, true);
  assert.equal(humanVm.primaryAction?.id, 'hand_back');
  assert.equal(humanVm.primaryMinWidth, HANDBAR_PRIMARY_MIN_WIDTH);

  const softTimeoutVm = resolveHandBarViewModel({
    kind: 'pty',
    phase: derivePtyHandoverPhase({
      running: true,
      awaitingInput: { kind: 'explicit_handover', reason: 'Approve deploy' },
      humanControl: false,
      softTimedOut: true,
    }),
    softTimeoutRemainingSec: 18,
    canHandBack: true,
    canCancel: true,
  });
  assert.equal(softTimeoutVm.phase, 'soft_timeout');
  assert.equal(softTimeoutVm.softTimeoutSeconds, 18);
  assert.equal(softTimeoutVm.primaryMinWidth, HANDBAR_PRIMARY_MIN_WIDTH);

  const browserTakeover = resolveHandBarViewModel({
    kind: 'browser',
    phase: deriveComputerHandoverPhase({
      live: true,
      finished: false,
      humanControl: true,
      needsAttention: false,
      hasError: false,
    }),
    canHandBack: true,
  });
  assert.equal(browserTakeover.statusKey, 'nook.status.browser_human_control');
  assert.equal(browserTakeover.primaryAction?.id, 'hand_back');
  assert.equal(browserTakeover.primaryMinWidth, HANDBAR_PRIMARY_MIN_WIDTH);
});

test('LiveNookRegistryCore short-circuits no-op syncs, auto-retracts peek, and preserves floating panel through human takeover', () => {
  let state = createInitialLiveNookState('top right');
  const browserSlot = {
    id: 'computer:worker-browser',
    kind: 'browser',
    sessionId: 'worker-browser',
    sessionTitle: 'Research Worker',
    title: 'Docs · Safari',
    phase: 'observing',
    attention: 'none',
    live: true,
    holdingInput: false,
    updatedAt: 1,
  };
  state = upsertNookSlot(state, browserSlot);
  // Structural-equality short-circuit prevents reactive self-triggering loops.
  const unchanged = upsertNookSlot(state, { ...browserSlot, updatedAt: 999 });
  assert.equal(unchanged, state);

  state = upsertNookSlot(state, {
    id: 'pty:worker-deploy:ref-1',
    kind: 'pty',
    sessionId: 'worker-deploy',
    sessionTitle: 'Deploy Worker',
    title: 'sudo systemctl reload nginx',
    phase: 'observing',
    attention: 'none',
    live: true,
    holdingInput: false,
    updatedAt: 2,
  });
  assert.equal(state.slots.length, 2);
  assert.equal(hasFloatingNookDemand(state), false);
  assert.equal(shouldFloatingPanelTakeFocus(state), false);

  // Tuck, then escalate background PTY worker to !ECHO -> attentionPeek activates.
  state = tuckNookStage(state, { corner: 'top right', yRatio: 0.25 });
  assert.equal(state.tucked, true);
  assert.equal(state.attentionPeek, false);

  state = upsertNookSlot(state, {
    id: 'pty:worker-deploy:ref-1',
    kind: 'pty',
    sessionId: 'worker-deploy',
    sessionTitle: 'Deploy Worker',
    title: 'sudo systemctl reload nginx',
    phase: 'awaiting_secret',
    attention: 'secret',
    live: true,
    holdingInput: false,
    updatedAt: 3,
  });
  assert.equal(state.attentionPeek, true);
  assert.equal(hasFloatingNookDemand(state), true);
  assert.equal(activeNookSlot(state)?.id, 'pty:worker-deploy:ref-1');

  // When attention clears while still tucked, attentionPeek MUST retract automatically.
  const cleared = upsertNookSlot(state, {
    ...activeNookSlot(state),
    phase: 'observing',
    attention: 'none',
    updatedAt: 4,
  });
  assert.equal(cleared.tucked, true);
  assert.equal(cleared.attentionPeek, false);
  assert.equal(hasFloatingNookDemand(cleared), false);

  // Floating panel host: taking control shifts awaiting_secret -> human_control (attentionCount=0)
  // yet hasFloatingNookDemand MUST remain true so BakaCapsuleWindow never unmounts mid-password!
  state = setNookActiveHost(state, 'floating');
  assert.equal(shouldFloatingPanelTakeFocus(state), false);
  state = upsertNookSlot(state, {
    ...activeNookSlot(state),
    phase: 'human_control',
    attention: 'none',
    holdingInput: true,
    updatedAt: 5,
  });
  assert.equal(summarizeNookAttention(state.slots).attentionCount, 0);
  assert.equal(summarizeNookAttention(state.slots).humanControlCount, 1);
  assert.equal(hasFloatingNookDemand(state), true);
  assert.equal(shouldFloatingPanelTakeFocus(state), true);

  // Switching activeHost back to main immediately releases floating panel keyboard focus.
  assert.equal(shouldFloatingPanelTakeFocus(setNookActiveHost(state, 'main')), false);

  // Background worker escalation MUST NOT steal active human PTY input.
  state = upsertNookSlot(state, {
    ...browserSlot,
    title: '2FA Verification',
    phase: 'awaiting_confirm',
    attention: 'waiting',
    updatedAt: 6,
  });
  assert.equal(activeNookSlot(state)?.id, 'pty:worker-deploy:ref-1');

  // Hand back -> floating panel immediately releases focus.
  state = upsertNookSlot(state, {
    ...activeNookSlot(state),
    phase: 'observing',
    attention: 'none',
    holdingInput: false,
    updatedAt: 7,
  });
  assert.equal(shouldFloatingPanelTakeFocus(state), false);

  // Untuck, drawer toggle, and bounded capacity eviction.
  state = untuckNookStage(setNookActiveHost(state, 'main'));
  state = toggleNookDrawer(state);
  assert.equal(state.drawerOpen, true);
  state = selectNookSlot(state, 'computer:worker-browser');
  assert.equal(state.drawerOpen, false);

  for (let i = 0; i < MAX_LIVE_NOOK_SLOTS + 3; i += 1) {
    state = upsertNookSlot(state, {
      id: 'pty:bg-' + i,
      kind: 'pty',
      sessionId: 'bg-' + i,
      sessionTitle: 'Worker ' + i,
      title: 'echo done',
      phase: 'finished',
      attention: 'none',
      live: false,
      holdingInput: false,
      updatedAt: 10 + i,
    });
  }
  assert.equal(state.slots.length, MAX_LIVE_NOOK_SLOTS);
  assert.ok(state.slots.some((s) => s.id === 'computer:worker-browser'));
  state = removeNookSlot(state, 'computer:worker-browser');
  assert.equal(
    state.slots.some((s) => s.id === 'computer:worker-browser'),
    false,
  );
});

test('Handover soft-timeout uses Host activeHandover.deadlineAt as single time source (supports custom 250ms)', () => {
  const now = 1_000_000;
  // Custom 250ms Host timeout -> 1s ceil while remaining > 0, softTimedOut immediately once elapsed.
  const customShort = computeSoftTimeoutState({
    awaitingInput: { kind: 'secret_prompt' },
    handoverDeadlineAt: now + 250,
    nowMs: now + 100,
  });
  assert.equal(customShort.softTimedOut, false);
  assert.equal(customShort.remainingSec, 1);

  const customExpired = computeSoftTimeoutState({
    awaitingInput: { kind: 'secret_prompt' },
    handoverDeadlineAt: now + 250,
    nowMs: now + 260,
  });
  assert.equal(customExpired.softTimedOut, true);
  assert.equal(customExpired.remainingSec, 0);

  // Without a Host deadlineAt, returns null remainingSec (never invents a hardcoded 180s timer).
  const noDeadline = computeSoftTimeoutState({
    awaitingInput: { kind: 'secret_prompt' },
    handoverDeadlineAt: null,
    nowMs: now + 10_000,
  });
  assert.equal(noDeadline.softTimedOut, false);
  assert.equal(noDeadline.remainingSec, null);

  // Host ClosureReason::TimedOut takes precedence immediately
  const closedTimedOut = computeSoftTimeoutState({
    awaitingInput: { kind: 'explicit_handover', reason: 'Approve deploy' },
    handoverDeadlineAt: now + 60_000,
    nowMs: now + 1000,
    timedOutByInteraction: true,
  });
  assert.equal(closedTimedOut.softTimedOut, true);
  assert.equal(closedTimedOut.remainingSec, null);
});

test('isControlReplySettled validates both OperationReply receipt and recorded InteractionOutcome', () => {
  const wrapRecorded = (outcome) => ({
    receipt: {
      kind: 'recorded',
      outcome: {
        kind: 'returned',
        result: { kind: 'success', value: { kind: 'recorded', record: { outcome } } },
      },
    },
  });

  // Confirm accepts ONLY human_handover_completed; rejects closure(timed_out) and producer_cancelled.
  assert.equal(
    isControlReplySettled(
      wrapRecorded({ kind: 'human_handover_completed', committedAt: 1 }),
      'human_handover_confirm',
    ),
    true,
  );
  assert.equal(
    isControlReplySettled(
      wrapRecorded({ kind: 'closure', reason: 'timed_out', committedAt: 1 }),
      'human_handover_confirm',
    ),
    false,
  );
  assert.equal(
    isControlReplySettled(
      wrapRecorded({ kind: 'closure', reason: 'producer_cancelled', committedAt: 1 }),
      'human_handover_confirm',
    ),
    false,
  );

  // Cancel accepts ONLY closure(producer_cancelled); rejects closure(timed_out) and completed.
  assert.equal(
    isControlReplySettled(
      wrapRecorded({ kind: 'closure', reason: 'producer_cancelled', committedAt: 1 }),
      'human_handover_cancel',
    ),
    true,
  );
  assert.equal(
    isControlReplySettled(
      wrapRecorded({ kind: 'closure', reason: 'timed_out', committedAt: 1 }),
      'human_handover_cancel',
    ),
    false,
  );
  assert.equal(
    isControlReplySettled(
      wrapRecorded({ kind: 'human_handover_completed', committedAt: 1 }),
      'human_handover_cancel',
    ),
    false,
  );

  // Non-settled receipts all return false.
  assert.equal(
    isControlReplySettled(
      { receipt: { kind: 'recorded', outcome: { kind: 'not_executed' } } },
      'human_handover_confirm',
    ),
    false,
  );
  assert.equal(
    isControlReplySettled(
      { receipt: { kind: 'recorded', outcome: { kind: 'unknown', diagnostic: 'lost' } } },
      'human_handover_confirm',
    ),
    false,
  );
  assert.equal(
    isControlReplySettled(
      {
        receipt: {
          kind: 'recorded',
          outcome: { kind: 'returned', result: { kind: 'failure', diagnostic: 'boom' } },
        },
      },
      'human_handover_confirm',
    ),
    false,
  );
  assert.equal(
    isControlReplySettled(
      {
        receipt: {
          kind: 'recorded',
          outcome: { kind: 'returned', result: { kind: 'success', value: { kind: 'rejected' } } },
        },
      },
      'human_handover_confirm',
    ),
    false,
  );
  assert.equal(
    isControlReplySettled({ receipt: { kind: 'pending' } }, 'human_handover_confirm'),
    false,
  );
  assert.equal(isControlReplySettled(null, 'human_handover_confirm'), false);
});

test('isComputerOwnedHandover rejects PTY-scoped human_handover records carrying a processRef', () => {
  assert.equal(
    isComputerOwnedHandover({
      outcome: null,
      request: {
        kind: 'human_handover',
        processRef: 'maka://runtime/background-tasks/pty-42',
      },
    }),
    false,
  );
  assert.equal(
    isComputerOwnedHandover({
      outcome: null,
      request: { kind: 'human_handover', processRef: '' },
    }),
    true,
  );
  assert.equal(
    isComputerOwnedHandover({
      outcome: { kind: 'human_handover_completed', committedAt: 1 },
      request: { kind: 'human_handover', processRef: '' },
    }),
    false,
  );
  assert.equal(
    isComputerOwnedHandover({
      outcome: null,
      request: { kind: 'question' },
    }),
    false,
  );
});

test('formatTerminalTitle strips ANSI before quote-aware splitting, preserves Windows paths, and filters shell boilerplate', () => {
  // 1. Literal ANSI escapes inside printf before substantive command
  assert.equal(
    formatTerminalTitle(null, 'printf "\\033[1;32mReady\\033[0m\\n"; cargo test', 'Terminal'),
    'cargo test',
  );

  // 2. Real ESC byte ANSI 256-color sequence inside printf before substantive command
  const esc = String.fromCharCode(0x1b);
  assert.equal(
    formatTerminalTitle(null, `printf "${esc}[38;5;40mOK${esc}[0m"; npm run build`, 'Terminal'),
    'npm run build',
  );
  // Literal \x1b escape variant as well
  assert.equal(
    formatTerminalTitle(null, 'printf "\\x1b[38;5;40mOK\\x1b[0m"; npm run build', 'Terminal'),
    'npm run build',
  );

  // 3. Semicolon inside double quotes must not split the echo segment
  assert.equal(
    formatTerminalTitle(null, 'echo "ready; waiting"; npm run build', 'Terminal'),
    'npm run build',
  );

  // 4. Shell boilerplate (stty, printf, IFS= read) must never surface IFS= read as title
  assert.equal(
    formatTerminalTitle(
      null,
      'stty -echo; printf "Password: "; IFS= read -r pw; stty echo',
      'Terminal',
    ),
    'Password:',
  );
  assert.equal(
    formatTerminalTitle(null, 'stty -echo; IFS= read -r pw; stty echo', 'Terminal'),
    'Terminal',
  );

  // 5. Windows backslash paths containing \n and \r must stay intact
  assert.equal(
    formatTerminalTitle(null, 'cargo run -- C:\\new\\repo', 'Terminal'),
    'cargo run -- C:\\new\\repo',
  );
});
