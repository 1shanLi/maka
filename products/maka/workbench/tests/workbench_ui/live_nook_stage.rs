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

use std::time::Duration;

use nsh_core::{
    Point, Size,
    platform::{Environment, Idiom, Os},
    prelude::px,
};
use nsh_testing::DragOptions;

use super::quick_settings_navigation::fixture_app_with;

fn nook_app() -> nsh_testing::Headless {
    fixture_app_with(
        "tests/fixtures/live-nook-stage.tsx",
        Size::new(px(1000.0), px(700.0)),
        Environment {
            os: Os::MacOs,
            idiom: Idiom::Desktop,
            reduce_motion: true,
            ..Environment::default()
        },
        true,
    )
}

fn wait_status(app: &mut nsh_testing::Headless, needle: &str) {
    app.wait_until(
        &format!("status containing {needle:?}"),
        Duration::from_secs(4),
        |screen| screen.texts().into_iter().any(|text| text.contains(needle)),
    )
    .unwrap();
}

#[test]
fn live_nook_stage_real_bridge_tuck_peek_floating_takeover_and_looks() {
    let mut app = nook_app();
    app.wait_for("id:live-nook-stage").unwrap();
    wait_status(&mut app, "xBundle=true");
    wait_status(&mut app, "slots=2");

    // Secondary skipExisting bridge must never invoke agentModelFor on already-registered slots
    // OR on finished historical Agent PTY commands.
    wait_status(&mut app, "skipLookups=0|deadLookups=0");

    // Verify skipExisting does NOT self-evict a ResourcePane-owned Remote PTY across watch updates.
    app.press("id:check-skip-self").unwrap();
    wait_status(&mut app, "skipSelf=true");

    // Verify tucked background !ECHO NEVER grabs terminal.acquire until explicit user takeOver().
    app.press("id:check-acquire-guard").unwrap();
    wait_status(&mut app, "acqGuard=true");

    // Verify ResourcePane agentModelFor()/modelFor() PTY: expand -> tuck -> !ECHO keeps
    // focusRequested=false and never acquires until explicit user takeOver().
    app.press("id:check-pane-acquire-guard").unwrap();
    wait_status(&mut app, "paneAcqGuard=true");

    // Verify 60s idle -> 250ms custom timeout computes 1s (not 61s) and settles stably to soft_timeout after Host clears activeHandover.
    app.press("id:check-short-timeout").unwrap();
    wait_status(&mut app, "shortTo=true");

    // Adding AND removing a second PTY model through the real connectTerminalModelsToNook bridge
    // must neither self-trigger a reactive loop nor zombie-dispose the first PTY slot.
    app.press("id:add-pty-2").unwrap();
    wait_status(&mut app, "slots=3");
    app.press("id:remove-pty-2").unwrap();
    wait_status(&mut app, "slots=2");
    app.press("id:add-pty-2").unwrap();
    wait_status(&mut app, "slots=3");

    // Verify exact processRef matching AND 9-slot eviction + recovery + secretCount===1.
    app.press("id:check-exact-ref").unwrap();
    wait_status(&mut app, "exact=true");
    wait_status(&mut app, "active=pty:sess-deploy:ref-deploy-1");
    app.press("id:check-eviction").unwrap();
    wait_status(&mut app, "evict=true");

    // Open drawer and switch to Browser slot.
    app.press("id:live-nook-drawer-toggle").unwrap();
    app.wait_for("id:live-nook-drawer").unwrap();
    app.press("id:live-nook-drawer-row-computer:sess-research")
        .unwrap();
    app.wait_for("id:mock-browser-live-image").unwrap();

    // Drag header past right edge to tuck.
    app.drag(
        "id:live-nook-header",
        Point::new(px(140.0), px(12.0)),
        DragOptions::default(),
    )
    .unwrap();
    app.wait_for("id:live-nook-tuck-handle").unwrap();
    wait_status(&mut app, "tucked=true");

    let calm_bounds = app
        .screen()
        .layout("id:live-nook-tuck-handle")
        .unwrap()
        .unwrap()
        .bounds;
    assert!(
        (calm_bounds.right().0 - 1000.0).abs() <= 1.5,
        "tuck handle must sit flush with right edge: {:?}",
        calm_bounds
    );

    // Escalating the OLDER PTY slot (pty1) to !ECHO while tucked proves it was NOT
    // zombie-disposed when pty2 was added, and triggers auto-peek widening.
    app.press("id:trigger-secret").unwrap();
    wait_status(&mut app, "peek=true");
    let peek_bounds = app
        .screen()
        .layout("id:live-nook-tuck-handle")
        .unwrap()
        .unwrap()
        .bounds;
    assert!(
        peek_bounds.size.width.0 > calm_bounds.size.width.0 + 6.0,
        "auto-peek must widen tucked handle: calm={:?} peek={:?}",
        calm_bounds,
        peek_bounds
    );

    // Clearing !ECHO while still tucked MUST retract attentionPeek back to calm width.
    app.press("id:clear-secret").unwrap();
    wait_status(&mut app, "peek=false");
    let retracted_bounds = app
        .screen()
        .layout("id:live-nook-tuck-handle")
        .unwrap()
        .unwrap()
        .bounds;
    assert!(
        (retracted_bounds.size.width.0 - calm_bounds.size.width.0).abs() <= 1.5,
        "cleared attention must retract tucked handle: calm={:?} retracted={:?}",
        calm_bounds,
        retracted_bounds
    );

    // Real floating panel takeover lifecycle (activeHost='floating'):
    // awaiting_secret -> click Type privately -> human_control MUST keep card mounted & focusable=true!
    app.press("id:trigger-secret").unwrap();
    app.press("id:host-floating").unwrap();
    app.wait_for("id:live-nook-floating-card").unwrap();
    wait_status(&mut app, "host=floating");
    wait_status(&mut app, "demand=true|focusable=false");

    // Measure strictly locked primary CTA width before and after takeover.
    let before_cta = app
        .screen()
        .layout("id:live-nook-floating-card >> id:live-nook-handbar-primary-slot")
        .unwrap()
        .unwrap()
        .bounds;

    app.press("id:live-nook-floating-card >> id:live-nook-handbar-primary")
        .unwrap();
    // Card MUST remain mounted during human_control with focusable=true!
    app.wait_for("id:live-nook-floating-card").unwrap();
    wait_status(&mut app, "demand=true|focusable=true");
    let during_cta = app
        .screen()
        .layout("id:live-nook-floating-card >> id:live-nook-handbar-primary-slot")
        .unwrap()
        .unwrap()
        .bounds;
    assert!(
        (before_cta.size.width.0 - during_cta.size.width.0).abs() <= 1.0,
        "HandBar primary CTA width must stay strictly locked: before={:?} during={:?}",
        before_cta,
        during_cta
    );

    // Panel focus loss releases keyboard focus lock immediately without leaking focusable=true.
    app.press("id:blur-floating").unwrap();
    wait_status(&mut app, "focusable=false");

    // A not_executed receipt from host.control('respond') must return false (never fake success).
    app.press("id:check-not-executed").unwrap();
    wait_status(&mut app, "notExec=true");

    // Take over again, then click Done, continue -> submits real human_handover_confirm RPC with valid receipt!
    app.press("id:live-nook-floating-card >> id:live-nook-handbar-primary")
        .unwrap();
    wait_status(&mut app, "focusable=true");
    app.press("id:live-nook-floating-card >> id:live-nook-handbar-primary")
        .unwrap();
    wait_status(&mut app, "focusable=false");
    wait_status(&mut app, "answers=human_handover_confirm");

    // Return to main host, untuck, verify Host activeHandover.deadlineAt countdown with zero pendingInteractions RPCs.
    app.press("id:host-main").unwrap();
    app.press("id:live-nook-tuck-handle").unwrap();
    app.press("id:trigger-soft-timeout").unwrap();
    app.wait_for("id:live-nook-handbar-countdown").unwrap();
    wait_status(&mut app, "· ");
    wait_status(&mut app, "pq=0");

    for (button_id, expected) in [
        ("id:look-dark", "look=dark"),
        ("id:look-bauhaus", "look=bauhaus"),
        ("id:look-brutalist", "look=brutalist"),
        ("id:look-contrast", "look=highContrast"),
    ] {
        app.press(button_id).unwrap();
        wait_status(&mut app, expected);
        app.wait_for("id:live-nook-stage").unwrap();
    }
}
