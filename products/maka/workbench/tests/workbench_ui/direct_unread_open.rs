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

use std::path::Path;
use std::time::Duration;

use nsh_core::{
    Size,
    element::Instance,
    geometry::px,
    platform::{Environment, Idiom, Os},
};

#[nsh_core::element::class]
struct DirectUnreadHost;

#[nsh_core::element::class]
impl DirectUnreadHost {
    #[getter]
    pub fn system_locale(&self) -> String {
        "en".into()
    }

    #[getter]
    pub fn root_id(&self) -> String {
        "local".into()
    }
}

fn direct_unread_app() -> nsh_testing::Headless {
    let manifest_dir = Path::new(env!("CARGO_MANIFEST_DIR"));
    let mut registry = maka_workbench::bindings::ui_registry();
    registry.value("host", || Instance::new(DirectUnreadHost));
    let sets = vec![nsh_base::registry(), registry];
    let bundle = nsh_bundler::bundle(&nsh_bundler::BundleOptions {
        entry: manifest_dir
            .join("tests/fixtures/direct-unread-open.tsx")
            .canonicalize()
            .unwrap(),
        minify: false,
        split: false,
        ui_sets: sets
            .iter()
            .flat_map(nsh_core::element::Registry::sets)
            .map(Into::into)
            .collect(),
        asset_root_from: Some(manifest_dir.join("../../..")),
        ..Default::default()
    })
    .unwrap();
    nsh_testing::Headless::start(nsh_engine::EngineConfig {
        viewport: Size::new(px(900.0), px(500.0)),
        environment: Environment {
            os: Os::MacOs,
            idiom: Idiom::Desktop,
            ..Environment::default()
        },
        ui_sets: sets,
        ..nsh_engine::EngineConfig::new(nsh_engine::Bundle::source(bundle.code))
    })
    .unwrap()
}

#[test]
fn opening_unread_direct_session_at_bottom_clears_unread_without_scrolling_or_jumping() {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    // 1. Cold direct open at bottom clears unread immediately.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "cold-short", "id": "s-cold-short" }),
    )
    .unwrap();
    app.wait_for("text:mode=cold-short reads=[s-cold-short:msg-a-12] saved=unchecked err=")
        .unwrap();

    // 2. Staged pool reveal at bottom clears unread immediately once visible.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "cold-staging", "id": "s-cold-staging" }),
    )
    .unwrap();
    app.wait_for("text:mode=cold-staging reads=[s-cold-staging:msg-a-12] saved=unchecked err=")
        .unwrap();

    // 3. A saved near-tail reading position that clamps to the bottom reconciles following,
    // clears unread immediately, and removes the stale saved position.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "saved-clamped-bottom", "id": "s-clamped" }),
    )
    .unwrap();
    app.wait_for("text:mode=saved-clamped-bottom reads=[s-clamped:msg-a-12] saved=unchecked err=")
        .unwrap();
    app.send_host_event("check-saved", serde_json::json!("s-clamped"))
        .unwrap();
    app.wait_for("text:mode=saved-clamped-bottom reads=[s-clamped:msg-a-12] saved=cleared err=")
        .unwrap();

    // 4. Same-length tail replacement (where NSH <List> skips onViewableItemsChange) still
    // projects the fresh tail key and clears unread immediately.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "same-length-replace", "id": "s-replace" }),
    )
    .unwrap();
    app.wait_for(
        "text:mode=same-length-replace reads=[s-replace:msg-fresh-12] saved=unchecked err=",
    )
    .unwrap();
    app.wait(Duration::from_millis(200)).unwrap();
    assert!(
        app.shows("hlog=[25:tail]")
            && app.shows(
                "mode=same-length-replace reads=[s-replace:msg-fresh-12] saved=unchecked err="
            ),
        "stale cached through must not leak into latestKnown and trigger phantom follow(30); screen={:?}",
        app.screen().texts()
    );
}

#[test]
fn unread_direct_session_above_bottom_keeps_unread_until_reaching_latest() {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    // 1. A saved reading position far up in history must NOT clear unread on open.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "saved-above", "id": "s-saved-above" }),
    )
    .unwrap();
    app.wait(Duration::from_millis(800)).unwrap();
    assert!(
        app.shows("mode=saved-above reads=[] saved=unchecked err="),
        "saved-above must keep unread until reaching latest; screen={:?}",
        app.screen().texts()
    );
    assert!(app.shows("Latest"));

    // Jumping to latest clears unread.
    app.send_host_event("jump-latest", serde_json::json!(null))
        .unwrap();
    app.wait_for("text:mode=saved-above reads=[s-saved-above:msg-a-20] saved=unchecked err=")
        .unwrap();

    // 2. A long unread reply opened at the New divider (bottom below viewport) must NOT clear
    // unread until reaching latest.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "tall-unread", "id": "s-tall" }),
    )
    .unwrap();
    app.wait(Duration::from_millis(800)).unwrap();
    assert!(
        app.shows("mode=tall-unread reads=[] saved=unchecked err="),
        "tall-unread must keep unread while bottom sits below viewport; screen={:?}",
        app.screen().texts()
    );
    assert!(app.shows("Latest"));

    app.send_host_event("jump-latest", serde_json::json!(null))
        .unwrap();
    app.wait_for("text:mode=tall-unread reads=[s-tall:msg-a-8] saved=unchecked err=")
        .unwrap();
}

#[test]
fn stale_cached_clamped_bottom_waits_for_fresh_history_before_marking_read_or_clearing_saved_position()
 {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    // 1. Switch away while authoritative fresh history is still blocked: unread must stay
    // unacknowledged and the saved reading position must remain intact.
    app.send_host_event(
        "start",
        serde_json::json!({
            "mode": "saved-clamped-stale-cache-blocked",
            "id": "s-blocked-leave"
        }),
    )
    .unwrap();
    app.wait_for("text:hist=1 obs=2 gate=blocked watch=idle")
        .unwrap();
    app.wait(Duration::from_millis(300)).unwrap();
    assert!(
        app.shows("mode=saved-clamped-stale-cache-blocked reads=[] saved=unchecked err="),
        "blocked fresh history must not mark unread from stale cache; screen={:?}",
        app.screen().texts()
    );
    app.send_host_event("check-saved", serde_json::json!("s-blocked-leave"))
        .unwrap();
    app.wait_for("text:mode=saved-clamped-stale-cache-blocked reads=[] saved=present err=")
        .unwrap();

    app.send_host_event("switch-away", serde_json::json!(null))
        .unwrap();
    app.send_host_event("release-history", serde_json::json!(null))
        .unwrap();
    app.wait(Duration::from_millis(250)).unwrap();
    app.send_host_event("check-saved", serde_json::json!("s-blocked-leave"))
        .unwrap();
    app.wait_for("text:mode=saved-clamped-stale-cache-blocked reads=[] saved=present err=")
        .unwrap();

    // 2. Stay on the session and release fresh history: unread commits once and saved position clears.
    app.send_host_event(
        "start",
        serde_json::json!({
            "mode": "saved-clamped-stale-cache-blocked",
            "id": "s-blocked-release"
        }),
    )
    .unwrap();
    app.wait_for("text:hist=1 obs=2 gate=blocked watch=idle")
        .unwrap();
    app.wait(Duration::from_millis(250)).unwrap();
    assert!(
        app.shows("mode=saved-clamped-stale-cache-blocked reads=[] saved=unchecked err="),
        "fresh history must remain unread until published; screen={:?}",
        app.screen().texts()
    );

    app.send_host_event("release-history", serde_json::json!(null))
        .unwrap();
    app.wait_for(
        "text:mode=saved-clamped-stale-cache-blocked reads=[s-blocked-release:msg-fresh-12] saved=unchecked err=",
    )
    .unwrap();
    app.send_host_event("check-saved", serde_json::json!("s-blocked-release"))
        .unwrap();
    app.wait_for(
        "text:mode=saved-clamped-stale-cache-blocked reads=[s-blocked-release:msg-fresh-12] saved=cleared err=",
    )
    .unwrap();
    assert!(
        app.shows("hlog=[25:tail]"),
        "fresh tail reset must not follow stale cached through; screen={:?}",
        app.screen().texts()
    );
}

#[test]
fn stale_preview_cancelled_navigation_never_marks_read_before_fresh_history() {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    // 1. Hydrate stale cached preview (through=30) with observe() held, then start an explicit
    // navigation (reveal) whose history read blocks in flight.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "stale-cache-nav-cancel", "id": "s-nav-cancel" }),
    )
    .unwrap();
    app.wait_for("text:Stale cached tail reply.").unwrap();

    app.send_host_event("start-reveal", serde_json::json!(null))
        .unwrap();
    app.wait_for("text:hist=1 obs=0 gate=blocked watch=idle")
        .unwrap();

    // 2. Release observe() returning observed.through=25 (< cached 30) while explicit navigation
    // is still in flight. Preview must stay unverified rather than being promoted.
    app.send_host_event("release-observe", serde_json::json!(null))
        .unwrap();
    app.wait_for("text:hist=1 obs=2 gate=blocked watch=idle")
        .unwrap();

    // 3. Cancel the in-flight navigation (focusHistory -> cancelNavigation). The stale cached
    // window must stay preview=true and never mark msg-fresh-12 read while the replacement
    // fresh history(25, tail) is blocked.
    app.send_host_event("cancel-nav", serde_json::json!(null))
        .unwrap();
    app.wait_for("text:hist=2 obs=2 gate=blocked watch=idle")
        .unwrap();
    app.wait(Duration::from_millis(300)).unwrap();
    assert!(
        app.shows("mode=stale-cache-nav-cancel reads=[] saved=unchecked err="),
        "cancelling navigation must not promote stale cache to mark fresh unread read; screen={:?}",
        app.screen().texts()
    );

    // 4. Release the replacement fresh history(25, tail): unread commits once, no phantom follow(30).
    app.send_host_event("release-history", serde_json::json!(null))
        .unwrap();
    app.wait_for(
        "text:mode=stale-cache-nav-cancel reads=[s-nav-cancel:msg-fresh-12] saved=unchecked err=",
    )
    .unwrap();
    app.wait(Duration::from_millis(200)).unwrap();
    assert!(
        app.shows("hlog=[25:row,25:tail]"),
        "fresh replacement after cancelled navigation must not query stale cached fence; screen={:?}",
        app.screen().texts()
    );
}

#[test]
fn failed_first_observe_on_cached_preview_recovers_on_retry_without_locking_preview() {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    // First openTranscript() hydrates cached preview (through=25) with clamped saved position,
    // then both initial observe() calls fail. Automatic transcript recovery retries ~400ms later
    // with ready() already true; preview must still validate, clear unread once, and clear saved pos.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "cached-preview-observe-fail", "id": "s-retry-preview" }),
    )
    .unwrap();
    app.wait_for(
        "text:mode=cached-preview-observe-fail reads=[s-retry-preview:msg-a-12] saved=unchecked err=",
    )
    .unwrap();
    app.send_host_event("check-saved", serde_json::json!("s-retry-preview"))
        .unwrap();
    app.wait_for(
        "text:mode=cached-preview-observe-fail reads=[s-retry-preview:msg-a-12] saved=cleared err=",
    )
    .unwrap();
}

#[test]
fn watch_transcript_changed_queries_incremental_history_once_per_fence_and_still_follows_newer_fences()
 {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "watch-transcript-changed", "id": "s-watch" }),
    )
    .unwrap();
    app.wait_for("text:hist=1 obs=2 gate=open watch=live")
        .unwrap();

    // 1. Single transcript_changed at through=26 where observe() returns before follow()'s
    // incremental history query completes must issue only one incremental history query.
    app.send_host_event(
        "push-transcript-changed",
        serde_json::json!({ "id": "s-watch", "turns": 13, "blockHistory": true }),
    )
    .unwrap();
    app.wait_for("text:hist=2 obs=1 gate=blocked watch=live")
        .unwrap();
    app.wait(Duration::from_millis(200)).unwrap();
    app.send_host_event("release-history", serde_json::json!(null))
        .unwrap();
    app.wait_for(
        "text:mode=watch-transcript-changed reads=[s-watch:msg-a-13] saved=unchecked err=",
    )
    .unwrap();
    app.wait(Duration::from_millis(300)).unwrap();
    assert!(
        app.shows("hist=2 obs=1 gate=open watch=live") && app.shows("hlog=[null:tail,27:after]"),
        "same transcript_changed fence must not trigger a duplicate history query; screen={:?}",
        app.screen().texts()
    );

    // 2. When observe() discovers a genuinely newer fence (through=31) while follow(29) is in
    // flight, follow() still runs a second pass to catch up to through=31.
    app.send_host_event(
        "push-transcript-changed",
        serde_json::json!({
            "id": "s-watch",
            "turns": 14,
            "observeTurns": 15,
            "blockHistory": true
        }),
    )
    .unwrap();
    app.wait_for("text:hist=3 obs=1 gate=blocked watch=live")
        .unwrap();
    app.wait(Duration::from_millis(200)).unwrap();
    app.send_host_event("release-history", serde_json::json!(null))
        .unwrap();
    app.wait_for(
        "text:mode=watch-transcript-changed reads=[s-watch:msg-a-13,s-watch:msg-a-15] saved=unchecked err=",
    )
    .unwrap();
    app.wait_for("text:hist=4 obs=1 gate=open watch=live")
        .unwrap();
    assert!(
        app.shows("hlog=[null:tail,27:after,29:after,31:after]"),
        "newer observed fence during in-flight follow must still fetch catch-up page; screen={:?}",
        app.screen().texts()
    );
}

#[test]
fn watch_shared_through_pages_and_observe_ahead_do_not_duplicate_history_queries() {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "watch-transcript-changed", "id": "s-watch-dedup" }),
    )
    .unwrap();
    app.wait_for("text:hist=1 obs=2 gate=open watch=live")
        .unwrap();

    // 1. observe() catches up to through=29 first (via refresh), then watch delivers
    // transcript_changed for the already-covered through=29: must not re-query history(29).
    app.send_host_event(
        "advance-and-refresh",
        serde_json::json!({ "id": "s-watch-dedup", "turns": 14 }),
    )
    .unwrap();
    app.wait_for(
        "text:mode=watch-transcript-changed reads=[s-watch-dedup:msg-a-14] saved=unchecked err=",
    )
    .unwrap();
    app.wait_for("text:hlog=[null:tail,29:after]").unwrap();

    app.send_host_event(
        "push-watch-shared-through",
        serde_json::json!({ "id": "s-watch-dedup", "turns": 14, "pages": 1 }),
    )
    .unwrap();
    app.wait_for("text:hist=2 obs=1 gate=open watch=live")
        .unwrap();
    app.wait(Duration::from_millis(250)).unwrap();
    assert!(
        app.shows("hlog=[null:tail,29:after]"),
        "watch page for already-covered through=29 must not re-query history; screen={:?}",
        app.screen().texts()
    );

    // 2. Two paginated watch pages sharing the same cut through=33 arrive back-to-back while
    // follow(33) is in flight: must issue only one incremental history(33) query.
    app.send_host_event(
        "push-watch-shared-through",
        serde_json::json!({
            "id": "s-watch-dedup",
            "turns": 16,
            "pages": 2,
            "blockHistory": true
        }),
    )
    .unwrap();
    app.wait_for("text:hist=3 obs=1 gate=blocked watch=live")
        .unwrap();
    app.wait(Duration::from_millis(200)).unwrap();
    app.send_host_event("release-history", serde_json::json!(null))
        .unwrap();
    app.wait_for(
        "text:mode=watch-transcript-changed reads=[s-watch-dedup:msg-a-14,s-watch-dedup:msg-a-16] saved=unchecked err=",
    )
    .unwrap();
    app.wait(Duration::from_millis(300)).unwrap();
    assert!(
        app.shows("hist=3 obs=1 gate=open watch=live")
            && app.shows("hlog=[null:tail,29:after,33:after]"),
        "two watch pages sharing through=33 must issue only one incremental history query; screen={:?}",
        app.screen().texts()
    );
}

#[test]
fn tool_seeds_same_fence_replay_then_eof_stops_after_retry_budget_instead_of_looping() {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    // Active executor tool starts at through=25 so replayStartCursor rewinds watch cursor to 24.
    // Replaying sequence=25 (executor_tool_start) followed by EOF must NOT reset retryBudget to
    // immediate and spin in an infinite reconnect loop: after 2 immediate/delayed attempts it must
    // surface "Live updates ended." and wait for the delayed retry instead of looping.
    app.send_host_event(
        "start",
        serde_json::json!({ "mode": "tool-seeds-replay-eof", "id": "s-tool-replay-eof" }),
    )
    .unwrap();
    app.wait_for("text:wsub=3").unwrap();
    app.wait(Duration::from_millis(2500)).unwrap();
    assert!(
        app.shows("wsub=3"),
        "same-fence toolSeeds replay before EOF must exhaust retry budget and stop at 3 attempts instead of looping; screen={:?}",
        app.screen().texts()
    );
}

#[test]
fn user_scroll_up_while_fresh_replacement_is_blocked_is_not_yanked_to_bottom() {
    let mut app = direct_unread_app();
    app.wait_for("text:fixture-ready").unwrap();

    app.send_host_event(
        "start",
        serde_json::json!({
            "mode": "saved-clamped-stale-cache-blocked",
            "id": "s-scroll-up-wait"
        }),
    )
    .unwrap();
    app.wait_for("text:hist=1 obs=2 gate=blocked watch=idle")
        .unwrap();

    // User scrolls up 300px while authoritative fresh history(25, tail) is still in flight.
    app.scroll("text:Stale cached tail reply.", px(-300.0))
        .unwrap();
    app.wait_for("text:Latest").unwrap();

    // Release fresh history(25, tail): fresh window publishes, but user must NOT be yanked back
    // to the bottom, unread must stay unacknowledged, and saved position must stay intact.
    app.send_host_event("release-history", serde_json::json!(null))
        .unwrap();
    app.wait_for("text:hist=1 obs=2 gate=open watch=live")
        .unwrap();
    app.wait(Duration::from_millis(350)).unwrap();
    assert!(
        app.shows("Latest")
            && app.shows("mode=saved-clamped-stale-cache-blocked reads=[] saved=unchecked err="),
        "fresh preview replacement must not yank a user who scrolled up back to bottom; screen={:?}",
        app.screen().texts()
    );
    app.send_host_event("check-saved", serde_json::json!("s-scroll-up-wait"))
        .unwrap();
    app.wait_for("text:mode=saved-clamped-stale-cache-blocked reads=[] saved=present err=")
        .unwrap();

    // Explicitly jumping to latest clears unread cleanly.
    app.send_host_event("jump-latest", serde_json::json!(null))
        .unwrap();
    app.wait_for(
        "text:mode=saved-clamped-stale-cache-blocked reads=[s-scroll-up-wait:msg-fresh-12] saved=present err=",
    )
    .unwrap();
}
