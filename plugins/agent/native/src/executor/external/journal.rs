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

use super::*;
use maka_agent_facts::durable::RunId;
use maka_host_runtime::storage::Storage;
use maka_plugin_core::storage::{Data, Mutation, Store};
use maka_process::isolated::{Descriptor, SnapshotProof, TaskOwner};

pub(super) struct InstructionUpdate {
    digest: String,
    pub text: String,
}

pub(crate) const EXTERNAL_COMPACTION_MIN_DROP_TOKENS: u64 = 8_000;

pub(crate) fn is_compaction_cliff(prev_used: u64, curr_used: u64) -> bool {
    curr_used > 0
        && prev_used >= EXTERNAL_COMPACTION_MIN_DROP_TOKENS
        && curr_used < prev_used / 2
        && prev_used.saturating_sub(curr_used) >= EXTERNAL_COMPACTION_MIN_DROP_TOKENS
}

pub(crate) fn runtime_uses_cliff_fallback(runtime: &ExternalRuntime) -> bool {
    // Claude Code emits explicit JSONL compact_boundary/microcompact_boundary events;
    // heuristic cliff fallback would risk triggering an expensive false-positive bootstrap turn.
    !matches!(runtime, ExternalRuntime::Native(NativeRuntime::Claude))
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub(crate) struct ContextCompactionObservation {
    pub(crate) min_used: Option<u64>,
    pub(crate) peak_used: u64,
    pub(crate) final_used: u64,
    pub(crate) intra_turn_cliff: bool,
    pub(crate) native_compacted: bool,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) enum NextContextBaseline {
    Keep,
    Clear,
    Set(u64),
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct ContextCompactionDecision {
    pub(crate) compacted: bool,
    pub(crate) next_last_context_used: NextContextBaseline,
}

impl ContextCompactionObservation {
    pub(crate) fn record_usage(&mut self, used: u64) {
        if used == 0 {
            return;
        }
        if is_compaction_cliff(self.peak_used, used) {
            self.intra_turn_cliff = true;
            self.peak_used = used;
        } else {
            self.peak_used = self.peak_used.max(used);
        }
        self.min_used = Some(self.min_used.map_or(used, |min| min.min(used)));
        self.final_used = used;
    }

    pub(crate) fn record_native_compaction(&mut self) {
        self.native_compacted = true;
        // Sever pre-compaction readings so a post-compaction zero/absent usage
        // cannot write the stale high-water mark back as the new baseline.
        self.final_used = 0;
        self.peak_used = 0;
    }

    pub(crate) fn settle(
        &self,
        prev_used: Option<u64>,
        allow_cliff: bool,
        completed: bool,
    ) -> ContextCompactionDecision {
        if !completed {
            return if self.native_compacted {
                ContextCompactionDecision {
                    compacted: true,
                    next_last_context_used: NextContextBaseline::Clear,
                }
            } else {
                ContextCompactionDecision {
                    compacted: false,
                    next_last_context_used: NextContextBaseline::Keep,
                }
            };
        }
        let cliff = allow_cliff
            && (self.intra_turn_cliff
                || prev_used
                    .zip(self.min_used)
                    .is_some_and(|(prev, min)| is_compaction_cliff(prev, min)));
        let compacted = self.native_compacted || cliff;
        let next_last_context_used = if self.final_used > 0 {
            NextContextBaseline::Set(self.final_used)
        } else if compacted {
            NextContextBaseline::Clear
        } else {
            NextContextBaseline::Keep
        };
        ContextCompactionDecision {
            compacted,
            next_last_context_used,
        }
    }
}

#[derive(Default, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct Session {
    native_session: Option<String>,
    instructions_digest: Option<String>,
    last_delivered_run: Option<RunId>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_context_used: Option<u64>,
}

/// The session checkpoint follows the native conversation. Task bindings still
/// identify exactly one original execution for recovery.
pub(super) struct ProtocolSession {
    session: Session,
    storage: Storage,
    key: String,
    revision: Option<u64>,
    run: RunId,
    observation: runtime::Observation,
    command_basis: String,
    resource: Descriptor,
    snapshot: Option<SnapshotProof>,
    deferred_history_delivery: Option<history::ExternalHistoryDelivery>,
    session_replaced: bool,
}
impl ProtocolSession {
    pub async fn load(
        storage: Storage,
        request: &Request,
        binding: Arc<dyn TaskBinding>,
        command_basis: String,
        owner: &TaskOwner,
        raw: CancellationToken,
    ) -> Result<Self, Error> {
        let key = format!(
            "native-session/{}",
            hex::encode(Sha256::digest(
                serde_json::to_vec(&(
                    &request.conversation_key,
                    &request.settings.runtime,
                    &command_basis
                ))
                .map_err(persistence)?,
            ))
        );
        let record = storage.read(key.clone()).await.map_err(persistence)?;
        let revision = record.as_ref().map(|record| record.revision);
        let session = match record.and_then(|record| record.data.value().cloned()) {
            Some(record) => serde_json::from_value(record).map_err(persistence)?,
            None => Session::default(),
        };
        Ok(Self {
            session,
            storage,
            key,
            revision,
            run: request.execution.run_id,
            observation: runtime::Observation::new(binding, raw),
            command_basis,
            resource: owner.descriptor(),
            snapshot: owner.snapshot().cloned(),
            deferred_history_delivery: None,
            session_replaced: false,
        })
    }
    #[cfg(test)]
    pub(super) fn for_test(
        storage: Storage,
        binding: Arc<dyn TaskBinding>,
        raw: CancellationToken,
        native_session: Option<String>,
        dir: PathBuf,
    ) -> Self {
        Self {
            session: Session {
                native_session,
                instructions_digest: None,
                last_delivered_run: None,
                last_context_used: None,
            },
            storage,
            key: "native-session/test".into(),
            revision: None,
            run: RunId::new(),
            observation: runtime::Observation::new(binding, raw),
            command_basis: "test-basis".into(),
            resource: Descriptor { resource_ref: dir },
            snapshot: None,
            deferred_history_delivery: None,
            session_replaced: false,
        }
    }
    pub fn observation(&self) -> runtime::Observation {
        self.observation.clone()
    }
    pub async fn closed(&self, outcome: Outcome) -> Result<(), Error> {
        self.observation.closed(outcome).await
    }
    pub fn run_id(&self) -> RunId {
        self.run
    }
    pub fn defer_delivery_until_completion(&mut self, delivery: history::ExternalHistoryDelivery) {
        self.deferred_history_delivery = Some(delivery);
    }
    pub async fn bind_task(&mut self, task: NativeTask) -> Result<(), Error> {
        self.bind_task_record(task).await?;
        if self.deferred_history_delivery.is_some() {
            // History was delivered as a task-scoped resource URI; persist
            // `native_session` so resume stays on the same thread, and defer
            // advancing `last_delivered_run` until the turn completes cleanly.
            self.persist_session().await
        } else {
            self.confirm_delivery().await
        }
    }
    pub async fn persist_session(&mut self) -> Result<(), Error> {
        self.revision = Some(self.save(&self.session).await?);
        Ok(())
    }
    pub async fn confirm_deferred_delivery(&mut self) -> Result<(), Error> {
        if self
            .deferred_history_delivery
            .as_ref()
            .is_some_and(history::ExternalHistoryDelivery::should_confirm_on_completion)
        {
            self.confirm_delivery().await?;
        }
        Ok(())
    }
    pub async fn bind_task_record(&mut self, task: NativeTask) -> Result<(), Error> {
        self.observation
            .binding
            .bound(NativeBinding {
                adapter_version: match task {
                    NativeTask::AntigravityAcp { .. } => LIVE_TURN_USAGE_VERSION,
                    NativeTask::CustomAcp { .. } => SESSION_TITLE_VERSION,
                    NativeTask::Codex { .. } => CONTEXT_VERSION,
                    _ => PRESENTATION_VERSION,
                },
                command_basis: self.command_basis.clone(),
                resource: self.resource.clone(),
                snapshot: self.snapshot.clone(),
                task,
            })
            .await
    }
    pub async fn confirm_delivery(&mut self) -> Result<(), Error> {
        self.session.last_delivered_run = Some(self.run);
        self.revision = Some(self.save(&self.session).await?);
        Ok(())
    }
    pub fn last_delivered_run(&self) -> Option<RunId> {
        self.session.last_delivered_run
    }
    pub fn has_delivered_instructions(&self) -> bool {
        self.session.instructions_digest.is_some()
    }
    pub fn instruction_update(&self, instructions: Option<&str>) -> Option<InstructionUpdate> {
        let digest = instruction_digest(instructions);
        if self.session.instructions_digest.as_deref() == Some(digest.as_str())
            || (instructions.is_none() && self.session.instructions_digest.is_none())
        {
            return None;
        }
        let text = instruction_text(instructions);
        Some(InstructionUpdate { digest, text })
    }
    pub async fn confirm_instructions(&mut self, update: InstructionUpdate) -> Result<(), Error> {
        self.session.instructions_digest = Some(update.digest);
        self.revision = Some(self.save(&self.session).await?);
        Ok(())
    }
    pub fn native_session(&self) -> Option<&str> {
        self.session.native_session.as_deref()
    }
    pub fn opened(&mut self, id: String) -> Result<(), Error> {
        if self.native_session().is_some_and(|previous| previous != id) {
            return Err(Error::Invalid(
                "External agent changed this task's native session".into(),
            ));
        }
        self.session.native_session = Some(id);
        Ok(())
    }
    pub fn replace_session(&mut self, id: String) {
        self.session.native_session = Some(id);
        self.session.instructions_digest = None;
        self.session.last_context_used = None;
        self.session_replaced = true;
    }

    pub fn was_session_replaced(&self) -> bool {
        self.session_replaced
    }

    pub async fn observe_context_compaction(
        &mut self,
        observation: ContextCompactionObservation,
        allow_cliff: bool,
        completed: bool,
    ) -> Result<bool, Error> {
        let decision = observation.settle(self.session.last_context_used, allow_cliff, completed);
        let mut changed = false;
        if decision.compacted && self.session.instructions_digest.is_some() {
            self.session.instructions_digest = None;
            changed = true;
        }
        match decision.next_last_context_used {
            NextContextBaseline::Keep => {}
            NextContextBaseline::Clear => {
                if self.session.last_context_used.take().is_some() {
                    changed = true;
                }
            }
            NextContextBaseline::Set(used) => {
                if self.session.last_context_used != Some(used) {
                    self.session.last_context_used = Some(used);
                    changed = true;
                }
            }
        }
        if changed {
            self.revision = Some(self.save(&self.session).await?);
        }
        Ok(decision.compacted)
    }
    async fn save(&self, session: &Session) -> Result<u64, Error> {
        let receipt = self
            .storage
            .batch(vec![Mutation {
                key: self.key.clone(),
                expected_revision: self.revision,
                data: Data::Present(serde_json::to_value(session).map_err(persistence)?),
            }])
            .await
            .map_err(persistence)?;
        receipt
            .first()
            .map(|record| record.revision)
            .ok_or_else(|| {
                Error::Persistence("External agent session checkpoint receipt missing".into())
            })
    }
}

pub(super) fn instruction_text(instructions: Option<&str>) -> String {
    match instructions {
            Some(text) => format!("These are the current Maka instructions. They replace all earlier Maka instruction blocks; do not retain superseded Maka instructions.\n\n{text}"),
            None => "The previous Maka instruction blocks are now cleared. Do not apply their instructions to subsequent requests. Continue following your native system instructions and the user's requests.".into(),
        }
}
fn instruction_digest(instructions: Option<&str>) -> String {
    let mut digest = Sha256::new();
    digest.update([u8::from(instructions.is_some())]);
    if let Some(text) = instructions {
        digest.update(text.as_bytes());
    }
    hex::encode(digest.finalize())
}

fn persistence(error: impl std::fmt::Display) -> Error {
    Error::Persistence(error.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn observe_steps(steps: &[u64]) -> ContextCompactionObservation {
        let mut obs = ContextCompactionObservation::default();
        for &used in steps {
            obs.record_usage(used);
        }
        obs
    }

    #[test]
    fn context_usage_cliff_drop_and_mid_turn_rebound_trigger_resync() {
        assert!(
            !observe_steps(&[14_000])
                .settle(Some(10_000), true, true)
                .compacted
        );
        assert!(
            !observe_steps(&[13_000])
                .settle(Some(20_000), true, true)
                .compacted
        );
        assert!(
            !observe_steps(&[4_000])
                .settle(Some(10_000), true, true)
                .compacted
        );

        let cross = observe_steps(&[8_000]).settle(Some(24_000), true, true);
        assert!(cross.compacted);
        assert_eq!(
            cross.next_last_context_used,
            NextContextBaseline::Set(8_000)
        );

        let mid_rebound = observe_steps(&[110_000, 160_000, 45_000, 68_000, 95_000]).settle(
            Some(100_000),
            true,
            true,
        );
        assert!(mid_rebound.compacted);
        assert_eq!(
            mid_rebound.next_last_context_used,
            NextContextBaseline::Set(95_000)
        );

        let cross_rebound = observe_steps(&[30_000, 75_000]).settle(Some(120_000), true, true);
        assert!(cross_rebound.compacted);
        assert_eq!(
            cross_rebound.next_last_context_used,
            NextContextBaseline::Set(75_000)
        );
    }

    #[test]
    fn failed_turn_preserves_baseline_unless_native_compaction_occurred() {
        let failed_low = observe_steps(&[5_000]).settle(Some(120_000), true, false);
        assert!(!failed_low.compacted);
        assert_eq!(failed_low.next_last_context_used, NextContextBaseline::Keep);

        let empty_completed = observe_steps(&[0]).settle(Some(120_000), true, true);
        assert!(!empty_completed.compacted);
        assert_eq!(
            empty_completed.next_last_context_used,
            NextContextBaseline::Keep
        );

        let mut failed_native = observe_steps(&[120_000]);
        failed_native.record_native_compaction();
        let decided = failed_native.settle(Some(120_000), true, false);
        assert!(decided.compacted);
        assert_eq!(decided.next_last_context_used, NextContextBaseline::Clear);
    }

    #[test]
    fn claude_runtime_uses_native_events_without_cliff_fallback() {
        assert!(!runtime_uses_cliff_fallback(&ExternalRuntime::Native(
            NativeRuntime::Claude
        )));
        assert!(runtime_uses_cliff_fallback(&ExternalRuntime::Native(
            NativeRuntime::Codex
        )));
        assert!(runtime_uses_cliff_fallback(&ExternalRuntime::Native(
            NativeRuntime::Antigravity
        )));

        let drop_only = observe_steps(&[40_000]).settle(Some(160_000), false, true);
        assert!(!drop_only.compacted);
        assert_eq!(
            drop_only.next_last_context_used,
            NextContextBaseline::Set(40_000)
        );

        let mut native_no_usage = ContextCompactionObservation::default();
        native_no_usage.record_native_compaction();
        let decided = native_no_usage.settle(Some(160_000), false, true);
        assert!(decided.compacted);
        assert_eq!(decided.next_last_context_used, NextContextBaseline::Clear);
    }

    #[test]
    fn native_compaction_severs_pre_compaction_usage_and_prevents_next_turn_double_trigger() {
        let mut obs = ContextCompactionObservation::default();
        obs.record_usage(160_000);
        obs.record_usage(0);
        obs.record_native_compaction();
        let compact_turn = obs.settle(Some(140_000), true, true);
        assert!(compact_turn.compacted);
        assert_eq!(
            compact_turn.next_last_context_used,
            NextContextBaseline::Clear
        );

        let next_turn = observe_steps(&[40_000]).settle(None, true, true);
        assert!(!next_turn.compacted);
        assert_eq!(
            next_turn.next_last_context_used,
            NextContextBaseline::Set(40_000)
        );

        let mut with_post_usage = ContextCompactionObservation::default();
        with_post_usage.record_usage(160_000);
        with_post_usage.record_native_compaction();
        with_post_usage.record_usage(45_000);
        let settled = with_post_usage.settle(Some(140_000), true, true);
        assert!(settled.compacted);
        assert_eq!(
            settled.next_last_context_used,
            NextContextBaseline::Set(45_000)
        );
    }

    #[test]
    fn instruction_digest_tracks_active_memory_changes() {
        let mut session = Session::default();
        let digest1 = instruction_digest(Some("Base\n\n[m_11111111 | 2026-12-20] Rule A"));
        session.instructions_digest = Some(digest1.clone());
        assert_eq!(
            session.instructions_digest.as_deref(),
            Some(digest1.as_str())
        );
        // Same instructions => same digest (zero resend during warm chat)
        assert_eq!(
            instruction_digest(Some("Base\n\n[m_11111111 | 2026-12-20] Rule A")),
            digest1
        );
        // Refreshed memory snapshot => different digest (triggers delta resend)
        let digest2 = instruction_digest(Some("Base\n\n[m_11111111 | 2026-12-20] Rule B"));
        assert_ne!(digest1, digest2);
    }

    #[tokio::test]
    async fn protocol_session_persists_compaction_and_tracks_replace_session() {
        use maka_event_log::{
            ROOT_MIGRATIONS, RootStore,
            root::{RootNamespaces, RootOwner},
        };

        struct DummyBinding;
        impl TaskBinding for DummyBinding {
            fn observation_retired(&self) -> CancellationToken {
                CancellationToken::new()
            }
            fn owner_stop(&self) -> CancellationToken {
                CancellationToken::new()
            }
            fn admitted_steering_batches(&self) -> BoxFuture<'_, Result<u64, Error>> {
                Box::pin(async { Ok(0) })
            }
            fn stop_requested(&self) -> BoxFuture<'_, Result<bool, Error>> {
                Box::pin(async { Ok(false) })
            }
            fn closed(&self, _: Outcome) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn cleanup(
                &self,
                _: maka_plugin_core::operation::OperationCleanup,
            ) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
            fn bound(&self, _: NativeBinding) -> BoxFuture<'_, Result<(), Error>> {
                Box::pin(async { Ok(()) })
            }
        }

        let dir = tempfile::tempdir().unwrap();
        let root_owner = Arc::new(
            RootOwner::create(
                &dir.path().join("root"),
                &RootNamespaces {
                    ownership: dir.path().join("ownership"),
                    control: dir.path().join("control"),
                },
            )
            .unwrap(),
        );
        let store = Arc::new(RootStore::open(root_owner, ROOT_MIGRATIONS).await.unwrap());
        let storage = Storage::new(
            store,
            "test/".into(),
            maka_plugin_core::storage::Namespace::new(
                "maka.agent.external",
                maka_plugin_core::scope::Scope::Profile,
            )
            .unwrap(),
        );
        let mut journal = ProtocolSession::for_test(
            storage,
            Arc::new(DummyBinding),
            CancellationToken::new(),
            Some("native-1".into()),
            dir.path().join("resource"),
        );

        let update = journal.instruction_update(Some("System rules")).unwrap();
        journal.confirm_instructions(update).await.unwrap();
        assert!(journal.has_delivered_instructions());

        assert!(
            !journal
                .observe_context_compaction(observe_steps(&[120_000]), true, true)
                .await
                .unwrap()
        );
        assert!(
            !journal
                .observe_context_compaction(observe_steps(&[5_000]), true, false)
                .await
                .unwrap()
        );
        assert_eq!(journal.session.last_context_used, Some(120_000));
        assert!(journal.has_delivered_instructions());

        assert!(
            journal
                .observe_context_compaction(observe_steps(&[160_000, 40_000, 95_000]), true, true)
                .await
                .unwrap()
        );
        assert!(!journal.has_delivered_instructions());
        assert_eq!(journal.session.last_context_used, Some(95_000));

        assert!(!journal.was_session_replaced());
        journal.replace_session("native-2".into());
        assert!(journal.was_session_replaced());
        assert_eq!(journal.native_session(), Some("native-2"));
        assert_eq!(journal.session.last_context_used, None);
        assert!(!journal.has_delivered_instructions());
    }
}
