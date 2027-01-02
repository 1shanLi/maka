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

#![cfg(unix)]

use futures_util::future::BoxFuture;
use maka_agent_api::{
    contract::{HostCapabilities, WorkspaceAccess, WorkspacePermissions},
    session::{ResolvedConfiguration, StoredSessionConfiguration},
};
use maka_agent_authority::{
    computer::{NativeCallAccess, NativeCallContext, RoomResource},
    permissions::{Access, PermissionGrant},
};
use maka_agent_facts::{
    durable::{
        AuthorizationObligation, ExecutionIdentity, ModelAttemptId, RunId, RunOwner, ToolKey,
    },
    execution::CollaborationMode,
    interaction::{
        ClosureReason, HumanHandoverPromptKind, InteractionAnswer, InteractionOutcome,
        InteractionRecord, InteractionRequest, PermissionSource,
    },
    language::Language,
    read::QualifiedResourceAddress,
    tool_call::ToolCallIdentity,
    tools::{ToolCallContext, ToolError},
};
use maka_agent_ports::execution::Interactions;
use maka_capabilities::call::{Attachments, Identity};
use maka_event_log::{
    ROOT_MIGRATIONS,
    root::{RootNamespaces, RootOwner, private_directory},
    root_store::RootStore,
};
use maka_host_runtime::{
    application::{
        Context, NativeActivation, NativeContext, NativeRegistry, NativeRequest, NativeServices,
        host::{Client, Configuration, Host, LifecycleMode, LocalCall, Options},
        transport::{GATEWAY, Reply},
    },
    ipc::LocalListener,
    storage::instance_prefix,
};
use maka_packages::Package;
use maka_plugin_core::{
    composition::InstanceId,
    operation::{OperationOutcome, OperationReply, OperationResult, Receipt, RecoveryRef},
};
use maka_sandbox::Sandbox;
use serde_json::{Value, json};
use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex},
    time::Duration,
};
use tokio::sync::watch;
use tokio_util::sync::CancellationToken;
use uuid::Uuid;

const CALLER_IMPL: &str = "test.pty_handover.caller";

fn make_package(id: &str, host: Value) -> Package {
    Package::new(BTreeMap::from([(
        "maka.extension.json".into(),
        serde_json::to_vec(&json!({
            "schemaVersion": 1,
            "id": id,
            "application": { "host": host }
        }))
        .unwrap(),
    )]))
    .unwrap()
}

fn unwrap_mutation(reply: OperationReply) -> Value {
    match reply.receipt {
        Receipt::Recorded {
            outcome:
                OperationOutcome::Returned {
                    result: OperationResult::Success { value },
                },
            ..
        } => value,
        other => panic!("unexpected mutation receipt: {other:?}"),
    }
}

async fn process_call(ctx: &Context, method: &str, input: Value) -> Value {
    ctx.call("processes", 0, method.into(), input, Attachments::default())
        .unwrap()
        .await
        .unwrap()
}

async fn process_mutate(ctx: &Context, method: &str, input: Value) -> Value {
    let reply = ctx
        .mutate(
            "processes",
            0,
            method.into(),
            input,
            Uuid::new_v4(),
            json!({}),
            Attachments::default(),
        )
        .unwrap()
        .await
        .unwrap();
    unwrap_mutation(reply)
}

async fn prepare_mutation(client: &Client, method: &str, input: Value) -> LocalCall {
    let mut call = client
        .call("terminal", method.into(), input, Attachments::default())
        .await
        .unwrap();
    call.start().await.unwrap();
    let prepared = call.receive().await.unwrap();
    assert!(
        matches!(prepared, Reply::Prepared { .. }),
        "expected Prepared, got: {prepared:?}"
    );
    call
}

async fn client_query(client: &Client, method: &str, input: Value) -> Value {
    let mut call = client
        .call("terminal", method.into(), input, Attachments::default())
        .await
        .unwrap();
    call.start().await.unwrap();
    let value = match call.receive().await.unwrap() {
        Reply::Finished { result, cleanup } => {
            cleanup.unwrap();
            result.unwrap()
        }
        other => panic!("unexpected client query reply: {other:?}"),
    };
    call.close().await.unwrap();
    value
}

async fn client_mutate(client: &Client, method: &str, input: Value) -> Value {
    let mut call = prepare_mutation(client, method, input).await;
    let reply = call.confirm(json!({})).await.unwrap();
    let value = match reply {
        Reply::Mutation { reply, cleanup } => {
            cleanup.unwrap();
            unwrap_mutation(*reply)
        }
        other => panic!("unexpected client mutate reply: {other:?}"),
    };
    call.close().await.unwrap();
    value
}

#[derive(Default)]
struct InteractionStore {
    records: Mutex<BTreeMap<String, InteractionRecord>>,
}

impl InteractionStore {
    fn establish(
        &self,
        record: &InteractionRecord,
        changes: &watch::Sender<()>,
    ) -> InteractionRecord {
        let mut records = self.records.lock().unwrap();
        if let Some(existing) = records.get(&record.request_id) {
            return existing.clone();
        }
        records.insert(record.request_id.clone(), record.clone());
        let _ = changes.send(());
        record.clone()
    }

    fn read(&self, request_id: &str) -> Option<InteractionRecord> {
        self.records.lock().unwrap().get(request_id).cloned()
    }

    fn commit(
        &self,
        request_id: &str,
        outcome: InteractionOutcome,
        changes: &watch::Sender<()>,
    ) -> Result<InteractionRecord, String> {
        let mut records = self.records.lock().unwrap();
        let entry = records
            .get_mut(request_id)
            .ok_or_else(|| "interaction_missing".to_owned())?;
        if entry.outcome.is_none() {
            entry.outcome = Some(outcome);
            let _ = changes.send(());
        }
        Ok(entry.clone())
    }

    fn pending(&self) -> Vec<InteractionRecord> {
        self.records
            .lock()
            .unwrap()
            .values()
            .filter(|r| r.outcome.is_none())
            .cloned()
            .collect()
    }
}

struct HandoverAgentAccess {
    tool: ToolCallContext,
    run_owner: RunOwner,
    target: AuthorizationObligation,
    resolved: ResolvedConfiguration,
    ceiling: Sandbox,
    interactions: Arc<InteractionStore>,
    changes_tx: watch::Sender<()>,
}

impl Interactions for HandoverAgentAccess {
    fn execution(&self) -> &ExecutionIdentity {
        &self.tool.execution
    }
    fn changes(&self) -> Result<watch::Receiver<()>, String> {
        Ok(self.changes_tx.subscribe())
    }
    fn read<'a>(
        &'a self,
        request_id: &'a str,
    ) -> BoxFuture<'a, Result<Option<InteractionRecord>, String>> {
        Box::pin(async move { Ok(self.interactions.read(request_id)) })
    }
    fn establish<'a>(
        &'a self,
        record: &'a InteractionRecord,
    ) -> BoxFuture<'a, Result<InteractionRecord, String>> {
        Box::pin(async move { Ok(self.interactions.establish(record, &self.changes_tx)) })
    }
    fn commit_outcome<'a>(
        &'a self,
        request_id: &'a str,
        outcome: InteractionOutcome,
    ) -> BoxFuture<'a, Result<InteractionRecord, String>> {
        Box::pin(async move {
            self.interactions
                .commit(request_id, outcome, &self.changes_tx)
        })
    }
}

impl Access for HandoverAgentAccess {
    fn permission_request_original(&self) -> Result<Option<&RecoveryRef>, ToolError> {
        Ok(None)
    }
    fn live_configuration(&self) -> BoxFuture<'_, Result<ResolvedConfiguration, ToolError>> {
        let cfg = self.resolved.clone();
        Box::pin(async move { Ok(cfg) })
    }
    fn permission_grants<'a>(
        &'a self,
        _target: &'a AuthorizationObligation,
        _basis: &'a maka_sandbox::workspace::PermissionBasis,
        _source: PermissionSource,
    ) -> BoxFuture<'a, Result<Vec<PermissionGrant>, ToolError>> {
        Box::pin(async { Ok(vec![]) })
    }
}

impl NativeCallAccess for HandoverAgentAccess {
    fn read_joined_room<'a>(
        &'a self,
        _address: &'a QualifiedResourceAddress,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<Option<RoomResource>, ToolError>> {
        Box::pin(async { Ok(None) })
    }
    fn call(&self) -> &ToolCallContext {
        &self.tool
    }
    fn run_owner(&self) -> &RunOwner {
        &self.run_owner
    }
    fn target(&self) -> &AuthorizationObligation {
        &self.target
    }
    fn language(&self) -> Language {
        Language::default()
    }
    fn current(&self) -> BoxFuture<'_, Result<ResolvedConfiguration, ToolError>> {
        let cfg = self.resolved.clone();
        Box::pin(async move { Ok(cfg) })
    }
    fn permission_ceiling(&self) -> &Sandbox {
        &self.ceiling
    }
    fn file_approval_base(&self) -> Option<&Sandbox> {
        None
    }
    fn bind_original<'a>(
        &'a self,
        context: &'a Context,
    ) -> BoxFuture<'a, Result<RecoveryRef, ToolError>> {
        Box::pin(async move {
            context
                .operation()
                .cloned()
                .ok_or_else(|| ToolError::Failed("missing operation".into()))
        })
    }
    fn authorize_session_read<'a>(
        &'a self,
        _session_id: &'a str,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<(), ToolError>> {
        Box::pin(async { Ok(()) })
    }
    fn render_session_resource<'a>(
        &'a self,
        _session_id: &'a str,
        _through: Option<u64>,
        _before: Option<&'a str>,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<maka_agent_authority::computer::RenderedSessionResource, ToolError>>
    {
        Box::pin(async { Ok(maka_agent_authority::computer::RenderedSessionResource::default()) })
    }
    fn read_external_history<'a>(
        &'a self,
        _task_id: &'a str,
        _request: &'a maka_agent_facts::read::ReadRequest,
        _budget: usize,
        _context: &'a Context,
    ) -> BoxFuture<'a, Result<maka_agent_facts::read::ReadPage, ToolError>> {
        Box::pin(async { Err(ToolError::Failed("External history unavailable".into())) })
    }
    fn human_handover_completed<'a>(
        &'a self,
        request: &'a str,
    ) -> BoxFuture<'a, Result<InteractionRecord, ToolError>> {
        Box::pin(async move {
            self.interactions
                .commit(
                    request,
                    InteractionOutcome::HumanHandoverCompleted {
                        committed_at: maka_agent_authority::now(),
                    },
                    &self.changes_tx,
                )
                .map_err(ToolError::Failed)
        })
    }
    fn human_handover_timed_out<'a>(
        &'a self,
        request: &'a str,
    ) -> BoxFuture<'a, Result<InteractionRecord, ToolError>> {
        Box::pin(async move {
            self.interactions
                .commit(
                    request,
                    InteractionOutcome::Closure {
                        reason: ClosureReason::TimedOut,
                        committed_at: maka_agent_authority::now(),
                    },
                    &self.changes_tx,
                )
                .map_err(ToolError::Failed)
        })
    }
}

struct RpcEnv {
    dir: tempfile::TempDir,
    host: Arc<Host>,
    session_store: maka_event_log::SessionStore,
    permission_basis: maka_sandbox::workspace::PermissionBasis,
    workspace_dir: std::path::PathBuf,
    serve_stop: CancellationToken,
    serve_task: tokio::task::JoinHandle<()>,
    session_id: String,
    agent_req: Arc<NativeRequest>,
    ui: Client,
    interactions: Arc<InteractionStore>,
    changes_tx: watch::Sender<()>,
    finish_work: Box<dyn FnOnce() + Send>,
}

impl RpcEnv {
    async fn start() -> Self {
        let dir = tempfile::tempdir().unwrap();
        private_directory(dir.path()).unwrap();
        let workspace_dir = dir.path().join("workspace");
        std::fs::create_dir_all(&workspace_dir).unwrap();
        let workspace_dir = workspace_dir.canonicalize().unwrap();

        let root = Arc::new(
            RootOwner::create(
                &dir.path().join("root"),
                &RootNamespaces {
                    ownership: dir.path().join("ownership"),
                    control: dir.path().join("control"),
                },
            )
            .unwrap(),
        );
        let store = Arc::new(RootStore::open(root, ROOT_MIGRATIONS).await.unwrap());

        let terminal_contract = maka_workspace_api::terminal::contract();
        let processes_contract = maka_workspace_api::processes::contract();
        let processes_pkg = make_package(
            "maka.workspace-processes",
            json!({
                "implementation": {
                    "kind": "native",
                    "implementation": maka_workspace_api::processes::IMPLEMENTATION
                },
                "configuration": maka_workspace_api::processes::configuration_schema(),
                "imports": {},
                "exports": {
                    maka_workspace_api::processes::EXPORT: {
                        "contract": processes_contract,
                        "availability": "required"
                    },
                    maka_workspace_api::terminal::EXPORT: {
                        "contract": terminal_contract,
                        "availability": "required"
                    }
                }
            }),
        );
        let caller_pkg = make_package(
            "test.handover.caller",
            json!({
                "implementation": { "kind": "native", "implementation": CALLER_IMPL },
                "configuration": { "type": "object" },
                "exports": {},
                "imports": {
                    "processes": { "contract": processes_contract, "cardinality": { "kind": "one" } },
                    "terminal": { "contract": terminal_contract, "cardinality": { "kind": "one" } }
                }
            }),
        );
        let gateway_pkg = make_package(
            "test.handover.gateway",
            json!({
                "implementation": { "kind": "native", "implementation": GATEWAY },
                "configuration": { "type": "object" },
                "exports": {},
                "imports": {
                    "terminal": { "contract": terminal_contract, "cardinality": { "kind": "one" } }
                }
            }),
        );

        let processes_key = Uuid::new_v4();
        let caller_key = Uuid::new_v4();
        let gateway_key = Uuid::new_v4();
        let session_owner_key = Uuid::new_v4();
        let deployment = Uuid::new_v4();
        let session_owner_id = InstanceId(vec![session_owner_key]);

        let source = store
            .commit_application(
                deployment,
                0,
                serde_json::from_value(json!({
                    "instances": {
                        "processes": {
                            "key": processes_key,
                            "package": { "source": "pinned", "package": processes_pkg.application_ref() },
                            "usePackage": "host",
                            "configuration": {
                                "values": {
                                    "isolatedWorkspaces": false,
                                    "filesystem": { "default": "write", "rules": [], "denyGlobs": [] },
                                    "network": "denied",
                                    "sessionOwner": [session_owner_key]
                                }
                            }
                        },
                        "caller": {
                            "key": caller_key,
                            "package": { "source": "pinned", "package": caller_pkg.application_ref() },
                            "usePackage": "host",
                            "bindings": {
                                "processes": [{ "kind": "instance", "path": ["processes"], "export": maka_workspace_api::processes::EXPORT }],
                                "terminal": [{ "kind": "instance", "path": ["processes"], "export": maka_workspace_api::terminal::EXPORT }]
                            }
                        },
                        "gateway": {
                            "key": gateway_key,
                            "package": { "source": "pinned", "package": gateway_pkg.application_ref() },
                            "usePackage": "host",
                            "bindings": {
                                "terminal": [{ "kind": "instance", "path": ["processes"], "export": maka_workspace_api::terminal::EXPORT }]
                            }
                        }
                    }
                }))
                .unwrap(),
                vec![],
                vec![processes_pkg, caller_pkg, gateway_pkg],
            )
            .await
            .unwrap();

        let all_terminal_methods = json!([
            "list",
            "watchList",
            "read",
            "watch",
            "readDisplay",
            "readOutput",
            "watchOutput",
            "start",
            "stop",
            "acquire",
            "control",
            "release"
        ]);
        let configuration = Configuration::PublicHost {
            endpoints: serde_json::from_value(json!({
                "terminal": {
                    "consumer": [gateway_key],
                    "import": "terminal",
                    "grant": { "methods": all_terminal_methods, "recovery": true }
                }
            }))
            .unwrap(),
            product_methods: Default::default(),
        };
        store
            .select_committed_application_launch(
                source.clone(),
                serde_json::to_value(&configuration).unwrap(),
            )
            .await
            .unwrap();

        let captured_services: Arc<Mutex<Option<NativeServices>>> = Arc::new(Mutex::new(None));
        let capture_slot = captured_services.clone();
        let mut native = NativeRegistry::default();
        maka_processes_native::provide(&mut native).unwrap();
        native
            .insert(
                CALLER_IMPL.into(),
                Arc::new(move |context: NativeContext, _config: Value| {
                    let slot = capture_slot.clone();
                    Box::pin(async move {
                        *slot.lock().unwrap() = Some(context.services());
                        NativeActivation {
                            exports: Ok(BTreeMap::new()),
                            owner: Arc::new(()),
                        }
                    })
                }),
            )
            .unwrap();

        let host = Host::open_with_options(
            store.clone(),
            deployment,
            native,
            None,
            configuration,
            Options {
                lifecycle_mode: LifecycleMode::Ephemeral,
                ..Default::default()
            },
        )
        .await
        .unwrap();

        let endpoint = dir.path().join("host.sock");
        let listener = LocalListener::bind(&endpoint).unwrap();
        let serving = host.clone();
        let serve_stop = CancellationToken::new();
        let serve_stop_task = serve_stop.clone();
        let serve_task = tokio::spawn(async move {
            let _ = serving.serve_local(listener, serve_stop_task).await;
        });

        let services = captured_services
            .lock()
            .unwrap()
            .clone()
            .expect("caller native services captured");

        let sess_prefix =
            instance_prefix(&source.state_domain, source.deployment, &session_owner_id);
        let session_id = format!("{sess_prefix}{:032x}", Uuid::new_v4().as_u128());
        let binding = store
            .attach_workspace(
                "test-scope",
                &json!({ "path": workspace_dir.to_string_lossy() }),
            )
            .await
            .unwrap();
        let stored_cfg = StoredSessionConfiguration {
            incognito: false,
            parent_session_id: None,
            home_room: None,
            schedule_id: None,
            backend: None,
            applied_role: None,
            collaboration_mode: CollaborationMode::default(),
            tools: None,
            compaction_prompt: None,
            system_prompt: None,
            title: "Handover RPC".into(),
            title_is_manual: false,
            pinned: false,
            labels: vec![],
            workspace: binding,
            permissions: WorkspacePermissions {
                access: WorkspaceAccess::DangerFullAccess,
                request_permissions: false,
            },
            host_capabilities: HostCapabilities::all(),
            host_capability_ceiling: None,
            native_access_before_external: None,
            boundary_revision: 0,
        };
        let session_store = store
            .create_session(&session_id, "fp-handover-test", &stored_cfg, 1)
            .await
            .unwrap();
        let stored_record = session_store
            .get::<StoredSessionConfiguration>()
            .await
            .unwrap()
            .unwrap();
        let resolved_cfg = maka_agent_authority::permissions::resolve_session(stored_record)
            .unwrap()
            .configuration;

        let permission_basis = resolved_cfg.permission_basis();
        let (work_lease, _effects) = session_store
            .work_scope(Some(permission_basis))
            .await
            .unwrap()
            .accept(CancellationToken::new());
        let custody = work_lease.store().work_custody().unwrap();
        let execution = ExecutionIdentity {
            session_id: session_id.clone(),
            turn_id: "turn-handover".into(),
            run_id: RunId::new(),
        };
        let interactions = Arc::new(InteractionStore::default());
        let (changes_tx, _changes_rx) = watch::channel(());
        let access: Arc<dyn NativeCallAccess> = Arc::new(HandoverAgentAccess {
            tool: ToolCallContext {
                execution: execution.clone(),
                operation_id: "op-handover".into(),
                call: ToolCallIdentity::standalone("call-handover".into()),
                custody: Some(custody.clone()),
            },
            run_owner: RunOwner {
                deployment,
                namespace: session_owner_id,
            },
            target: AuthorizationObligation::Tool {
                tool: ToolKey {
                    attempt: ModelAttemptId::new(),
                    call: "call-handover".into(),
                },
            },
            resolved: resolved_cfg,
            ceiling: Sandbox::Disabled,
            interactions: interactions.clone(),
            changes_tx: changes_tx.clone(),
        });
        let agent_req = services
            .request_with_work_and_context(
                Identity::Agent {
                    execution,
                    operation_id: Some("op-handover".into()),
                },
                CancellationToken::new(),
                custody,
                Arc::new(NativeCallContext::Agent(access)),
            )
            .unwrap();
        let ui = Client::connect(&endpoint, Some(host.epoch()))
            .await
            .unwrap();

        Self {
            dir,
            host,
            session_store,
            permission_basis,
            workspace_dir,
            serve_stop,
            serve_task,
            session_id,
            agent_req: Arc::new(agent_req),
            ui,
            interactions,
            changes_tx,
            finish_work: Box::new(move || work_lease.finish()),
        }
    }

    async fn wait_for_secret_prompt(&self, proc_ref: &str) {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            let snap = process_call(&self.agent_req, "read", json!({ "ref": proc_ref })).await;
            if snap["value"]["awaitingInput"]["kind"] == "secret_prompt" {
                return;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for secret_prompt, last snapshot: {snap}"
            );
            tokio::time::sleep(Duration::from_millis(50)).await;
        }
    }

    async fn wait_for_pending_handover(&self) -> InteractionRecord {
        let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
        loop {
            if let Some(rec) = self.interactions.pending().into_iter().next() {
                return rec;
            }
            assert!(
                tokio::time::Instant::now() < deadline,
                "timed out waiting for pending HumanHandover interaction"
            );
            tokio::time::sleep(Duration::from_millis(20)).await;
        }
    }

    async fn acquire_controller(&self, proc_ref: &str) -> (LocalCall, String) {
        let mut acquire = self
            .ui
            .call(
                "terminal",
                "acquire".into(),
                json!({ "sessionId": self.session_id, "ref": proc_ref }),
                Attachments::default(),
            )
            .await
            .unwrap();
        acquire.start().await.unwrap();
        let first = acquire.receive().await.unwrap();
        let item = if matches!(first, Reply::Subscribed) {
            acquire.pull().await.unwrap()
        } else {
            first
        };
        let controller_id = match item {
            Reply::Item { value } => {
                assert_eq!(value["kind"], "completed", "{value}");
                assert_eq!(value["value"]["held"], true, "{value}");
                value["value"]["controllerId"].as_str().unwrap().to_owned()
            }
            other => panic!("expected Item from terminal.acquire, got: {other:?}"),
        };
        (acquire, controller_id)
    }

    async fn shutdown(mut self) -> tempfile::TempDir {
        (self.finish_work)();
        let _ = self.ui.close().await;
        self.serve_stop.cancel();
        self.serve_task.abort();
        let agent_req = Arc::try_unwrap(self.agent_req)
            .ok()
            .expect("sole agent_req");
        let _ = agent_req.finish().await;
        self.host.shutdown().await.unwrap();
        self.dir
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn secret_prompt_redacts_lease_replay_and_auto_completes_handover_without_leaking_password() {
    let env = RpcEnv::start().await;
    let started = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": "stty -echo; printf 'Password: '; IFS= read -r pw; stty echo; printf '\nAUTH_DONE\n'; sleep 5",
            "login": false,
            "run_in_background": true,
            "pty": true
        }),
    )
    .await;
    assert_eq!(started["kind"], "completed", "{started}");
    let proc_ref = started["value"]["ref"].as_str().unwrap().to_owned();

    env.wait_for_secret_prompt(&proc_ref).await;

    let agent_req = env.agent_req.clone();
    let handover_ref = proc_ref.clone();
    let handover_task = tokio::spawn(async move {
        process_mutate(
            &agent_req,
            "handover",
            json!({
                "ref": handover_ref,
                "timeoutMs": 10000
            }),
        )
        .await
    });

    let pending = env.wait_for_pending_handover().await;
    assert!(matches!(
        pending.request,
        InteractionRequest::HumanHandover {
            prompt_kind: HumanHandoverPromptKind::SecretPrompt,
            ..
        }
    ));

    let (mut acquire, controller_id) = env.acquire_controller(&proc_ref).await;
    let secret = "SuperSecret_ZeroLeak_42!";
    let ctrl_payload = json!({
        "controller": {
            "target": { "sessionId": env.session_id, "ref": proc_ref },
            "controllerId": controller_id
        },
        "sequence": 1,
        "input": format!("{secret}\r")
    });
    let first_write = client_query(&env.ui, "control", ctrl_payload.clone()).await;
    assert_eq!(first_write["kind"], "completed", "{first_write}");

    // Retrying the same sequence must fail because SecretPrompt redacted lease.replay (no plaintext cached).
    let retry_write = client_query(&env.ui, "control", ctrl_payload).await;
    assert_eq!(retry_write["kind"], "failed", "{retry_write}");
    assert!(
        retry_write["message"]
            .as_str()
            .unwrap_or_default()
            .contains("Secret terminal input cannot be retried"),
        "unexpected retry message: {retry_write}"
    );
    assert!(!retry_write.to_string().contains(secret));

    // Handover must settle automatically as HumanHandoverCompleted upon !ECHO -> ECHO recovery.
    let handover_result = tokio::time::timeout(Duration::from_secs(5), handover_task)
        .await
        .expect("handover timed out")
        .unwrap();
    assert_eq!(handover_result["kind"], "completed", "{handover_result}");
    assert_eq!(handover_result["value"]["handover"]["status"], "completed");
    assert_eq!(
        handover_result["value"]["handover"]["controlHeldByUser"],
        true
    );
    assert!(!handover_result.to_string().contains(secret));

    let settled = env.interactions.read(&pending.request_id).unwrap();
    assert!(matches!(
        settled.outcome,
        Some(InteractionOutcome::HumanHandoverCompleted { .. })
    ));
    assert!(!serde_json::to_string(&settled).unwrap().contains(secret));

    let _ = client_mutate(
        &env.ui,
        "release",
        json!({
            "target": { "sessionId": env.session_id, "ref": proc_ref },
            "controllerId": controller_id
        }),
    )
    .await;
    let _ = acquire.close().await;
    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": proc_ref })).await;
    let dir = env.shutdown().await;

    // Hard SQLite zero-leakage gate: open the real Root SQLite DB read-only and decode every
    // zstd/packed row in application_operations and application_intents before asserting.
    let db_path = dir.path().join("root").join("runtime-rust.sqlite");
    let conn =
        rusqlite::Connection::open_with_flags(&db_path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .expect("open runtime-rust.sqlite");

    let mut ops_stmt = conn
        .prepare("SELECT request_json, request_encoding FROM application_operations")
        .expect("prepare application_operations");
    let decoded_ops: Vec<String> = ops_stmt
        .query_map([], |row| {
            let value = row.get_ref(0)?;
            let encoding: i64 = row.get(1)?;
            Ok(
                maka_event_log::content::decode_inline_text_with_conn(&conn, value, encoding)
                    .expect("decode application_operations.request_json"),
            )
        })
        .expect("query application_operations")
        .map(|row| row.expect("read operation row"))
        .collect();
    assert!(
        decoded_ops
            .iter()
            .any(|row| row.contains(r#""method":"execute""#))
            && decoded_ops
                .iter()
                .any(|row| row.contains(r#""method":"stop""#)),
        "positive control: expected durable execute/stop rows in decoded application_operations, got {decoded_ops:?}"
    );
    for row in &decoded_ops {
        assert!(
            !row.contains(secret),
            "secret leaked into decoded application_operations: {row}"
        );
        assert!(
            !row.contains(r#""method":"control""#),
            "terminal control must not persist into application_operations: {row}"
        );
    }

    let mut intents_stmt = conn
        .prepare(
            "SELECT reference_json, reference_encoding, recovery_json, recovery_encoding FROM application_intents",
        )
        .expect("prepare application_intents");
    let intent_rows = intents_stmt
        .query_map([], |row| {
            let mut decoded = Vec::new();
            for (val_idx, enc_idx) in [(0, 1), (2, 3)] {
                let value = row.get_ref(val_idx)?;
                if !matches!(value, rusqlite::types::ValueRef::Null) {
                    let encoding: i64 = row.get(enc_idx)?;
                    decoded.push(
                        maka_event_log::content::decode_inline_text_with_conn(
                            &conn, value, encoding,
                        )
                        .expect("decode application_intents column"),
                    );
                }
            }
            Ok(decoded)
        })
        .expect("query application_intents");
    for cols in intent_rows {
        for text in cols.expect("read intent row") {
            assert!(
                !text.contains(secret),
                "secret leaked into decoded application_intents: {text}"
            );
            assert!(
                !text.contains(r#""method":"control""#),
                "terminal control must not persist into application_intents: {text}"
            );
        }
    }

    for entry in std::fs::read_dir(dir.path().join("root")).unwrap() {
        let path = entry.unwrap().path();
        if path.is_file() {
            let bytes = std::fs::read(&path).unwrap();
            assert!(
                !bytes.windows(secret.len()).any(|w| w == secret.as_bytes()),
                "secret bytes found on disk in {}",
                path.display()
            );
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handover_soft_timeout_settles_timed_out_and_preserves_live_pty() {
    let env = RpcEnv::start().await;
    let started = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": "stty -echo; printf 'Password: '; IFS= read -r pw; stty echo; printf '\nPRESERVED_ALIVE\n'; sleep 5",
            "login": false,
            "run_in_background": true,
            "pty": true
        }),
    )
    .await;
    assert_eq!(started["kind"], "completed", "{started}");
    let proc_ref = started["value"]["ref"].as_str().unwrap().to_owned();
    env.wait_for_secret_prompt(&proc_ref).await;

    let handover_result = process_mutate(
        &env.agent_req,
        "handover",
        json!({
            "ref": proc_ref,
            "reason": "Enter sudo password",
            "timeoutMs": 250
        }),
    )
    .await;
    assert_eq!(handover_result["kind"], "completed", "{handover_result}");
    assert_eq!(
        handover_result["value"]["handover"]["status"],
        "handover_timed_out"
    );
    assert_eq!(handover_result["value"]["status"], "running");

    let req_id = handover_result["value"]["handover"]["requestId"]
        .as_str()
        .unwrap();
    let settled = env.interactions.read(req_id).unwrap();
    assert!(matches!(
        settled.outcome,
        Some(InteractionOutcome::Closure {
            reason: ClosureReason::TimedOut,
            ..
        })
    ));

    assert_eq!(
        handover_result["value"]["handover"]["controlHeldByUser"],
        false
    );
    assert_eq!(
        handover_result["value"]["awaitingInput"]["kind"],
        "secret_prompt"
    );

    // Verify PTY was NOT killed: human can still enter password later and continue the exact process.
    let (mut acquire, controller_id) = env.acquire_controller(&proc_ref).await;
    let write_res = client_query(
        &env.ui,
        "control",
        json!({
            "controller": {
                "target": { "sessionId": env.session_id, "ref": proc_ref },
                "controllerId": controller_id
            },
            "sequence": 1,
            "input": "late-password\r"
        }),
    )
    .await;
    assert_eq!(write_res["kind"], "completed", "{write_res}");

    let deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snap = process_call(&env.agent_req, "read", json!({ "ref": proc_ref })).await;
        if snap["value"]["output"]["screen"]
            .as_str()
            .is_some_and(|s| s.contains("PRESERVED_ALIVE"))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "preserved PTY did not finish after late input: {snap}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    let _ = client_mutate(
        &env.ui,
        "release",
        json!({
            "target": { "sessionId": env.session_id, "ref": proc_ref },
            "controllerId": controller_id
        }),
    )
    .await;
    let _ = acquire.close().await;
    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": proc_ref })).await;
    let _dir = env.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handover_explicit_confirm_settles_completed() {
    let env = RpcEnv::start().await;
    let started = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": "printf 'Complete browser 2FA\n'; sleep 10",
            "login": false,
            "run_in_background": true,
            "pty": true
        }),
    )
    .await;
    assert_eq!(started["kind"], "completed", "{started}");
    let proc_ref = started["value"]["ref"].as_str().unwrap().to_owned();

    let agent_req = env.agent_req.clone();
    let handover_ref = proc_ref.clone();
    let handover_task = tokio::spawn(async move {
        process_mutate(
            &agent_req,
            "handover",
            json!({
                "ref": handover_ref,
                "reason": "Complete 2FA login",
                "timeoutMs": 10000
            }),
        )
        .await
    });

    let pending = env.wait_for_pending_handover().await;
    assert!(matches!(
        pending.request,
        InteractionRequest::HumanHandover {
            prompt_kind: HumanHandoverPromptKind::ExplicitHandover,
            ..
        }
    ));

    let answer = InteractionAnswer::HumanHandoverConfirm {};
    assert!(answer.validate_for_request(&pending.request).is_ok());
    let outcome = answer.into_outcome(maka_agent_authority::now());
    env.interactions
        .commit(&pending.request_id, outcome, &env.changes_tx)
        .unwrap();

    let handover_result = tokio::time::timeout(Duration::from_secs(5), handover_task)
        .await
        .expect("handover timed out")
        .unwrap();
    assert_eq!(handover_result["kind"], "completed", "{handover_result}");
    assert_eq!(handover_result["value"]["handover"]["status"], "completed");
    assert_eq!(
        handover_result["value"]["handover"]["controlHeldByUser"],
        false
    );
    assert!(
        handover_result["value"].get("awaitingInput").is_none(),
        "explicit handover must be synchronously cleared before returning snapshot: {handover_result}"
    );

    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": proc_ref })).await;
    let _dir = env.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn handover_suspected_prompt_stays_writable_between_first_char_and_enter() {
    let env = RpcEnv::start().await;
    let started = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": r#"bash -c 'read -p "Continue? [y/N] " ans; printf "CONFIRMED=%s\n" "$ans"; sleep 5'"#,
            "login": false,
            "run_in_background": true,
            "pty": true
        }),
    )
    .await;
    assert_eq!(started["kind"], "completed", "{started}");
    let proc_ref = started["value"]["ref"].as_str().unwrap().to_owned();

    // Wait for Layer 2 heuristic to detect the idle confirmation prompt (~2.5s default).
    let deadline = tokio::time::Instant::now() + Duration::from_secs(8);
    loop {
        let snap = process_call(&env.agent_req, "read", json!({ "ref": proc_ref })).await;
        if snap["value"]["awaitingInput"]["kind"] == "suspected_prompt" {
            break;
        }
        assert!(
            tokio::time::Instant::now() < deadline,
            "timed out waiting for Layer 2 SuspectedPrompt: {snap}"
        );
        tokio::time::sleep(Duration::from_millis(100)).await;
    }

    // Invoke ProcessHandover WITHOUT an explicit reason (pure Layer 2 SuspectedPrompt path).
    let agent_req = env.agent_req.clone();
    let handover_ref = proc_ref.clone();
    let handover_task = tokio::spawn(async move {
        process_mutate(
            &agent_req,
            "handover",
            json!({
                "ref": handover_ref,
                "timeoutMs": 10000
            }),
        )
        .await
    });

    let pending = env.wait_for_pending_handover().await;
    assert!(matches!(
        pending.request,
        InteractionRequest::HumanHandover {
            prompt_kind: HumanHandoverPromptKind::SuspectedPrompt,
            ..
        }
    ));

    let (mut acquire, controller_id) = env.acquire_controller(&proc_ref).await;

    // First write: send "y" without Enter.
    let first = client_query(
        &env.ui,
        "control",
        json!({
            "controller": {
                "target": { "sessionId": env.session_id, "ref": proc_ref },
                "controllerId": controller_id
            },
            "sequence": 1,
            "input": "y"
        }),
    )
    .await;
    assert_eq!(first["kind"], "completed", "{first}");

    // Even after the worker consumes "y" and clears suspected_prompt, awaitingInput must
    // remain active so the UI terminal stays writable for Enter.
    tokio::time::sleep(Duration::from_millis(150)).await;
    let mid_read = client_query(
        &env.ui,
        "read",
        json!({ "sessionId": env.session_id, "ref": proc_ref }),
    )
    .await;
    assert_eq!(mid_read["kind"], "completed", "{mid_read}");
    assert!(
        mid_read["value"]["result"].get("awaitingInput").is_some(),
        "awaitingInput must stay active after first character before Enter: {mid_read}"
    );

    // Second write: send Enter and verify it reaches the PTY.
    let second = client_query(
        &env.ui,
        "control",
        json!({
            "controller": {
                "target": { "sessionId": env.session_id, "ref": proc_ref },
                "controllerId": controller_id
            },
            "sequence": 2,
            "input": "\r"
        }),
    )
    .await;
    assert_eq!(second["kind"], "completed", "{second}");

    let confirm_deadline = tokio::time::Instant::now() + Duration::from_secs(5);
    loop {
        let snap = process_call(&env.agent_req, "read", json!({ "ref": proc_ref })).await;
        if snap["value"]["output"]["screen"]
            .as_str()
            .is_some_and(|s| s.contains("CONFIRMED=y"))
        {
            break;
        }
        assert!(
            tokio::time::Instant::now() < confirm_deadline,
            "Enter did not reach PTY after first character: {snap}"
        );
        tokio::time::sleep(Duration::from_millis(50)).await;
    }

    // Confirm handover and verify awaitingInput clears synchronously.
    let answer = InteractionAnswer::HumanHandoverConfirm {};
    assert!(answer.validate_for_request(&pending.request).is_ok());
    env.interactions
        .commit(
            &pending.request_id,
            answer.into_outcome(maka_agent_authority::now()),
            &env.changes_tx,
        )
        .unwrap();

    let handover_result = tokio::time::timeout(Duration::from_secs(5), handover_task)
        .await
        .expect("handover timed out")
        .unwrap();
    assert_eq!(handover_result["kind"], "completed", "{handover_result}");
    assert_eq!(handover_result["value"]["handover"]["status"], "completed");
    assert!(
        handover_result["value"].get("awaitingInput").is_none(),
        "handover must clear awaitingInput on completion: {handover_result}"
    );

    let _ = client_mutate(
        &env.ui,
        "release",
        json!({
            "target": { "sessionId": env.session_id, "ref": proc_ref },
            "controllerId": controller_id
        }),
    )
    .await;
    let _ = acquire.close().await;
    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": proc_ref })).await;
    let _dir = env.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_list_surfaces_live_secret_prompt_without_individual_watch() {
    let env = RpcEnv::start().await;

    // Subscribe to terminal.watchList BEFORE any PTY enters !ECHO (never calling terminal.watch).
    let mut watch_list = env
        .ui
        .call(
            "terminal",
            "watchList".into(),
            json!({ "sessionId": env.session_id, "offset": 0, "humanOnly": false }),
            Attachments::default(),
        )
        .await
        .unwrap();
    watch_list.start().await.unwrap();
    let first = watch_list.receive().await.unwrap();
    if matches!(first, Reply::Subscribed) {
        let initial = watch_list.pull().await.unwrap();
        assert!(matches!(initial, Reply::Item { .. }), "{initial:?}");
    }

    // Start two background PTYs; the second enters !ECHO after a short delay.
    let first_pty = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": "printf 'WORKER_1_RUNNING\n'; sleep 10",
            "login": false,
            "run_in_background": true,
            "pty": true
        }),
    )
    .await;
    assert_eq!(first_pty["kind"], "completed", "{first_pty}");
    let first_ref = first_pty["value"]["ref"].as_str().unwrap().to_owned();

    let second_pty = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": "sleep 0.2; stty -echo; printf 'Password: '; IFS= read -r pw; stty echo; printf '\nUNLOCKED\n'; sleep 5",
            "login": false,
            "run_in_background": true,
            "pty": true
        }),
    )
    .await;
    assert_eq!(second_pty["kind"], "completed", "{second_pty}");
    let second_ref = second_pty["value"]["ref"].as_str().unwrap().to_owned();

    // Expect watchList itself to emit live awaitingInput = secret_prompt for second_ref.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let mut saw_secret_prompt = false;
    while tokio::time::Instant::now() < deadline {
        let remaining = deadline.saturating_duration_since(tokio::time::Instant::now());
        let item = match tokio::time::timeout(remaining, watch_list.pull()).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(err)) => panic!("watchList error: {err:?}"),
            Err(_) => break,
        };
        if let Reply::Item { value } = item {
            let resources = value["value"]["resources"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if resources.iter().any(|res| {
                res["result"]["ref"].as_str() == Some(second_ref.as_str())
                    && res["result"]["awaitingInput"]["kind"].as_str() == Some("secret_prompt")
            }) {
                saw_secret_prompt = true;
                break;
            }
        }
    }
    assert!(
        saw_secret_prompt,
        "terminal.watchList must surface live secret_prompt for unselected background PTY {second_ref}"
    );

    // One-shot terminal.list must also overlay live awaitingInput.
    let listed = client_query(
        &env.ui,
        "list",
        json!({ "sessionId": env.session_id, "offset": 0, "humanOnly": false }),
    )
    .await;
    assert!(
        listed["value"]["resources"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|res| {
                res["result"]["ref"].as_str() == Some(second_ref.as_str())
                    && res["result"]["awaitingInput"]["kind"].as_str() == Some("secret_prompt")
            }),
        "terminal.list must overlay live awaitingInput: {listed}"
    );

    let _ = watch_list.close().await;
    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": first_ref })).await;
    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": second_ref })).await;
    let _dir = env.shutdown().await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn watch_list_live_only_surfaces_secret_prompt_past_70_historical_runs() {
    let env = RpcEnv::start().await;

    // Seed one real finished run to obtain the exact provider prefix, then insert 70
    // finished historical ShellRun rows that sort ahead of newly spawned PTY IDs so durable
    // page 0 (64 entries) excludes the new live PTY.
    let probe = process_mutate(
        &env.agent_req,
        "execute",
        json!({ "command": "true", "login": false, "run_in_background": true }),
    )
    .await;
    assert_eq!(probe["kind"], "completed", "{probe}");
    let probe_ref = probe["value"]["ref"].as_str().unwrap();
    // Wait briefly so the probe pipe exits before checking liveOnly == 0.
    for _ in 0..40 {
        let snap = client_query(
            &env.ui,
            "list",
            json!({ "sessionId": env.session_id, "offset": 0, "humanOnly": false, "liveOnly": true }),
        )
        .await;
        if snap["value"]["total"] == 0 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(25)).await;
    }
    let probe_id = probe_ref
        .strip_prefix("maka://runtime/background-tasks/")
        .unwrap();
    let prefix_len = probe_id.rfind('_').unwrap() + 1;
    let provider_prefix = &probe_id[..prefix_len];

    let now = maka_agent_authority::now();
    for i in 0..70u32 {
        let id = format!("{provider_prefix}00000000-0000-0000-0000-{i:012x}");
        let run = maka_plugin_core::shell_run::ShellRun {
            id: id.clone(),
            session_id: env.session_id.clone(),
            source_work_id: Some("hist-work".into()),
            correlation: json!({}),
            command: format!("echo hist-{i}"),
            cwd: env.workspace_dir.to_string_lossy().into_owned(),
            visibility: maka_plugin_core::shell_run::ShellVisibility::Model,
            permissions: maka_plugin_core::shell_run::ShellPermissions {
                basis: env.permission_basis,
                sandbox: Sandbox::Disabled,
            },
            started_at: now,
            updated_at: now,
            timeout_ms: None,
            revision: 1,
            state: maka_plugin_core::shell_run::ShellState::Starting,
            output: maka_plugin_core::shell_run::ShellOutput::Pipes {
                stdout: String::new(),
                stderr: String::new(),
                latest_stream: Some(maka_plugin_core::shell_run::PipeStream::Stdout),
                stdout_truncated: false,
                stderr_truncated: false,
            },
        };
        env.session_store.create_shell_run(run).await.unwrap();
        env.session_store
            .patch_shell_run(
                &env.session_id,
                &id,
                maka_plugin_core::shell_run::ShellPatch {
                    state: Some(maka_plugin_core::shell_run::ShellState::Running),
                    updated_at: Some(now),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
        env.session_store
            .patch_shell_run(
                &env.session_id,
                &id,
                maka_plugin_core::shell_run::ShellPatch {
                    state: Some(maka_plugin_core::shell_run::ShellState::Terminal {
                        completed_at: now,
                        outcome: maka_plugin_core::shell_run::ShellOutcome::Completed,
                        observed_at: None,
                    }),
                    updated_at: Some(now),
                    ..Default::default()
                },
            )
            .await
            .unwrap();
    }

    // Subscribe to liveOnly watchList (never reads historical SQLite rows).
    let mut watch_live = env
        .ui
        .call(
            "terminal",
            "watchList".into(),
            json!({ "sessionId": env.session_id, "offset": 0, "humanOnly": false, "liveOnly": true }),
            Attachments::default(),
        )
        .await
        .unwrap();
    watch_live.start().await.unwrap();
    let first = watch_live.receive().await.unwrap();
    let initial = if matches!(first, Reply::Subscribed) {
        watch_live.pull().await.unwrap()
    } else {
        first
    };
    if let Reply::Item { value } = initial {
        assert_eq!(
            value["value"]["total"], 0,
            "liveOnly must not return finished history: {value}"
        );
        assert!(value["value"]["nextOffset"].is_null());
    } else {
        panic!("expected initial Item from liveOnly watchList, got: {initial:?}");
    }

    // Verify liveOnly watchList also receives live background pipe processes (pipes.rs live_changes).
    let live_pipe = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": "sleep 5",
            "login": false,
            "run_in_background": true,
            "pty": false
        }),
    )
    .await;
    assert_eq!(live_pipe["kind"], "completed", "{live_pipe}");
    let pipe_ref = live_pipe["value"]["ref"].as_str().unwrap().to_owned();
    let pipe_deadline = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut saw_pipe = false;
    while tokio::time::Instant::now() < pipe_deadline {
        let rem = pipe_deadline.saturating_duration_since(tokio::time::Instant::now());
        let item = match tokio::time::timeout(rem, watch_live.pull()).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(err)) => panic!("liveOnly watchList pipe error: {err:?}"),
            Err(_) => break,
        };
        if let Reply::Item { value } = item
            && value["value"]["resources"]
                .as_array()
                .into_iter()
                .flatten()
                .any(|r| r["result"]["ref"].as_str() == Some(pipe_ref.as_str()))
        {
            saw_pipe = true;
            break;
        }
    }
    assert!(
        saw_pipe,
        "liveOnly watchList must surface live pipe process {pipe_ref}"
    );
    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": pipe_ref })).await;

    // Start a live PTY that enters !ECHO; durable page 0 has 64 historical rows and hides it.
    let live_pty = process_mutate(
        &env.agent_req,
        "execute",
        json!({
            "command": "sleep 0.15; stty -echo; printf 'Password: '; IFS= read -r pw; stty echo; sleep 5",
            "login": false,
            "run_in_background": true,
            "pty": true
        }),
    )
    .await;
    assert_eq!(live_pty["kind"], "completed", "{live_pty}");
    let live_ref = live_pty["value"]["ref"].as_str().unwrap().to_owned();

    // Confirm durable page 0 really truncates before live_ref (proving page-2 pressure).
    let durable_p0 = client_query(
        &env.ui,
        "list",
        json!({ "sessionId": env.session_id, "offset": 0, "humanOnly": false }),
    )
    .await;
    assert!(
        durable_p0["value"]["nextOffset"]
            .as_u64()
            .is_some_and(|n| n > 0 && n <= 64),
        "expected durable page 0 to paginate before all 70+ rows: {durable_p0}"
    );
    assert!(
        !durable_p0["value"]["resources"]
            .as_array()
            .into_iter()
            .flatten()
            .any(|res| res["result"]["ref"].as_str() == Some(live_ref.as_str())),
        "expected durable page 0 to exclude live_ref past 70 historical rows"
    );

    // liveOnly watchList MUST surface live_ref's first !ECHO immediately with total == 1 and nextOffset == null.
    let deadline = tokio::time::Instant::now() + Duration::from_secs(6);
    let mut saw_secret = false;
    while tokio::time::Instant::now() < deadline {
        let rem = deadline.saturating_duration_since(tokio::time::Instant::now());
        let item = match tokio::time::timeout(rem, watch_live.pull()).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(err)) => panic!("liveOnly watchList error: {err:?}"),
            Err(_) => break,
        };
        if let Reply::Item { value } = item {
            assert!(value["value"]["nextOffset"].is_null());
            let resources = value["value"]["resources"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if resources.len() == 1
                && resources[0]["result"]["ref"].as_str() == Some(live_ref.as_str())
                && resources[0]["result"]["awaitingInput"]["kind"].as_str() == Some("secret_prompt")
            {
                saw_secret = true;
                break;
            }
        }
    }
    assert!(
        saw_secret,
        "liveOnly watchList must surface live PTY !ECHO even with >70 historical runs"
    );

    // Also verify: after !ECHO is already active, calling handover(timeoutMs: 250) without reason
    // publishes Host activeHandover { requestId, deadlineAt } with exact 250ms deadline AND
    // the interaction is already established before activeHandover is emitted.
    let agent_req = env.agent_req.clone();
    let handover_ref = live_ref.clone();
    let handover_task = tokio::spawn(async move {
        process_mutate(
            &agent_req,
            "handover",
            json!({
                "ref": handover_ref,
                "timeoutMs": 250
            }),
        )
        .await
    });

    let deadline2 = tokio::time::Instant::now() + Duration::from_secs(4);
    let mut saw_active_handover = false;
    while tokio::time::Instant::now() < deadline2 {
        let rem = deadline2.saturating_duration_since(tokio::time::Instant::now());
        let item = match tokio::time::timeout(rem, watch_live.pull()).await {
            Ok(Ok(reply)) => reply,
            Ok(Err(err)) => panic!("liveOnly watchList error: {err:?}"),
            Err(_) => break,
        };
        if let Reply::Item { value } = item {
            let resources = value["value"]["resources"]
                .as_array()
                .cloned()
                .unwrap_or_default();
            if let Some(res) = resources
                .iter()
                .find(|r| r["result"]["ref"].as_str() == Some(live_ref.as_str()))
                && let Some(ah) = res["result"].get("activeHandover")
                && let Some(req_id) = ah["requestId"].as_str()
                && let Some(deadline_at) = ah["deadlineAt"].as_u64()
            {
                // Interaction MUST already be established when activeHandover arrives (zero race).
                let pending = env
                    .interactions
                    .pending()
                    .into_iter()
                    .find(|rec| rec.request_id == req_id)
                    .expect(
                        "interaction must already be established when activeHandover is published",
                    );
                assert!(
                    deadline_at >= pending.created_at + 250
                        && deadline_at <= pending.created_at + 250 + 2_000,
                    "activeHandover.deadlineAt ({deadline_at}) must anchor at post-establish + 250ms (created_at={})",
                    pending.created_at
                );
                saw_active_handover = true;
                break;
            }
        }
    }
    assert!(
        saw_active_handover,
        "liveOnly watchList must publish activeHandover with exact 250ms deadline even when already in secret_prompt"
    );

    let handover_result = tokio::time::timeout(Duration::from_secs(5), handover_task)
        .await
        .expect("handover 250ms timeout")
        .unwrap();
    assert_eq!(handover_result["kind"], "completed", "{handover_result}");
    assert_eq!(
        handover_result["value"]["handover"]["status"],
        "handover_timed_out"
    );

    let _ = watch_live.close().await;
    let _ = process_mutate(&env.agent_req, "stop", json!({ "ref": live_ref })).await;
    let _dir = env.shutdown().await;
}
