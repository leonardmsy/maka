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
use maka_mock_ai::{MockAiBuilder, MockAiServer, TurnHandle};

async fn start_model() -> MockAiServer {
    MockAiBuilder::new()
        .interactive(1)
        .start()
        .await
        .expect("loopback model")
}

async fn seed_connection(sandbox: &Sandbox, base_url: &str) -> Result<()> {
    let settings = json!({
        "connections": [{
            "slug": "loopback", "name": "Loopback", "provider": "openai-compatible",
            "configuration": {"baseUrl": base_url}, "apiKey": "fixture-key",
            "enabled": true, "enabledModelIds": ["test-model"],
        }],
        "defaultTarget": {"slug": "loopback", "modelId": "test-model"}
    });
    let mut child = host::command(sandbox)?
        .args(["host", "init", "--settings-stdin", "--root"])
        .arg(&sandbox.root)
        .stdin(Stdio::piped())
        .kill_on_drop(true)
        .spawn()
        .map_err(|error| error.to_string())?;
    let mut stdin = child.stdin.take().ok_or("init stdin missing")?;
    stdin
        .write_all(settings.to_string().as_bytes())
        .await
        .map_err(|error| error.to_string())?;
    drop(stdin);
    let status = child.wait().await.map_err(|error| error.to_string())?;
    status
        .success()
        .then_some(())
        .ok_or_else(|| "host init failed".into())
}

async fn create_session(client: &Client, workspace: &Path, backend: Value) -> Result<Value> {
    mutate(
        client,
        "agent",
        "create",
        json!({
            "title":"Live configuration","automaticTitle":false,"labels":[],"tools":[],
            "workspace":{"kind":"directory","path":workspace},"backend":backend
        }),
    )
    .await
}

async fn start_native_run(
    client: &Client,
    workspace: &Path,
    server: &mut MockAiServer,
) -> Result<(String, Value, TurnHandle)> {
    let connections = query(client, "settings", "connections", json!({"kind":"start"})).await?;
    let connection = &connections["defaultTarget"]["connectionId"];
    let backend = json!({
        "kind":"model","connectionId":connection,"modelId":"test-model","thinkingLevel":null
    });
    let created = create_session(client, workspace, backend).await?;
    assert_eq!(created["kind"], "created", "{created}");
    let session = created["session"]["id"]
        .as_str()
        .ok_or("session id missing")?
        .to_owned();
    let sent = mutate(
        client,
        "agent",
        "send",
        json!({"sessionId":session,"message":"Keep streaming while the settings change.","delivery":"queue"}),
    )
    .await?;
    let run = delivered_run(client, &session, &sent["messageId"]).await?;
    let turn = server.next_turn().await.ok_or("model stopped")?;
    assert!(turn.delta("before ").await);
    Ok((session, run, turn))
}

async fn queue_job(client: &Client, session: &str, label: &str) -> Result<Value> {
    let job = json!({"label":label,"session":session,"title":"unused","effect":false});
    let sent = mutate(
        client,
        "agent",
        "send",
        json!({"sessionId":session,"message":format!("MAKA_EXTERNAL_CASE {job}"),"delivery":"queue"}),
    )
    .await?;
    assert_eq!(sent["kind"], "queued", "{sent}");
    Ok(sent["messageId"].clone())
}

async fn promote(client: &Client, session: &str, message: &Value) -> Result<Value> {
    let queue = query(client, "agent", "queue", json!({"sessionId":session})).await?;
    mutate(
        client,
        "agent",
        "editQueue",
        json!({
            "sessionId":session,"expectedRevision":queue["revision"],
            "edit":{"kind":"promote","messageId":message}
        }),
    )
    .await
}

async fn complete_job(controller: &Controller, label: &str) -> Result<()> {
    let ready = phase("job is ready", controller.event(label, "ready")).await?;
    let pid = ready["pid"].as_u64().ok_or("Codex PID missing")?;
    controller.send(pid, json!({"action":"complete"}))
}

async fn set_runtime(
    rig: &mut Rig,
    anchor: &mut HostClient,
    client: Client,
    runtime: &str,
    enabled: bool,
) -> Result<Client> {
    let agents = query(&client, "agent", "externalAgents", json!({"inspect":true})).await?;
    let source = query(&client, "management", "read", json!({})).await?;
    let mut path: Vec<String> =
        serde_json::from_value(agents["target"]["path"].clone()).map_err(|e| e.to_string())?;
    path.extend(["runtimes".into(), runtime.into()]);
    let changed = mutate(
        &client,
        "management",
        "configureBatch",
        json!({
            "expectedRevision": source["source"]["reference"]["revision"],
            "edits": [{
                "instance": agents["target"]["source"]["namespace"],
                "changes": [{"path": path, "value": {"kind":"boolean","value":enabled}}]
            }]
        }),
    )
    .await?;
    assert_eq!(changed["status"], "committed", "{changed}");
    client.close().await?;
    rig.clients.pop();
    observe_runtime(rig, anchor, runtime, enabled).await
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn external_runtime_changes_keep_active_runs() {
    let mut server = start_model().await;
    let mut rig = Rig::new()
        .await
        .expect("isolated Host and external fixture");
    let outcome = AssertUnwindSafe(async {
        phase(
            "seed native model",
            seed_connection(&rig.sandbox, &server.base_url()),
        )
        .await?;
        let (mut anchor, bootstrap) = phase("start Host", rig.start()).await?;
        phase(
            "enable Codex",
            rig.configure(&mut anchor, &bootstrap, "codex"),
        )
        .await?;
        bootstrap.close().await?;
        rig.clients.pop();
        let sdk = connect_sdk(&mut rig, &anchor).await?;
        let (native, native_run, turn) = phase(
            "native model streams",
            start_native_run(&sdk, &rig.sandbox.workspace, &mut server),
        )
        .await?;
        let (external, external_run) = phase(
            "Codex runs",
            launch(&sdk, &rig.sandbox.workspace, "B", "unused", false, "codex"),
        )
        .await?;
        phase("Codex turn ready", rig.controller.event("B", "ready")).await?;

        let current = phase(
            "enable Antigravity",
            set_runtime(&mut rig, &mut anchor, sdk, "antigravity", true),
        )
        .await?;
        assert!(
            turn.delta("after").await && !turn.closed_signal().is_cancelled(),
            "the settings change closed an unrelated model stream"
        );
        turn.finish().await;
        phase(
            "native run completes",
            terminal_state(&current, &native, &native_run, "completed"),
        )
        .await?;

        let steering = phase(
            "queue a message for the Codex run",
            queue_job(&current, &external, "E"),
        )
        .await?;
        let promoted = phase(
            "promote it into the run",
            promote(&current, &external, &steering),
        )
        .await?;
        assert_eq!(promoted["kind"], "committed", "{promoted}");
        phase(
            "the Codex run takes it",
            rig.controller.event("B", "steered"),
        )
        .await?;

        let followup = phase(
            "queue a Codex follow-up",
            queue_job(&current, &external, "D"),
        )
        .await?;
        let current = phase(
            "disable Codex",
            set_runtime(&mut rig, &mut anchor, current, "codex", false),
        )
        .await?;
        let codex = json!({
            "kind":"executor","selection":{"executor":"external","settings":{"runtime":"codex","model":"gpt-fixture"}}
        });
        let refused = phase(
            "refuse new Codex work",
            create_session(&current, &rig.sandbox.workspace, codex),
        )
        .await?;
        assert_eq!(refused["kind"], "rejected", "{refused}");
        let promoted = phase(
            "refuse to promote work of the disabled runtime",
            promote(&current, &external, &followup),
        )
        .await?;
        assert_eq!(
            promoted,
            json!({"kind":"rejected", "reason":"execution_changed"})
        );
        complete_job(&rig.controller, "B").await?;
        phase(
            "Codex run completes",
            terminal_state(&current, &external, &external_run, "completed"),
        )
        .await?;
        rig.controller.assert_no_interrupt("B");
        let (other, other_run, turn) = phase(
            "a later native run starts",
            start_native_run(&current, &rig.sandbox.workspace, &mut server),
        )
        .await?;
        turn.finish().await;
        phase(
            "the later native run completes",
            terminal_state(&current, &other, &other_run, "completed"),
        )
        .await?;
        let pending = query(&current, "agent", "queue", json!({"sessionId":external})).await?;
        assert_eq!(pending["entries"][0]["messageId"], followup, "{pending}");
        assert!(
            !rig.controller.events().iter().any(|e| e["job"] == "D"),
            "a disabled runtime launched queued work"
        );

        let current = phase(
            "enable Codex again",
            set_runtime(&mut rig, &mut anchor, current, "codex", true),
        )
        .await?;
        complete_job(&rig.controller, "D").await?;
        let followup_run = phase(
            "follow-up is delivered",
            delivered_run(&current, &external, &followup),
        )
        .await?;
        phase(
            "follow-up completes",
            terminal_state(&current, &external, &followup_run, "completed"),
        )
        .await?;
        current.close().await?;
        rig.clients.pop();
        phase("quit Host", rig.hosts[0].quit(&mut anchor)).await?;
        Ok::<_, String>(())
    })
    .catch_unwind()
    .await;
    let cleanup = rig.cleanup().await;
    server.shutdown().await;
    match outcome {
        Err(panic) => std::panic::resume_unwind(panic),
        Ok(Err(error)) => panic!("{error}; cleanup={cleanup:?}"),
        Ok(Ok(())) => assert!(cleanup.is_empty(), "{cleanup:?}"),
    }
}
