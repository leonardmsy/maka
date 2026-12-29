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
use maka_mock_ai::{TurnEvent, TurnHandle};
use sha2::{Digest, Sha256};

const BINDING_MODEL: &str = "claude-haiku-5-5";
const BUDGET_MODEL: &str = "claude-haiku-4-5";
const COVERED_INPUT: &str = "amber-covered-input";
const COVERED_ANSWER: &str = "amber-covered-answer";
const LATER_INPUT: &str = "amber-later-input";
const SUMMARY_PROMPT: &str = "amber-fixture-compaction-prompt";
const CHECKPOINT: &str = "amber-reusable-checkpoint";

fn conversation(mut value: Value) -> Value {
    match &mut value {
        Value::Object(fields) => {
            fields.remove("cache_control");
            fields
                .values_mut()
                .for_each(|field| *field = conversation(field.take()));
        }
        Value::Array(items) => {
            items.retain(|item| item["type"] != "thinking");
            items
                .iter_mut()
                .for_each(|item| *item = conversation(item.take()));
        }
        _ => {}
    }
    value
}

fn thinking_signature(body: &Value, earlier_messages: &[Value]) -> String {
    let bound = conversation(json!([body["system"], body["tools"], earlier_messages]));
    hex::encode(Sha256::digest(bound.to_string()))
}

struct ClaudePost {
    body: Value,
    handle: TurnHandle,
}

impl ClaudePost {
    async fn next(posts: &mut mpsc::Receiver<TurnHandle>, phase: &str) -> Self {
        let handle = tokio::time::timeout(Duration::from_secs(20), posts.recv())
            .await
            .unwrap_or_else(|_| panic!("model request missing during {phase}"))
            .unwrap();
        let post = Self {
            body: handle.request.raw_body.clone(),
            handle,
        };
        post.assert_thinking_is_replayable(phase);
        post
    }

    fn messages(&self) -> &[Value] {
        self.body["messages"].as_array().unwrap()
    }

    fn assert_thinking_is_replayable(&self, phase: &str) {
        if self.body["model"] == BUDGET_MODEL {
            return self.assert_open_turn_starts_with_thinking(phase);
        }
        for (index, message) in self.messages().iter().enumerate() {
            for block in message["content"].as_array().into_iter().flatten() {
                if block["type"] == "thinking" {
                    assert_eq!(
                        block["signature"],
                        thinking_signature(&self.body, &self.messages()[..index]),
                        "Claude rejects the {phase}: thinking came from another conversation: {}",
                        self.body
                    );
                }
            }
        }
    }

    fn assert_open_turn_starts_with_thinking(&self, phase: &str) {
        let is_tool_result = |block: &Value| block["type"] == "tool_result";
        let open_turn = self
            .messages()
            .rsplit(|message| {
                message["role"] == "user"
                    && !message["content"]
                        .as_array()
                        .is_some_and(|blocks| blocks.iter().all(is_tool_result))
            })
            .next()
            .unwrap();
        if let Some(message) = open_turn.first() {
            assert_eq!(
                message["content"][0]["type"], "thinking",
                "Claude stops thinking after the {phase}: {}",
                self.body
            );
        }
    }

    fn contains(&self, text: &str) -> bool {
        self.body["messages"].to_string().contains(text)
    }

    fn replayed_thinking(&self) -> usize {
        self.messages()
            .iter()
            .flat_map(|message| message["content"].as_array().into_iter().flatten())
            .filter(|block| block["type"] == "thinking")
            .count()
    }

    fn thinking_turn(&self) -> TurnPlan {
        TurnPlan::new().push(TurnEvent::Reasoning {
            text: "Considering the request.".into(),
            chunk_chars: 0,
            signature: Some(thinking_signature(&self.body, self.messages())),
            encrypted_content: None,
        })
    }

    fn answer(self, text: &str) {
        let turn = self
            .thinking_turn()
            .push_text(text)
            .with_usage(Usage::new(100, 10))
            .finish(FinishReason::Stop);
        self.handle.send_plan(turn);
    }

    fn call_shell(self, call_id: &str, command: &str, input_tokens: u64) {
        let turn = self
            .thinking_turn()
            .push_tool_call(
                call_id,
                "Shell",
                json!({"command": command, "login": false}),
            )
            .with_usage(Usage::new(input_tokens, 10))
            .finish(FinishReason::ToolCalls);
        self.handle.send_plan(turn);
    }
}

struct Chat {
    client: Client,
    session: String,
    connection: Value,
    model: &'static str,
}

impl Chat {
    async fn send(&self, message: &str) -> Value {
        let sent = call(
            &self.client,
            "agent",
            "send",
            json!({"sessionId": self.session, "message": message, "attachments": [], "delivery": "queue"}),
            Attachments::new(),
        )
        .await;
        assert!(
            matches!(sent["kind"].as_str(), Some("started" | "queued")),
            "{sent}"
        );
        json!({"kind": "message", "messageId": sent["messageId"]})
    }

    async fn compact(&self) -> Value {
        let compacted = call(
            &self.client,
            "agent",
            "compact",
            json!({
                "sessionId": self.session,
                "model": {"connectionId": self.connection, "modelId": self.model},
                "thinkingLevel": null, "prompt": null,
            }),
            Attachments::new(),
        )
        .await;
        assert_eq!(compacted["kind"], "started", "{compacted}");
        json!({"kind": "run", "runId": compacted["execution"]["runId"]})
    }

    async fn completed(&self, target: Value) {
        work(&self.client, &self.session, target, Some("completed")).await;
    }
}

async fn open_chat(client: Client, sandbox: &Sandbox, base: &str, model: &'static str) -> Chat {
    let catalog = call(
        &client,
        "settings",
        "connections",
        json!({"kind":"start"}),
        Attachments::new(),
    )
    .await;
    let created = call(
        &client,
        "settings",
        "create",
        json!({
            "expectedCatalogRevision": catalog["revision"],
            "connection": {
                "slug": "bound-thinking", "name": "Bound thinking loopback",
                "provider": {"packageId":"maka.providers","entryId":"maka.providers","scope":"profile","name":"anthropic"},
                "configuration": {"baseUrl": base}, "enabled": true, "enabledModelIds": [model],
                "modelOverrides": {(model): {"codeMode": false, "apiProtocol": "anthropic-messages", "contextWindow": 60_000, "inputLimit": 60_000}}
            }
        }),
        Attachments::new(),
    )
    .await;
    assert_eq!(created["kind"], "committed", "{created}");
    let connection = created["connection"]["connectionId"].clone();
    let detail = call(
        &client,
        "settings",
        "connection",
        json!({"connectionId": connection}),
        Attachments::new(),
    )
    .await;
    let secret: Arc<dyn ReadResource> = Arc::new(FixtureKey);
    let saved = call(
        &client,
        "settings",
        "saveCredential",
        json!({"expected": detail["target"], "expectedCredential": null}),
        Attachments::from([("secret".into(), secret)]),
    )
    .await;
    assert_eq!(saved["kind"], "saved", "{saved}");
    let created = call(
        &client,
        "agent",
        "create",
        json!({
            "title": "Bound thinking", "automaticTitle": false, "labels": [], "tools": ["Shell"],
            "workspace": {"kind": "directory", "path": sandbox.workspace},
            "backend": {"kind": "model", "connectionId": connection, "modelId": model, "thinkingLevel": null}
        }),
        Attachments::new(),
    )
    .await;
    assert_eq!(created["kind"], "created", "{created}");
    let session = created["session"]["id"].as_str().unwrap().to_owned();
    let metadata = call(
        &client,
        "agent",
        "compactionPrompt",
        json!({"sessionId": session}),
        Attachments::new(),
    )
    .await;
    let updated = call(
        &client,
        "agent",
        "setCompactionPrompt",
        json!({"sessionId": session, "expectedRevision": metadata["revision"], "prompt": SUMMARY_PROMPT}),
        Attachments::new(),
    )
    .await;
    assert_eq!(updated["kind"], "committed", "{updated}");
    Chat {
        client,
        session,
        connection,
        model,
    }
}

#[derive(Clone, Copy)]
enum Compaction {
    Requested,
    Background,
}

async fn exercise(compaction: Compaction, model: &'static str) {
    let kept_thinking = usize::from(model == BUDGET_MODEL);
    let sandbox = Sandbox::new().await.unwrap();
    let mut server = MockAiBuilder::new()
        .control(ControlPlaneConfig {
            models: vec![ModelEntry::simple(model)],
            ..Default::default()
        })
        .interactive(16)
        .start()
        .await
        .unwrap();
    let base = server.base_url();
    let mut posts = server.take_interactive_rx().unwrap();
    let mut host = Host::spawn(&sandbox).unwrap();
    let result = AssertUnwindSafe(tokio::time::timeout(Duration::from_secs(100), async {
        let (client, _) = host.ready().await.unwrap();
        let mut chat = open_chat(client, &sandbox, &base, model).await;
        let first = chat.send(COVERED_INPUT).await;
        let post = ClaudePost::next(&mut posts, "first turn").await;
        let thinking_since_checkpoint = match compaction {
            Compaction::Requested => {
                post.answer(COVERED_ANSWER);
                chat.completed(first).await;
                let compacted = chat.compact().await;
                finish_summary_after_repair(&mut posts).await;
                chat.completed(compacted).await;
                0
            }
            Compaction::Background => {
                post.call_shell("covered-shell", "printf covered-output", 44_000);
                let a = ClaudePost::next(&mut posts, "concurrent step or summary").await;
                let b = ClaudePost::next(&mut posts, "concurrent step or summary").await;
                let (summary, step) = if a.contains(SUMMARY_PROMPT) {
                    (a, b)
                } else {
                    (b, a)
                };
                assert!(summary.contains(SUMMARY_PROMPT), "{}", summary.body);
                step.call_shell("kept-shell", "printf kept-output", 52_000);
                summary.answer(CHECKPOINT);
                let adopting = ClaudePost::next(&mut posts, "step after adoption").await;
                assert!(adopting.contains(CHECKPOINT), "{}", adopting.body);
                assert!(adopting.contains("kept-output"), "{}", adopting.body);
                adopting.call_shell("later-shell", "printf later-output", 100);
                let step = ClaudePost::next(&mut posts, "second step after adoption").await;
                assert_eq!(step.replayed_thinking(), kept_thinking + 1, "{}", step.body);
                step.answer("Done after the background compaction.");
                chat.completed(first).await;
                kept_thinking + 2
            }
        };
        host.quit(&mut chat.client).await.unwrap();
        host.cleanup().await.unwrap();
        host = Host::spawn(&sandbox).unwrap();
        (chat.client, _) = host.ready().await.unwrap();
        let later = chat.send(LATER_INPUT).await;
        let post = ClaudePost::next(&mut posts, "turn after compaction").await;
        assert!(post.contains(CHECKPOINT), "{}", post.body);
        assert_eq!(
            post.replayed_thinking(),
            thinking_since_checkpoint,
            "{}",
            post.body
        );
        post.answer("Still here.");
        chat.completed(later).await;
        host.quit(&mut chat.client).await.unwrap();
    }))
    .catch_unwind()
    .await;
    server.shutdown().await;
    host.cleanup().await.unwrap();
    match result {
        Ok(result) => result.expect("bounded compaction with bound thinking"),
        Err(panic) => std::panic::resume_unwind(panic),
    }
}

async fn finish_summary_after_repair(posts: &mut mpsc::Receiver<TurnHandle>) {
    let summary = ClaudePost::next(posts, "summary").await;
    assert!(summary.contains(SUMMARY_PROMPT), "{}", summary.body);
    assert!(summary.contains(COVERED_ANSWER), "{}", summary.body);
    summary
        .handle
        .reply_tool_call("summary-shell", "Shell", json!({"command": "true"}));
    ClaudePost::next(posts, "summary repair")
        .await
        .answer(CHECKPOINT);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn requested_compaction_never_replays_thinking_claude_would_reject() {
    exercise(Compaction::Requested, BINDING_MODEL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_compaction_never_replays_thinking_claude_would_reject() {
    exercise(Compaction::Background, BINDING_MODEL).await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn background_compaction_keeps_the_thinking_a_budget_model_needs() {
    exercise(Compaction::Background, BUDGET_MODEL).await;
}
