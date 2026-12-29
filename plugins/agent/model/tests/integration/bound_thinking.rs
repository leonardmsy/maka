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

use maka_model::{ProviderKind, reasoning::thinking_is_bound};

#[test]
fn only_adaptive_claude_models_bind_their_thinking() {
    for (model, bound) in [
        ("claude-opus-5-6", true),
        ("claude-haiku-5-5", true),
        ("anthropic/claude-sonnet-5.5", true),
        ("claude-haiku-6", true),
        ("claude-haiku-4-5-20251001", false),
        ("anthropic/claude-haiku-4.5", false),
        ("claude-opus-4-1", false),
        ("claude-3-7-sonnet-latest", false),
        ("deepseek-v4", false),
    ] {
        assert_eq!(
            thinking_is_bound(&ProviderKind::Anthropic, model),
            bound,
            "{model}"
        );
    }
    assert!(!thinking_is_bound(
        &ProviderKind::OpenaiChatCompletions,
        "anthropic/claude-opus-5.5"
    ));
}
