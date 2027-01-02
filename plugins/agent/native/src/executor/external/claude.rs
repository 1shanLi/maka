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

//! Interactive Claude Code execution and shared transcript helpers.
use super::*;

mod input;
mod interactive;
pub(super) use interactive::execute;

#[derive(Clone, Copy, PartialEq)]
enum Start {
    Interactive,
    Submitted,
}

fn model_usage(usage: &serde_json::Map<String, Value>) -> maka_agent_facts::model::ModelUsage {
    let counter = |key| usage.get(key).and_then(Value::as_u64);
    let cache_read_tokens = counter("cache_read_input_tokens");
    let cache_write_tokens = counter("cache_creation_input_tokens");
    maka_agent_facts::model::ModelUsage {
        input_tokens: counter("input_tokens").map(|uncached| {
            uncached
                .saturating_add(cache_read_tokens.unwrap_or(0))
                .saturating_add(cache_write_tokens.unwrap_or(0))
        }),
        output_tokens: counter("output_tokens"),
        reasoning_tokens: usage
            .get("output_tokens_details")
            .and_then(|details| details["thinking_tokens"].as_u64()),
        cache_read_tokens,
        cache_write_tokens,
    }
}

#[test]
fn claude_usage_counts_uncached_and_cached_input_once() {
    let usage = serde_json::json!({
        "input_tokens": 10,
        "cache_read_input_tokens": 50,
        "cache_creation_input_tokens": 20,
        "output_tokens": 30,
        "output_tokens_details": {"thinking_tokens": 12}
    });
    assert_eq!(model_usage(usage.as_object().unwrap()).total_tokens(), 110);
}

fn content_text(content: &Value) -> String {
    if let Some(text) = content.as_str() {
        return text.to_owned();
    }
    content
        .as_array()
        .into_iter()
        .flatten()
        .filter(|b| b["type"] == "text")
        .filter_map(|b| b["text"].as_str())
        .collect::<Vec<_>>()
        .join("\n")
}
