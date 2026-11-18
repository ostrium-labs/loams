// Licensed to the Apache Software Foundation (ASF) under one
// or more contributor license agreements.  See the NOTICE file
// distributed with this work for additional information
// regarding copyright ownership.  The ASF licenses this file
// to you under the Apache License, Version 2.0 (the
// "License"); you may not use this file except in compliance
// with the License.  You may obtain a copy of the License at
//
//   http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing,
// software distributed under the License is distributed on an
// "AS IS" BASIS, WITHOUT WARRANTIES OR CONDITIONS OF ANY
// KIND, either express or implied.  See the License for the
// specific language governing permissions and limitations
// under the License.

//! `DescribeLogDirs` (API key 35).
//!
//! Iggy has no log directories: a partition is a stream of messages, not a set of segment files
//! under a filesystem path. This handler reports the partitions that exist under one synthetic
//! log directory, `/iggy`, with the size Iggy reports for each partition. That is enough for
//! kminion and similar exporters, which sum partition sizes per directory, without pretending
//! the gateway has a real disk layout.
//!
//! `kafka-protocol` 0.18 implements versions 1-4 of this message; v5 is not encodable by the
//! crate. The firewall advertises the same 1-4 range.

use std::collections::{HashMap, HashSet};

use bytes::Bytes;
use kafka_protocol::messages::DescribeLogDirsRequest;
use kafka_protocol::messages::TopicName;
use kafka_protocol::messages::describe_log_dirs_response::{
    DescribeLogDirsPartition, DescribeLogDirsResponse, DescribeLogDirsResult, DescribeLogDirsTopic,
};
use kafka_protocol::protocol::{Encodable, StrBytes};
use tokio::time::Instant;

use crate::auth::AuthenticatedPrincipal;
use crate::bridge::IggyBridge;
use crate::protocol::api::{
    API_KEY_DESCRIBE_LOG_DIRS, ApiVersionRange, ERROR_CLUSTER_AUTHORIZATION_FAILED,
    ERROR_INVALID_REQUEST, ERROR_NONE, ERROR_REQUEST_TIMED_OUT, GatewayState, HandleOutcome,
    REQUEST_DEADLINE,
};
use crate::protocol::bounds_guard::validate_describe_log_dirs_shape;
use crate::protocol::handlers::{
    decode_guarded, encode_message, is_supported_version, respond_or_close,
    unsupported_version_response,
};
use crate::protocol::header::response_header_version;

pub const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY_DESCRIBE_LOG_DIRS,
    min_version: 1,
    max_version: 4,
};

/// The one log directory this gateway reports. Kafka clients treat it as an opaque path.
const LOG_DIR: &str = "/iggy";

pub async fn handle(
    state: &GatewayState,
    principal: Option<&AuthenticatedPrincipal>,
    api_version: i16,
    body: Bytes,
) -> HandleOutcome {
    if !is_supported_version(API_KEY_DESCRIBE_LOG_DIRS, api_version) {
        return unsupported_version_response(API_KEY_DESCRIBE_LOG_DIRS, api_version, |version| {
            encode_error_response(version, ERROR_NONE)
        });
    }

    let request =
        match decode_guarded::<DescribeLogDirsRequest>(api_version, body, |version, body| {
            validate_describe_log_dirs_shape(version, body, state.max_frame_size)
        }) {
            Ok(request) => request,
            Err(error) => {
                // debug!, not warn!: attacker-controlled, not operator-actionable.
                tracing::debug!(%error, "Failed to decode DescribeLogDirs request");
                return respond_or_close(
                    encode_error_response(api_version, ERROR_INVALID_REQUEST),
                    "DescribeLogDirs",
                );
            }
        };

    // Kafka requires DESCRIBE on the cluster for this API, the same broker-level grant
    // `DescribeConfigs` checks for its broker resources.
    if !principal
        .is_none_or(|principal| principal.permissions_known && principal.permissions.read_servers)
    {
        return respond_or_close(
            encode_error_response(api_version, ERROR_CLUSTER_AUTHORIZATION_FAILED),
            "DescribeLogDirs",
        );
    }

    let Some(bridge) = &state.bridge else {
        // A bridge-less gateway still has to answer with a readable directory: exporters treat
        // "no directories" as a broken broker rather than an empty one.
        return respond_or_close(
            encode_response(
                api_version,
                vec![empty_result(api_version)],
                state.max_frame_size,
            ),
            "DescribeLogDirs",
        );
    };

    let response = response(describe_all(bridge, &request, api_version).await);
    let response = truncate_to_frame_budget(api_version, response, state.max_frame_size);
    respond_or_close(
        encode_message(&response, api_version, 512),
        "DescribeLogDirs",
    )
}

/// Describes the requested topics, or every topic when the request's array is null.
///
/// Kafka omits a topic or partition that does not exist rather than answering an error for it.
/// An Iggy failure is different: the caller asked for a topic it could not read, so that topic's
/// result carries the mapped error code and the other topics are still described.
async fn describe_all(
    bridge: &IggyBridge,
    request: &DescribeLogDirsRequest,
    api_version: i16,
) -> Vec<DescribeLogDirsResult> {
    let deadline = Instant::now() + REQUEST_DEADLINE;
    let requested = merge_requested_topics(request);

    let names: Vec<StrBytes> = match &requested {
        RequestedTopics::All => match bridge.list_kafka_topics().await {
            Ok(topics) => topics
                .into_iter()
                .map(|topic| StrBytes::from_string(topic.kafka_topic))
                .collect(),
            Err(error) => return vec![error_result(api_version, error.to_kafka_error_code())],
        },
        RequestedTopics::Named(topics) => topics.iter().map(|(name, _)| name.clone()).collect(),
    };

    let mut results = Vec::with_capacity(names.len());
    let mut deadline_exceeded = false;
    for name in names {
        if !deadline_exceeded && Instant::now() >= deadline {
            deadline_exceeded = true;
            tracing::warn!(
                "DescribeLogDirs deadline passed; answering remaining topics retriable instead \
                 of starting new Iggy calls"
            );
        }
        if deadline_exceeded {
            results.push(error_result(api_version, ERROR_REQUEST_TIMED_OUT));
            continue;
        }

        let filter = requested.partitions_for(&name);
        match bridge.get_kafka_topic(name.as_str()).await {
            Ok(Some(details)) => results.push(topic_result(api_version, &name, &details, filter)),
            // Kafka omits a topic that does not exist.
            Ok(None) => {}
            Err(error) => results.push(error_result(api_version, error.to_kafka_error_code())),
        }
    }
    results
}

#[derive(Debug)]
enum RequestedTopics {
    All,
    /// Requested names in first-seen order, with the union of their partition filters. An empty
    /// filter means every partition of that topic.
    Named(Vec<(StrBytes, Option<HashSet<i32>>)>),
}

impl RequestedTopics {
    fn partitions_for(&self, name: &StrBytes) -> Option<&HashSet<i32>> {
        let Self::Named(topics) = self else {
            return None;
        };
        topics
            .iter()
            .find(|(topic, _)| topic == name)
            .and_then(|(_, partitions)| partitions.as_ref())
    }
}

fn merge_requested_topics(request: &DescribeLogDirsRequest) -> RequestedTopics {
    let Some(topics) = &request.topics else {
        return RequestedTopics::All;
    };

    let mut order = Vec::with_capacity(topics.len());
    let mut merged: HashMap<String, (StrBytes, HashSet<i32>)> = HashMap::new();
    for topic in topics {
        let name = topic.topic.0.clone();
        let entry = merged.entry(name.to_string()).or_insert_with(|| {
            order.push(name.clone());
            (name, HashSet::new())
        });
        entry.1.extend(topic.partitions.iter().copied());
    }

    RequestedTopics::Named(
        order
            .into_iter()
            .filter_map(|name| {
                merged
                    .remove(name.as_str())
                    .map(|(name, partitions)| (name, Some(partitions)))
            })
            .collect(),
    )
}

fn topic_result(
    api_version: i16,
    name: &StrBytes,
    details: &iggy::prelude::TopicDetails,
    filter: Option<&HashSet<i32>>,
) -> DescribeLogDirsResult {
    let mut partitions = Vec::with_capacity(details.partitions.len());
    for partition in &details.partitions {
        let Ok(index) = i32::try_from(partition.id) else {
            continue;
        };
        if filter.is_some_and(|filter| !filter.contains(&index)) {
            continue;
        }
        partitions.push(
            DescribeLogDirsPartition::default()
                .with_partition_index(index)
                .with_partition_size(saturated_i64(partition.size.as_bytes_u64()))
                .with_offset_lag(0)
                .with_is_future_key(false),
        );
    }

    let topic = DescribeLogDirsTopic::default()
        .with_name(TopicName(name.clone()))
        .with_partitions(partitions);
    result(
        api_version,
        ERROR_NONE,
        vec![topic],
        details.size.as_bytes_u64(),
    )
}

fn empty_result(api_version: i16) -> DescribeLogDirsResult {
    result(api_version, ERROR_NONE, Vec::new(), 0)
}

fn error_result(api_version: i16, error_code: i16) -> DescribeLogDirsResult {
    result(api_version, error_code, Vec::new(), 0)
}

/// Builds one log directory result. `total_bytes` and `usable_bytes` are the same value: Iggy's
/// partition sizes are the only storage figure available, and Iggy exposes no volume capacity
/// for the synthetic directory.
fn result(
    api_version: i16,
    error_code: i16,
    topics: Vec<DescribeLogDirsTopic>,
    total_bytes: u64,
) -> DescribeLogDirsResult {
    let total = saturated_i64(total_bytes);
    let mut result = DescribeLogDirsResult::default()
        .with_error_code(error_code)
        .with_log_dir(StrBytes::from_static_str(LOG_DIR))
        .with_topics(topics);
    if api_version >= 4 {
        result = result.with_total_bytes(total).with_usable_bytes(total);
    }
    result
}

fn saturated_i64(value: u64) -> i64 {
    i64::try_from(value).unwrap_or(i64::MAX)
}

fn response(results: Vec<DescribeLogDirsResult>) -> DescribeLogDirsResponse {
    DescribeLogDirsResponse::default()
        .with_throttle_time_ms(0)
        .with_error_code(ERROR_NONE)
        .with_results(results)
}

/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_response(
    version: i16,
    results: Vec<DescribeLogDirsResult>,
    max_frame_size: usize,
) -> crate::error::Result<Bytes> {
    let response = truncate_to_frame_budget(version, response(results), max_frame_size);
    encode_message(&response, version, 512)
}

/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_error_response(version: i16, error_code: i16) -> crate::error::Result<Bytes> {
    let mut response = response(Vec::new()).with_error_code(error_code);
    if version < 3 {
        // v1-2 have no top-level error field, so the error has to live on a directory result.
        response = response.with_results(vec![error_result(version, error_code)]);
    }
    encode_message(&response, version, 128)
}

/// Keeps as many described topics as fit `max_frame_size`, dropping the rest rather than closing
/// the connection: the cluster's own topic set, not a request the client chose, is what grew the
/// response past the budget (same approach as `Metadata` and `ListGroups`).
fn truncate_to_frame_budget(
    version: i16,
    mut response: DescribeLogDirsResponse,
    max_frame_size: usize,
) -> DescribeLogDirsResponse {
    let mut dropped_topics = 0usize;
    loop {
        if frame_len(version, &response) <= max_frame_size {
            break;
        }
        let mut dropped = false;
        for result in response.results.iter_mut().rev() {
            if result.topics.pop().is_some() {
                dropped = true;
                dropped_topics += 1;
                break;
            }
        }
        if !dropped {
            if response.results.len() > 1 {
                response.results.pop();
                continue;
            }
            // A single directory result with no topics is as small as this response gets.
            break;
        }
    }
    if dropped_topics > 0 {
        tracing::warn!(
            dropped_topics,
            max_frame_size,
            "DescribeLogDirs response would exceed max_frame_size; truncating rather than closing \
             the connection"
        );
    }
    response
}

/// Header plus body, the length `send_response` writes and `read_frame` compares to
/// `max_frame_size`.
fn frame_len(version: i16, response: &DescribeLogDirsResponse) -> usize {
    let header = if response_header_version(API_KEY_DESCRIBE_LOG_DIRS, version) >= 1 {
        5
    } else {
        4
    };
    header + response.compute_size(version).unwrap_or(usize::MAX)
}

#[cfg(test)]
mod tests {
    use bytes::BytesMut;
    use kafka_protocol::messages::describe_log_dirs_request::DescribableLogDirTopic;
    use kafka_protocol::messages::describe_log_dirs_response::DescribeLogDirsResponse;
    use kafka_protocol::protocol::Decodable;

    use super::*;

    #[test]
    fn merge_requested_topics_unions_duplicate_partition_filters() {
        let request = DescribeLogDirsRequest::default().with_topics(Some(vec![
            DescribableLogDirTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str("orders")))
                .with_partitions(vec![0]),
            DescribableLogDirTopic::default()
                .with_topic(TopicName(StrBytes::from_static_str("orders")))
                .with_partitions(vec![1]),
        ]));

        let RequestedTopics::Named(topics) = merge_requested_topics(&request) else {
            panic!("named request became all-topics");
        };
        assert_eq!(topics.len(), 1);
        assert_eq!(topics[0].0.as_str(), "orders");
        let filter = topics[0].1.as_ref().expect("filter");
        assert_eq!(filter, &HashSet::from([0, 1]));
    }

    #[test]
    fn null_topics_means_every_topic() {
        assert!(matches!(
            merge_requested_topics(&DescribeLogDirsRequest::default().with_topics(None)),
            RequestedTopics::All
        ));
    }

    #[test]
    fn error_response_v1_carries_the_error_on_a_result() {
        let body = encode_error_response(1, ERROR_CLUSTER_AUTHORIZATION_FAILED).unwrap();
        let response = decode(&body, 1);
        assert_eq!(response.results.len(), 1);
        assert_eq!(
            response.results[0].error_code,
            ERROR_CLUSTER_AUTHORIZATION_FAILED
        );
        assert_eq!(response.results[0].log_dir.as_str(), LOG_DIR);
    }

    #[test]
    fn error_response_v3_carries_the_error_at_the_top_level() {
        let body = encode_error_response(3, ERROR_CLUSTER_AUTHORIZATION_FAILED).unwrap();
        let response = decode(&body, 3);
        assert_eq!(response.error_code, ERROR_CLUSTER_AUTHORIZATION_FAILED);
        assert_eq!(response.results.len(), 0);
    }

    #[test]
    fn v4_reports_total_and_usable_bytes() {
        let body = encode_response(4, vec![empty_result(4)], usize::MAX).unwrap();
        let response = decode(&body, 4);
        assert_eq!(response.results[0].total_bytes, 0);
        assert_eq!(response.results[0].usable_bytes, 0);
    }

    #[test]
    fn truncation_drops_topics_until_the_frame_fits() {
        let topics = (0..10)
            .map(|index| {
                DescribeLogDirsTopic::default()
                    .with_name(TopicName(StrBytes::from_string(format!("topic-{index}"))))
                    .with_partitions(Vec::new())
            })
            .collect();
        let full = response(vec![result(4, ERROR_NONE, topics, 0)]);
        let budget = frame_len(4, &full) - 1;

        let truncated = truncate_to_frame_budget(4, full, budget);
        assert!(frame_len(4, &truncated) <= budget);
        assert_eq!(truncated.results[0].topics.len(), 9);
    }

    fn decode(body: &Bytes, version: i16) -> DescribeLogDirsResponse {
        let bytes = BytesMut::from(body.as_ref());
        DescribeLogDirsResponse::decode(&mut bytes.freeze(), version).unwrap()
    }
}
