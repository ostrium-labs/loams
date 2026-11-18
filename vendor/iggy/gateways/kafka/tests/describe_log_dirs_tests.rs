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

//! `DescribeLogDirs` through the dispatch path, without an Iggy bridge.

#[path = "common/scope.rs"]
mod scope;

use bytes::Bytes;
use kafka_protocol::messages::DescribeLogDirsResponse;
use kafka_protocol::protocol::Decodable;

use iggy_gateway_kafka::protocol::api::{
    API_KEY_DESCRIBE_LOG_DIRS, ERROR_INVALID_REQUEST, ERROR_NONE, handle_request,
};

use scope::default_broker;

#[tokio::test]
async fn v1_returns_one_empty_synthetic_log_dir() {
    let body = handle_request(
        API_KEY_DESCRIBE_LOG_DIRS,
        1,
        all_topics(1),
        &default_broker(),
    )
    .await
    .expect_response("DescribeLogDirs answers without a bridge");

    let response = decode(&body, 1);
    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].error_code, ERROR_NONE);
    assert_eq!(response.results[0].log_dir.as_str(), "/iggy");
    assert_eq!(response.results[0].topics.len(), 0);
}

#[tokio::test]
async fn v4_reports_zero_total_and_usable_bytes_for_the_empty_stub() {
    let body = handle_request(
        API_KEY_DESCRIBE_LOG_DIRS,
        4,
        all_topics(4),
        &default_broker(),
    )
    .await
    .expect_response("DescribeLogDirs answers without a bridge");

    let response = decode(&body, 4);
    assert_eq!(response.results[0].total_bytes, 0);
    assert_eq!(response.results[0].usable_bytes, 0);
}

#[tokio::test]
async fn malformed_v2_body_answers_invalid_request_on_a_result() {
    let body = handle_request(
        API_KEY_DESCRIBE_LOG_DIRS,
        2,
        Bytes::from_static(&[0x7F]),
        &default_broker(),
    )
    .await
    .expect_response("DescribeLogDirs has a result-level error field");

    let response = decode(&body, 2);
    assert_eq!(response.results.len(), 1);
    assert_eq!(response.results[0].error_code, ERROR_INVALID_REQUEST);
}

#[tokio::test]
async fn above_max_version_closes() {
    assert!(
        handle_request(
            API_KEY_DESCRIBE_LOG_DIRS,
            5,
            all_topics(5),
            &default_broker()
        )
        .await
        .is_close(),
        "DescribeLogDirs v5 is not encodable and must close"
    );
}

/// The request's topics array is null, which asks for every topic.
const fn all_topics(version: i16) -> Bytes {
    if version >= 2 {
        Bytes::from_static(&[0x00, 0x00])
    } else {
        Bytes::from_static(&[0xFF, 0xFF, 0xFF, 0xFF])
    }
}

fn decode(body: &Bytes, version: i16) -> DescribeLogDirsResponse {
    let mut body = body.clone();
    DescribeLogDirsResponse::decode(&mut body, version).expect("response decodes")
}
