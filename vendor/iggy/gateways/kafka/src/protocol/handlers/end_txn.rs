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

//! `EndTxn` (API key 26): commit or abort (KW-T).
//!
//! Served to v5: from v5 the answer carries the producer id and epoch the producer uses from its
//! next transaction on, which transaction version 2 bumps with the decision.

use bytes::Bytes;
use kafka_protocol::messages::{EndTxnRequest, EndTxnResponse, ProducerId};

use crate::error::Result;
use crate::protocol::api::{ApiVersionRange, GatewayState, HandleOutcome};
use crate::protocol::bounds_guard::validate_end_txn_shape;
use crate::protocol::handlers::txn::decode_txn_request;
use crate::protocol::handlers::{encode_message, respond_or_close};
use crate::transactions::{Outcome, codes};

pub const API_KEY: i16 = 26;

pub const RANGE: ApiVersionRange = ApiVersionRange {
    api_key: API_KEY,
    min_version: 0,
    max_version: 5,
};

/// The first version that answers the producer id and epoch, and the one transaction version 2
/// clients use (KIP-890 part 2).
const TV2_VERSION: i16 = 5;

/// The first version whose clients know `PRODUCER_FENCED` (KIP-588).
const PRODUCER_FENCED_VERSION: i16 = 2;

pub async fn handle(state: &GatewayState, api_version: i16, body: Bytes) -> HandleOutcome {
    let Some(coordinator) = state.transactions.as_ref() else {
        return HandleOutcome::Close;
    };
    let request = match decode_txn_request::<EndTxnRequest>(
        RANGE,
        api_version,
        body,
        validate_end_txn_shape,
        encode_error_response,
        "EndTxn",
    ) {
        Ok(request) => request,
        Err(outcome) => return outcome,
    };
    let transactional_id = request.transactional_id.to_string();
    let (code, producer_id, producer_epoch) = if transactional_id.is_empty() {
        (codes::INVALID_REQUEST, -1, -1)
    } else {
        let outcome = if request.committed {
            Outcome::Commit
        } else {
            Outcome::Abort
        };
        if api_version >= TV2_VERSION {
            match coordinator
                .end_txn_v2(
                    &transactional_id,
                    request.producer_id.0,
                    request.producer_epoch,
                    outcome,
                )
                .await
            {
                Ok((producer_id, producer_epoch)) => (codes::NONE, producer_id, producer_epoch),
                Err(code) => (code, -1, -1),
            }
        } else {
            match coordinator
                .end_txn(
                    &transactional_id,
                    request.producer_id.0,
                    request.producer_epoch,
                    outcome,
                )
                .await
            {
                Ok(()) => (codes::NONE, -1, -1),
                Err(code) => (code, -1, -1),
            }
        }
    };
    respond_or_close(
        encode_response(
            api_version,
            codes::fenced_for(code, api_version >= PRODUCER_FENCED_VERSION),
            producer_id,
            producer_epoch,
        ),
        "EndTxn",
    )
}

/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_error_response(version: i16, error_code: i16) -> Result<Bytes> {
    encode_response(version, error_code, -1, -1)
}

/// The answer, with the producer id and epoch a v5 client uses from its next transaction on.
///
/// # Errors
///
/// Returns an error when `kafka_protocol` cannot encode the response at `version`.
pub fn encode_response(
    version: i16,
    error_code: i16,
    producer_id: i64,
    producer_epoch: i16,
) -> Result<Bytes> {
    let response = EndTxnResponse::default()
        .with_error_code(error_code)
        .with_producer_id(ProducerId(producer_id))
        .with_producer_epoch(producer_epoch);
    encode_message(&response, version, 32)
}
