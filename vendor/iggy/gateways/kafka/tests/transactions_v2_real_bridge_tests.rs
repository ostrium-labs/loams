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

//! Kafka transaction version 2 (KIP-890 part 2) against a real `iggy-server` (TV2).
//!
//! A version 2 gateway finalizes `transaction.version=2` in `ApiVersions`, bumps the producer
//! epoch with `EndTxn` v5, and adds a partition on Produce v12+ instead of waiting for the
//! client's `AddPartitionsToTxn`. The transaction version 1 suites keep the old protocol.

use std::time::Duration;

use bytes::{Bytes, BytesMut};
use kafka_protocol::messages::offset_fetch_request::{
    OffsetFetchRequestGroup, OffsetFetchRequestTopics,
};
use kafka_protocol::messages::produce_request::{PartitionProduceData, TopicProduceData};
use kafka_protocol::messages::txn_offset_commit_request::{
    TxnOffsetCommitRequestPartition, TxnOffsetCommitRequestTopic,
};
use kafka_protocol::messages::{
    ApiKey, ApiVersionsRequest, EndTxnRequest, GroupId, InitProducerIdRequest, OffsetFetchRequest,
    ProduceRequest, ProducerId, TopicName, TransactionalId, TxnOffsetCommitRequest,
};
use kafka_protocol::protocol::StrBytes;
use kafka_protocol::records::{
    Compression, NO_PARTITION_LEADER_EPOCH, Record, RecordBatchEncoder, RecordEncodeOptions,
    TimestampType,
};
use serial_test::serial;

use iggy_gateway_kafka::bridge::IggyBridge;

#[path = "common/gateway_process.rs"]
mod gateway_process;
#[path = "common/iggy_server.rs"]
mod iggy_server;
#[path = "common/oracle.rs"]
mod oracle;

use gateway_process::TestGateway;
use iggy_server::TestServer;
use oracle::WireClient;

const TOPIC: &str = "orders";

const TXN_ON: &[(&str, &str)] = &[("IGGY_KAFKA_TRANSACTIONS_ENABLED", "true")];
const TXN_V2_ON: &[(&str, &str)] = &[
    ("IGGY_KAFKA_TRANSACTIONS_ENABLED", "true"),
    ("IGGY_KAFKA_TRANSACTION_VERSION", "2"),
];

fn s(value: &str) -> StrBytes {
    StrBytes::from_string(value.to_string())
}

/// A transactional batch of one `value`, its first record at sequence 0.
fn batch(producer_id: i64, epoch: i16, value: &str) -> Bytes {
    let records = [Record {
        transactional: true,
        control: false,
        delete_horizon: false,
        partition_leader_epoch: NO_PARTITION_LEADER_EPOCH,
        producer_id,
        producer_epoch: epoch,
        timestamp_type: TimestampType::Creation,
        offset: 0,
        sequence: 0,
        timestamp: 1_700_000_000_000,
        key: Some(Bytes::from_static(b"key")),
        value: Some(Bytes::copy_from_slice(value.as_bytes())),
        headers: kafka_protocol::indexmap::IndexMap::default(),
    }];
    let mut buf = BytesMut::new();
    RecordBatchEncoder::encode(
        &mut buf,
        records.iter(),
        &RecordEncodeOptions {
            version: 2,
            compression: Compression::None,
        },
    )
    .expect("encode the batch");
    buf.freeze()
}

async fn seeded_server() -> (tempfile::TempDir, TestServer) {
    let data_dir = tempfile::tempdir().expect("tempdir");
    let server = TestServer::spawn(data_dir.path()).await;
    IggyBridge::connect(server.test_config())
        .await
        .expect("seed bridge")
        .ensure_stream_and_topic(TOPIC, 1)
        .await
        .expect("seed the topic");
    (data_dir, server)
}

/// `InitProducerId`, retried while the coordinator loads or aborts.
async fn init(client: &mut WireClient, transactional_id: &str) -> (i64, i16) {
    let version = client.version(ApiKey::InitProducerId, 5).expect("served");
    let request = InitProducerIdRequest::default()
        .with_transactional_id(Some(TransactionalId(s(transactional_id))))
        .with_transaction_timeout_ms(60_000)
        .with_producer_id(ProducerId(-1))
        .with_producer_epoch(-1);
    for _ in 0..200 {
        let response = client
            .send(&request, version)
            .await
            .expect("InitProducerId");
        match response.error_code {
            0 => return (response.producer_id.0, response.producer_epoch),
            14 | 15 | 51 => tokio::time::sleep(Duration::from_millis(100)).await,
            other => panic!("InitProducerId answered {other}"),
        }
    }
    panic!("InitProducerId kept answering retriable codes");
}

/// `Produce` v13 of one transactional record, without a preceding `AddPartitionsToTxn`.
async fn produce(client: &mut WireClient, transactional_id: &str, id: i64, epoch: i16) -> i16 {
    let request = ProduceRequest::default()
        .with_transactional_id(Some(TransactionalId(s(transactional_id))))
        .with_acks(-1)
        .with_timeout_ms(10_000)
        .with_topic_data(vec![
            TopicProduceData::default()
                .with_name(TopicName(s(TOPIC)))
                .with_partition_data(vec![
                    PartitionProduceData::default()
                        .with_index(0)
                        .with_records(Some(batch(id, epoch, "value"))),
                ]),
        ]);
    let version = client.version(ApiKey::Produce, 12).expect("served");
    let response = client.send(&request, version).await.expect("Produce");
    response.responses[0].partition_responses[0].error_code
}

/// `EndTxn` v5: the code, and the producer id and epoch the answer names.
async fn end(
    client: &mut WireClient,
    transactional_id: &str,
    id: i64,
    epoch: i16,
    commit: bool,
) -> (i16, i64, i16) {
    end_at(client, transactional_id, id, epoch, commit, 5).await
}

/// `EndTxn` at `version`, which decides the semantics: v5 bumps the epoch, v4 does not.
async fn end_at(
    client: &mut WireClient,
    transactional_id: &str,
    id: i64,
    epoch: i16,
    commit: bool,
    version: i16,
) -> (i16, i64, i16) {
    let version = client.version(ApiKey::EndTxn, version).expect("served");
    let request = EndTxnRequest::default()
        .with_transactional_id(TransactionalId(s(transactional_id)))
        .with_producer_id(ProducerId(id))
        .with_producer_epoch(epoch)
        .with_committed(commit);
    let response = client.send(&request, version).await.expect("EndTxn");
    (
        response.error_code,
        response.producer_id.0,
        response.producer_epoch,
    )
}

/// `TxnOffsetCommit` v5 of `offset` for partition 0 of the seeded topic.
async fn commit_offsets(
    client: &mut WireClient,
    transactional_id: &str,
    id: i64,
    epoch: i16,
    group: &str,
    offset: i64,
) -> i16 {
    let version = client.version(ApiKey::TxnOffsetCommit, 5).expect("served");
    let request = TxnOffsetCommitRequest::default()
        .with_transactional_id(TransactionalId(s(transactional_id)))
        .with_group_id(GroupId(s(group)))
        .with_producer_id(ProducerId(id))
        .with_producer_epoch(epoch)
        .with_generation_id_or_member_epoch(-1)
        .with_member_id(StrBytes::from_static_str(""))
        .with_group_instance_id(None)
        .with_topics(vec![
            TxnOffsetCommitRequestTopic::default()
                .with_name(TopicName(s(TOPIC)))
                .with_partitions(vec![
                    TxnOffsetCommitRequestPartition::default()
                        .with_partition_index(0)
                        .with_committed_offset(offset)
                        .with_committed_leader_epoch(-1)
                        .with_committed_metadata(Some(StrBytes::from_static_str(""))),
                ]),
        ]);
    let response = client
        .send(&request, version)
        .await
        .expect("TxnOffsetCommit");
    response.topics[0].partitions[0].error_code
}

/// The committed offset of partition 0 of the seeded topic for `group`.
async fn committed(client: &mut WireClient, group: &str) -> i64 {
    let version = client.version(ApiKey::OffsetFetch, 8).expect("served");
    let request = OffsetFetchRequest::default().with_groups(vec![
        OffsetFetchRequestGroup::default()
            .with_group_id(GroupId(s(group)))
            .with_topics(Some(vec![
                OffsetFetchRequestTopics::default()
                    .with_name(TopicName(s(TOPIC)))
                    .with_partition_indexes(vec![0]),
            ])),
    ]);
    let response = client.send(&request, version).await.expect("OffsetFetch");
    response.groups[0].topics[0].partitions[0].committed_offset
}

#[tokio::test]
#[serial]
async fn given_v2_when_advertising_should_finalize_transaction_version_two() {
    let (_dir, server) = seeded_server().await;
    let gateway = TestGateway::spawn_with(&server, TXN_V2_ON).await;
    let mut client = WireClient::connect(&gateway.address)
        .await
        .expect("connect");
    let request = ApiVersionsRequest::default()
        .with_client_software_name(StrBytes::from_static_str("tv2-test"))
        .with_client_software_version(StrBytes::from_static_str("1"));
    let response = client.send(&request, 3).await.expect("ApiVersions");
    assert_eq!(response.error_code, 0);
    let feature = response
        .supported_features
        .iter()
        .find(|feature| feature.name == StrBytes::from_static_str("transaction.version"))
        .expect("transaction.version is supported");
    assert_eq!((feature.min_version, feature.max_version), (0, 2));
    assert!(response.finalized_features_epoch > 0);
    let finalized = response
        .finalized_features
        .iter()
        .find(|feature| feature.name == StrBytes::from_static_str("transaction.version"))
        .expect("transaction.version is finalized");
    assert_eq!(finalized.max_version_level, 2);
}

#[tokio::test]
#[serial]
async fn given_v1_when_advertising_should_not_finalize_a_transaction_version() {
    let (_dir, server) = seeded_server().await;
    let gateway = TestGateway::spawn_with(&server, TXN_ON).await;
    let mut client = WireClient::connect(&gateway.address)
        .await
        .expect("connect");
    let request = ApiVersionsRequest::default()
        .with_client_software_name(StrBytes::from_static_str("tv1-test"))
        .with_client_software_version(StrBytes::from_static_str("1"));
    let response = client.send(&request, 3).await.expect("ApiVersions");
    assert_eq!(response.supported_features.len(), 0);
    assert_eq!(response.finalized_features.len(), 0);
    // Absent reads as kafka_protocol's default, -1.
    assert_eq!(response.finalized_features_epoch, -1);
}

#[tokio::test]
#[serial]
async fn given_v2_when_ending_should_answer_the_bumped_epoch_and_fence_the_ended_transaction() {
    let (_dir, server) = seeded_server().await;
    let gateway = TestGateway::spawn_with(&server, TXN_V2_ON).await;
    let mut client = WireClient::connect(&gateway.address)
        .await
        .expect("connect");

    let (id, epoch) = init(&mut client, "tx-v2").await;
    assert_eq!(epoch, 0);
    // No AddPartitionsToTxn: the partition leader adds it on Produce v12+.
    assert_eq!(produce(&mut client, "tx-v2", id, epoch).await, 0);
    let (code, answered_id, answered_epoch) = end(&mut client, "tx-v2", id, epoch, true).await;
    assert_eq!((code, answered_id, answered_epoch), (0, id, 1));
    // Every write of the transaction that ended is fenced by the bump.
    assert_eq!(produce(&mut client, "tx-v2", id, 0).await, 47);
    // The next transaction runs at the epoch the answer named.
    assert_eq!(produce(&mut client, "tx-v2", id, 1).await, 0);
    let (code, answered_id, answered_epoch) = end(&mut client, "tx-v2", id, 1, false).await;
    assert_eq!((code, answered_id, answered_epoch), (0, id, 2));
}

#[tokio::test]
#[serial]
async fn given_v2_when_committing_offsets_without_adding_the_group_should_store_them() {
    let (_dir, server) = seeded_server().await;
    let gateway = TestGateway::spawn_with(&server, TXN_V2_ON).await;
    let mut client = WireClient::connect(&gateway.address)
        .await
        .expect("connect");

    let (id, epoch) = init(&mut client, "tx-v2-offsets").await;
    // No AddOffsetsToTxn: the coordinator adds the group here.
    assert_eq!(
        commit_offsets(&mut client, "tx-v2-offsets", id, epoch, "g", 7).await,
        0
    );
    let (code, _, _) = end(&mut client, "tx-v2-offsets", id, epoch, true).await;
    assert_eq!(code, 0);
    // The commit markers, and with them the offsets, land after the answer.
    let mut visible = -1;
    for _ in 0..100 {
        visible = committed(&mut client, "g").await;
        if visible == 7 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(visible, 7);
}

#[tokio::test]
#[serial]
async fn given_v2_when_aborting_should_not_commit_the_offsets() {
    let (_dir, server) = seeded_server().await;
    let gateway = TestGateway::spawn_with(&server, TXN_V2_ON).await;
    let mut client = WireClient::connect(&gateway.address)
        .await
        .expect("connect");

    let (id, epoch) = init(&mut client, "tx-v2-abort").await;
    assert_eq!(
        commit_offsets(&mut client, "tx-v2-abort", id, epoch, "g-abort", 9).await,
        0
    );
    let (code, _, _) = end(&mut client, "tx-v2-abort", id, epoch, false).await;
    assert_eq!(code, 0);
    // The next transaction opens only after the abort's markers landed.
    let mut opened = 51;
    for _ in 0..100 {
        opened = produce(&mut client, "tx-v2-abort", id, 1).await;
        if opened != 51 {
            break;
        }
        tokio::time::sleep(Duration::from_millis(100)).await;
    }
    assert_eq!(opened, 0);
    assert_eq!(committed(&mut client, "g-abort").await, -1);
}

#[tokio::test]
#[serial]
async fn given_v2_when_ending_with_a_stale_epoch_should_fence_the_producer() {
    let (_dir, server) = seeded_server().await;
    let gateway = TestGateway::spawn_with(&server, TXN_V2_ON).await;
    let mut client = WireClient::connect(&gateway.address)
        .await
        .expect("connect");

    let (id, _) = init(&mut client, "tx-v2-stale").await;
    let (code, answered_id, answered_epoch) = end(&mut client, "tx-v2-stale", id, 5, true).await;
    assert_eq!((code, answered_id, answered_epoch), (90, -1, -1));
}

#[tokio::test]
#[serial]
async fn given_v1_when_ending_should_keep_the_epoch_and_not_answer_it() {
    let (_dir, server) = seeded_server().await;
    let gateway = TestGateway::spawn_with(&server, TXN_ON).await;
    let mut client = WireClient::connect(&gateway.address)
        .await
        .expect("connect");

    let (id, epoch) = init(&mut client, "tx-v1").await;
    assert_eq!(produce(&mut client, "tx-v1", id, epoch).await, 0);
    // A transaction version 1 client sends v4, which keeps the epoch and answers no id.
    let (code, answered_id, answered_epoch) =
        end_at(&mut client, "tx-v1", id, epoch, true, 4).await;
    assert_eq!(code, 0);
    assert_eq!((answered_id, answered_epoch), (-1, -1));
    // The epoch did not move: the producer starts its next transaction at 0.
    assert_eq!(produce(&mut client, "tx-v1", id, 0).await, 0);
}
