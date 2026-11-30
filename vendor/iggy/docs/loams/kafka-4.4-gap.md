# Kafka 4.4.0 compatibility gap

Status: **measured, 2026-11-18; codec regenerated 2026-11-30.** This is the M2
artifact: what an `apache/kafka:4.4.0` broker advertises and what the gateway
advertises, side by side, taken from the wire rather than from the protocol
schema. The measured gateway columns predate the regenerated codec; the
advertised ranges have not changed yet.

## How this was measured

Both lists come from `kafka-broker-api-versions.sh` in
`docker.io/apache/kafka:4.4.0`
(`sha256:833b867a9585a141da455dc2b57431c65cbccb27f11c91f694444cca9f777e0f`):

```bash
# oracle, KRaft single node, the harness configuration
kafka-broker-api-versions.sh --bootstrap-server 127.0.0.1:19092
# gateway, plaintext, bridge on, transactions off
kafka-broker-api-versions.sh --bootstrap-server 127.0.0.1:19093
# gateway, same server, IGGY_KAFKA_TRANSACTIONS_ENABLED=true
kafka-broker-api-versions.sh --bootstrap-server 127.0.0.1:19094
```

The gateway runs from this tree (`iggy-server` + `iggy-gateway-kafka`, debug
build, loopback).

## Advertised keys, version drift

These keys are served, but the newest version is older than 4.4.0's. A client
asking for the newest version negotiates down, so today's six smoke clients are
green; the drift is a feature gap, not a wire failure.

| Key | API | Gateway | Kafka 4.4.0 |
|---:|---|---:|---:|
| 8 | OffsetCommit | 2–9 | 2–10 |
| 9 | OffsetFetch | 1–9 | 1–10 |
| 10 | FindCoordinator | 0–4 | 0–6 |
| 35 | DescribeLogDirs | 1–4 | 1–5 |
| 42 | DeleteGroups | 0–2 | 0–3 |

`ListOffsets` (1–11) and `ApiVersions` (0–5) left this table on 2026-11-30 when
the regenerated codec and their range bumps landed; they now match the oracle.

With `IGGY_KAFKA_TRANSACTIONS_ENABLED=true` the transaction keys appear like
this:

| Key | API | Gateway | Kafka 4.4.0 |
|---:|---|---:|---:|
| 24 | AddPartitionsToTxn | 0–3 | 0–5 |
| 25 | AddOffsetsToTxn | 0–4 | 0–4 |
| 26 | EndTxn | 0–5 | 0–5 |
| 27 | WriteTxnMarkers | 1 | 1–2 |
| 28 | TxnOffsetCommit | 0–5 | 0–6 |
| 61 | DescribeProducers | 0 | 0 |
| 65 | DescribeTransactions | 0 | 0 |
| 66 | ListTransactions | 0–1 | 0–2 |

Everything else that the gateway serves matches the oracle exactly: Produce
0–13, Fetch 4–18, Metadata 0–13, CreateTopics 2–7, DeleteTopics 1–6,
DeleteRecords 0–2, InitProducerId 0–5, JoinGroup 0–9, Heartbeat 0–4,
LeaveGroup 0–5, SyncGroup 0–5, DescribeGroups 0–6, ListGroups 0–5,
DescribeConfigs 1–4, AlterConfigs 0–2, CreatePartitions 0–3,
IncrementalAlterConfigs 0–1, OffsetDelete 0, DescribeCluster 0–2.

## Keys the gateway does not advertise

`UNSUPPORTED` in the listing, no handler:

| Keys | API | Kafka 4.4.0 | What uses it |
|---|---|---|---|
| 23 | OffsetForLeaderEpoch | 2–4 | Consumers after a truncation; `kafka-dump-log` |
| 29–31 | DescribeAcls, CreateAcls, DeleteAcls | 1–3 | `kafka-acls.sh`, AdminClient ACLs |
| 34 | AlterReplicaLogDirs | 1–2 | `kafka-reassign-partitions.sh`, `kafka-log-dirs.sh` |
| 38–41 | delegation tokens | 1–3 | `kafka-delegation-tokens.sh`, secured clusters |
| 43 | ElectLeaders | 0–2 | `kafka-leader-election.sh` |
| 45–46 | Alter/ListPartitionReassignments | 0–1 / 0 | `kafka-reassign-partitions.sh` |
| 48–49 | Describe/AlterClientQuotas | 0–1 | `kafka-configs.sh`, AdminClient quotas |
| 55, 57, 64, 80–81, 94 | DescribeQuorum, UpdateFeatures, UnregisterBroker, raft voters, UnregisterController | 0–2 / 0 | KRaft admin and `kafka-metadata-shell.sh` |
| 68–69 | ConsumerGroupHeartbeat, ConsumerGroupDescribe | 0–1 | the KIP-848 group protocol (new consumer opt-in) |
| 74 | ListConfigResources | 0–1 | AdminClient config listing (4.4) |
| 75 | DescribeTopicPartitions | 0 | Java 3.7+ metadata when topic IDs are present |
| 76–79, 83–92 | share groups (KIP-932) | 1–2 / 0–1 | the new 4.4 queue semantics |
| 88–89, 93 | Streams groups (KIP-1071) | 0–1 / 0 | Kafka Streams 4.4 when opted in |

Not a gap:

- 17/36 SaslHandshake/SaslAuthenticate and 50/51 SCRAM credentials are handled
  on SASL listeners but never listed in `ApiVersions` (`server.rs` dispatches
  them before the version firewall). Clients still send them; only the listing
  differs.
- 71/72 telemetry: the 4.4.0 oracle does not advertise them either.

## Why M2 was not just a `max_version` bump

**Update, 2026-11-30: the codec is unblocked.** The gateway now builds against
`third-party/kafka-protocol`, the `kafka-protocol` 0.18.0 generator run over
Kafka 4.4.0's message JSON (`third-party/kafka-protocol/PROVENANCE.md`). Its
codecs accept every version the oracle advertises:

| API | vendored codec | Kafka 4.4.0 |
|---|---:|---:|
| ApiVersions | 0–5 | 0–5 |
| ListOffsets | 1–11 | 1–11 |
| OffsetCommit | 2–10 | 2–10 |
| OffsetFetch | 1–10 | 1–10 |
| DescribeLogDirs | 1–5 | 1–5 |
| DeleteGroups | 0–3 | 0–3 |
| TxnOffsetCommit | 0–6 | 0–6 |
| WriteTxnMarkers | 1–2 | 1–2 |

The drift rows above are now `SUPPORTED_RANGES` and handler work, not a codec
limit: each new version still needs its semantics and an oracle diff test. Four
keys are capped below what the codec accepts for semantic reasons
(`FindCoordinator` 6, `AddPartitionsToTxn` 5, `ListTransactions` 2, and the
transaction keys behind `IGGY_KAFKA_TRANSACTIONS_ENABLED`); those are range
bumps the handler logic has to justify, not free wins.

The options considered before the regeneration:

1. **Hand-encode the deltas.** Cheapest for seven keys, but local wire code the
   crate would otherwise generate, and no help for the absent keys.
2. **Regenerate the crate from Kafka 4.4.0's message JSON.** Chosen and done;
   it also unblocks share and Streams groups later.
3. **Wait for an upstream `kafka-protocol` release.** Nothing newer than
   0.18.0 is published, so this would have blocked M2 indefinitely.

## What this means for "full 4.4.0 compatibility"

The current tree is **client-compatible** for the classic data and group
planes: a 4.4.0 client negotiates down and works, which the six-client smoke
matrix proves. It is **not feature-complete against 4.4.0**: 40 keys are
absent, including share groups, which are new in 4.4, and the KIP-848 group
protocol.

Mapping onto the milestone plan:

- **M2 (advertised version parity):** close the seven drift rows and the four
  transaction drift rows above. Each needs the new version's schema and
  semantics, not just a bigger `max_version`: this is the slice that can be
  done incrementally with the oracle diff tests.
- **M3 (transactions default-on):** the handlers exist behind
  `IGGY_KAFKA_TRANSACTIONS_ENABLED`; the remaining work is the range bumps,
  `TxnOffsetCommit` 6, `ListTransactions` 2, `WriteTxnMarkers` 2, and the
  step-5 design question already recorded in the plan.
- **M4:** log compaction (a storage change, not a gateway one), KIP-848
  (68/69), ACLs (29–31), quotas (48–49), and the admin listings (74/75).
- **M5:** Connect/Streams EOS and the security gates; share groups (76–92) are
  a separate subsystem and should be scoped as their own milestone.

None of M2's version work, M3 step 5, M4 or M5 can be honestly called done
from this snapshot. `ApiVersions` 5 and `ListOffsets` 11 are closed
(2026-11-30, each with the version-firewall matrix; the oracle diff runs in
CI); continue with M2 one key at a time over the remaining drift rows.
