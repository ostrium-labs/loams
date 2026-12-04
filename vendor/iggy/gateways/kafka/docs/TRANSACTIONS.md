# Kafka transactions (Ostrium fork, KW-T)

Status: **steps 1 to 4 of 5 built** in the Ostrium Labs fork, behind
`IGGY_KAFKA_TRANSACTIONS_ENABLED=true` (off by default), plus **transaction version 2**
(KIP-890 part 2) behind `IGGY_KAFKA_TRANSACTION_VERSION=2`. Not upstream. The plan is section 6
of `docs/loams/kafka-wire-plan.md`; this document is what the code does.

With the switch off, the gateway refuses transactions exactly as [`SCOPE.md`](SCOPE.md)
"Transactions" describes. With it on:

| Step | What | State |
| --- | --- | --- |
| 1 | Coordinator, transaction log, `InitProducerId` with a transactional id, `FindCoordinator` (transaction), `AddPartitionsToTxn`, `EndTxn`, transactional Produce, markers, timeouts, fencing, recovery | **Built** |
| 2 | `read_committed`: last stable offset, aborted transactions in Fetch, `ListOffsets` at `read_committed` | **Built** |
| 3 | `AddOffsetsToTxn`, `TxnOffsetCommit`, `OffsetFetch` `require_stable`: consume-transform-produce (Kafka Streams `exactly_once_v2`, Flink 2PC) | **Built** (Flink not run yet) |
| 4 | `DescribeTransactions`, `ListTransactions`, `DescribeProducers`, transactional id expiry, log snapshots | **Built** |
| 5 | Several gateways (KW-5 ownership), crash and network-fault matrix | Planned |

## The model

Kafka's, as Apache Kafka 4.1's `TransactionCoordinator` implements it (KIP-98, KIP-360, KIP-588,
KIP-890 parts 1 and 2).

The default is **transaction version 1**: the gateway advertises no `transaction.version` in the
ApiVersions finalized features, clients send `AddPartitionsToTxn` and `AddOffsetsToTxn`, and
`EndTxn` stops at v4. `IGGY_KAFKA_TRANSACTION_VERSION=2` finalizes `transaction.version=2`
instead (see [Transaction version 2](#transaction-version-2-tv2)). Both configurations serve
version 1 clients: the protocol a request gets is chosen by its version, as in Kafka.

`src/transactions/metadata.rs` holds the state machine as pure functions: `Empty`, `Ongoing`,
`PrepareCommit`, `PrepareAbort`, `CompleteCommit`, `CompleteAbort`. Kafka's pending
`PrepareEpochFence` is not kept: a fence goes straight to `PrepareAbort` at the bumped epoch, which
is the record Kafka writes for it.

## Transaction version 2 (TV2)

KIP-890 part 2. Set `IGGY_KAFKA_TRANSACTION_VERSION=2` to finalize it; the default is 1.

- **Advertisement.** `ApiVersions` v3+ carries `supported_features` (`transaction.version`, min 0,
  max 2), `finalized_features` (`transaction.version`, level 2) and a
  `finalized_features_epoch`. A client caches them by epoch and only re-reads when the epoch
  rises; under TV2 it adds partitions itself and never sends `AddPartitionsToTxn` or
  `AddOffsetsToTxn`.
- **Epoch bump on `EndTxn` (v5).** The `Prepare*` record bumps the producer epoch, and the answer
  carries the producer id and epoch the producer uses from its next transaction on. Every write of
  the transaction that ended is fenced by the bump, which closes the late-landing window version 1
  leaves open (see [Limits](#limits)). A retry of an end whose answer was lost names the epoch
  before the bump and is answered with the same ids and no second record.
- **Produce v12+.** The partition leader adds the partition as it verifies the batch
  (`ADD_PARTITION`), since the client no longer sends `AddPartitionsToTxn`. The producer's turn is
  held across the add and the send, so a marker cannot interleave. A failed add answers
  `INVALID_PRODUCER_EPOCH` (47) when fenced, and the state errors otherwise.
- **`TxnOffsetCommit` v5.** The coordinator adds the group to the transaction, opening it if it was
  empty, since the client no longer sends `AddOffsetsToTxn`.
- **Version 1 clients are unchanged**: `EndTxn` v0 to v4 and `TxnOffsetCommit` v0 to v4 keep the
  old semantics, so the version is decided per request, not by the configuration alone.

The features epoch is the process start time in milliseconds. It is not persisted, so a downgrade
back to version 1 advertises no features at all and a client that cached version 2 keeps it until
it restarts; run a version 2 gateway to completion, or restart clients after a downgrade.

## Where the state lives

| Kafka | Gateway |
| --- | --- |
| `__transaction_state`, 50 partitions | Iggy topic `<default stream>.meta/txn_state`, 16 partitions, `persisted`, no expiry. One JSON record per transition holding the id's whole metadata; partition `hash(transactional_id) mod 16` with Java's `String.hashCode`, as Kafka places it |
| Coordinator cache | Replayed from the log at start (`TransactionCoordinator::load`); `COORDINATOR_LOAD_IN_PROGRESS` (14) until done |
| Control batch (commit or abort marker) | One Iggy message per partition and transaction end: `kafka.v` 3, `kafka.ctl` the control type, `kafka.t` the producer and epoch, payload Kafka's `EndTransactionMarker` value. It takes an offset, as in Kafka. Fetch serves it as a control batch |
| Transactional batch attributes | Every record carries `kafka.t` (producer id, epoch, its own sequence); the batch's first also `kafka.p` with flag bit 0. Fetch rebuilds transactional batches from them, also when a read starts inside a batch |
| Producer state snapshot | KW-3's `kafka.p` marks, as for idempotent producers |
| Transaction index (aborted ranges) | Each `CompleteAbort` record lists, per partition, the range from the first offset the transaction may hold to its marker; `CompleteCommit` records list theirs too, which bounds where the producer's next transaction starts. Replayed into `TxnIndex` |

The first offset of a transaction on a partition is the partition's high watermark when the
transaction added it, raised to one past the producer's last marker there, and lowered to the
transaction's first record once a send names its offset. Never above its first record, and never at
or below the producer's previous marker, which is what a consumer's aborted-transaction filter
needs (`CompletedFetch.consumeAbortedTransactionsUpTo` in the Java client).

## Order of writes

- Every transition is written to the log before it becomes current, one at a time per id.
- `EndTxn` answers once its `Prepare*` record is in the log, as Kafka does. A task then writes the
  marker to every partition of the transaction and the `Complete*` record. Meanwhile the next
  `AddPartitionsToTxn` and `InitProducerId` of the producer answer `CONCURRENT_TRANSACTIONS` (51)
  and the client retries.
- A marker is sent on the producer's own Iggy session, after the producer's turn there. A Produce
  request holds that turn from its check against the coordinator until its send ends, so every
  batch the coordinator let through lands before the marker; a send Iggy never answered is
  replayed by the SDK ahead of it. A batch checked after the decision is refused.
- A gateway that stops after a `Prepare*` record finds it on start and writes the markers again. A
  second marker of the same outcome is harmless to every Kafka consumer.

## Answers

| Request | Refusal | Code |
| --- | --- | --- |
| `InitProducerId` | timeout not in `1..=transaction.max.timeout.ms` (default 15 min, `IGGY_KAFKA_TRANSACTION_MAX_TIMEOUT_MS`) | 50 |
| `InitProducerId` | markers being written, or an open transaction it just fenced and is aborting | 51, retried |
| `InitProducerId`, `AddPartitionsToTxn`, `EndTxn` | an epoch a newer producer replaced | 90; 47 before KIP-588's versions (`InitProducerId` < 4, the others < 2) |
| `AddPartitionsToTxn`, `EndTxn` | unknown id or producer id | 49 |
| `AddPartitionsToTxn` | a partition that does not exist | 3 for it, 55 for the others |
| `EndTxn` | no open transaction, or the other outcome than the one in progress | 48 |
| Produce (transactional) | partition not added to the transaction | 48 |
| Produce (transactional) | fenced epoch | 47 |
| Produce (transactional) | markers being written, coordinator loading | 19, retried |
| Produce (transactional) | a batch that is not transactional, or one that cannot carry its marks | 87 |
| Produce (not transactional) | a transactional batch | 35, as before |

The oracle scenario `transactions` (`tests/oracle/transactions.rs`) checks each of these against
Apache Kafka 4.3.1 fact for fact.

Transactions past their timeout are fenced and aborted every
`IGGY_KAFKA_TRANSACTION_ABORT_INTERVAL_MS` (Kafka's default, 10 s), as Kafka's
`abortTimedOutTransactions` does: the producer's next call is refused at its old epoch.

## `read_committed` (step 2)

- Fetch reports each partition's last stable offset at both isolation levels: the first offset of
  its earliest open transaction that may have written there, else the high watermark. A
  transaction that only added the partition does not hold it; one recovered from the log does
  (whether it wrote is not known).
- At `read_committed` (`isolation_level` 1) records stop before the last stable offset, and the
  answer lists the aborted transactions its records span (`lastOffset >= fetchOffset` and
  `firstOffset` before the end of what is served), so the client drops aborted batches as it does
  on Kafka. The offset is taken after the poll: a transaction marks itself as writing before its
  send starts, so any of its records the poll found already hold the offset down.
- `ListOffsets` at `read_committed`: `LATEST` answers the last stable offset; an offset found by
  time at or past it answers -1, as Kafka's `fetchOffsetForTimestamp` does. `EARLIEST` is
  unchanged.
- The oracle scenario `read_committed` checks a commit, an abort and an open transaction with a
  plain record after it against Apache Kafka, fact for fact.

## Consume-transform-produce (step 3)

- `AddOffsetsToTxn` (v0-4) adds a group to the transaction; `TxnOffsetCommit` (v0-4) stores the
  group's offsets in it, in the transaction log (`offsets` on the id's record), so a coordinator
  that restarts after `PrepareCommit` still commits them.
- From v3 `TxnOffsetCommit` names the consumer's member and generation (KIP-447); they are
  checked as an `OffsetCommit`'s are, and a producer that names no member commits standalone,
  as Kafka allows.
- The offsets become the group's committed offsets (Iggy's external group offsets,
  `OFFSET_STORAGE.md`) after the markers of a committed transaction and before its
  `CompleteCommit`; an aborted transaction's are dropped.
- `OffsetFetch` with `require_stable` (v7+) answers `UNSTABLE_OFFSET_COMMIT` (88) and -1 for an
  offset an open transaction holds, so a `read_committed` consumer waits for it (KIP-447).
- Oracle scenario `exactly_once`: 12 facts (the unstable and stable reads, commit and abort,
  fencing, the codes for a group never added), equal to Apache Kafka 4.3.1.
- Java: `EosCopyProbe` (a consume-transform-produce loop with `sendOffsetsToTransaction` and the
  group metadata, aborting every third transaction and rewinding) copies every record exactly
  once on the gateway and on Kafka; `StreamsEosProbe` (a Kafka Streams 3.9 word count at
  `exactly_once_v2`, restarted half way) ends with the same counts on both.

## Limits

- One gateway per Iggy default stream coordinates transactions. Two gateways with the switch on
  would both act as coordinator for every id (KW-5's ownership is step 5).
- The log is never compacted (KW-6); a restart replays all of it. A record is a few hundred bytes,
  three per transaction.
- Iggy-native consumers see transactional data as written, aborted records included, and the
  control messages, unless they skip `kafka.ctl`.
- A send whose outcome the gateway never learned and whose request nothing keeps (KW-3's
  at-least-once cases) can land after its transaction's marker under transaction version 1. Kafka
  closed the same hole with transaction version 2's per-transaction epoch bump, which
  `IGGY_KAFKA_TRANSACTION_VERSION=2` implements; version 1 remains the default.

## Tests

- Unit: `transactions::metadata` (the state table), `transactions::coordinator` (commit, fence,
  timeout, recovery from a log that stops after `Prepare*`, errors, next-transaction bound),
  `transactions::index`, `transactions::log`, `records::txn_mark`, the two handlers and their
  bounds guards.
- `tests/transactions_real_bridge_tests.rs`: through the gateway binary on a real `iggy-server`:
  markers stored and served as control batches, a SIGKILL and a replay, a decision whose markers
  were never written, a timeout abort.
- `tests/transactions_v2_real_bridge_tests.rs`: TV2 advertised and version 1 not, the epoch bump
  and the fence it leaves, a Produce that adds its own partition, `TxnOffsetCommit` that adds its
  own group, commit and abort visibility, and a stale epoch refused.
- `tests/transactions_java_client_tests.rs`: the Java producer commits, aborts and is fenced, on
  the gateway and on Apache Kafka 4.3.1, and a `read_uncommitted` and a `read_committed` consumer
  read alike on both.
- Oracle scenarios `transactions`, `read_committed` and `exactly_once`: Apache Kafka (pass/fail), Redpanda
  (nightly), Confluent Cloud (report-only, local).
