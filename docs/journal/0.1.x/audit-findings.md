# Audit findings (2026-11-25)

Raw findings of a code audit of `src/` (without `src/Protocol/Generated/`).
They are grouped by the task that will fix them. `/plan-task` uses this file
to write the task files.

How to read this file:

- The findings come from reading the code. Nobody reproduced them against a
  broker. The only measured one is the varint decoding cost (task 010).
- Line numbers are from commit `7342f14`. They move when the code changes.
- "Confidence" is the confidence of the auditor in the mechanism, not in how
  often it happens.
- Rule for every bug below: first write an integration test that fails, then
  fix. If a bug cannot be reproduced through the public API, do not fix it
  blindly. Put it in the task report.
- Notes that start with "Found in task NNN" were added later, while that
  task was implemented. They were seen on a running broker or in the code of
  that day. See "Findings outside a task" in `AGENTS.md`.

## 010 Varint and int64 without copies

- **Every varint read copies the rest of the buffer.**
  `src/Protocol/Reader.php:110-131`: `substr($this->buffer, $this->offset)`
  before each varint. Decoding is quadratic. Measured with `Record::decode`
  on records of about 120 bytes: 1,000 records 0.009 s; 10,000 records
  0.28 s; 40,000 records (4.85 MB) 17.75 s. Encoding 40,000 records takes
  0.19 s. Any large flexible response is hit too (Metadata, Fetch).
  Confidence: high, measured.
- **int64 and varint use `BcMath\Number`.** `src/Protocol/Reader.php:86`,
  `src/Protocol/Writer.php:47, 67, 72-74`. Measured: 100k `readInt64` 0.046 s
  against 0.004 s for `unpack('J')`. A record has 6 or more varints.
  Confidence: high.
- **Truncated or malformed varints leave the exception model.**
  `src/Protocol/Reader.php:112-119, 124-130`. At the end of the buffer the
  result is `AssertionError`, or `Thesis\Varint\MalformedVarintNumber` with
  assertions off. It is not a `Thesis\Kafka\Exception`, and its message holds
  the raw buffer. There is no cap of 5 or 10 bytes. `Connection` treats only
  `MalformedResponse` as a decode failure. `Reader::peek()` (line 400) throws
  a bare `\OutOfBoundsException`. Confidence: high.
- Unverified: `Writer::writeString()` (`src/Protocol/Writer.php:77-85`)
  guards a string over 32,767 bytes only with an `assert`.
- Found in task 010, from the code, not fixed by it: `Reader::peek()` still
  throws a bare `\OutOfBoundsException`, and `Writer::writeString()` still
  guards the 32,767-byte limit only with an `assert`. Both belong to
  section 031 now.
- Found in task 010, seen in the output of the old code:
  `Writer::writeUnsignedVarint()` wrote one wrong byte for a negative value.
  The new encoder writes its 64 bits in 10 bytes, as the Java client does.
  No caller in `src/` passes a negative value.

## 011 Retriable errors and leader change

- **`ErrorCode::retriable()` is not complete.**
  `src/Protocol/ErrorCode.php:289-319`. Missing, compared with Kafka:
  `NotLeaderForPartition` (6), `ReplicaNotAvailable` (9), `NotCoordinator`
  (16), `PreferredLeaderNotAvailable` (80), `InconsistentTopicID` (103).
  Listed but not retriable in Kafka: `BrokerNotAvailable` (8). Confidence:
  high.
- **A leader change fails the batch.**
  `src/Producer/Internal/Sender/BatchProducer.php:90-134`. Error 6 is not
  retriable, so the batch fails on the first response. Exceptions
  (`ConnectionClosed`, `UnknownBroker`, `NoAvailablePartitionLeader`) go to
  the `catch`, which does not refresh metadata. No path waits between
  attempts, so 10 attempts run back to back. Confidence: high.
- `BatchProducer.php:73` uses `ErrorCode::from()`. It throws `ValueError` for
  a code that the enum does not know. `Errors::code()` has the safe form.
- Found in task 013: two items of this section are done there.
  `NotLeaderForPartition` is retriable, and `BatchProducer` waits and
  refreshes the metadata between two attempts after a retriable error. Task
  008 replaced `ErrorCode::from()` in `BatchProducer`. Still open: the other
  error codes, and the `catch` path of `BatchProducer` (`ConnectionClosed`,
  `UnknownBroker`, `NoAvailablePartitionLeader`) that does not refresh the
  metadata.
- Found in task 008: the retry closure in
  `src/Producer/Internal/IdempotencyCoordinator.php` still uses
  `ErrorCode::from()`.

## 012 Generator: client versions and null structs

- **Broker-only versions are offered to the client.**
  `generator/Generator.php:98-105`,
  `src/Protocol/Generated/ApiKey.php:228-230`: `AddPartitionsToTxn` has the
  range 0-5. The schema says that clients use version 3 and below. At version
  5 the `v3AndBelow*` fields are not encoded, and no error is raised. Needed
  before the transactional producer. Confidence: high.
- **`latestVersionUnstable` is ignored.** `generator/Schema/Message.php` has
  no such field. `InitProducerId` gets the range 0-6, and version 6 is
  unstable. Low impact. Confidence: high.
- **The null marker of a nullable struct is wrong in both directions.**
  `generator/Generator.php:1278-1281` (write) and `1465-1474` (read). Kafka
  writes -1 for null and 1 for present. The generated code writes 0 for null
  and reads 0xFF as "present". Affects `ConsumerGroupHeartbeatResponse`,
  `ShareGroupHeartbeatResponse`, `DescribeTopicPartitionsResponse`,
  `DescribeTopicPartitionsRequest`, `StreamsGroupHeartbeatRequest`. The
  library does not send these yet. Needed for share groups. Confidence: high
  on the generated code; the marker values are from the auditor's memory of
  Kafka, check them against the Kafka source.
- Unverified: when a nullable string is absent in a version and has no
  default, the generator uses `null` (`Generator.php:1496`); Kafka uses `""`.

- Planned in task 012: the last item is true. Kafka gives `""`, an empty
  array or an empty struct for such a field, and the generator gives `null`.
  It affects only decode. We keep `null` on purpose. Task 012 does not
  change it.

## 013 Topic lookup in metadata

- **A new topic is reported as unknown.** `src/Internal/Cluster.php:75-82`,
  `:453-461`; the same pattern in
  `src/Producer/Internal/Sender/BatchProducer.php:149-151`. A metadata
  request goes to a random broker. A broker that has not learned the topic
  yet answers `UNKNOWN_TOPIC_OR_PARTITION`. Every topic error is treated as
  "the topic does not exist", without a retry. Likely cause of the flaky
  test failure "Topic 'x' is unknown for cluster". Confidence: high on the
  code, medium-high on the link to the test.
- **Two refreshes for one topic race.** The answers are applied in arrival
  order. A late "unknown" answer deletes a good cache entry.
- **No coalescing.** `src/Internal/Cluster.php:84-87`, `:160-186`. N
  concurrent `produce()` calls on a new producer send 2N Metadata requests.
  `MetadataProvider` promises one refresh. Confidence: high.
- **Cached topics are never refreshed by the timer.** The timer asks only
  for `preloadTopics`. A producer never sees new partitions.
  `Metadata::$loadedAtMs` is written and never read. Confidence: high.
- Unverified: stale leader ids can point to a broker that `discover()`
  removed, which gives `UnknownBroker`.

## 014 Cancellation and the metadata timer in Cluster

- **The metadata timer throws inside an event loop callback.**
  `src/Internal/Cluster.php:109-114`. Any failure of `refreshMetadata()` is
  an uncaught exception that stops the loop. This matches the test failure
  "Uncaught AllBrokersFailed thrown in event loop callback". Confidence:
  high on the code.
- **The cluster has no closed state.** A `request()` after `close()` starts
  the timer again and connects through the seeds. A refresh that is in
  flight during `close()` opens a connection after the close or throws in
  the callback.
- **`doBrokerRequest()` catches every `Throwable`.**
  `src/Internal/Cluster.php:352-356`, `:372-376`, `:383-387`. A
  `CancelledException` moves the request to the next broker. The request is
  written to every broker, and the caller gets `AllBrokersFailed`.
  `AllBrokersFailed` is a `NetworkException`, so `Retry\Operation` retries a
  cancellation. Non-network errors (`NoCompatibleRequestVersion`,
  `MalformedResponse`) also go to all brokers. Confidence: high.
- **Group consumer effects of the same bug.** `close()` during
  `FindCoordinator` or a metadata refresh makes the next `consume()` throw
  `AllBrokersFailed`. A rebalance signal during `consumer->start()` kills
  the consumer. `Coordinator::request` drops the cached coordinator on a
  plain cancellation (`Coordinator.php:76-78`).
- **Shared work runs under the first caller's cancellation.**
  `src/Internal/Cluster/Broker.php:57-58` (connect),
  `src/Internal/Connection.php:335-344` (re-authentication),
  `src/Consumer/Internal/GroupConsumer/Coordinator.php:116-127` (coordinator
  discovery). One cancelled waiter fails all waiters. For re-authentication
  it also closes the connection. Confidence: high on the code.

## 015 Connection failures and leaks

- **The writer coroutine has no error handling.**
  `src/Internal/Connection.php:558-570`, `:155`. After a close the writer
  writes to a closed socket. The exception is uncaught in the event loop.
  Callers suspended in `$this->send->push()` are never resumed: `push()`
  takes no cancellation, and `complete()` does not release them. A candidate
  for the test that hung. Confidence: high on the mechanism.
- **A failed ApiVersions handshake leaks the socket.**
  `src/Internal/ConnectionFactory.php:71`: the handshake is outside the
  `try`. Each failed attempt leaks one socket and one fiber. Confidence:
  high.
- **`Broker::close()` ignores connections that are still opening.**
  `src/Internal/Cluster/Broker.php:68-81`, `:108-117`. The connection
  finishes later and is never closed. The `onClose` callback removes by
  kind, not by identity, so an old connection can remove a new one.
  Confidence: high for the first part, medium for the second.
- **A timed-out request leaves a dead connection in use.**
  `src/Internal/Connection.php:177-187`. A half-open connection is never
  closed. Every later request waits the full request timeout.
- **No frame size limit.** `src/Internal/Connection/ReadBuffer.php:24-27`
  trusts the 4-byte length, up to 4 GiB.
- **State is not checked again after a suspend.** After `refreshSession()`
  the `push()` on a completed queue throws a raw `\Error`, and the pending
  entry from line 152 is never removed.
- Unverified: if the connection is already closed when `onClose()` is
  registered (`Broker.php:108-112`), the closed connection stays in use
  forever. A `sessionLifetimeMs` of 0 on re-authentication
  (`Connection.php:388`) makes every request re-authenticate. An IPv6
  advertised host without brackets breaks `Endpoint::fromString`
  (`Cluster.php:397`, `:443`).

## 016 Producer shutdown

- **`close()` re-sends in-flight batches.**
  `src/Producer/Internal/Sender/PartitionWorker.php:56-64`,
  `src/Producer/Internal/Sender/BatchProducer.php:114-134`. `stop()` cancels
  and does not wait for the writes. `BatchProducer` catches `\Throwable`, so
  a cancellation is retried. Each attempt writes the batch to the socket
  before the cancelled await throws. Up to 10 copies in the log, and the
  user's future fails with `CancelledException`. Confidence: high.
- **`flush()` does not wait for released batches.**
  `src/Producer/Internal/TopicProducer.php:106-124`. Only open batches are
  awaited. This contradicts the doc of `Producer::flush()`.
- **No closed state.** `src/Producer/Internal/AsyncProducer.php:120-149,
  176`. A second `close()` throws `\Error`. `produce()` after `close()` for
  a new topic returns a future that never resolves, and the linger timer
  later throws inside the event loop. Confidence: high.
- **The producer never closes its `Cluster`.** `src/Client.php:58-59`. The
  sockets and the metadata timer stay alive after `close()`. Confidence:
  high.
- **A failed `InitProducerId` also throws `UnhandledFutureError`.**
  `src/Producer/Internal/IdempotencyCoordinator.php:81-91`. The first
  caller's cancellation is used for the shared request.
- **`BatchFull` in a bulk `produce()` loses the futures.**
  `src/Producer/Internal/AsyncProducer.php:83-88`. Records before the full
  one are queued, but the caller gets only the exception.
- Found in task 038: `AsyncProducer::close()` is idempotent now. The rest of
  "No closed state" is open.
- Found in task 014: "The producer never closes its `Cluster`" is confirmed.
  After `produceSync()` and `close()` the event loop still had three sockets
  and the metadata timer, and `EventLoop::run()` did not return in 15 s.
  `Cluster` has a closed state now, so the producer only has to call it.
- Found in task 013: a producer is closed while a `produce()` still waits for
  the metadata. The linger timer fires after the close, and the event loop
  gets "Values cannot be enqueued after calling complete" from
  `TopicProducer::openNew()`. The next tests of the same run fail too.
- Found in task 015: `push()` into a queue without a cancellation in
  `src/Producer/Internal/Sender/PartitionWorker.php` (`enqueue()`) and in
  `src/Producer/Internal/TopicProducer.php` (`release()`). The caller waits
  forever when nobody reads the queue. Not checked on a broker. Note: do not
  rely on `dispose()` after `complete()` to release such callers. It does
  nothing in `amphp/pipeline` 1.2.0 and 1.2.1, which `composer.json` allows.

- Planned in task 016: checked against the code after task 011.
  "`close()` re-sends in-flight batches" is half done: a cancelled batch is
  not sent again, but `close()` still cancels the batches in flight and
  their futures fail with `CancelledException`. The second `close()` is a
  no-op since task 038. Every other item of this section is still true.

## 017 Producer concurrency

- **A concurrent `produce()` loses a batch.**
  `src/Producer/Internal/TopicProducer.php:80-92`, push at `:246`. Fiber A
  releases a full batch and suspends in `push()`. Fiber B opens a new batch
  for the same partition. A resumes and replaces B's batch. B's record is
  never sent and its future never completes. Confidence: high on the logic.
- **One slow partition blocks all partitions.**
  `src/Producer/Internal/Sender.php:93-102`,
  `src/Producer/Internal/Sender/PartitionWorker.php:47-54, 91-92`. The
  router suspends in an unbuffered `push()`. No batch of any other partition
  is routed meanwhile. The doc comment of `Sender` says the opposite.
  Confidence: high.
- **`produceTimeout` is not enforced.**
  `src/Producer/Internal/Sender/BatchProducer.php:56-61, 172`. It is only
  sent to the broker. The request has no client timeout, because the worker
  cancellation is not null. Confidence: high.
- Unverified: `TopicProducer::release()` calls the metadata lookup (line
  231) before the batch is marked as released. A throw there happens inside
  the linger timer callback.
- Found in task 011, from the code: `PartitionWorker`
  (`src/Producer/Internal/Sender/PartitionWorker.php`) does not handle an
  exception from `BatchProducer::produce()`. The error would go to the write
  future, which nobody awaits, and the futures of the batch would never
  resolve. `produce()` catches everything today, so nothing reaches this
  path. It is only a weak spot.

- Found in task 016, from the code: `AsyncProducer::produceSync()` does not
  give its cancellation to the wait for the delivery. The cancellation ends
  only the waits inside `produce()`. The old doc of
  `Producer::produceSync()` said that it also ends the wait. Task 016
  changed the doc to say what the code does. Decide whether the wait must
  be cancellable.

- Planned in task 017: checked against the code after task 016. Every item
  of this section is still true. The lost batch, the blocked router and the
  missing time limit are certain from the code. The throw in the linger
  timer and the `PartitionWorker` path are still not seen on a broker.
  Decided: the cancellation of `produceSync()` will also end the wait for
  the delivery.

## 018 Idempotent producer after a failed batch

- **A failed batch leaves a gap in the sequence.**
  `src/Producer/Internal/TopicProducer.php:239-244`,
  `src/Producer/Internal/IdempotencyCoordinator.php:106-109`. Sequences are
  reserved at release and never rolled back. After a permanent failure the
  broker answers `OutOfOrderSequenceNumber` for every later batch of the
  partition. Confidence: high on the gap, medium on the broker reaction.
- **`DuplicateSequenceNumber` is treated as a failure.** The Java client
  treats it as success.
- **The sequence does not wrap at int32 max.**

- Planned in task 018: checked against the code after task 017. All three
  items are still true in the code. The gap: the reaction of the broker is
  still not seen, task 018 shows it with a test first. Decided: after a
  batch failed for good the producer raises its epoch by one on its own
  and the partition starts at sequence 0, as the Java client does
  (KIP-360). `DuplicateSequenceNumber`: with one request in flight a
  broker should never answer with it. Task 018 changes the code only if a
  test gets the error. The wrap of the sequence moved to task 044.

- Found in task 018, seen on a broker (Kafka 3.9 and Kafka 4.x):
  - The gap is confirmed. After a batch failed with `MessageTooLarge`, the
    next batch of the partition got `OutOfOrderSequenceNumber`. Fixed in
    task 018.
  - A broker accepts a higher epoch of a known producer id with sequence 0,
    without a request. With another sequence it answers
    `OutOfOrderSequenceNumber`. The old epoch then gets
    `InvalidProducerEpoch` on this partition.
  - `DuplicateSequenceNumber` is still open, the code did not change. No
    test can get the error: a copy of one of the last five batches gets a
    success with the old offset, and an older copy gets
    `OutOfOrderSequenceNumber`. This was checked with raw requests. Check
    it again if an idempotent producer may have more than one request in
    flight.
  - Kafka 3.9 accepts a first sequence that is not 0 from a producer id
    that has no state on the partition. This is not a bug of the client. A
    test of a sequence gap must first write a record to the partition.

## 019 Fetch errors

- **Partition errors are only logged.**
  `src/Consumer/Internal/Fetcher.php:221-230` (also 209-218, 87-96). No
  offset reset, no metadata refresh, no new leader, no wait. With
  `OffsetOutOfRange` the loop spins and `autoOffsetReset` is never applied.
  After a leader move a direct consumer never recovers. Confidence: high.
- **A dead fetch loop is not reported.**
  `src/Consumer/Internal/Fetcher.php:83-99`. `dispatch()` is outside the
  `try`. An `UnsupportedCodec`, `CorruptRecordBatch` or `UnexpectedEof` ends
  the loop silently, and `consume()` waits forever. In a group the member
  keeps its partitions and reads nothing. Confidence: high.
- **`ListOffsets` errors are a bare `\RuntimeException`, without a retry.**
  `src/Consumer/Internal/OffsetLister.php:127-132`.
- **`AutoOffsetReset::None` is sent as timestamp 0.**
  `src/Consumer/Internal/OffsetLister.php:97, 146`. Only for the direct
  consumer. Confidence: medium.
- Unverified: partitions are always sent in the same order, so a partition
  can starve. Fetch has no client timeout (`Fetcher.php:114`).
  `RecordBatch::decode` does not check the batch length.
- Found in task 021, seen on a broker: a Fetch that is cancelled at a
  rebalance still holds its connection on the broker until
  `Consumer\Config::$maxWait` ends (5 s by default). The next Fetch of the
  member waits behind it on the same connection. Every rebalance is delayed
  by up to `maxWait`.
- Found in task 021, from the code: Fetch and ListOffsets (`OffsetLister`)
  run with the cancellation of the consumer only. They have no client time
  limit, and a half-open connection is not detected for them. Group requests
  got such a limit in task 021 (`Internal\RequestTimeout::start()` with the
  cancellation of the caller).

- Planned in task 019: checked against the code after task 018.
  - Still true: "Partition errors are only logged", "A dead fetch loop is
    not reported", "`AutoOffsetReset::None` is sent as timestamp 0", and
    the missing client time limit of Fetch and ListOffsets.
  - Fixed already: "`ListOffsets` errors are a bare `\RuntimeException`".
    `OffsetLister` throws `Exception\ProtocolError` and retries.
  - New, from the code: `SubscriptionState` never changes the leader of a
    partition and a `Fetcher` is bound to one broker id. This is why a
    consumer does not recover after a leader move. The `catch` of
    `Fetcher::run()` has no pause, and an exception of its metadata
    refresh ends the loop too.
  - Moved to task 045: the Fetch that holds its connection at a rebalance,
    and the order of the partitions in a request.
  - Not planned: `RecordBatch::decode` does not check the batch length.
    Still true in the code. No test can show it, because the kit has no
    broker that answers a Fetch with garbage.

## 020 Consumer lifecycle

- **`start()` is not exception-safe.**
  `src/Consumer/Internal/AssignmentConsumer.php:76-88`,
  `src/Consumer/Internal/DirectConsumer.php:47-60`. A cancelled or failed
  first `consume()` leaves the consumer broken: later calls throw
  `\LogicException('Consumer already running.')`. The docs promise an empty
  result on cancellation. `DirectConsumerTest::latestConsumesOnlyMessagesProducedAfterStart`
  uses a 0.2 s timeout, so this is a candidate for its flakiness.
  Confidence: high.
- **Batches are delivered after `close()`.**
  `src/Consumer/Internal/AssignmentConsumer.php:141, 244-249`. `complete()`
  keeps the buffered values. Confidence: high.
- **The busy flag is set before the generator starts.**
  `src/Consumer/Internal/AssignmentConsumer.php:112` against 253-255; the
  same in `GroupConsumer.php:90, 279-281`. An iterable that is dropped
  without iteration blocks every later `consume()` with `ConsumerBusy`.
- **Poll mode returns one batch.**
  `src/Consumer/Internal/AssignmentConsumer.php:240-250`. The buffer beyond
  the first batch is not returned. The direct consumer ignores
  `prefetchBufferSize` (line 82).
- **`CallableHandler` can wait for itself.**
  `src/Consumer/Internal/CallableHandler.php:63-67, 75-78`. `close()` from
  inside the handler never returns. The destructor cancels, so a
  subscription that is not stored stops at once. Confidence: medium.
- **A fatal error leaves the autocommit timer running.**
  `src/Consumer/Internal/GroupConsumer.php:72-90, 125-127, 199-207`.
  `close()` in the idle state does not close the `Cluster`.
- Found in task 021, seen on a broker: `AssignmentConsumer::iterate()` still
  returns values that are ready after its cancellation has fired, because
  `continue()` of the queue iterator returns a ready value and ignores the
  cancellation. Task 021 fixed the same thing in `GroupSession` with a check
  before each push.
- Found in task 039, from the code: the failure path of the setup in
  `src/Consumer/Internal/DirectConsumer.php` (`setup()`) sets the state to
  `Idle` without a check. A `close()` during the setup closes the cluster,
  the setup fails, and `Closed` becomes `Idle`. A later `consume()` then
  does not throw `ConsumerClosed`. The code before task 039 did the same.
- Task 039 fixed a part of the first item: a cancelled first `consume()` of
  a direct consumer no longer stops the setup, and the setup has the request
  timeout of the client.
- Found in task 019, from the code, not seen on a broker: a group consumer
  can end without an error after a time limit of a group request.
  `Coordinator::request()`
  (`src/Consumer/Internal/GroupConsumer/Coordinator.php`) throws the
  `CancelledException` of its own time limit when the last attempt runs out
  of time. `GroupConsumer::run()` (`src/Consumer/Internal/GroupConsumer.php`)
  catches every `CancelledException` and completes the queue. So `consume()`
  returns as after a `close()`, and the user sees no error. Task 019 removed
  this kind of silent end from the fetch path only.

- Planned in task 020: checked against the code after task 019.
  - Still true: "Batches are delivered after `close()`" (for a direct
    consumer; a group consumer drops them since task 021), "The busy flag
    is set before the generator starts", "Poll mode returns one batch",
    "`CallableHandler` can wait for itself", "A fatal error leaves the
    autocommit timer running", and the notes of tasks 019, 021 and 039.
  - True in part: "`start()` is not exception-safe". Task 039 fixed the
    cancelled first `consume()`. A failure inside
    `AssignmentConsumer::start()` still leads to the `\LogicException`.
  - New, from the code: the cancellation is ignored also in
    `GroupConsumer::createIterator()`, not only in
    `AssignmentConsumer::iterate()`. `GroupConsumer::close()` before the
    first `consume()` does nothing, and a later `consume()` starts the
    consumer. After a fatal error every later `consume()` throws the same
    error again.

## 021 Group close and rebalance

- **`close()` hangs when the buffer is full.**
  `src/Consumer/Internal/GroupConsumer/GroupSession.php:79`,
  `src/Consumer/Internal/GroupConsumer.php:138-139`. `$queue->push($batch)`
  cannot be cancelled. With more than `prefetchBufferSize` (4) unread
  batches, `close()` waits forever. Two auditors found this on their own.
  Confidence: high.
- **A rebalance is delayed the same way.** The session reacts to a rebalance
  signal only after the user takes the next batch. A slow handler gets the
  member removed from the group.
- **The buffer survives a rebalance.**
  `src/Consumer/Internal/GroupConsumer.php:62, 188-196`. Buffered batches
  are fetched again by the new session: duplicates on every rebalance.
  Batches of revoked partitions are still delivered. Stale entries can
  later commit an old offset. Confidence: high, medium for the last part.
- **`close()` is not bounded by `LeaveGroup`.**
  `src/Consumer/Internal/GroupConsumer.php:220-248`,
  `Coordinator.php:136-187`. The leave request has no timeout, and
  `findCoordinator()` has no attempt limit. Confidence: high.
- **Group requests have no request timeout.**
  `src/Internal/Cluster.php:119` as used from `Coordinator.php:61-65`. A
  lost response blocks the heartbeat forever. Confidence: high on the code.
- **A dead fetcher is not noticed by the session.** See 019.
- Found in task 015: the same note as in 016 about `dispose()` after
  `complete()` in `amphp/pipeline` 1.2.0 applies to the fix of the `push()`
  in `GroupSession`. Run the tests with the lowest dependencies
  (`make install-lowest`).
- Found in task 021: all items of this section are fixed there, except "A
  dead fetcher is not noticed by the session" (task 019).

## 022 Group commits

- **Autocommit commits records that are not processed yet.**
  `src/Consumer/Internal/GroupConsumer.php:257-263`. A batch is marked
  before it is yielded. A crash in the middle of a batch loses the rest.
  Confidence: high.
- **`commitUncommitted()` hides every failure.**
  `src/Consumer/Internal/GroupConsumer.php:117-120, 284-296`. The public
  method shares the autocommit path, which only logs. Confidence: high.
- **Commits during a rebalance.** `commitRecords()` in the join window gets
  a raw `ProtocolError`, without a retry. It does not check ownership, so it
  can move the offset of a partition that another member owns now.
- Test race, not a library bug: `twoMembersEachOwnOnePartition` can read
  partition 0 twice when member A joins alone first.
- Found in task 021, from the code: with autocommit on, `close()` commits
  after the session has ended (`GroupConsumer::run()`). When the coordinator
  does not answer, this commit can take up to 5 attempts of
  `Config::$requestTimeout` each. The leave request is bounded since task
  021, this commit is not.
- Planned in task 022: checked against the code after task 020. Every item
  is still true. New, from the code, not seen on a broker:
  - `OffsetCommitter::commitUncommitted()` keeps the positions of the
    partitions that the member lost. When the member owns such a partition
    again, the old position is sent and can move the offset back. Task 022
    fixes it.
  - The commit methods can throw the `CancelledException` of the time limit
    of `Coordinator::request()`, and they work on a closed consumer. Task
    022 fixes both.
  - Not a part of task 022: `commitRecords()` with a record of an earlier
    generation, for a partition that the member lost and owns again, can
    still move the offset back. A `Consumer\Record` does not know its
    generation. No task fixes it yet.
- Found in task 022, from the code: the autocommit timer does not wait for
  its last commit. Commits run one after another since task 022
  (`OffsetCommitter::commit()`), so each tick of the timer adds one more
  waiting commit while the coordinator is slow. They end with the consumer
  or with their own time limits. No task fixes it yet.

## 009 Topic ids in offset commit

- `src/Consumer/Internal/GroupConsumer/OffsetCommitter.php:124` falls back
  to a nil topic id when the topic is not in the metadata. With a version
  that addresses topics by id the broker rejects the commit.

## 023 Group membership

- **Static membership cannot join.**
  `src/Consumer/Internal/GroupConsumer/JoinController.php:54-74, 90-104`.
  The member id from a successful `JoinGroup` response is never used. A
  static member then syncs with an empty id. No test uses
  `groupInstanceId`. Confidence: high on the code, medium-high on the broker
  behaviour.
- **A short coordinator outage kills the consumer.**
  `src/Consumer/Internal/GroupConsumer/Coordinator.php:56-104`. Five
  attempts take about 1.5 s. The session timeout is 45 s. Confidence:
  medium-high.
- Unverified: `JoinController::join` loops without a wait or a limit on
  `RebalanceInProgress`. `doJoin` never calls
  `ClassicGroupBalancer::memberMetadata()`, so a cooperative balancer cannot
  work. Offsets are resolved before the heartbeat starts
  (`GroupSession.php:52`).
- Difference from Java: range and round-robin do not sort static members by
  instance id first.
- Found in task 021, seen on a broker: JoinGroup and SyncGroup use their own
  connection (`Connection\Kind::Group`). It is idle between rebalances. When
  it is half-open, the next JoinGroup waits the rebalance timeout plus the
  request timeout, the coordinator removes the member, and the member joins
  again with a new member id. The wait is bounded now, but the member is
  still removed.
- Found in task 039, from the code: the member id from `MemberIdRequired`
  stays inside `JoinController::join()`. When `close()` cancels the first
  join, `GroupConsumer::run()` still has an empty member id and sends no
  LeaveGroup. The broker keeps the member until its session timeout ends.
- Found in task 039, from the code: `Coordinator::request()` calls
  `discover()` outside the `try` of its attempt loop. A failed
  FindCoordinator (timeout, closed connection) leaves `request()` at once
  and is not retried.
- Found in task 039, seen on a broker: a connection that went silent after
  it answered once is not closed by the first request timeout, because
  something was read after that timeout started. The next request on it
  waits one more request timeout, and only then the connection is closed.
  `ConsumerCancellationTest::setupEndsWhenBrokerDoesNotAnswer` has to read
  in a poll because of it. This is the rule of task 015, written here as a
  cost of it.
- Task 039 removed the shared future of `Coordinator::discover()`. Two
  callers that find the coordinator at the same time now both send
  FindCoordinator. No test covers two callers: the test kit cannot hold a
  FindCoordinator request at a known moment.

- Found in task 022, seen on a broker: the note of task 039 about
  `discover()` outside the `try` is confirmed. On a silent broker a group
  request ends after about 2 request timeouts, not after 5 attempts
  (`GroupCommitTest::closeWithAutocommitIsBounded` showed the timing).
- Found in task 022, from a run of Infection on
  `src/Consumer/Internal/GroupConsumer.php`: the mutant that removes the
  early `return` of `GroupConsumer::leaveGroup()` escapes. No test checks
  that a static member (`groupInstanceId`) sends no LeaveGroup.

## 024 Compression codecs

- **Snappy cannot read batches of Java clients.**
  `src/Compressor/Snappy.php:43`. Java writes the xerial framing;
  `snappy_uncompress` accepts one raw block. Confidence: high on the format,
  not run.
- **LZ4 uses the block format.** `src/Compressor/Lz4.php:37, 43`. Kafka
  needs the LZ4 frame format. Confidence: medium-high, not run.
- **No size limit on decompression.**
  `src/Compressor/compression.php:33-42, 55-64`. A `false` result without a
  warning becomes a `TypeError`.
- The `php` image has no `snappy`, `lz4` or `zstd` extension. The only codec
  tests are `tests/Compressor/NoneTest.php` and `RegistryTest.php`.
- Unverified: zstd frames of Java producers have no content size; old
  versions of the extension reject them.

- Planned in task 024: checked against the code after task 019. Every item
  is still true. The Zstd item is still not verified: the task tests it on
  a broker. The size limit of the decompression is a part of the task, as
  a new setting of the consumer config.

## 025 Send the client id

- **`Config::$clientId` is never sent.**
  `src/Internal/Connection/WriteBuffer.php:35`: `clientId: null`. Every
  request header has a null client id. Broker quotas, request logs and
  metrics by client id do not work. `clientId` is used nowhere else in
  `src/`. Confidence: high.

## 028 Compare the port of an endpoint

- **`Endpoint::matches()` compares only the host.**
  `src/Config/Endpoint.php:57-60`, used in `src/Internal/Cluster.php:416`. A
  broker that keeps its node id and host but changes its port is still
  called on the old port. Confidence: high on the code; a rare event.

## 029 Timestamp of LogAppendTime records

- **Wrong timestamp for `LogAppendTime` batches.**
  `src/Consumer/Internal/Protocol/RecordBatch.php:163` always uses
  `firstTimestamp + timestampDelta`. For a topic with
  `message.timestamp.type=LogAppendTime` every record must report the
  `maxTimestamp` of the batch. `Attributes::timestampType` is parsed and
  never read. Confidence: high.

## 030 Errors lost by Errors::for()

- **The top-level error of Metadata is lost.**
  `src/Protocol/Errors.php:138-161`; caller
  `src/Internal/Cluster.php:248-249`. `fromMetadata()` reads only topic and
  partition codes. A Metadata v13 response with a top-level error gives
  "Kafka request failed with 0 protocol error(s)". Confidence: high.
- **Responses that are not in the list report no errors.**
  `src/Protocol/Errors.php:65`: `default => []`. For example DeleteRecords,
  OffsetForLeaderEpoch, ConsumerGroupHeartbeat, DescribeTopicPartitions.
- `fromFetch()` reports an empty topic name for versions that carry only the
  topic id.

## 031 Library exceptions in place of generic ones

- `\LogicException` in `src/Consumer/Internal/AssignmentConsumer.php:77,
  109`.
- `\LogicException` in `src/Consumer/Internal/GroupConsumer.php:107`
  (`commitRecords()` before the first join).
- `\RuntimeException` in `src/Consumer/Internal/OffsetLister.php:129`.
- `\RuntimeException` in
  `src/Producer/Internal/Sender/PartitionWorker.php:50`.
- `\LogicException` in `src/Producer/Internal/TopicProducer.php:68`
  ("TopicProducer is dead") and in
  `src/Producer/Internal/AsyncProducer.php:161` ("No producer record topic
  and no default").
- `\RuntimeException` in
  `src/Producer/Internal/IdempotencyCoordinator.php:141` ("InitProducerId
  failed").
- The produce path in `BatchProducer` is covered by task 008.
- `AGENTS.md` does not allow generic exceptions to reach the user. Check
  every `throw new \` in `src/` outside of `src/Protocol/Generated/` when
  this task is planned.
- Found in tasks 008 and 013: done already: `OffsetLister`,
  `PartitionWorker`, `IdempotencyCoordinator` ("InitProducerId failed") and
  `BatchProducer`. Still open in the produce path:
  `src/Producer/Internal/AsyncProducer.php` ("No producer record topic and
  no default"), `src/Producer/Internal/TopicProducer.php` ("TopicProducer is
  dead", a user reaches it with `produce()` after `close()`), and
  `src/Producer/Internal/RecordBatch.php` (the codec does not match).
- Found in task 040, from the code: `Consumer::consume()` (`src/Consumer.php`,
  `@api`) can throw `Amp\CancelledException`, for example when the setup of
  a direct consumer runs out of time, but its `@throws` does not name it.
  PHPStan then reports `catch (CancelledException)` around a direct call as
  a dead catch. Decide in this task whether a timeout of the setup reaches
  the user as `CancelledException` or as a library exception.

- Found in task 016, from the code: since task 016 a bulk `produce([...])`
  puts the exception of a record into its future. So the
  `\LogicException` "No producer record topic and no default" of
  `AsyncProducer::doProduce()` reaches the user through a failed future
  too. "TopicProducer is dead" is gone: it is `Exception\ProducerClosed`
  now.

- Found in task 019, from the code, not seen on a broker:
  `\UnexpectedValueException` can reach the user of a consumer in two
  places.
  - `GroupConsumer\OffsetResolver::extract()`
    (`src/Consumer/Internal/GroupConsumer/OffsetResolver.php`) throws it for
    a topic id that it does not know.
  - A read of a `TopicPartition\Map` with a partition that is not in it
    throws it. `FetchCycle::resolve()`
    (`src/Consumer/Internal/FetchCycle.php`, new in task 019) reads the
    answer of `OffsetLister::list()` this way after a reset. If a
    ListOffsets answer leaves out a partition that was asked for, the
    exception stops the consumer and leaves `consume()`. A correct broker
    answers for every partition.

## 026 Write and read performance

- **A batch is encoded again on every attempt.**
  `src/Producer/Internal/Sender/BatchProducer.php:56-57, 163-186`.
- **Per-record overhead in the producer.**
  `src/Producer/Internal/AsyncProducer.php:164-174` builds loggers for each
  record. `recordOverhead()` runs twice. `TopicProducer::flush()` rebuilds
  the futures array with a spread (lines 114-120).
- **`Records::add()` rebuilds the array for every record.**
  `src/Consumer/Internal/Protocol/Records.php:44-50`.
  Fixed in task 010, seen on a broker: a consumer needed about 9 s for
  40,000 records in one batch, and 0.13 s after the fix. The large fetch
  test of task 010 could not pass without it.
- Found in task 010, from the code: `Kafka::consume()` of the test kit
  (`tests/Testing/Kafka.php`) rebuilds its array of records with a spread
  on every batch. It is quadratic in the number of batches.
- **Extra copies of each fetched batch.**
  `src/Consumer/Internal/Protocol/RecordBatch.php`: `read`, `peek` for the
  CRC, `read` again. `array_filter` runs on every batch
  (`Fetcher.php:289-292`).
- **Socket reads use 8192-byte chunks.**
  `src/Internal/Connection.php:430`,
  `src/Internal/Connection/ReadBuffer.php:21-31`. A 1 MiB response needs
  about 128 wake-ups, and the frame is copied twice.
  `WriteBuffer.php:29-45` copies the whole request to add 4 bytes.
- **Known tagged fields are always encoded.**
  `generator/Generator.php:911-963`. Kafka omits a tagged field that has its
  default value.

## 027 One Produce request per broker

- `src/Producer/Internal/Sender/BatchProducer.php:163-186` always builds a
  request with one topic and one partition. N partitions on one broker mean
  N requests per linger interval.

## 042 Connection and metadata leftovers

Found while tasks 013, 014 and 015 were implemented. No task covered them.

- **A slow but legal request looks like a dead connection.** Solved in tasks
  015 and 021. A connection is closed only when a request timeout that the
  client itself started (`Internal\RequestTimeout`) has fired and nothing
  was read since it started. Group requests have such a timeout since task
  021: the request timeout, plus the rebalance timeout for JoinGroup and
  SyncGroup. What is left is in section 019: Fetch and ListOffsets have no
  client time limit.
- **Two metadata requests of the group consumer have no time limit.**
  `Cluster::lookup()` in `JoinController::balance()` and `refreshMetadata()`
  in the `UnknownBroker` branch of `Coordinator::request()` run with the
  cancellation of the consumer only. Found in task 021, from the code.
- **`Cluster::$topicAnswers` only grows.** `src/Internal/Cluster.php` keeps
  the number of the last metadata answer for every topic name it ever saw,
  also for deleted topics. A client that works with many short-lived topics
  leaks memory slowly. Found in task 013.
- **`Metadata::$loadedAtMs` is written and never read.** Found in task 013.
- **Old connection removes a new one.** `Broker` removes a connection from
  its list by kind, not by identity, and clears the opening slot by kind.
  Task 015 could not reproduce it: a new connection of a kind is made only
  after the old one was removed. Left as it is.
- Unverified, moved from section 015: if the connection is already closed
  when `onClose()` is registered in `Broker`, the closed connection stays in
  use. A `sessionLifetimeMs` of 0 on re-authentication makes every request
  re-authenticate. An IPv6 advertised host without brackets breaks
  `Endpoint::fromString`.
- **A scenario of the test kit that ran out of time keeps running.**
  `tests/Testing/Setup.php` stops waiting for the closure and cleans up, but
  the closure stays in the event loop until the process ends. It can disturb
  the next tests of the run. Found in task 038.
- Found in task 011, from the code: the log record `topic metadata error`
  in `Cluster::createMetadataSnapshot()` has the raw number of the response
  in `errorCode`, and the name of the error from the enum. For a code that
  the enum does not have the two do not match. Harmless.
- Found in task 020, seen on a broker once, not checked in the code:
  `Internal\Cluster::close()` did not end a metadata lookup that waited
  for a connection to a silent broker. The scenario: a direct consumer
  behind a proxy after `$proxy->silence()`, a request timeout of 10 s,
  `close()` during the setup. The lookup was still waiting 5 s after
  `close()`. It looks like a request that waits for a connection that is
  still opening does not see the close of the cluster. Task 020 does not
  depend on it any more: `DirectConsumer` ends its setup with its own
  cancellation.

## 043 Error codes after 133

- Found in task 011, from the code: `Protocol\ErrorCode` ends at
  `ShareSessionLimitReached` (133). `Errors.java` of Kafka trunk (commit
  `10d514e6`) has codes up to 145. A broker that sends one of them gets
  `UnknownServerError` from the client. One of them is retriable in Kafka:
  `MIRROR_CONFIG_NOT_AVAILABLE` (144). The client does not retry it. The
  fix adds cases to an `@api` enum. `tests/Protocol/ErrorCodeTest.php` has
  the fixed list of retriable errors and must get the new ones.
- Planned on 2026-11-27, checked against Kafka: `Errors.java` of the
  release 4.2.0 ends at `SHARE_SESSION_LIMIT_REACHED` (133), as
  `Protocol\ErrorCode` does. The codes 134-145 are only in the trunk. No
  released broker sends them, and their names can still change, while
  `ErrorCode` is `@api`. The task is deferred: see "Deferred to 0.2.x" in
  the journal `README.md`.

## 044 Limits of the idempotent sequence and epoch

Planned in task 018. No integration test can reach these limits, so the
task first needs a decision on how to test them.

- **The sequence does not wrap at int32 max.** Moved from section 018.
  `src/Producer/Internal/IdempotencyCoordinator.php` (`reserveSequence()`)
  only adds. After 2147483647 the Java client goes on with 0. A partition
  reaches the limit after 2^31 records of one producer. Only seen in the
  code.
- **The epoch has no upper limit.** Task 018 raises the epoch by one after
  each batch that failed for good. The epoch is an int16 on the wire. At
  32767 the Java client asks for a new producer id with InitProducerId.
  Only seen in the code.

## 045 Fetch at a rebalance and partition order

Moved from section 019 when task 019 was planned.

- Found in task 021, seen on a broker: a Fetch that is cancelled at a
  rebalance still holds its connection on the broker until
  `Consumer\Config::$maxWait` ends (5 s by default). The next Fetch of the
  member waits behind it on the same connection. Every rebalance is delayed
  by up to `maxWait`.
- Unverified, from the code: `Fetcher::createFetchRequest()`
  (`src/Consumer/Internal/Fetcher.php`) always sends the partitions in the
  same order. When an answer is cut at `Consumer\Config::$maxBytes`, the
  last partitions can starve. The Java client rotates the order.

## Checked and found correct

- Murmur2 matches the Java client. Record encoding, zigzag varints, null key
  and value, headers, negative timestamp deltas, CRC range.
- Sticky rotation of the partitioners. A record larger than `batchSize` is
  sent alone.
- Correlation id wrap. No double completion of a request.
- `Retry\Operation` attempt count and backoff.
- SCRAM and PLAIN exchange, session expiry.
- Fixed-width integers, compact lengths, nullable markers of strings, bytes
  and arrays, UUID byte order, tagged field order, request header versions.
- CRC32C.
- Field filling for JoinGroup, SyncGroup, Heartbeat, LeaveGroup,
  FindCoordinator and OffsetFetch in every version.
- Committed offset is the last offset plus one, with the leader epoch.
- Range and round-robin match the Java assignors for uneven partition
  counts.
- Offsets after compaction, empty batches and control batches. Resume in the
  middle of a batch.
