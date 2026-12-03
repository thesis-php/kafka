# 022 Group commits

Type: fixes

## Goal

A commit of a group consumer saves only what the user has processed, and it
tells the user when it fails. Today the autocommit timer commits records
that the user still works on, `commitUncommitted()` hides every failure, and
a commit at a rebalance can move the offset of a partition that another
member owns.

## Context

- The findings are in `audit-findings.md`, section "022". Read it first.
  They were checked against the code when this task was planned. The note
  "Planned in task 022" at the end of the section says what is still true.
- The public API of commits is `Thesis\Kafka\ConsumerSession`
  (`src/ConsumerSession.php`): `commitRecords()` and `commitUncommitted()`.
  Both are "group mode only". `Consumer\Internal\DirectConsumer` implements
  them as empty methods.
- `Consumer\Internal\GroupConsumer` (`src/Consumer/Internal/GroupConsumer.php`)
  implements them for a group. The requests are built in
  `GroupConsumer\OffsetCommitter`. It keeps one position per partition in
  `$committable`: the highest delivered offset + 1.
- When a batch is marked. `GroupConsumer::accept()` calls
  `OffsetCommitter::mark()` and returns the records.
  `Consumer\Internal\Buffer::iterate()` yields them after that. So a batch
  is in `$committable` before the user sees it.
- The autocommit timer. With `Consumer\GroupConfig::$autocommit` the first
  `consume()` starts a timer (`EventLoop::repeat`) that calls
  `GroupConsumer::doCommitUncommitted()`. The timer fires while the user
  processes a batch, and commits this batch. A crash in the middle of the
  batch loses the rest of it.
- `GroupConsumer::run()` also calls `doCommitUncommitted()` when a
  generation ends, with autocommit only. This is the commit before a rejoin
  and the commit at `close()`. It has no cancellation.
  `GroupConsumer\Coordinator::request()` then makes up to 5 attempts, each
  with `Config::$requestTimeout`. The leave request in
  `GroupConsumer::leaveGroup()` has one time limit since task 021.
- `doCommitUncommitted()` catches every `\Throwable` and writes a warning to
  the log. The public `commitUncommitted()` calls it, so it never throws.
  Its doc says `@throws Exception`.
- `commitRecords()` throws `\LogicException` before the first join. After
  that it sends every record it gets, with the member id and the generation
  of `GroupConsumer::$membership`. It does not look at
  `GroupConsumer\Membership::$assignments`. In the classic group protocol
  the broker does not check who owns a partition. So a member can commit a
  record of a partition that it lost at a rebalance.
- `OffsetCommitter::commitUncommitted()` sends only the partitions of the
  current assignment, but it keeps the positions of the other partitions in
  `$committable`. When the member gets such a partition back later, the old
  position is sent, also when another member has committed a higher one.
- Errors of the broker. When the generation of the member is not the
  current one, the broker answers `ErrorCode::RebalanceInProgress`,
  `ErrorCode::IllegalGeneration` or `ErrorCode::UnknownMemberID`. Today the
  user gets `Exception\ProtocolError`.
- A time limit. `Coordinator::request()` throws the `CancelledException` of
  its own time limit after its last attempt. Task 020 turns it into
  `Exception\RequestTimedOut` in the group loop. The commit methods do not.
- Nothing stops a commit on a closed consumer. The member has left the
  group, and the connections are closed.
- Java client, for comparison: with `enable.auto.commit` the positions of a
  `poll()` are committed by a later `poll()` or by `close()`, not while the
  user works on them.
  https://kafka.apache.org/documentation/#consumerconfigs_enable.auto.commit
- The test kit has what the tests need: `groupConsumer()` with
  `autocommit:`, `autocommitInterval:`, `rebalanceTimeout:`,
  `heartbeatInterval:`, `sessionTimeout:`; `groupMembers()`;
  `proxiedGroupConsumer()` and the proxy; `commitOffset()`; `$kafka->client`
  for a raw `OffsetFetch` request.

## What to do

The consumer knows two positions for a partition. The delivered position is
behind the last batch that was given to the user. The processed position is
behind the last batch that the user has finished.

Everything that the consumer commits on its own uses the processed
position: the timer, the commit before a rejoin, the commit at `close()`.
A commit that the user asks for with `commitUncommitted()` uses the
delivered position, as its doc says. The user calls it, so the user says
that the work is done.

The commit methods tell the truth. A failed commit throws. A commit that
the group rejects because of a rebalance throws its own exception, so the
user can tell it from a broken broker. A commit never touches a partition
that the member does not own now.

The commit at `close()` has a time limit, as the leave request has.

Think about two commits at the same time: the timer and a commit of the
user, or the timer and the commit before a rejoin. A position that is
already committed must not be replaced by a lower one.

## Decisions

- Processed. A batch is processed when the iteration of `consume()` asks
  for the next batch, or when the iteration ends on its own after this
  batch (the end of a Poll, the cancellation, `close()`). A batch whose
  loop body ended with `break` or with an exception is not processed. A
  later processed batch of the same partition covers it, because a
  committed offset covers everything before it.
- The autocommit timer, the commit before a rejoin and the commit at
  `close()` send only processed positions. They never send the batch that
  the user works on.
- `commitUncommitted()` sends the delivered positions of the partitions
  that the member owns now. A call inside the loop body commits the current
  batch too. Its doc already says so.
- `commitRecords()` does not change what it commits: the highest offset + 1
  of the given records per partition.
- `close()` does not wait for the user. With autocommit, a batch that is in
  work when `close()` is called is not committed, and the next member reads
  it again.
- New `@api` class `Thesis\Kafka\Exception\CommitRejected`. It extends
  `Thesis\Kafka\Exception`. It has one public readonly property,
  `$partitions` (`non-empty-list<TopicPartition>`): the partitions whose
  commit was rejected. When the broker rejected the commit, the previous
  exception is the `Exception\ProtocolError` with the errors of the broker.
- The broker rejects a commit with `RebalanceInProgress`,
  `IllegalGeneration` or `UnknownMemberID`: `commitRecords()` and
  `commitUncommitted()` throw `CommitRejected` with the partitions of the
  request. There is no retry and no wait for the rejoin. The records come
  again to the member that owns the partition.
- Ownership. `commitRecords()` with a record of a partition that is not in
  the current assignment throws `CommitRejected` with these partitions. It
  commits nothing, also not the partitions that the member owns, and it
  sends no request. Before the first join the member owns nothing, so this
  is the same case. The `\LogicException` of `commitRecords()` is removed.
- At a rebalance the consumer forgets the positions of the partitions that
  it lost. A partition that comes back later starts without an old
  position.
- Every other error of the broker stays `Exception\ProtocolError`. A time
  limit of the commit request reaches the user as
  `Exception\RequestTimedOut`, not as `CancelledException`.
- A failed or rejected commit of the user does not close the consumer. The
  positions stay, so a later commit can send them.
- A failure of a commit that the consumer makes on its own (the timer,
  before a rejoin, at `close()`) is written to the log, as today. It does
  not reach the user and does not close the consumer.
- A closed consumer: `commitRecords()` and `commitUncommitted()` throw
  `Exception\ConsumerClosed` after `close()` and after a fatal error. They
  send no request.
- `commitUncommitted()` before the first join, or with nothing delivered,
  is a no-op, as today.
- The commit at `close()` has one time limit for all its attempts: the
  request timeout, but not more than the session timeout. This is the rule
  of the leave request from task 021.
- The methods of `DirectConsumer` stay empty.
- `ConsumerSession`: the signatures do not change. Update the docs of both
  methods and add `@throws Exception\CommitRejected`,
  `@throws Exception\ConsumerClosed` and `@throws Exception\RequestTimedOut`.
- Test first: write the failing test before the fix, where a test can show
  the problem.

## Tests

- Autocommit does not commit a batch in work: a group consumer with a short
  `autocommitInterval` gets a batch and stays in the loop body for several
  intervals. Then it leaves the loop with `break` and is closed. A new
  member of the same group reads the same records again.
- Autocommit commits processed batches: the consumer processes the first
  batch and stays in the loop body of the second one for several intervals,
  then `break` and `close()`. A new member of the group starts at the
  second batch.
- The existing `GroupConsumerTest::autocommit` passes without changes.
- `commitUncommitted()` inside the loop: the consumer calls it in the loop
  body of the first batch, then `break` and `close()`. A new member does
  not read this batch again.
- `commitUncommitted()` throws: a group consumer behind a proxy
  (`proxiedGroupConsumer()`) reads a record. The proxy cuts the broker
  off. `commitUncommitted()` throws a library exception. The consumer is
  not closed by this exception.
- Rejected by the broker: member A has a short `rebalanceTimeout` and a
  long `heartbeatInterval`, and it has read a record. Member B joins. The
  test waits until `groupMembers()` gives only B. `commitRecords()` of A
  throws `CommitRejected` that names the partition, and the previous
  exception is a `ProtocolError`. The committed offset of the group did not
  move (a raw `OffsetFetch`).
- Not owned: a topic with 2 partitions. Member A reads records of both.
  Member B joins and gets one partition. `commitRecords()` of A with a
  record of that partition throws `CommitRejected` with this partition. The
  committed offset of the partition did not move. A call with records of
  both partitions commits nothing for the partition that A still owns.
- Before the first join: `commitRecords()` on a new group consumer, with a
  record that another consumer read, throws `CommitRejected`.
- A lost partition has no old position: member A reads partition 1 up to
  an offset and does not commit. Member B joins, gets partition 1, reads
  further, commits and is closed. A gets the partition back.
  `commitUncommitted()` of A does not move the committed offset of
  partition 1 back.
- Closed consumer: after `close()` both commit methods throw
  `ConsumerClosed`. The same after a fatal error (the setup of
  `ConsumerLifecycleTest` for a fatal error of a group consumer).
- `close()` with autocommit is bounded: a group consumer with autocommit
  behind a proxy has a processed batch. The proxy goes silent. `close()`
  returns in about the request timeout for the commit and the same for the
  leave, not in five request timeouts.
- `GroupConsumerTest::twoMembersEachOwnOnePartition` has a race: when
  member A joins alone first, it reads partition 0, and after the rebalance
  B can read it again. Produce the records only when the group has both
  members and each of them has its partition.
- The other existing tests pass without changes.

## Acceptance criteria

- [ ] The autocommit timer, the commit before a rejoin and the commit at
      `close()` never commit a batch that the user has not finished.
- [ ] `commitUncommitted()` throws when the commit fails.
- [ ] A commit that the group rejects at a rebalance throws
      `CommitRejected`.
- [ ] `commitRecords()` commits nothing when a record belongs to a
      partition that the member does not own, and throws `CommitRejected`.
- [ ] A partition that the member lost and got back is not committed with
      an old position.
- [ ] Both commit methods throw `ConsumerClosed` on a closed consumer.
- [ ] No `\LogicException` and no `CancelledException` reaches the user
      from a commit method.
- [ ] `close()` with autocommit ends in a bounded time when the coordinator
      does not answer.
- [ ] `twoMembersEachOwnOnePartition` has no race.
- [ ] `README.md`, sections "Commit" and "Autocommit", says what each kind
      of commit saves, what `CommitRejected` means, and that the batch in
      work is not committed by autocommit.
- [ ] `make check` passes.

## Out of scope

- The topic id in the commit request (task 009).
- How many attempts a group request has, a consumer that survives a short
  outage of the coordinator, static membership and `FencedInstanceID`
  (task 023).
- Other generic exceptions (task 031). Only the `\LogicException` of
  `commitRecords()` is removed here.
- `commitRecords()` with a record of an earlier generation, for a partition
  that the member lost and owns again. A `Consumer\Record` does not know
  its generation, so such a commit can still move the offset back. It is
  written down in `audit-findings.md`, section "022".
- Commits of a direct consumer.
- Commits inside a transaction (task 006).

## Depends on

- 020 Consumer lifecycle
- 021 Group close and rebalance
