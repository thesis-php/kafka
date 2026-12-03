<?php

declare(strict_types=1);

namespace Thesis\Kafka;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\DeferredCancellation;
use Monolog\Handler\TestHandler;
use Monolog\Logger;
use Monolog\LogRecord;
use Testo\Assert;
use Testo\Retry;
use Testo\Test;
use Thesis\Kafka\Config\Endpoint;
use Thesis\Kafka\Exception\CommitRejected;
use Thesis\Kafka\Exception\ConsumerClosed;
use Thesis\Kafka\Exception\ProtocolError;
use Thesis\Kafka\Exception\RequestTimedOut;
use Thesis\Kafka\Testing\Kafka;
use Thesis\Time\TimeSpan;
use function Amp\async;
use function Amp\delay;

#[Retry(maxAttempts: 5, markFlaky: true)]
final readonly class GroupCommitTest
{
    /** A short heartbeat interval makes a member hear of a rebalance soon. */
    private const float HEARTBEAT_SECONDS = 0.3;

    /**
     * A fetch that is cancelled at a rebalance still holds its connection on
     * the broker until its wait ends. A short wait keeps the next fetch fast.
     */
    private const float MAX_WAIT_SECONDS = 0.3;

    #[Test]
    public function autocommitSkipsBatchInWork(): void
    {
        Kafka::test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $groupId = $kafka->groupId();
            $first = $kafka->groupConsumer($topic, $groupId, autocommit: true, autocommitInterval: TimeSpan::fromSeconds(0.2));

            foreach ($first->consume() as $batch) {
                Assert::same(self::values($batch), ['p0-0']);

                // The timer fires several times while the batch is in work.
                delay(1.2);

                break;
            }

            $first->close();

            Assert::same($kafka->committedOffset($groupId, $topic, 0), -1);

            $second = $kafka->groupConsumer($topic, $groupId);
            Assert::same(self::values($kafka->consume($second, count: 1)), ['p0-0']);
        });
    }

    #[Test]
    public function autocommitCommitsProcessedBatches(): void
    {
        Kafka::test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 2);

            $groupId = $kafka->groupId();
            $first = $kafka->groupConsumer($topic, $groupId, autocommit: true, autocommitInterval: TimeSpan::fromSeconds(0.2));

            /** @var list<list<?string>> $seen */
            $seen = [];

            foreach ($first->consume() as $batch) {
                $seen[] = self::values($batch);

                if (\count($seen) === 2) {
                    // The timer fires several times while the second batch is in work.
                    delay(1.2);

                    break;
                }
            }

            Assert::same($seen, [['p0-0'], ['p0-1']]);
            Assert::same($kafka->committedOffset($groupId, $topic, 0), 1);

            $first->close();

            Assert::same($kafka->committedOffset($groupId, $topic, 0), 1);

            $second = $kafka->groupConsumer($topic, $groupId);
            Assert::same(self::values($kafka->consume($second, count: 1)), ['p0-1']);
        });
    }

    #[Test]
    public function batchOfEndedGenerationIsNotCommitted(): void
    {
        Kafka::connect()->timeout(TimeSpan::fromSeconds(30))->test(static function (Kafka $kafka): void {
            $topic = $kafka->topic(partitions: 2);
            $producer = $kafka->producer();
            self::produceBatches($producer, $topic, partition: 0, count: 1);
            self::produceBatches($producer, $topic, partition: 1, count: 1);

            $groupId = $kafka->groupId();
            $heartbeat = TimeSpan::fromSeconds(self::HEARTBEAT_SECONDS);
            $maxWait = TimeSpan::fromSeconds(self::MAX_WAIT_SECONDS);

            // The timer does not fire in this test. Only the commits before the rejoin and at close() run.
            $first = $kafka->groupConsumer(
                $topic,
                $groupId,
                autocommit: true,
                autocommitInterval: TimeSpan::fromSeconds(60),
                heartbeatInterval: $heartbeat,
                maxWait: $maxWait,
            );

            $stop = new DeferredCancellation();
            $partition = null;

            foreach ($first->consume(cancellation: $stop->getCancellation()) as $batch) {
                $partition = $batch[0]->partition;

                // A rebalance ends the generation of this batch while it is in work.
                $second = $kafka->groupConsumer($topic, $groupId, heartbeatInterval: $heartbeat, maxWait: $maxWait);
                Assert::count($kafka->consume($second, count: 1), 1);

                // The iteration ends on its own after this batch.
                $stop->cancel();
            }

            if ($partition === null) {
                Assert::fail('The first member read no batch.');
            }

            $first->close();

            // The partition of the batch can belong to either member now. Nobody committed it.
            Assert::same($kafka->committedOffset($groupId, $topic, $partition), -1);
        });
    }

    #[Test]
    public function closeCommitsProcessedBatch(): void
    {
        $log = new TestHandler();

        Kafka::connect()->logger(new Logger('test', [$log]))->test(static function (Kafka $kafka) use ($log): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $groupId = $kafka->groupId();

            // The timer does not fire in this test. Only the commit at close() sends the batch.
            $consumer = $kafka->groupConsumer($topic, $groupId, autocommit: true, autocommitInterval: TimeSpan::fromSeconds(60));
            Assert::same(self::values($kafka->consume($consumer, count: 1)), ['p0-0']);

            $consumer->close();

            Assert::same($kafka->committedOffset($groupId, $topic, 0), 1);
            // A normal close() tries no commit that fails.
            Assert::same(
                array_values(array_filter($log->getRecords(), static fn(LogRecord $record) => $record->message === 'autocommit failed')),
                [],
            );
        });
    }

    #[Test]
    public function commitUncommittedInsideLoop(): void
    {
        Kafka::test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            $producer = $kafka->producer();
            self::produceBatches($producer, $topic, partition: 0, count: 1);

            $groupId = $kafka->groupId();
            $first = $kafka->groupConsumer($topic, $groupId);

            foreach ($first->consume() as $batch) {
                Assert::same(self::values($batch), ['p0-0']);
                $first->commitUncommitted();

                break;
            }

            $first->close();

            Assert::same($kafka->committedOffset($groupId, $topic, 0), 1);

            $producer->produceSync(new Producer\Record(value: 'p0-1', topic: $topic, partition: 0));

            $second = $kafka->groupConsumer($topic, $groupId);
            Assert::same(self::values($kafka->consume($second, count: 1)), ['p0-1']);
        });
    }

    #[Test]
    public function commitUncommittedThrowsWhenBrokerIsLost(): void
    {
        Kafka::connect(Kafka::PROXIED_BROKER)->timeout(TimeSpan::fromSeconds(30))->test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $groupId = $kafka->groupId();

            // A long heartbeat interval: the group does not fail while the broker is lost.
            [$proxy, $consumer] = $kafka->proxiedGroupConsumer(
                $topic,
                requestTimeout: TimeSpan::fromSeconds(1),
                sessionTimeout: TimeSpan::fromSeconds(20),
                heartbeatInterval: TimeSpan::fromSeconds(5),
                groupId: $groupId,
            );

            Assert::same(self::values($kafka->consume($consumer, count: 1)), ['p0-0']);

            $proxy->disconnect();

            $failure = null;

            try {
                $consumer->commitUncommitted();
            } catch (Exception $e) {
                $failure = $e;
            }

            Assert::instanceOf($failure, Exception::class);
            Assert::same($kafka->committedOffset($groupId, $topic, 0), -1);

            $proxy->reconnect();

            // The consumer is not closed, and the position is still there.
            $consumer->commitUncommitted();

            Assert::same($kafka->committedOffset($groupId, $topic, 0), 1);
        });
    }

    #[Test]
    public function commitTimeLimitThrowsRequestTimedOut(): void
    {
        Kafka::connect(Kafka::PROXIED_BROKER)->timeout(TimeSpan::fromSeconds(30))->test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $groupId = $kafka->groupId();

            // A long heartbeat interval: the group does not fail while the broker is silent.
            [$proxy, $consumer] = $kafka->proxiedGroupConsumer(
                $topic,
                requestTimeout: TimeSpan::fromSeconds(1),
                sessionTimeout: TimeSpan::fromSeconds(20),
                heartbeatInterval: TimeSpan::fromSeconds(5),
                groupId: $groupId,
            );

            Assert::same(self::values($kafka->consume($consumer, count: 1)), ['p0-0']);

            $proxy->silence();

            $failure = null;

            try {
                $consumer->commitUncommitted();
            } catch (RequestTimedOut $e) {
                $failure = $e;
            }

            Assert::instanceOf($failure, RequestTimedOut::class);
            Assert::instanceOf($failure->getPrevious(), CancelledException::class);

            $proxy->endSilence();

            $consumer->commitUncommitted();

            Assert::same($kafka->committedOffset($groupId, $topic, 0), 1);
        });
    }

    #[Test]
    public function commitDuringCloseThrowsConsumerClosed(): void
    {
        Kafka::connect(Kafka::PROXIED_BROKER)->timeout(TimeSpan::fromSeconds(30))->test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $groupId = $kafka->groupId();

            [$proxy, $consumer] = $kafka->proxiedGroupConsumer(
                $topic,
                requestTimeout: TimeSpan::fromSeconds(5),
                sessionTimeout: TimeSpan::fromSeconds(2),
                heartbeatInterval: TimeSpan::fromSeconds(self::HEARTBEAT_SECONDS),
                groupId: $groupId,
            );

            Assert::same(self::values($kafka->consume($consumer, count: 1)), ['p0-0']);

            $proxy->silence();

            $commit = async($consumer->commitUncommitted(...));

            // The commit waits for the silent coordinator now.
            delay(0.5);
            $consumer->close();

            $failure = null;

            try {
                $commit->await();
            } catch (ConsumerClosed $e) {
                $failure = $e;
            }

            Assert::instanceOf($failure, ConsumerClosed::class);
            Assert::same($kafka->committedOffset($groupId, $topic, 0), -1);
        });
    }

    #[Test]
    public function rejectedByBroker(): void
    {
        Kafka::connect()->timeout(TimeSpan::fromSeconds(30))->test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $groupId = $kafka->groupId();
            $rebalanceTimeout = TimeSpan::fromSeconds(1);

            // The first member hears of the rebalance only with its next heartbeat, much later.
            $first = $kafka->groupConsumer(
                $topic,
                $groupId,
                rebalanceTimeout: $rebalanceTimeout,
                sessionTimeout: TimeSpan::fromSeconds(30),
                heartbeatInterval: TimeSpan::fromSeconds(25),
            );

            $records = $kafka->consume($first, count: 1);
            Assert::same(self::values($records), ['p0-0']);
            \assert($records !== []);

            $firstMembers = $kafka->groupMembers($groupId);
            Assert::count($firstMembers, 1);

            $second = $kafka->groupConsumer($topic, $groupId, rebalanceTimeout: $rebalanceTimeout);
            Assert::same(self::values($kafka->consume($second, count: 1)), ['p0-0']);

            $kafka
                ->poll(static fn(Cancellation $_) => $kafka->groupMembers($groupId))
                ->expecting('a group with the second member only')
                ->describedBy(static fn(array $members) => implode(', ', $members))
                ->until(static fn(array $members) => \count($members) === 1 && $members !== $firstMembers);

            $failure = null;

            try {
                $first->commitRecords($records);
            } catch (CommitRejected $e) {
                $failure = $e;
            }

            Assert::instanceOf($failure, CommitRejected::class);
            Assert::same(array_map(\strval(...), $failure->partitions), ["{$topic}/0"]);
            Assert::instanceOf($failure->getPrevious(), ProtocolError::class);
            Assert::same($kafka->committedOffset($groupId, $topic, 0), -1);
        });
    }

    #[Test]
    public function notOwnedPartitionIsNotCommitted(): void
    {
        Kafka::connect()->timeout(TimeSpan::fromSeconds(30))->test(static function (Kafka $kafka): void {
            $topic = $kafka->topic(partitions: 2);
            $producer = $kafka->producer();
            self::produceBatches($producer, $topic, partition: 0, count: 1);
            self::produceBatches($producer, $topic, partition: 1, count: 1);

            $groupId = $kafka->groupId();
            $heartbeat = TimeSpan::fromSeconds(self::HEARTBEAT_SECONDS);
            $maxWait = TimeSpan::fromSeconds(self::MAX_WAIT_SECONDS);

            $first = $kafka->groupConsumer($topic, $groupId, heartbeatInterval: $heartbeat, maxWait: $maxWait);
            $before = $kafka->consume($first, count: 2);
            Assert::same(self::partitions($before), [0, 1]);

            $second = $kafka->groupConsumer($topic, $groupId, heartbeatInterval: $heartbeat, maxWait: $maxWait);
            $secondPartitions = self::partitions($kafka->consume($second, count: 1));
            Assert::count($secondPartitions, 1);

            $lost = $secondPartitions[0] ?? 0;
            $kept = $lost === 0 ? 1 : 0;

            // A record of the new generation: the first member knows its new assignment now.
            Assert::same(self::partitions($kafka->consume($first, count: 1)), [$kept]);

            $lostRecord = self::recordOf($before, $lost);
            $keptRecord = self::recordOf($before, $kept);

            $failure = null;

            try {
                $first->commitRecords($lostRecord);
            } catch (CommitRejected $e) {
                $failure = $e;
            }

            Assert::instanceOf($failure, CommitRejected::class);
            Assert::same(array_map(\strval(...), $failure->partitions), ["{$topic}/{$lost}"]);
            Assert::same($failure->getPrevious(), null);

            $failure = null;

            try {
                $first->commitRecords([$keptRecord, $lostRecord]);
            } catch (CommitRejected $e) {
                $failure = $e;
            }

            Assert::instanceOf($failure, CommitRejected::class);
            Assert::same(array_map(\strval(...), $failure->partitions), ["{$topic}/{$lost}"]);
            Assert::same($kafka->committedOffset($groupId, $topic, $lost), -1);
            Assert::same($kafka->committedOffset($groupId, $topic, $kept), -1);
        });
    }

    #[Test]
    public function commitBeforeFirstJoinIsRejected(): void
    {
        Kafka::test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $reader = $kafka->groupConsumer($topic);
            $records = $kafka->consume($reader, count: 1);
            \assert($records !== []);

            $groupId = $kafka->groupId();
            $consumer = $kafka->groupConsumer($topic, $groupId);

            // Nothing is delivered before the first join, so there is nothing to commit.
            $consumer->commitUncommitted();

            $failure = null;

            try {
                $consumer->commitRecords($records);
            } catch (CommitRejected $e) {
                $failure = $e;
            }

            Assert::instanceOf($failure, CommitRejected::class);
            Assert::same(array_map(\strval(...), $failure->partitions), ["{$topic}/0"]);
            Assert::same($kafka->committedOffset($groupId, $topic, 0), -1);
        });
    }

    #[Test]
    public function lostPartitionHasNoOldPosition(): void
    {
        $log = new TestHandler();

        Kafka::connect()->logger(new Logger('test', [$log]))->timeout(TimeSpan::fromSeconds(40))->test(static function (Kafka $kafka) use ($log): void {
            $topic = $kafka->topic(partitions: 2);
            $producer = $kafka->producer();
            self::produceBatches($producer, $topic, partition: 0, count: 1);
            self::produceBatches($producer, $topic, partition: 1, count: 1);

            $groupId = $kafka->groupId();
            $heartbeat = TimeSpan::fromSeconds(self::HEARTBEAT_SECONDS);
            $maxWait = TimeSpan::fromSeconds(self::MAX_WAIT_SECONDS);

            // The first member reads offset 0 of both partitions and does not commit.
            $first = $kafka->groupConsumer($topic, $groupId, heartbeatInterval: $heartbeat, maxWait: $maxWait);
            Assert::same(self::partitions($kafka->consume($first, count: 2)), [0, 1]);

            $second = $kafka->groupConsumer($topic, $groupId, heartbeatInterval: $heartbeat, maxWait: $maxWait);
            $secondPartitions = self::partitions($kafka->consume($second, count: 1));
            Assert::count($secondPartitions, 1);

            $moved = $secondPartitions[0] ?? 0;

            // The second member reads further, commits and leaves.
            self::produceBatches($producer, $topic, partition: $moved, count: 2, from: 1);
            Assert::same(self::values($kafka->consume($second, count: 2)), ["p{$moved}-1", "p{$moved}-2"]);
            $second->commitUncommitted();
            $second->close();

            Assert::same($kafka->committedOffset($groupId, $topic, $moved), 3);

            // The first member owns both partitions again: its second generation with both.
            $kafka
                ->poll(static fn(Cancellation $_) => self::startsWithBothPartitions($log, $topic))
                ->expecting('two generations of the first member with both partitions')
                ->until(static fn(int $count) => $count >= 2);

            $first->commitUncommitted();

            Assert::same($kafka->committedOffset($groupId, $topic, $moved), 3);
        });
    }

    #[Test]
    public function closeWithAutocommitIsBounded(): void
    {
        Kafka::connect(Kafka::PROXIED_BROKER)->timeout(TimeSpan::fromSeconds(40))->test(static function (Kafka $kafka): void {
            $topic = $kafka->topic();
            self::produceBatches($kafka->producer(), $topic, partition: 0, count: 1);

            $proxy = $kafka->proxy(new Endpoint('kafka-proxied-standalone', 9094), 19094);
            $client = $kafka->createClient(seeds: [$proxy->endpoint], requestTimeout: TimeSpan::fromSeconds(3));

            // The timer does not fire in this test. Only the commit at close() sends the batch.
            $consumer = $kafka->groupConsumer(
                $topic,
                autocommit: true,
                autocommitInterval: TimeSpan::fromSeconds(60),
                client: $client,
                sessionTimeout: TimeSpan::fromSeconds(10),
                heartbeatInterval: TimeSpan::fromSeconds(self::HEARTBEAT_SECONDS),
            );

            Assert::same(self::values($kafka->consume($consumer, count: 1)), ['p0-0']);

            $proxy->silence();

            $started = hrtime(true);
            $consumer->close();
            $elapsed = (hrtime(true) - $started) / 1e9;

            // One request timeout (3 s) for the commit and one for the leave.
            Assert::true($elapsed < 8.0, \sprintf('close() took %.1f s.', $elapsed));
        });
    }

    /**
     * @param non-empty-string $topic
     * @param non-negative-int $partition
     * @param positive-int $count
     * @param non-negative-int $from
     */
    private static function produceBatches(Producer $producer, string $topic, int $partition, int $count, int $from = 0): void
    {
        // One produce call makes one record batch.
        for ($i = $from; $i < $from + $count; ++$i) {
            $producer->produceSync(new Producer\Record(value: "p{$partition}-{$i}", topic: $topic, partition: $partition));
        }
    }

    /**
     * @param list<Consumer\Record> $records
     * @return list<?string>
     */
    private static function values(array $records): array
    {
        return array_map(static fn(Consumer\Record $record) => $record->value, $records);
    }

    /**
     * @param list<Consumer\Record> $records
     * @return list<non-negative-int>
     */
    private static function partitions(array $records): array
    {
        $partitions = array_values(array_unique(array_map(static fn(Consumer\Record $record) => $record->partition, $records)));
        sort($partitions);

        return $partitions;
    }

    /**
     * @param list<Consumer\Record> $records
     */
    private static function recordOf(array $records, int $partition): Consumer\Record
    {
        foreach ($records as $record) {
            if ($record->partition === $partition) {
                return $record;
            }
        }

        Assert::fail("No record of partition {$partition}.");
    }

    /**
     * @return int how many generations started with both partitions of the topic
     */
    private static function startsWithBothPartitions(TestHandler $log, string $topic): int
    {
        $count = 0;

        foreach ($log->getRecords() as $record) {
            if ($record->message !== 'group started') {
                continue;
            }

            $offsets = json_encode($record->context['offsets'] ?? [], JSON_THROW_ON_ERROR);

            if (str_contains($offsets, "{$topic}\\/0") && str_contains($offsets, "{$topic}\\/1")) {
                ++$count;
            }
        }

        return $count;
    }
}
