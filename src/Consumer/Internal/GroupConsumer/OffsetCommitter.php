<?php

declare(strict_types=1);

namespace Thesis\Kafka\Consumer\Internal\GroupConsumer;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\DeferredFuture;
use Amp\Future;
use Ramsey\Uuid\Uuid;
use Thesis\Kafka\Consumer;
use Thesis\Kafka\Exception;
use Thesis\Kafka\Internal\Cluster;
use Thesis\Kafka\Protocol\ErrorCode;
use Thesis\Kafka\Protocol\Errors;
use Thesis\Kafka\Protocol\Generated;
use Thesis\Kafka\TopicPartition;

/**
 * Keeps two positions per owned partition and commits them. The delivered
 * position is behind the last batch that was given to the user. The processed
 * position is behind the last batch that the user has finished.
 *
 * Commits run one after another. So a commit that started later never reaches
 * the coordinator before an earlier one, and a committed position is not
 * replaced by a lower one.
 *
 * @internal
 */
final class OffsetCommitter
{
    /**
     * The membership of the current generation. Commits carry its member id and generation.
     */
    private ?Membership $membership = null;

    /**
     * The partitions of the current generation.
     *
     * @var TopicPartition\Map<true>
     */
    private TopicPartition\Map $owned;

    /** @var TopicPartition\Map<EpochOffset> */
    private readonly TopicPartition\Map $delivered;

    /** @var TopicPartition\Map<EpochOffset> */
    private readonly TopicPartition\Map $processed;

    /**
     * Per owned partition: the offset that this member has committed last.
     *
     * @var TopicPartition\Map<int>
     */
    private TopicPartition\Map $committed;

    /**
     * Completes when the last commit that started has ended.
     *
     * @var Future<null>
     */
    private Future $last;

    public function __construct(
        private readonly Cluster $cluster,
        private readonly Coordinator $coordinator,
        private readonly Consumer\GroupConfig $group,
    ) {
        $this->owned = new TopicPartition\Map();
        $this->delivered = new TopicPartition\Map();
        $this->processed = new TopicPartition\Map();
        $this->committed = new TopicPartition\Map();
        $this->last = Future::complete();
    }

    /**
     * Starts a new generation. The positions of the lost partitions are
     * forgotten: another member owns them now and commits them itself.
     */
    public function assign(Membership $membership): void
    {
        /** @var TopicPartition\Map<true> $owned */
        $owned = new TopicPartition\Map();
        foreach ($membership->assignments as $tp) {
            $owned[$tp] = true;
        }

        $this->membership = $membership;
        $this->owned = $owned;

        foreach ([$this->delivered, $this->processed, $this->committed] as $positions) {
            $lost = [];
            foreach ($positions as $tp) {
                if (!isset($owned[$tp])) {
                    $lost[] = $tp;
                }
            }

            foreach ($lost as $tp) {
                unset($positions[$tp]);
            }
        }
    }

    /**
     * The batch is given to the user now. It is a batch of the current generation.
     *
     * @param non-empty-list<Consumer\Record> $batch
     */
    public function delivered(array $batch): void
    {
        foreach (self::offsets($batch)->iter() as $tp => $offset) {
            self::advance($this->delivered, $tp, $offset);
        }
    }

    /**
     * The user has finished the batch.
     */
    public function processed(Delivery $delivery): void
    {
        // The generation of the batch has ended while the user worked on it. Its
        // partition can belong to another member now. A later batch covers it.
        if (!$delivery->session->live()) {
            return;
        }

        foreach (self::offsets($delivery->records)->iter() as $tp => $offset) {
            self::advance($this->processed, $tp, $offset);
        }
    }

    /**
     * Commit exactly the given records: for each {@see TopicPartition} the highest
     * record offset + 1, i.e. the next offset to read.
     *
     * @param non-empty-list<Consumer\Record> $records
     * @throws Exception\CommitRejected
     * @throws Exception
     * @throws CancelledException
     */
    public function commitRecords(array $records, Cancellation $cancellation): void
    {
        $offsets = self::offsets($records);

        $this->commit(function () use ($offsets): TopicPartition\Map {
            $lost = [];
            foreach ($offsets as $tp) {
                if (!isset($this->owned[$tp])) {
                    $lost[] = $tp;
                }
            }

            if ($lost !== []) {
                throw new Exception\CommitRejected($lost);
            }

            return $offsets;
        }, $cancellation);
    }

    /**
     * Commit the delivered position of every owned partition that has not been committed yet.
     *
     * @throws Exception\CommitRejected
     * @throws Exception
     * @throws CancelledException
     */
    public function commitDelivered(Cancellation $cancellation): void
    {
        $this->commit(fn() => $this->uncommitted($this->delivered), $cancellation);
    }

    /**
     * Commit the processed position of every owned partition that has not been committed yet.
     *
     * @throws Exception\CommitRejected
     * @throws Exception
     * @throws CancelledException
     */
    public function commitProcessed(Cancellation $cancellation): void
    {
        $this->commit(fn() => $this->uncommitted($this->processed), $cancellation);
    }

    /**
     * @param \Closure(): TopicPartition\Map<EpochOffset> $select gives the offsets when the commit can start
     * @throws Exception
     * @throws CancelledException
     */
    private function commit(\Closure $select, Cancellation $cancellation): void
    {
        $previous = $this->last;
        $done = new DeferredFuture();
        $this->last = $done->getFuture();

        try {
            $previous->await($cancellation);
            $this->send($select(), $cancellation);
        } finally {
            // A commit that stopped waiting still lets the next one start only after the previous one.
            $previous->finally($done->complete(...))->ignore();
        }
    }

    /**
     * @param TopicPartition\Map<EpochOffset> $offsets
     * @throws Exception
     * @throws CancelledException
     */
    private function send(TopicPartition\Map $offsets, Cancellation $cancellation): void
    {
        $partitions = [];
        foreach ($offsets as $tp) {
            $partitions[] = $tp;
        }

        $membership = $this->membership;
        if ($membership === null || $partitions === []) {
            return;
        }

        $metadata = $this->cluster->metadata();

        /** @var array<non-empty-string, list<Generated\OffsetCommitRequest\OffsetCommitRequestTopic\OffsetCommitRequestPartition>> $byTopic */
        $byTopic = [];
        foreach ($partitions as $tp) {
            $byTopic[$tp->topic][] = new Generated\OffsetCommitRequest\OffsetCommitRequestTopic\OffsetCommitRequestPartition(
                partitionIndex: $tp->partition,
                committedOffset: $offsets[$tp]->offset,
                committedLeaderEpoch: $offsets[$tp]->epoch,
                committedMetadata: null,
            );
        }

        $topics = [];
        foreach ($byTopic as $topic => $topicPartitions) {
            $topics[] = new Generated\OffsetCommitRequest\OffsetCommitRequestTopic(
                name: $topic,
                topicId: $metadata->topics[$topic]->topicId ?? Uuid::fromString(Uuid::NIL),
                partitions: $topicPartitions,
            );
        }

        $response = $this->coordinator->request(
            new Generated\OffsetCommitRequest(
                groupId: $this->group->groupId,
                generationIdOrMemberEpoch: $membership->generationId,
                memberId: $membership->memberId,
                groupInstanceId: $this->group->groupInstanceId,
                retentionTimeMs: -1, // broker default
                topics: $topics,
            ),
            $cancellation,
        );

        $errors = Errors::for($response);
        if (!$errors->empty()) {
            // The generation of the member is not the current one: a rebalance has started or ended.
            if ($errors->has(ErrorCode::RebalanceInProgress, ErrorCode::IllegalGeneration, ErrorCode::UnknownMemberID)) {
                throw new Exception\CommitRejected($partitions, new Exception\ProtocolError($errors));
            }

            throw new Exception\ProtocolError($errors);
        }

        foreach ($partitions as $tp) {
            // A partition lost while the request ran is not ours to track.
            if (isset($this->owned[$tp])) {
                $this->committed[$tp] = $offsets[$tp]->offset;
            }
        }
    }

    /**
     * @param TopicPartition\Map<EpochOffset> $positions
     * @return TopicPartition\Map<EpochOffset>
     */
    private function uncommitted(TopicPartition\Map $positions): TopicPartition\Map
    {
        /** @var TopicPartition\Map<EpochOffset> $offsets */
        $offsets = new TopicPartition\Map();

        foreach ($positions as $tp) {
            if ($positions[$tp]->offset > ($this->committed[$tp] ?? -1)) {
                $offsets[$tp] = $positions[$tp];
            }
        }

        return $offsets;
    }

    /**
     * @param TopicPartition\Map<EpochOffset> $positions
     */
    private static function advance(TopicPartition\Map $positions, TopicPartition $tp, EpochOffset $offset): void
    {
        $current = $positions[$tp] ?? null;

        if ($current === null || $offset->offset > $current->offset) {
            $positions[$tp] = $offset;
        }
    }

    /**
     * @param non-empty-list<Consumer\Record> $records
     * @return TopicPartition\Map<EpochOffset>
     */
    private static function offsets(array $records): TopicPartition\Map
    {
        /** @var TopicPartition\Map<EpochOffset> $offsets */
        $offsets = new TopicPartition\Map();

        foreach ($records as $record) {
            // Keep the highest offset per partition, with the epoch of that
            // record. The broker fences the commit against this epoch.
            self::advance($offsets, $record->tp(), new EpochOffset($record->leaderEpoch, $record->offset + 1));
        }

        return $offsets;
    }
}
