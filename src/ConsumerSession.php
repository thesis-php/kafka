<?php

declare(strict_types=1);

namespace Thesis\Kafka;

/**
 * @api
 */
interface ConsumerSession extends ConsumerContext
{
    /**
     * Commit progress to the group coordinator. Accepts a single record
     * or a list of records; for each (topic, partition) involved, the
     * committed offset is set to the highest record offset + 1 (the next
     * offset to read).
     *
     * Because offsets are linear, committing implies every record up to
     * that offset was processed — make sure you've handled the full
     * prefix, not a sparse subset, or the gaps will be treated as done.
     *
     * Every record must belong to a partition that the member owns now.
     * Otherwise nothing is committed and no request is sent. Before the first
     * join the member owns nothing. A failed commit does not close the consumer.
     *
     * Group mode only.
     *
     * @param Consumer\Record|non-empty-list<Consumer\Record> $records
     * @throws Exception\CommitRejected the member does not own a partition now, or the group rejected the commit at a rebalance
     * @throws Exception\ConsumerClosed the consumer is closed
     * @throws Exception\RequestTimedOut the coordinator did not answer in time
     * @throws Exception
     */
    public function commitRecords(Consumer\Record|array $records): void;

    /**
     * Commit the delivered position of every partition that the member owns
     * now: the position behind the last batch that the client has handed you.
     * A call inside the loop body commits the current batch too.
     *
     * Unlike {@see commitRecords()}, you pass nothing: the client already
     * tracks how far consumption has advanced per partition, so there's no
     * need to hold on to the records. That also makes
     * this the cheaper call to reach for: instead of committing after every
     * batch, let progress accumulate and call this periodically; each call
     * folds many delivered records into a single commit. Offsets already
     * committed are skipped, so calling it when nothing new arrived, or before
     * the first join, is a no-op.
     *
     * A failed commit does not close the consumer. The positions stay, so a
     * later call can send them.
     *
     * Group mode only.
     *
     * @throws Exception\CommitRejected the group rejected the commit at a rebalance
     * @throws Exception\ConsumerClosed the consumer is closed
     * @throws Exception\RequestTimedOut the coordinator did not answer in time
     * @throws Exception
     */
    public function commitUncommitted(): void;
}
