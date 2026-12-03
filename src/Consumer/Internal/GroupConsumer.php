<?php

declare(strict_types=1);

namespace Thesis\Kafka\Consumer\Internal;

use Amp\Cancellation;
use Amp\CancelledException;
use Amp\DeferredCancellation;
use Amp\Future;
use Amp\TimeoutCancellation;
use Revolt\EventLoop;
use Thesis\Kafka\Consumer;
use Thesis\Kafka\Exception;
use Thesis\Kafka\Internal\Cluster;
use Thesis\Kafka\Internal\ContextLogger;
use Thesis\Kafka\Protocol\Errors;
use Thesis\Kafka\Protocol\Generated;
use Thesis\Time\TimeSpan;
use function Amp\async;

/**
 * @internal
 */
final class GroupConsumer implements Consumer
{
    /**
     * The membership of the generation currently running. The next join compares it
     * with the new one to log the change of the assignment.
     */
    private ?GroupConsumer\Membership $membership = null;

    /** @var ?Future<null> */
    private ?Future $loop = null;

    private ?string $autocommitId = null;

    private GroupConsumer\ConsumerState $state = GroupConsumer\ConsumerState::Idle;

    /** @var Buffer<GroupConsumer\Delivery> */
    private readonly Buffer $buffer;

    private readonly DeferredCancellation $cancellation;

    public function __construct(
        private readonly Cluster $cluster,
        private readonly TimeSpan $requestTimeout,
        private readonly ContextLogger $logger,
        private readonly AssignmentConsumer $consumer,
        private readonly Consumer\Config $config,
        private readonly Consumer\GroupConfig $group,
        private readonly GroupConsumer\Coordinator $coordinator,
        private readonly GroupConsumer\JoinController $joinController,
        private readonly GroupConsumer\OffsetResolver $offsets,
        private readonly GroupConsumer\OffsetCommitter $committer,
    ) {
        $this->buffer = new Buffer($config->prefetchBufferSize, $config->pollTimeout);
        $this->cancellation = new DeferredCancellation();
    }

    #[\Override]
    public function consume(
        Consumer\ConsumeMode $mode = Consumer\ConsumeMode::Stream,
        ?Cancellation $cancellation = null,
    ): iterable {
        if ($this->state === GroupConsumer\ConsumerState::Idle) {
            $this->state = GroupConsumer\ConsumerState::Running;
            $this->loop = async($this->run(...));

            if ($this->group->autocommit) {
                $this->autocommitId = EventLoop::repeat(
                    $this->group->autocommitInterval->toSeconds(3),
                    fn() => $this->autocommit($this->cancellation->getCancellation()),
                );
            }
        }

        return $this->buffer->read($mode, $cancellation, $this->accept(...), $this->committer->processed(...));
    }

    #[\Override]
    public function commitRecords(array|Consumer\Record $records): void
    {
        if (!\is_array($records)) {
            $records = [$records];
        }

        $this->commit(fn(Cancellation $cancellation) => $this->committer->commitRecords($records, $cancellation));
    }

    #[\Override]
    public function commitUncommitted(): void
    {
        $this->commit($this->committer->commitDelivered(...));
    }

    #[\Override]
    public function close(): void
    {
        if ($this->state !== GroupConsumer\ConsumerState::Closed) {
            // @infection-ignore-all
            $this->logger->info('consumer closing');

            $this->state = GroupConsumer\ConsumerState::Closed;
            $this->stopAutocommit();
            $this->buffer->close();
            $this->cancellation->cancel();
        }

        // After a fatal error the loop may still leave the group.
        $this->loop?->await();
        $this->cluster->close();
    }

    private function run(): void
    {
        $cancellation = $this->cancellation->getCancellation();
        $memberId = '';
        $failed = false;

        try {
            while (!$cancellation->isRequested()) {
                $membership = $this->joinController->join($memberId, $cancellation);
                // The coordinator-assigned id is our identity across rebalances.
                $memberId = $membership->memberId;

                if ($this->membership !== null) {
                    $before = [];
                    foreach ($this->membership->assignments as $tp) {
                        $before[(string) $tp] = $tp;
                    }

                    $after = [];
                    foreach ($membership->assignments as $tp) {
                        $after[(string) $tp] = $tp;
                    }

                    $revoked = array_values(array_diff_key($before, $after));
                    $assigned = array_values(array_diff_key($after, $before));

                    if ($revoked !== [] || $assigned !== []) {
                        // @infection-ignore-all
                        $this->logger->info('assignment changed', [
                            'revoked' => array_map(\strval(...), $revoked),
                            'assigned' => array_map(\strval(...), $assigned),
                        ]);
                    }
                }

                $this->membership = $membership;
                $this->committer->assign($membership);

                $session = new GroupConsumer\GroupSession(
                    consumer: $this->consumer,
                    coordinator: $this->coordinator,
                    offsets: $this->offsets,
                    group: $this->group,
                    membership: $membership,
                    logger: $this->logger,
                );

                // Blocks for the whole generation, returns here to rejoin on rebalance.
                $session->run($this->buffer, $cancellation);

                // Commit the processed position before rejoining. Without this, a
                // rebalance re-delivers everything processed since the last periodic
                // commit. close() commits on its own, after the loop.
                if ($this->group->autocommit && !$cancellation->isRequested()) {
                    $this->autocommit($cancellation);
                }
            }
        } catch (\Throwable $e) {
            // close() ends the loop with its cancellation. Every other error is fatal.
            // Nobody asked for a cancellation here, so it is a time limit of a group request.
            if ($this->state === GroupConsumer\ConsumerState::Running) {
                $failed = true;
                $this->fail($e instanceof CancelledException ? new Exception\RequestTimedOut($e) : $e);
            }
        } finally {
            $this->consumer->stop();

            // The run cancellation has fired here, so the commit at close() has its own limit.
            if (!$failed && $this->group->autocommit) {
                $this->autocommit(new TimeoutCancellation($this->closeTimeout()));
            }

            $this->leaveGroup($memberId);

            // Nobody calls close() after a fatal error, so the connections are closed here.
            if ($failed) {
                $this->cluster->close();
            }
        }
    }

    private function fail(\Throwable $error): void
    {
        // @infection-ignore-all
        $this->logger->error('consumer stopped by an error', ['exception' => $error]);

        $this->state = GroupConsumer\ConsumerState::Closed;
        $this->stopAutocommit();
        $this->buffer->fail($error);
    }

    private function stopAutocommit(): void
    {
        if ($this->autocommitId !== null) {
            EventLoop::cancel($this->autocommitId);
            $this->autocommitId = null;
        }
    }

    /**
     * Proactively leave the group so the coordinator rebalances the remaining
     * members immediately instead of waiting out our session timeout. Best
     * effort: a failed leave only costs that wait, so it never blocks close().
     * The run cancellation has already fired here, hence a fresh timeout; the
     * cluster connection is still open (close() drops it only after we return).
     * Static members keep their slot across restarts and don't leave.
     *
     * The leave has {@see closeTimeout()}.
     *
     * @param string $memberId the last generation's member id, '' if never joined
     */
    private function leaveGroup(string $memberId): void
    {
        if ($memberId === '' || $this->group->groupInstanceId !== null) {
            return;
        }

        try {
            $response = $this->coordinator->request(
                new Generated\LeaveGroupRequest(
                    groupId: $this->group->groupId,
                    memberId: $memberId, // v0-2
                    members: [            // v3+
                        new Generated\LeaveGroupRequest\MemberIdentity(
                            memberId: $memberId,
                            groupInstanceId: null,
                            reason: 'consumer closed',
                        ),
                    ],
                ),
                new TimeoutCancellation($this->closeTimeout()),
            );

            $errors = Errors::for($response);
            if (!$errors->empty()) {
                throw new Exception\ProtocolError($errors);
            }
        } catch (\Throwable $e) {
            // @infection-ignore-all
            $this->logger->warning('leave group failed', ['exception' => $e]);
        }
    }

    /**
     * @return ?non-empty-list<Consumer\Record>
     */
    private function accept(GroupConsumer\Delivery $delivery): ?array
    {
        // The generation of this batch has ended: drop it.
        if (!$delivery->session->live()) {
            return null;
        }

        $this->committer->delivered($delivery->records);

        return $delivery->records;
    }

    /**
     * The request timeout, but not more than the session timeout: after the
     * session timeout the coordinator removes the member anyway.
     */
    private function closeTimeout(): float
    {
        return min(
            $this->requestTimeout->toSeconds(3),
            $this->group->sessionTimeout->toSeconds(3),
        );
    }

    /**
     * A commit of the user. close() stops it.
     *
     * @param \Closure(Cancellation): void $commit
     * @throws Exception
     */
    private function commit(\Closure $commit): void
    {
        if ($this->state === GroupConsumer\ConsumerState::Closed) {
            throw new Exception\ConsumerClosed();
        }

        try {
            $commit($this->cancellation->getCancellation());
        } catch (CancelledException $e) {
            // Without close() it is a time limit of the commit request.
            if ($this->cancellation->isCancelled()) {
                throw new Exception\ConsumerClosed(previous: $e);
            }

            throw new Exception\RequestTimedOut($e);
        }
    }

    /**
     * A commit that the consumer makes on its own. It commits only what the
     * user has processed. A failure does not reach the user.
     */
    private function autocommit(Cancellation $cancellation): void
    {
        try {
            $this->committer->commitProcessed($cancellation);
        } catch (\Throwable $e) {
            // @infection-ignore-all
            $this->logger->warning('autocommit failed', ['exception' => $e]);
        }
    }
}
