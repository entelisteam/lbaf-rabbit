<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Integration;

use EntelisTeam\Lbaf\Rabbit\Exception\RabbitPublishException;
use PhpAmqpLib\Wire\AMQPTable;

final class BatchPublishTest extends RabbitIntegrationTestCase
{
    public function testPushManyToQueueDeliversAllInOrder(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $messages = array_map(fn($i) => "m{$i}", range(1, 100));

        $rabbit->pushManyToQueue($queue, $messages);

        self::assertSame(100, $this->messageCount($queue));
        self::assertSame('m1', $this->admin()->basic_get($queue, true)->getBody());
    }

    public function testPushManyToExchangeDeliversToBoundQueue(): void
    {
        $rabbit = $this->rabbit();
        $exchange = $this->exchangeName();
        $queue = $this->queueName();
        $rabbit->createExchange($exchange);
        $rabbit->createQueue($queue);
        $this->admin()->queue_bind($queue, $exchange, 'order.*');

        $rabbit->pushManyToExchange($exchange, 'order.created', ['a', 'b', 'c']);

        self::assertSame(3, $this->messageCount($queue));
    }

    public function testPushManyEmptyListDoesNothing(): void
    {
        $this->rabbit()->pushManyToQueue($this->queueName('missing'), []);

        $this->addToAssertionCount(1);
    }

    public function testPushManyToMissingQueueFailsWholeBatch(): void
    {
        $missing = $this->queueName('missing');

        $e = $this->catchPublishException(fn() => $this->rabbit()->pushManyToQueue($missing, ['a', 'b']));

        self::assertSame(['a', 'b'], $e->failedMessages);
        self::assertStringContainsString('NO_ROUTE', $e->getMessage());
    }

    /**
     * Очередь вмещает 3 сообщения и отклоняет остальные (nack): ушла только часть пачки.
     * Повторяются только неподтвержденные, в исключении - те, что так и не ушли.
     */
    public function testPushManyPartialFailureReportsOnlyFailedMessages(): void
    {
        $queue = $this->queueName();
        $this->admin()->queue_declare($queue, false, true, false, false, false, new AMQPTable([
            'x-max-length' => 3,
            'x-overflow' => 'reject-publish',
        ]));

        $e = $this->catchPublishException(fn() => $this->rabbit()->pushManyToQueue($queue, ['a', 'b', 'c', 'd', 'e']));

        self::assertSame(['d', 'e'], $e->failedMessages);
        self::assertStringContainsString('2 of 5', $e->getMessage());
        //принятые не задублированы повторами
        self::assertSame(3, $this->messageCount($queue));
    }

    public function testSinglePushFailureReportsMessage(): void
    {
        $e = $this->catchPublishException(fn() => $this->rabbit()->pushToQueue($this->queueName('missing'), 'lost'));

        self::assertSame(['lost'], $e->failedMessages);
    }

    public function testPushManyWithoutPublisherConfirms(): void
    {
        $rabbit = $this->rabbit(publisherConfirms: false);
        $queue = $this->queueName();
        $rabbit->createQueue($queue);

        $rabbit->pushManyToQueue($queue, ['a', 'b', 'c']);

        self::assertSame(3, $this->messageCount($queue));
    }

    private function catchPublishException(\Closure $fn): RabbitPublishException
    {
        try {
            $fn();
        } catch (RabbitPublishException $e) {
            return $e;
        }
        self::fail('RabbitPublishException expected');
    }
}
