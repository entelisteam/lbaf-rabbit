<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Integration;

use EntelisTeam\Lbaf\Rabbit\Exception\RabbitWorkerDieException;
use EntelisTeam\Lbaf\Rabbit\RabbitMessageActionEnum;
use RuntimeException;

final class DaemonTest extends RabbitIntegrationTestCase
{
    public function testProcessQueueReceivesPushedMessagesInOrder(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        foreach ([1, 2, 3] as $id) {
            $rabbit->pushToQueue($queue, json_encode(['id' => $id]));
        }

        $seen = [];
        $this->daemon($rabbit)->processQueue($queue, $this->stopAfter($rabbit, 3, function ($json) use (&$seen) {
            $seen[] = $json->id;
            return true;
        }));

        self::assertSame([1, 2, 3], $seen);
        self::assertSame(0, $this->messageCount($queue));
    }

    public function testProcessExchangeReceivesMessagesByTopic(): void
    {
        $rabbit = $this->rabbit();
        $exchange = $this->exchangeName();
        $queue = $this->queueName();
        //очередь и привязка должны существовать до публикации, иначе сообщение некуда доставить
        $rabbit->createExchange($exchange);
        $rabbit->createQueue($queue);
        $this->admin()->queue_bind($queue, $exchange, 'order.*');

        $rabbit->pushToExchange($exchange, 'user.created', json_encode(['id' => 1]));
        $rabbit->pushToExchange($exchange, 'order.created', json_encode(['id' => 2]));

        $seen = [];
        $this->daemon($rabbit)->processExchange($exchange, $this->stopAfter($rabbit, 1, function ($json) use (&$seen) {
            $seen[] = $json->id;
            return true;
        }), ['order.*'], $queue);

        self::assertSame([2], $seen);
    }

    public function testFailModeConfirmDropsMessage(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, json_encode(['id' => 1]));

        $calls = 0;
        $this->daemon($rabbit, failMode: RabbitMessageActionEnum::MODE_CONFIRM)
            ->processQueue($queue, $this->stopAfter($rabbit, 1, function () use (&$calls) {
                $calls++;
                return false;
            }));

        self::assertSame(1, $calls);
        self::assertSame(0, $this->messageCount($queue));
    }

    public function testFailModeRejectRedeliversMessageFirst(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, json_encode(['id' => 1]));
        $rabbit->pushToQueue($queue, json_encode(['id' => 2]));

        $seen = [];
        $this->daemon($rabbit, failMode: RabbitMessageActionEnum::MODE_REJECT)
            ->processQueue($queue, $this->stopAfter($rabbit, 3, function ($json) use (&$seen) {
                $seen[] = $json->id;
                return count($seen) > 1;
            }));

        self::assertSame([1, 1, 2], $seen);
        self::assertSame(0, $this->messageCount($queue));
    }

    public function testFailModeRequeueMovesMessageToTail(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, json_encode(['id' => 1]));
        $rabbit->pushToQueue($queue, json_encode(['id' => 2]));

        $seen = [];
        $this->daemon($rabbit, failMode: RabbitMessageActionEnum::MODE_REQUEUE)
            ->processQueue($queue, $this->stopAfter($rabbit, 3, function ($json) use (&$seen) {
                $seen[] = $json->id;
                return count($seen) > 1;
            }));

        self::assertSame([1, 2, 1], $seen);
        self::assertSame(0, $this->messageCount($queue));
    }

    public function testExceptionInHandlerUsesExceptionMode(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, json_encode(['id' => 1]));

        $calls = 0;
        $this->daemon($rabbit, failMode: RabbitMessageActionEnum::MODE_CONFIRM, exceptionMode: RabbitMessageActionEnum::MODE_REJECT)
            ->processQueue($queue, $this->stopAfter($rabbit, 2, function () use (&$calls) {
                if (++$calls === 1) {
                    throw new RuntimeException('handler failed');
                }
                return true;
            }));

        self::assertSame(2, $calls);
        self::assertSame(0, $this->messageCount($queue));
    }

    public function testFailModeDieStopsWorkerWithExceptionAndKeepsMessage(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, json_encode(['id' => 1]));

        $calls = 0;
        try {
            $this->daemon($rabbit, failMode: RabbitMessageActionEnum::MODE_DIE, exceptionMode: RabbitMessageActionEnum::MODE_CONFIRM)
                ->processQueue($queue, function () use (&$calls) {
                    $calls++;
                    return false;
                });
            self::fail('RabbitWorkerDieException expected');
        } catch (RabbitWorkerDieException) {
        }

        self::assertSame(1, $calls);
        self::assertSame(1, $this->messageCount($queue));
    }

    public function testExceptionModeDieStopsWorkerWithExceptionAndKeepsMessage(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, json_encode(['id' => 1]));

        $this->expectException(RabbitWorkerDieException::class);
        try {
            $this->daemon($rabbit, exceptionMode: RabbitMessageActionEnum::MODE_DIE)
                ->processQueue($queue, fn() => throw new RuntimeException('handler failed'));
        } finally {
            self::assertSame(1, $this->messageCount($queue));
        }
    }

    /**
     * Временная очередь обменника: имя генерирует брокер, MODE_REQUEUE должен вернуть сообщение именно в нее
     */
    public function testFailModeRequeueWithTemporaryExchangeQueue(): void
    {
        $rabbit = $this->rabbit();
        $exchange = $this->exchangeName();
        $rabbit->createExchange($exchange);
        $this->publishLater(1, $exchange, 'order.created', json_encode(['id' => 1]));
        $this->stopWorkerAfter($rabbit, 5);

        $seen = [];
        $this->daemon($rabbit, failMode: RabbitMessageActionEnum::MODE_REQUEUE)
            ->processExchange($exchange, $this->stopAfter($rabbit, 2, function ($json) use (&$seen) {
                $seen[] = $json->id;
                return count($seen) > 1;
            }), ['order.*']);

        self::assertSame([1, 1], $seen);
    }
}
