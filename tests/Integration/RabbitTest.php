<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Integration;

final class RabbitTest extends RabbitIntegrationTestCase
{
    /**
     * Passive declare несуществующей очереди - канальная ошибка 404, брокер закрывает канал.
     * Следующие операции должны работать на новом канале.
     */
    public function testChannelIsRecreatedAfterChannelError(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);

        self::assertFalse($rabbit->checkQueue($this->queueName('missing')));

        self::assertTrue($rabbit->pushToQueue($queue, 'after error'));
        self::assertSame(1, $this->messageCount($queue));
    }

    /**
     * Публикация в несуществующий обменник закрывает канал асинхронно - ошибка всплывает на следующей операции
     */
    public function testChannelIsRecreatedAfterPublishToMissingExchange(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);

        $rabbit->pushToExchange($this->exchangeName('missing'), 'key', 'lost');
        $rabbit->createQueue($queue);

        self::assertTrue($rabbit->pushToQueue($queue, 'after error'));
        self::assertSame(1, $this->messageCount($queue));
    }

    /**
     * startWorker закрывает соединение при выходе - объект должен переподключиться при следующем вызове
     */
    public function testRabbitIsUsableAfterWorkerStopped(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, json_encode(['id' => 1]));

        $this->daemon($rabbit)->processQueue($queue, $this->stopAfter($rabbit, 1, fn() => true));

        self::assertTrue($rabbit->pushToQueue($queue, json_encode(['id' => 2])));
        self::assertSame(1, $this->messageCount($queue));

        $seen = [];
        $this->daemon($rabbit)->processQueue($queue, $this->stopAfter($rabbit, 1, function ($json) use (&$seen) {
            $seen[] = $json->id;
            return true;
        }));
        self::assertSame([2], $seen);
    }

    /**
     * Daemon::ping() вызывают до первой операции - ping должен подключиться, а не падать на неинициализированном свойстве
     */
    public function testPingBeforeFirstOperationConnects(): void
    {
        $rabbit = $this->rabbit();
        $rabbit->ping();

        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        self::assertTrue($rabbit->pushToQueue($queue, 'after ping'));
        self::assertSame(1, $this->messageCount($queue));
    }
}
