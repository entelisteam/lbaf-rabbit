<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Integration;

use EntelisTeam\Lbaf\Rabbit\RabbitWorkerOptions;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;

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

    /**
     * Очередь уже есть с другими параметрами - воркер не должен молча запускаться на очереди false
     */
    public function testStartWorkerThrowsWhenQueueCannotBeDeclared(): void
    {
        $queue = $this->queueName();
        $this->admin()->queue_declare($queue, false, false); //не durable, а мы объявляем durable
        $rabbit = $this->rabbit();
        $this->stopWorkerAfter($rabbit, 5);

        $this->expectException(AMQPProtocolChannelException::class);
        $this->expectExceptionMessage('PRECONDITION_FAILED');
        $rabbit->startWorker($queue, fn() => null, new RabbitWorkerOptions());
    }

    /**
     * Обменник уже есть с другим типом - воркер не должен запускаться с чужой семантикой маршрутизации
     */
    public function testStartWorkerThrowsWhenExchangeCannotBeDeclared(): void
    {
        $exchange = $this->exchangeName();
        $this->admin()->exchange_declare($exchange, 'direct', false, true, false); //мы объявляем topic
        $rabbit = $this->rabbit();
        $this->stopWorkerAfter($rabbit, 5);

        $this->expectException(AMQPProtocolChannelException::class);
        $this->expectExceptionMessage('PRECONDITION_FAILED');
        $rabbit->startWorker($this->queueName(), fn() => null, new RabbitWorkerOptions(exchange: $exchange, topics: ['order.*']));
    }
}
