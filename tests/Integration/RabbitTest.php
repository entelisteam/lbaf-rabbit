<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Integration;

use EntelisTeam\Lbaf\Rabbit\Exception\RabbitDeclareException;
use EntelisTeam\Lbaf\Rabbit\Exception\RabbitPublishException;
use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\RabbitWorkerOptions;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;
use PhpAmqpLib\Wire\AMQPTable;
use ReflectionProperty;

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

        $rabbit->pushToQueue($queue, 'after error');
        self::assertSame(1, $this->messageCount($queue));
    }

    /**
     * Публикация в несуществующий обменник: брокер закрывает канал, с подтверждениями ошибка приходит на этом же вызове.
     * Повторять бесполезно, после ошибки канал открывается заново.
     */
    public function testPushToMissingExchangeThrowsAndChannelIsRecreated(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);

        $missing = $this->exchangeName('missing');
        $e = $this->catchPublishException(fn() => $rabbit->pushToExchange($missing, 'key', 'lost'));
        self::assertSame($missing, $e->exchange);
        self::assertStringContainsString('NOT_FOUND', $e->getMessage());

        $rabbit->pushToQueue($queue, 'after error');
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

        $rabbit->pushToQueue($queue, json_encode(['id' => 2]));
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
        $rabbit->pushToQueue($queue, 'after ping');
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

        $e = $this->catchDeclareException(fn() => $rabbit->startWorker($queue, fn() => null, new RabbitWorkerOptions()));
        self::assertSame('queue', $e->entity);
        self::assertSame($queue, $e->name);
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

        $e = $this->catchDeclareException(fn() => $rabbit->startWorker($this->queueName(), fn() => null, new RabbitWorkerOptions(exchange: $exchange, topics: ['order.*'])));
        self::assertSame('exchange', $e->entity);
        self::assertSame($exchange, $e->name);
    }

    /**
     * Пропущенный heartbeat при ping(): старое соединение закрывается, работа продолжается на новом
     */
    public function testPingReplacesConnectionWithMissedHeartbeat(): void
    {
        $rabbit = $this->rabbit();
        $stale = $this->staleConnection();
        $stale->expects(self::once())->method('close');
        (new ReflectionProperty(Rabbit::class, 'connection'))->setValue($rabbit, $stale);
        (new ReflectionProperty(Rabbit::class, 'channel'))->setValue($rabbit, $this->staleChannel());

        $rabbit->ping();

        $this->assertRabbitWorks($rabbit);
    }

    /**
     * Пропущенный heartbeat при получении канала: старое соединение закрывается,
     * канал старого соединения не используется
     */
    public function testChannelIsReopenedOnNewConnectionAfterMissedHeartbeat(): void
    {
        $rabbit = $this->rabbit();
        $stale = $this->staleConnection();
        $stale->expects(self::once())->method('close');
        (new ReflectionProperty(Rabbit::class, 'connection'))->setValue($rabbit, $stale);
        (new ReflectionProperty(Rabbit::class, 'channel'))->setValue($rabbit, $this->staleChannel());

        $this->assertRabbitWorks($rabbit);
    }

    private function staleConnection(): AMQPStreamConnection
    {
        $stale = $this->createMock(AMQPStreamConnection::class);
        $stale->method('checkHeartBeat')->willThrowException(new AMQPHeartbeatMissedException('Missed server heartbeat'));
        return $stale;
    }

    /**
     * Канал старого соединения: выглядит открытым, но использовать его нельзя
     */
    private function staleChannel(): AMQPChannel
    {
        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('is_open')->willReturn(true);
        $channel->expects(self::never())->method('queue_declare');
        $channel->expects(self::never())->method('basic_publish');
        return $channel;
    }

    private function assertRabbitWorks(Rabbit $rabbit): void
    {
        $queue = $this->queueName();
        self::assertSame($queue, $rabbit->createQueue($queue));
        $rabbit->pushToQueue($queue, 'after reconnect');
        self::assertSame(1, $this->messageCount($queue));
    }

    public function testCreateQueueThrowsDeclareException(): void
    {
        $queue = $this->queueName();
        $this->admin()->queue_declare($queue, false, false); //не durable, а мы объявляем durable

        $e = $this->catchDeclareException(fn() => $this->rabbit()->createQueue($queue));
        self::assertSame('queue', $e->entity);
        self::assertSame($queue, $e->name);
    }

    public function testCreateExchangeThrowsDeclareException(): void
    {
        $exchange = $this->exchangeName();
        $this->admin()->exchange_declare($exchange, 'direct', false, true, false); //мы объявляем topic

        $e = $this->catchDeclareException(fn() => $this->rabbit()->createExchange($exchange));
        self::assertSame('exchange', $e->entity);
        self::assertSame($exchange, $e->name);
    }

    public function testCreateQueueReturnsGeneratedNameForTemporaryQueue(): void
    {
        $queue = $this->rabbit()->createTmpQueue();
        $this->forgetQueueAfterTest($queue);

        self::assertStringStartsWith('amq.gen-', $queue);
    }

    /**
     * Брокер отказал в объявлении: исходная ошибка AMQP сохраняется в previous
     */
    private function catchDeclareException(\Closure $fn): RabbitDeclareException
    {
        try {
            $fn();
        } catch (RabbitDeclareException $e) {
            self::assertInstanceOf(AMQPProtocolChannelException::class, $e->getPrevious());
            self::assertStringContainsString('PRECONDITION_FAILED', $e->getMessage());
            return $e;
        }
        self::fail('RabbitDeclareException expected');
    }

    /**
     * Очереди нет - сообщение некуда доставить, брокер его возвращает (mandatory). Повторять бесполезно.
     */
    public function testPushToMissingQueueThrows(): void
    {
        $missing = $this->queueName('missing');

        $e = $this->catchPublishException(fn() => $this->rabbit()->pushToQueue($missing, 'lost'));
        self::assertSame('', $e->exchange);
        self::assertSame($missing, $e->routingKey);
        self::assertStringContainsString('NO_ROUTE', $e->getMessage());
    }

    /**
     * Очередь есть, но ее никто не читает - норма: сообщение дождется консьюмера (например, по крону)
     */
    public function testPushToQueueWithoutConsumersIsOk(): void
    {
        $rabbit = $this->rabbit();
        $queue = $this->queueName();
        $rabbit->createQueue($queue);

        $rabbit->pushToQueue($queue, 'waits for consumer');

        self::assertSame(1, $this->messageCount($queue));
    }

    /**
     * Обменник есть, но к нему не привязана ни одна очередь - норма: получателей может не быть
     */
    public function testPushToExchangeWithoutBoundQueuesIsOk(): void
    {
        $rabbit = $this->rabbit();
        $exchange = $this->exchangeName();
        $rabbit->createExchange($exchange);

        $rabbit->pushToExchange($exchange, 'nobody.listens', 'dropped');

        $this->addToAssertionCount(1);
    }

    /**
     * Брокер отказал в приеме (nack): очередь переполнена и отклоняет новые сообщения.
     * Повторяем, после всех попыток - исключение.
     */
    public function testPushNackedByBrokerThrowsAfterRetries(): void
    {
        $queue = $this->queueName();
        $this->admin()->queue_declare($queue, false, true, false, false, false, new AMQPTable([
            'x-max-length' => 0,
            'x-overflow' => 'reject-publish',
        ]));

        $e = $this->catchPublishException(fn() => $this->rabbit()->pushToQueue($queue, 'rejected'));
        self::assertStringContainsString('nack', $e->getMessage());
    }

    /**
     * Без подтверждений публикация не ждет ответа брокера: быстрее, но ошибки маршрутизации не видны
     */
    public function testWithoutPublisherConfirmsPushToMissingQueueIsSilent(): void
    {
        $rabbit = $this->rabbit(publisherConfirms: false);
        $rabbit->pushToQueue($this->queueName('missing'), 'lost');

        //канал жив, публикации продолжают работать
        $queue = $this->queueName();
        $rabbit->createQueue($queue);
        $rabbit->pushToQueue($queue, 'delivered');
        self::assertSame(1, $this->messageCount($queue));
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
