<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit;

use EntelisTeam\Lbaf\Rabbit\Exception\RabbitConnectException;
use EntelisTeam\Lbaf\Rabbit\Exception\RabbitPublishException;
use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\RabbitConfig;
use EntelisTeam\Lbaf\Rabbit\RabbitWorkerOptions;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPConnectionClosedException;
use PhpAmqpLib\Message\AMQPMessage;
use ReflectionProperty;
use PHPUnit\Framework\TestCase;

final class RabbitTest extends TestCase
{
    /**
     * Ошибка подключения должна выходить наружу: иначе демон завершается с кодом 0
     * и supervisor (autorestart=unexpected) его не перезапускает
     */
    public function testStartWorkerThrowsWhenBrokerIsUnreachable(): void
    {
        //порт 1 закрыт - подключение отклоняется сразу
        $rabbit = new Rabbit(new RabbitConfig('127.0.0.1', '1', 'guest', 'guest'));

        $this->expectException(RabbitConnectException::class);
        $this->expectExceptionMessage('RabbitMQ connection error: 127.0.0.1:1');
        $rabbit->startWorker('q', fn() => null, new RabbitWorkerOptions());
    }

    public function testRequeuePublishesCopyBeforeConfirm(): void
    {
        $rabbit = $this->recordingRabbit(pushResult: true);

        $rabbit->requeue(new AMQPMessage('body'), 'q');

        self::assertSame(['push q body', 'confirm'], $rabbit->calls);
    }

    /**
     * Если копию не удалось отправить, сообщение нельзя подтверждать - иначе оно потеряно
     */
    public function testRequeueRejectsWhenPublishFailed(): void
    {
        $rabbit = $this->recordingRabbit(pushResult: false);

        $rabbit->requeue(new AMQPMessage('body'), 'q');

        self::assertSame(['push q body', 'reject requeue'], $rabbit->calls);
    }

    public function testPushToQueueThrowsAfterAllRetries(): void
    {
        $rabbit = $this->rabbitWithFailingPublish(10);

        try {
            $rabbit->pushToQueue('orders', 'body');
            self::fail('RabbitPublishException expected');
        } catch (RabbitPublishException $e) {
            self::assertSame('', $e->exchange);
            self::assertSame('orders', $e->routingKey);
            self::assertInstanceOf(AMQPConnectionClosedException::class, $e->getPrevious());
        }
    }

    public function testPushToExchangeThrowsAfterAllRetries(): void
    {
        $rabbit = $this->rabbitWithFailingPublish(10);

        try {
            $rabbit->pushToExchange('events', 'order.created', 'body');
            self::fail('RabbitPublishException expected');
        } catch (RabbitPublishException $e) {
            self::assertSame('events', $e->exchange);
            self::assertSame('order.created', $e->routingKey);
            self::assertInstanceOf(AMQPConnectionClosedException::class, $e->getPrevious());
        }
    }

    /**
     * Rabbit с живым на вид соединением, у которого каждая публикация падает
     */
    private function rabbitWithFailingPublish(int $expectedAttempts): Rabbit
    {
        $rabbit = new Rabbit(new RabbitConfig('127.0.0.1', '1', 'guest', 'guest'));
        $channel = $this->createMock(AMQPChannel::class);
        $channel->method('is_open')->willReturn(true);
        $channel->expects(self::exactly($expectedAttempts))->method('basic_publish')
            ->willThrowException(new AMQPConnectionClosedException('Broken pipe or closed connection'));
        (new ReflectionProperty(Rabbit::class, 'connection'))->setValue($rabbit, $this->createStub(AMQPStreamConnection::class));
        (new ReflectionProperty(Rabbit::class, 'channel'))->setValue($rabbit, $channel);

        return $rabbit;
    }

    private function recordingRabbit(bool $pushResult): Rabbit
    {
        return new class(new RabbitConfig('127.0.0.1', '1', 'guest', 'guest'), $pushResult) extends Rabbit {
            public array $calls = [];

            public function __construct(RabbitConfig $config, private bool $pushResult)
            {
                parent::__construct($config);
            }

            public function pushToQueue(string $queueName, string $data): void
            {
                $this->calls[] = "push $queueName $data";
                if (!$this->pushResult) {
                    throw new RabbitPublishException('', $queueName);
                }
            }

            public function confirm(AMQPMessage $msg): void
            {
                $this->calls[] = 'confirm';
            }

            public function reject(AMQPMessage $msg, bool $requeue = true): void
            {
                $this->calls[] = 'reject' . ($requeue ? ' requeue' : '');
            }
        };
    }
}
