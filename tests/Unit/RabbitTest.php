<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit;

use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\RabbitConfig;
use EntelisTeam\Lbaf\Rabbit\RabbitWorkerOptions;
use Exception;
use PhpAmqpLib\Message\AMQPMessage;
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

        $this->expectException(Exception::class);
        $this->expectExceptionMessage('rabbitmq connection failed');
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

    private function recordingRabbit(bool $pushResult): Rabbit
    {
        return new class(new RabbitConfig('127.0.0.1', '1', 'guest', 'guest'), $pushResult) extends Rabbit {
            public array $calls = [];

            public function __construct(RabbitConfig $config, private bool $pushResult)
            {
                parent::__construct($config);
            }

            public function pushToQueue(string $queueName, string $data): bool
            {
                $this->calls[] = "push $queueName $data";
                return $this->pushResult;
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
