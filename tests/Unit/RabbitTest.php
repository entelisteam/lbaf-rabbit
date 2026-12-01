<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit;

use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\RabbitConfig;
use EntelisTeam\Lbaf\Rabbit\RabbitWorkerOptions;
use Exception;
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
}
