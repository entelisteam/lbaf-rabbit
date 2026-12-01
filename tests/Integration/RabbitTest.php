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
}
