<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Integration;

use Closure;
use EntelisTeam\Lbaf\Rabbit\Daemon;
use EntelisTeam\Lbaf\Rabbit\DaemonOptions;
use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\RabbitConfig;
use EntelisTeam\Lbaf\Rabbit\RabbitMessageActionEnum;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PHPUnit\Framework\TestCase;
use Throwable;

/**
 * Тесты против настоящего RabbitMQ: composer rabbit:up
 * Каждый тест работает со своими очередями/обменниками (префикс по имени теста), в tearDown они удаляются.
 */
abstract class RabbitIntegrationTestCase extends TestCase
{
    private static ?AMQPStreamConnection $admin = null;
    private ?AMQPChannel $adminChannel = null;

    /** @var list<string> */
    private array $queues = [];
    /** @var list<string> */
    private array $exchanges = [];

    public static function setUpBeforeClass(): void
    {
        if (self::$admin !== null) {
            return;
        }
        try {
            self::$admin = new AMQPStreamConnection(self::env('HOST'), (int)self::env('PORT'), self::env('USER'), self::env('PASSWORD'));
        } catch (Throwable $e) {
            self::fail(sprintf(
                "Cannot connect to RabbitMQ %s:%s: %s\nStart with: composer rabbit:up",
                self::env('HOST'), self::env('PORT'), $e->getMessage(),
            ));
        }
    }

    protected function tearDown(): void
    {
        $channel = $this->admin();
        foreach ($this->queues as $queue) {
            $channel->queue_delete($queue);
        }
        foreach ($this->exchanges as $exchange) {
            $channel->exchange_delete($exchange);
        }
        $channel->close();
        $this->adminChannel = null;
    }

    protected static function config(): RabbitConfig
    {
        return new RabbitConfig(self::env('HOST'), self::env('PORT'), self::env('USER'), self::env('PASSWORD'));
    }

    protected function rabbit(): Rabbit
    {
        return new Rabbit(self::config());
    }

    /**
     * Уникальное имя очереди, будет удалена после теста
     */
    protected function queueName(string $suffix = 'q'): string
    {
        return $this->queues[] = $this->uniqueName($suffix);
    }

    /**
     * Уникальное имя обменника, будет удален после теста
     */
    protected function exchangeName(string $suffix = 'x'): string
    {
        return $this->exchanges[] = $this->uniqueName($suffix);
    }

    /**
     * Очередь, созданная не через тестируемый код (например, временная), тоже удаляется после теста
     */
    protected function forgetQueueAfterTest(string $queue): void
    {
        $this->queues[] = $queue;
    }

    /**
     * Канал, независимый от тестируемого кода, для подготовки данных и проверок
     */
    protected function admin(): AMQPChannel
    {
        return $this->adminChannel ??= self::$admin->channel();
    }

    protected function messageCount(string $queue): int
    {
        [, $messages] = $this->admin()->queue_declare($queue, true);
        return $messages;
    }

    protected function daemon(
        Rabbit $rabbit,
        RabbitMessageActionEnum $failMode = RabbitMessageActionEnum::MODE_REJECT,
        RabbitMessageActionEnum $exceptionMode = RabbitMessageActionEnum::MODE_REJECT,
    ): Daemon {
        return new Daemon($rabbit, new DaemonOptions(1, $failMode, $exceptionMode));
    }

    /**
     * Обработчик, который останавливает воркер после $limit сообщений
     * @param Closure(mixed): bool $handler
     */
    protected function stopAfter(Rabbit $rabbit, int $limit, Closure $handler): Closure
    {
        $count = 0;
        return function ($json) use ($rabbit, $limit, $handler, &$count) {
            if (++$count >= $limit) {
                $rabbit->stopWorker();
            }
            return $handler($json);
        };
    }

    private function uniqueName(string $suffix): string
    {
        return 'lbaf-test.' . (new \ReflectionClass($this))->getShortName() . '.' . $this->name() . '.' . $suffix . '.' . bin2hex(random_bytes(3));
    }

    private static function env(string $name): string
    {
        return (string)getenv('LBAF_TEST_RABBIT_' . $name);
    }
}
