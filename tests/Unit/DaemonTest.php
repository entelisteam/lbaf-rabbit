<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit;

use Closure;
use EntelisTeam\Lbaf\Rabbit\Daemon;
use EntelisTeam\Lbaf\Rabbit\DaemonOptions;
use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\RabbitMessageActionEnum;
use PhpAmqpLib\Message\AMQPMessage;
use PHPUnit\Framework\Attributes\DataProvider;
use PHPUnit\Framework\Attributes\RequiresPhpExtension;
use PHPUnit\Framework\TestCase;
use RuntimeException;

final class DaemonTest extends TestCase
{
    public function testBeforeMessageRunsBeforeEachMessage(): void
    {
        $calls = [];
        [$daemon, $worker] = $this->daemon();
        $daemon->beforeMessage(function () use (&$calls) { $calls[] = 'ping1'; });
        $daemon->beforeMessage(function () use (&$calls) { $calls[] = 'ping2'; });
        $daemon->processQueue('q', function ($json) use (&$calls) {
            $calls[] = 'handle ' . $json->id;
            return true;
        });

        ($worker->callback)(new AMQPMessage('{"id":1}'), 'q');
        ($worker->callback)(new AMQPMessage('{"id":2}'), 'q');

        self::assertSame(['ping1', 'ping2', 'handle 1', 'ping1', 'ping2', 'handle 2'], $calls);
    }

    public function testBeforeMessageExceptionIsNotCaught(): void
    {
        [$daemon, $worker] = $this->daemon();
        $daemon->beforeMessage(fn() => throw new RuntimeException('db is gone'));
        $daemon->processQueue('q', fn() => self::fail('handler must not run'));

        $this->expectExceptionMessage('db is gone');
        ($worker->callback)(new AMQPMessage('{}'), 'q');
    }

    #[DataProvider('provideStopSignals')]
    #[RequiresPhpExtension('pcntl')]
    #[RequiresPhpExtension('posix')]
    public function testStopSignalStopsWorker(int $signal): void
    {
        $rabbit = $this->createMock(Rabbit::class);
        $rabbit->method('startWorker')->willReturnCallback(fn() => posix_kill(getmypid(), $signal));
        $rabbit->expects(self::once())->method('stopWorker');

        try {
            $daemon = new Daemon($rabbit, new DaemonOptions(1, RabbitMessageActionEnum::MODE_REJECT, RabbitMessageActionEnum::MODE_REJECT));
            $daemon->processQueue('q', fn() => true);
        } finally {
            pcntl_signal($signal, SIG_DFL);
        }
    }

    public static function provideStopSignals(): iterable
    {
        yield 'SIGTERM' => [SIGTERM];
        yield 'SIGINT' => [SIGINT];
    }

    /**
     * @return array{Daemon, object{callback: ?Closure}}
     */
    private function daemon(): array
    {
        $worker = new class {
            public ?Closure $callback = null;
        };
        $rabbit = $this->createStub(Rabbit::class);
        $rabbit->method('startWorker')->willReturnCallback(function (string $queue, Closure $callback) use ($worker) {
            $worker->callback = $callback;
        });

        $options = new DaemonOptions(1, RabbitMessageActionEnum::MODE_REJECT, RabbitMessageActionEnum::MODE_REJECT);

        return [new Daemon($rabbit, $options), $worker];
    }
}
