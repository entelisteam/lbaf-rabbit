<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Rector\Rule;

use PhpParser\Node;
use PhpParser\Node\Arg;
use PhpParser\Node\Expr\ArrowFunction;
use PhpParser\Node\Expr\MethodCall;
use PHPStan\Type\ObjectType;
use Rector\Rector\AbstractRector;

/**
 * Daemon::useDb()/useRedis() удалены: Daemon больше не знает про MySql и Redis.
 *
 * До:
 *     $daemon->useDb($db);
 *     $daemon->useRedis($redis);
 * После:
 *     $daemon->beforeMessage(fn() => $db->ping());
 *     $daemon->beforeMessage(fn() => $redis->ping());
 */
final class DaemonUsePingToBeforeMessageRector extends AbstractRector
{
    //имена Daemon до и после переезда: в момент работы правила тип еще может быть старым
    private const DAEMON_CLASSES = [
        'Lbaf\\Daemon\\Daemon',
        'EntelisTeam\\Lbaf\\Core\\Daemon\\Daemon',
        'EntelisTeam\\Lbaf\\Rabbit\\Daemon',
    ];

    /**
     * @return array<class-string<Node>>
     */
    public function getNodeTypes(): array
    {
        return [MethodCall::class];
    }

    public function refactor(Node $node): ?Node
    {
        /** @var MethodCall $node */
        if (!$this->isNames($node->name, ['useDb', 'useRedis']) || count($node->args) !== 1 || !$node->args[0] instanceof Arg) {
            return null;
        }
        if (!$this->isDaemon($node)) {
            return null;
        }

        $ping = new MethodCall($node->args[0]->value, 'ping');

        return new MethodCall($node->var, 'beforeMessage', [new Arg(new ArrowFunction(['expr' => $ping]))]);
    }

    private function isDaemon(MethodCall $node): bool
    {
        foreach (self::DAEMON_CLASSES as $class) {
            if ($this->isObjectType($node->var, new ObjectType($class))) {
                return true;
            }
        }
        return false;
    }
}
