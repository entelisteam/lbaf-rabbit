<?php

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit\Rector\Fixture;

use EntelisTeam\Lbaf\Core\Daemon\Daemon;
use EntelisTeam\Lbaf\Core\Daemon\DaemonOptions;
use EntelisTeam\Lbaf\Core\Database\Rabbit;
use EntelisTeam\Lbaf\Core\Database\RabbitMessageActionEnum;

function runCoreDaemon(Rabbit $rabbit, $db, $redis): void
{
    $daemon = new Daemon($rabbit, new DaemonOptions(1, RabbitMessageActionEnum::MODE_REJECT, RabbitMessageActionEnum::MODE_DIE));
    $daemon->useDb($db);
    $daemon->useRedis($redis);
}

?>
-----
<?php

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit\Rector\Fixture;

use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\Daemon;
use EntelisTeam\Lbaf\Rabbit\DaemonOptions;
use EntelisTeam\Lbaf\Rabbit\RabbitMessageActionEnum;

function runCoreDaemon(Rabbit $rabbit, $db, $redis): void
{
    $daemon = new Daemon($rabbit, new DaemonOptions(1, RabbitMessageActionEnum::MODE_REJECT, RabbitMessageActionEnum::MODE_DIE));
    $daemon->beforeMessage(fn() => $db->ping());
    $daemon->beforeMessage(fn() => $redis->ping());
}

?>
