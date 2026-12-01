<?php

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit\Rector\Fixture;

use Lbaf\Daemon\Daemon;

function runLegacyDaemon(Daemon $daemon, $db): void
{
    $daemon->useDb($db);
}

?>
-----
<?php

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit\Rector\Fixture;

use EntelisTeam\Lbaf\Rabbit\Daemon;

function runLegacyDaemon(Daemon $daemon, $db): void
{
    $daemon->beforeMessage(fn() => $db->ping());
}

?>
