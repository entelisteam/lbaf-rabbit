<?php

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit\Rector\RabbitExceptions\Fixture;

use EntelisTeam\Lbaf\Rabbit\Exception\WorkerDieException;

function catchDie(\Closure $run): void
{
    try {
        $run();
    } catch (WorkerDieException $e) {
        throw $e;
    }
}

?>
-----
<?php

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit\Rector\RabbitExceptions\Fixture;

use EntelisTeam\Lbaf\Rabbit\Exception\RabbitWorkerDieException;

function catchDie(\Closure $run): void
{
    try {
        $run();
    } catch (RabbitWorkerDieException $e) {
        throw $e;
    }
}

?>
