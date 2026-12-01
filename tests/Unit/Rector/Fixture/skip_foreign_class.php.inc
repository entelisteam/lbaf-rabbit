<?php

namespace EntelisTeam\Lbaf\Rabbit\Tests\Unit\Rector\Fixture;

class NotDaemon
{
    public function useDb($db): void
    {
    }
}

function runForeign(NotDaemon $other, $db): void
{
    $other->useDb($db);
}

?>
