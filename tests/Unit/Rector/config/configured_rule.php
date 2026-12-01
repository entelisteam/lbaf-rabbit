<?php

declare(strict_types=1);

use EntelisTeam\Lbaf\Rabbit\Rector\Migration\Migration_20261201_1200_RabbitSplit;
use Rector\Config\RectorConfig;

return Migration_20261201_1200_RabbitSplit::apply(RectorConfig::configure());
