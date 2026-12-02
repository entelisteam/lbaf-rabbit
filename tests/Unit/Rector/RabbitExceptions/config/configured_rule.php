<?php

declare(strict_types=1);

use EntelisTeam\Lbaf\Rabbit\Rector\Migration\Migration_20261202_1200_RabbitExceptions;
use Rector\Config\RectorConfig;

return Migration_20261202_1200_RabbitExceptions::apply(RectorConfig::configure());
