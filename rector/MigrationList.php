<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Rector;

use EntelisTeam\Lbaf\Rabbit\Rector\Migration\Migration_20261201_1200_RabbitSplit;
use EntelisTeam\Lbaf\Rabbit\Rector\Migration\Migration_20261202_1200_RabbitExceptions;
use EntelisTeam\Lbaf\Rector\RectorMigrationListInterface;

/**
 * Реестр Rector-миграций пакета entelisteam/lbaf-rabbit.
 */
final class MigrationList implements RectorMigrationListInterface
{
    /**
     * @return list<class-string>
     */
    public static function all(): array
    {
        return [
            Migration_20261201_1200_RabbitSplit::class,
            Migration_20261202_1200_RabbitExceptions::class,
        ];
    }
}
