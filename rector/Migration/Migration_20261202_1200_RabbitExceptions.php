<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Rector\Migration;

use Rector\Configuration\RectorConfigBuilder;
use Rector\Renaming\Rector\Name\RenameClassRector;

/**
 * Миграция для downstream-проектов: WorkerDieException переименован в RabbitWorkerDieException.
 */
final class Migration_20261202_1200_RabbitExceptions
{
    public static function apply(RectorConfigBuilder $config): RectorConfigBuilder
    {
        return $config
            ->withConfiguredRule(RenameClassRector::class, [
                'EntelisTeam\\Lbaf\\Rabbit\\Exception\\WorkerDieException' => 'EntelisTeam\\Lbaf\\Rabbit\\Exception\\RabbitWorkerDieException',
            ])

            //импортируем короткие имена через use вместо FQN, удаляем устаревшие use
            ->withImportNames(importNames: true, importDocBlockNames: true, importShortClasses: false, removeUnusedImports: true);
    }
}
