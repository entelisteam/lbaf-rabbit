<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Rector\Migration;

use EntelisTeam\Lbaf\Rabbit\Rector\Rule\DaemonUsePingToBeforeMessageRector;
use Rector\Configuration\RectorConfigBuilder;
use Rector\Renaming\Rector\Name\RenameClassRector;

/**
 * Миграция для downstream-проектов: Rabbit и Daemon переехали из lbaf-core в отдельный пакет,
 * Daemon::useDb()/useRedis() заменены на beforeMessage().
 */
final class Migration_20261201_1200_RabbitSplit
{
    public static function apply(RectorConfigBuilder $config): RectorConfigBuilder
    {
        $classList = [
            'Daemon\\Daemon' => 'Daemon',
            'Daemon\\DaemonOptions' => 'DaemonOptions',
            'Database\\Rabbit' => 'Rabbit',
            'Database\\RabbitConfig' => 'RabbitConfig',
            'Database\\RabbitMessageActionEnum' => 'RabbitMessageActionEnum',
            'Database\\RabbitWorkerOptions' => 'RabbitWorkerOptions',
        ];
        $tmp = [];
        foreach ($classList as $old => $new) {
            //проекты, еще не прошедшие миграцию Lbaf\ -> EntelisTeam\Lbaf\Core\, переезжают сразу сюда
            $tmp['Lbaf\\' . $old] = 'EntelisTeam\\Lbaf\\Rabbit\\' . $new;
            $tmp['EntelisTeam\\Lbaf\\Core\\' . $old] = 'EntelisTeam\\Lbaf\\Rabbit\\' . $new;
        }

        return $config
            ->withConfiguredRule(RenameClassRector::class, $tmp)
            ->withRules([DaemonUsePingToBeforeMessageRector::class])

            //импортируем короткие имена через use вместо FQN, удаляем устаревшие use
            ->withImportNames(importNames: true, importDocBlockNames: true, importShortClasses: false, removeUnusedImports: true);
    }
}
