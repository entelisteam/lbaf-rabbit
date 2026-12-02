<?php

namespace EntelisTeam\Lbaf\Rabbit\Exception;

use EntelisTeam\Lbaf\Exception\CustomException;
use EntelisTeam\Lbaf\Exception\LogLevelEnum;
use Throwable;

/**
 * Не удалось объявить очередь, обменник или привязку очереди к обменнику
 */
class RabbitDeclareException extends CustomException
{

    /**
     * @param string $entity что объявлялось: queue, exchange, binding
     * @param string $name имя очереди/обменника; для binding - "очередь -> обменник (ключ)"
     */
    function __construct(public string $entity, public string $name, ?Throwable $previous = null)
    {
        parent::__construct(
            message: "RabbitMQ declare {$entity} error: {$name}" . ($previous ? ': ' . $previous->getMessage() : ''),
            httpCode: 500,
            logLevel: LogLevelEnum::Critical,
            previous: $previous,
        );
    }


}
