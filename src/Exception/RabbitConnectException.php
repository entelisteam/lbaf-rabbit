<?php

namespace EntelisTeam\Lbaf\Rabbit\Exception;

use EntelisTeam\Lbaf\Exception\CustomException;
use EntelisTeam\Lbaf\Exception\LogLevelEnum;
use Throwable;

/**
 * Не удалось подключиться к брокеру или открыть канал
 */
class RabbitConnectException extends CustomException
{

    function __construct(public string $host, public string $port, ?Throwable $previous = null)
    {
        parent::__construct(
            message: "RabbitMQ connection error: {$host}:{$port}" . ($previous ? ': ' . $previous->getMessage() : ''),
            httpCode: 500,
            logLevel: LogLevelEnum::Alert,
            previous: $previous,
        );
    }


}
