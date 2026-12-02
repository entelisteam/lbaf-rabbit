<?php

namespace EntelisTeam\Lbaf\Rabbit\Exception;

use EntelisTeam\Lbaf\Exception\CustomException;
use EntelisTeam\Lbaf\Exception\LogLevelEnum;
use Throwable;

/**
 * Не удалось отправить сообщение после всех попыток
 */
class RabbitPublishException extends CustomException
{

    /**
     * @param string $exchange обменник, '' - default exchange (отправка в очередь)
     * @param string $routingKey ключ маршрутизации; при отправке в очередь - имя очереди
     */
    function __construct(public string $exchange, public string $routingKey, ?Throwable $previous = null)
    {
        parent::__construct(
            message: "RabbitMQ publish error: exchange '{$exchange}', routing key '{$routingKey}'" . ($previous ? ': ' . $previous->getMessage() : ''),
            httpCode: 500,
            logLevel: LogLevelEnum::Critical,
            previous: $previous,
        );
    }


}
