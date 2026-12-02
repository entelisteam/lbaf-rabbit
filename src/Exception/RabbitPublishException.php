<?php

namespace EntelisTeam\Lbaf\Rabbit\Exception;

use EntelisTeam\Lbaf\Exception\CustomException;
use EntelisTeam\Lbaf\Exception\LogLevelEnum;
use Throwable;

/**
 * Не удалось отправить сообщения после всех попыток
 */
class RabbitPublishException extends CustomException
{

    /**
     * @param string $exchange обменник, '' - default exchange (отправка в очередь)
     * @param string $routingKey ключ маршрутизации; при отправке в очередь - имя очереди
     * @param list<string> $failedMessages сообщения, которые брокер не подтвердил. Остальные из пачки приняты -
     *                                     повторно отправлять нужно только эти, иначе будут дубли
     * @param int $total сколько сообщений было в пачке
     */
    function __construct(
        public string $exchange,
        public string $routingKey,
        ?Throwable $previous = null,
        public array $failedMessages = [],
        public int $total = 0,
    )
    {
        parent::__construct(
            message: "RabbitMQ publish error: exchange '{$exchange}', routing key '{$routingKey}'"
                . ($total > 0 ? ', ' . count($failedMessages) . " of {$total} messages not published" : '')
                . ($previous ? ': ' . $previous->getMessage() : ''),
            httpCode: 500,
            logLevel: LogLevelEnum::Critical,
            previous: $previous,
        );
    }


}
