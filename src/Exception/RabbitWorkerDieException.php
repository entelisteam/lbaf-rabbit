<?php

namespace EntelisTeam\Lbaf\Rabbit\Exception;

use EntelisTeam\Lbaf\Exception\CustomException;
use EntelisTeam\Lbaf\Exception\LogLevelEnum;

/**
 * Сообщение обработано в режиме MODE_DIE: возвращено в очередь, воркер остановлен.
 * Не перехватывайте его - процесс должен завершиться с ненулевым кодом, чтобы супервизор его перезапустил.
 */
class RabbitWorkerDieException extends CustomException
{

    function __construct(public string $queue)
    {
        parent::__construct(
            message: "RabbitMQ worker stopped (MODE_DIE), message returned to queue '{$queue}'",
            httpCode: 500,
            logLevel: LogLevelEnum::Error,
        );
    }


}
