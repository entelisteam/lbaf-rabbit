<?php

declare(strict_types=1);

namespace EntelisTeam\Lbaf\Rabbit\Exception;

use RuntimeException;

/**
 * Сообщение обработано в режиме MODE_DIE: возвращено в очередь, воркер остановлен.
 * Не перехватывайте его - процесс должен завершиться с ненулевым кодом, чтобы супервизор его перезапустил.
 */
class WorkerDieException extends RuntimeException
{
}
