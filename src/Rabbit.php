<?php

namespace EntelisTeam\Lbaf\Rabbit;

use Closure;
use EntelisTeam\Lbaf\Rabbit\Exception\RabbitConnectException;
use EntelisTeam\Lbaf\Rabbit\Exception\RabbitDeclareException;
use EntelisTeam\Lbaf\Rabbit\Exception\RabbitPublishException;
use EntelisTeam\Lbaf\Rabbit\Exception\RabbitWorkerDieException;
use Exception;
use PhpAmqpLib\Channel\AMQPChannel;
use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Exception\AMQPHeartbeatMissedException;
use PhpAmqpLib\Exception\AMQPProtocolChannelException;
use PhpAmqpLib\Exception\AMQPTimeoutException;
use PhpAmqpLib\Exchange\AMQPExchangeType;
use PhpAmqpLib\Message\AMQPMessage;
use PhpAmqpLib\Wire\AMQPTable;
use RuntimeException;
use Throwable;

/**
 * RabbitMQ
 * @uses php-amqplib/php-amqplib
 * @uses php extensions: sockets pcntl zip
 * @uses apt: zlib1g-dev libzip-dev
 * @todo test
 * @todo refactor
 * @todo все константы, скорее всего, нужно вынести в конфиг
 */
class Rabbit
{
    /**
     * Количество попыток подсоединиться
     */
    private const CONNECT_TRY_COUNT = 5;

    /**
     * Количество попыток отправить данные
     */
    private const PUSH_TRY_COUNT = 10;

    /**
     * Сколько ждать подтверждения брокера на публикацию, секунд
     */
    private const PUBLISH_CONFIRM_TIMEOUT = 5;

    /**
     * Таймаут ожидания чтения
     */
    private const CONSUMER_WAIT_TIMEOUT = 300;
    /**
     * Как часто воркер проверяет запрос на остановку (stopWorker), пока ждет сообщения
     */
    private const STOP_CHECK_INTERVAL = 1;
    private const HEARTBEAT = 60;
    private const TMP_QUEUE_TTL = 900000; // 15 минут

    /**
     * Кол-во попыток создания временной очереди
     */
    private const TMP_QUEUE_RECREATE_TRY_COUNT = 100;

    private ?AMQPStreamConnection $connection = null;
    private ?AMQPChannel $channel = null;

    private RabbitConfig $config;

    private bool $stopWorker = false;

    /**
     * Ответы брокера на текущую публикацию (publisher confirms): id объектов AMQPMessage, подтвержденных (ack)
     * и отклоненных (nack), и возврат недоставленного сообщения
     */
    private array $publishAcked = [];
    private array $publishNacked = [];
    private ?string $publishReturned = null;

    function __construct(RabbitConfig $config)
    {
        $this->config = $config;
    }

    /**
     * Создать/получить очередь с определенными свойствами
     *
     * @param string $queueName
     * @param array $options [passive, durable, exclusive, auto_delete]
     * @return string название очереди (для пустого $queueName его генерирует брокер)
     * @throws RabbitDeclareException брокер отказал, например очередь уже есть с другими параметрами
     * @throws RabbitConnectException
     *
     * @todo наверное, нужно вынести в класс $options как RabbitWorkerOptions (RabbitQueueOptions)
     */
    public function createQueue(string $queueName, array $options = []): string
    {
        try {
            return $this->_declareQueue($queueName, $options);
        } catch (RabbitConnectException $e) {
            throw $e;
        } catch (Exception $e) {
            throw new RabbitDeclareException('queue', $queueName, $e);
        }
    }

    /**
     * Создание временной очереди
     *
     * @param array $options
     * @return string название, сгенерированное брокером
     * @throws RabbitDeclareException
     * @throws RabbitConnectException
     */
    public function createTmpQueue(array $options = []): string
    {
        $error = null;
        for ($i = 0; $i < self::TMP_QUEUE_RECREATE_TRY_COUNT; $i++) {
            try {
                $tmpQueue = $this->_declareQueue('', $options);
                if (!empty($tmpQueue)) {
                    return $tmpQueue;
                }
            } catch (RabbitConnectException $e) {
                throw $e;
            } catch (Exception $e) {
                $error = $e;
                error_log(date('[d-m-Y H:i:s e]') . ' ' . 'tmp queue not created');
            }
        }
        throw new RabbitDeclareException('queue', '(temporary)', $error);
    }

    /**
     * Создает новый обменник.
     * @param string $exchangeName
     * @param array $options [type, passive, durable, auto_delete]
     * @throws RabbitDeclareException брокер отказал, например обменник уже есть с другим типом
     * @throws RabbitConnectException
     *
     * @todo наверное, нужно вынести в класс $options как RabbitWorkerOptions (RabbitExchangeOptions)
     */
    public function createExchange(string $exchangeName, array $options = []): void
    {
        try {
            $this->_declareExchange($exchangeName, $options);
        } catch (RabbitConnectException $e) {
            throw $e;
        } catch (Exception $e) {
            throw new RabbitDeclareException('exchange', $exchangeName, $e);
        }
    }

    /**
     * Проверяет, существует ли очередь с заданным именем
     *
     * @param string $queueName
     * @return false|string
     *
     * @note неизвестно зачем нам может понадобиться этот метод
     */
    public function checkQueue(string $queueName)
    {
        try {
            return $this->_declareQueue($queueName, ['passive' => true]);
        } catch (Exception $e) {
            return false;
        }
    }

    /**
     * Помещает текстовое сообщение в очередь.
     * Очередь должна существовать: иначе брокер вернет сообщение (mandatory) и будет исключение.
     * Отсутствие консьюмеров - норма, сообщение дождется их в очереди.
     *
     * @param string $queueName Название очереди
     * @param string $data Сообщение для отправки в очередь
     * @throws RabbitPublishException
     */
    public function pushToQueue(string $queueName, string $data): void
    {
        $this->_publish('', $queueName, [$data], true);
    }

    /**
     * Помещает пачку сообщений в очередь: публикует все и один раз ждет подтверждений брокера -
     * намного быстрее, чем pushToQueue в цикле. Очередь должна существовать, отсутствие консьюмеров - норма.
     *
     * ВАЖНО: пачка не атомарна - брокер подтверждает каждое сообщение отдельно, и уйти может только часть:
     * очередь с лимитом (x-max-length + x-overflow=reject-publish) отклонила лишние, оборвалось соединение,
     * у брокера сработал лимит памяти или диска. Неподтвержденные сообщения повторяются; если и после всех
     * попыток они не ушли - RabbitPublishException, в $failedMessages только они. Остальные приняты брокером:
     * повторно отправлять нужно только $failedMessages, иначе будут дубли.
     * После таймаута ожидания подтверждения повтор может сам дать дубль: брокер мог принять сообщение, но ответ не дошел.
     * Без publisherConfirms ответ брокера не ждем: что дошло - неизвестно, в $failedMessages только не отправленные в сокет.
     *
     * @param string $queueName Название очереди
     * @param list<string> $messages
     * @throws RabbitPublishException
     */
    public function pushManyToQueue(string $queueName, array $messages): void
    {
        $this->_publish('', $queueName, $messages, true);
    }

    /**
     * Помещает текстовое сообщение в обменник.
     * Обменник должен существовать. Если к нему не привязана ни одна подходящая очередь - это норма, сообщение отбрасывается.
     *
     * @param string $exchangeName
     * @param string $routingKey
     * @param string $data
     * @throws RabbitPublishException
     */
    public function pushToExchange(string $exchangeName, string $routingKey, string $data): void
    {
        $this->_publish($exchangeName, $routingKey, [$data], false);
    }

    /**
     * Помещает пачку сообщений с одним ключом маршрутизации в обменник: публикует все и один раз ждет
     * подтверждений брокера. Обменник должен существовать, отсутствие привязанных очередей - норма.
     *
     * ВАЖНО: пачка не атомарна, может уйти только часть - подробности в pushManyToQueue.
     * При RabbitPublishException повторно отправлять нужно только $failedMessages, иначе будут дубли.
     *
     * @param string $exchangeName
     * @param string $routingKey
     * @param list<string> $messages
     * @throws RabbitPublishException
     */
    public function pushManyToExchange(string $exchangeName, string $routingKey, array $messages): void
    {
        $this->_publish($exchangeName, $routingKey, $messages, false);
    }

    /**
     * Публикация пачки с повторами неподтвержденных сообщений. С publisher confirms ждет ответа брокера:
     * - ack - сообщение принято;
     * - nack, обрыв соединения, таймаут - повтор неподтвержденных (после таймаута возможен дубль);
     * - возврат недоставленного (mandatory) и канальная ошибка (нет обменника) - исключение сразу, повтор не поможет.
     *
     * @param list<string> $messages
     * @param bool $mandatory сообщение должно попасть хотя бы в одну очередь
     * @throws RabbitPublishException в $failedMessages - не подтвержденные брокером сообщения
     */
    private function _publish(string $exchange, string $routingKey, array $messages, bool $mandatory): void
    {
        $confirms = $this->config->publisherConfirms;
        $total = count($messages);
        $pending = array_values($messages);
        $error = null;

        for ($i = 0; $i < self::PUSH_TRY_COUNT && $pending !== []; $i++) {
            if ($i > 0) {
                // 0.5 sec
                usleep(500000);
            }
            // id объекта => [сообщение, текст]; объекты живут до конца попытки, поэтому id не переиспользуются
            $batch = [];
            $this->publishAcked = [];
            $this->publishNacked = [];
            $this->publishReturned = null;

            try {
                $channel = $this->_getChannel();
                foreach ($pending as $data) {
                    $msg = new AMQPMessage($data, ['delivery_mode' => AMQPMessage::DELIVERY_MODE_PERSISTENT]);
                    // без подтверждений возврат все равно некому дождаться
                    $channel->basic_publish($msg, $exchange, $routingKey, $mandatory && $confirms);
                    $batch[spl_object_id($msg)] = [$msg, $data];
                }
                if (!$confirms) {
                    return;
                }

                $channel->wait_for_pending_acks_returns(self::PUBLISH_CONFIRM_TIMEOUT);
                if ($this->publishReturned !== null) {
                    // некуда доставить (нет очереди) - повтор не поможет
                    throw new RabbitPublishException($exchange, $routingKey, new RuntimeException('Message returned by broker: ' . $this->publishReturned), $pending, $total);
                }
                $error = $this->publishNacked !== [] ? new RuntimeException(count($this->publishNacked) . ' messages nack-ed by broker') : null;
            } catch (RabbitPublishException $e) {
                throw $e;
            } catch (AMQPProtocolChannelException $e) {
                // брокер закрыл канал (например, нет обменника) - повтор не поможет
                throw new RabbitPublishException($exchange, $routingKey, $e, $this->_unconfirmed($pending, $batch, $confirms), $total);
            } catch (Exception $e) {
                $error = $e;
            }

            $pending = $this->_unconfirmed($pending, $batch, $confirms);
        }

        if ($pending !== []) {
            throw new RabbitPublishException($exchange, $routingKey, $error, $pending, $total);
        }
    }

    /**
     * Сообщения попытки, которые брокер не подтвердил, и те, что не успели отправить
     * @param list<string> $pending все сообщения попытки, в порядке отправки
     * @param array<int, array{AMQPMessage, string}> $batch отправленные в сокет
     * @return list<string>
     */
    private function _unconfirmed(array $pending, array $batch, bool $confirms): array
    {
        $result = [];
        if ($confirms) {
            foreach ($batch as $id => [, $data]) {
                if (!isset($this->publishAcked[$id])) {
                    $result[] = $data;
                }
            }
        }
        return [...$result, ...array_slice($pending, count($batch))];
    }

    /**
     * Отправляет подтверждение об исполнении сообщения.
     * @param AMQPMessage $msg объект от Rabbit
     */
    public function confirm(AMQPMessage $msg): void
    {
        try {
            $msg->get('channel')->basic_ack($msg->get('delivery_tag'));
        } catch (Exception $e) {
            error_log(date('[Y-m-d H:i:s]') . ' ' . __CLASS__ . '::' . __METHOD__ . ' - ' . $e->getMessage());
        }
    }

    /**
     * Отправляет отказ в исполнении сообщения.
     * @param AMQPMessage $msg объект от Rabbit
     * @param boolean $requeue Отправить на повторную обработку
     */
    public function reject(AMQPMessage $msg, bool $requeue = true): void
    {
        try {
            $msg->get('channel')->basic_reject($msg->get('delivery_tag'), $requeue);
        } catch (Exception $e) {
            error_log(date('[Y-m-d H:i:s]') . ' ' . __CLASS__ . '::' . __METHOD__ . ' - ' . $e->getMessage());
        }
    }

    /**
     * Переотправляет сообщение в конец очереди: отправляет копию, затем подтверждает оригинал.
     * Если копию отправить не удалось, оригинал возвращается в начало очереди, чтобы не потерять сообщение.
     * @param AMQPMessage $msg объект от Rabbit
     * @param string $queue очередь, в которую переотправляется сообщение
     */
    public function requeue(AMQPMessage $msg, string $queue): void
    {
        try {
            $this->pushToQueue($queue, $msg->getBody());
        } catch (RabbitPublishException) {
            $this->reject($msg, true);
            return;
        }
        $this->confirm($msg);
    }

    /**
     * Вариант обработки сообщения в зависимости 
     *
     * @param AMQPMessage $msg
     * @param RabbitMessageActionEnum $action
     * @param string|null $requeueQueue
     * @return void
     * @throws RabbitWorkerDieException в режиме MODE_DIE
     */
    function finalizeMessage(AMQPMessage $msg, RabbitMessageActionEnum $action, string $requeueQueue = null) {
        switch ($action) {
            case RabbitMessageActionEnum::MODE_CONFIRM:
                $this->confirm($msg);
                break;

            case RabbitMessageActionEnum::MODE_REJECT:
                $this->reject($msg, true);
                break;

            case RabbitMessageActionEnum::MODE_REQUEUE:
                $this->requeue($msg, $requeueQueue);
                break;

            case RabbitMessageActionEnum::MODE_DIE:
                $this->reject($msg, true);
                throw new RabbitWorkerDieException((string)$requeueQueue);
        }
    }

    /**
     * Запуск воркера
     *
     * @param string $queue очередь
     * @param Closure $callback обработчик сообщений от rabbit (worker): func(AMQPMessage $msg, string $queue),
     *                          $queue - фактическое имя очереди (для временной очереди его генерирует брокер)
     * @param RabbitWorkerOptions $options
     * @throws Throwable ошибка подключения или канала - воркер останавливается
     */
    public function startWorker(string $queue, Closure $callback, RabbitWorkerOptions $options): void
    {
        $this->stopWorker = false;

        $qos            = $options->qos;
        $exchange       = $options->exchange;
        $topics         = $options->topics;

        // Ошибки настройки останавливают запуск: иначе воркер работает в некорректном состоянии
        // (без очереди, без привязки к exchange или без ограничения prefetch)

        // Если задано название очереди, то создаем с названием, иначе это временная очередь
        if ($queue) {
            $queue = $this->createQueue($queue);
        } else {
            $queue = $this->createTmpQueue();
        }

        // Привязка очереди к exchange
        if ($exchange) {
            $this->createExchange($exchange);
            foreach ($topics as $binding_key) {
                try {
                    $this->_getChannel()->queue_bind($queue, $exchange, $binding_key);
                } catch (RabbitConnectException $e) {
                    throw $e;
                } catch (Exception $e) {
                    throw new RabbitDeclareException('binding', "{$queue} -> {$exchange} ({$binding_key})", $e);
                }
            }
        }

        // Установка QoS
        $this->_getChannel()->basic_qos(null, $qos, null);

        // Обработчик потребителя
        $consume_function = function () use ($queue, $callback) {
            $this->_getChannel()->basic_consume(
                $queue,
                '',
                false,
                false,
                false,
                false,
                fn(AMQPMessage $msg) => $callback($msg, $queue)
            );
        };

        try {
            $consume_function();
            // ждем короткими интервалами, чтобы быстро заметить stopWorker
            $idle = 0;
            while (!$this->stopWorker && $this->_getChannel()->is_consuming()) {
                try {
                    $this->_getChannel()->wait(null, false, self::STOP_CHECK_INTERVAL);
                    $idle = 0;
                } catch (AMQPTimeoutException $e) {
                    $idle += self::STOP_CHECK_INTERVAL;
                    if ($idle >= self::CONSUMER_WAIT_TIMEOUT) {
                        $idle = 0;
                        $this->channel->close();
                        $this->channel = null;
                        $consume_function();
                    }
                }
            }
            $this->_closeConnection();
        } catch (Throwable $throwable) {
            // ошибку отдаем наружу: демон должен упасть с ненулевым кодом, чтобы его перезапустили
            try {
                $this->_closeConnection();
            } catch (Throwable) {
                // соединение уже мертво
            }
            throw $throwable;
        }
    }

    /**
     * Просит воркер остановиться: текущее сообщение будет обработано до конца,
     * после чего startWorker закроет соединение и вернет управление.
     * Неподтвержденные сообщения (из qos) RabbitMQ вернет в очередь.
     * Безопасно вызывать из обработчика сигнала.
     */
    public function stopWorker(): void
    {
        $this->stopWorker = true;
    }



    /**
     * Создает новый обменник
     *
     * @param string $exchangeName
     * @param array $options
     *
     * @note создано по аналогии с _declareQueue, если мы будем создавать разные виды обменников (по типу c createQueue и createTmpQueue)
     */
    private function _declareExchange(string $exchangeName, array $options = []): void
    {
        $this->_getChannel()->exchange_declare(
            $exchangeName,
            $options['type'] ?? AMQPExchangeType::TOPIC,
            $options['passive'] ?? false,
            $options['durable'] ?? true,
            $options['auto_delete'] ?? false
        );
    }

    /**
     * Создает новую очередь с определенными свойствами.
     * Безопасно для повторного вызова, в гайдах вызывают в каждом скрипте (хоть и странно)
     * @see https://www.rabbitmq.com/amqp-0-9-1-reference.html#queue.declare.reserved-1 документация протокола
     * @param string $queueName Название очереди, может быть пустой строкой
     * @param array $options Массив с параметрами очереди
     * @return string|null Название очереди (может отличаться от $queueName)
     */
    private function _declareQueue(string $queueName, array $options = [])
    {
        //если название не указано, rabbitmq генерит гарантированно уникальное. Логично что такие очереди нужно удалять при неиспользовании
        if ($queueName === '') {
            //удаление будет происходит по прошествии времени после отключения последнего консумера (x-expires в миллисекундах)
            $amqptable = new AMQPTable([
                'x-expires' => self::TMP_QUEUE_TTL,
            ]);
        }

        $answer = $this->_getChannel()->queue_declare(
            $queueName,
            /**
             * bit passive
             * If set, the server will reply with Declare-Ok if the exchange already exists with the same name, and raise an error if not.
             *
             * The client can use this to check whether an exchange exists without modifying the server state.
             * When set, all other method fields except name and no-wait are ignored. (!!!)
             * A declare with both passive and no-wait has no effect. Arguments are compared for semantic equivalence.
             *
             * If set, and the exchange does not already exist, the server MUST raise a channel exception with reply code 404 (not found).
             *
             * If not set and the exchange exists, the server MUST check that the existing exchange has the same values for type, durable, and arguments fields.
             * The server MUST respond with Declare-Ok if the requested exchange matches these fields, and MUST raise a channel exception if not.
             */
            ($options['passive'] ?? false),

            /**
             * bit durable
             *
             * If set when creating a new exchange, the exchange will be marked as durable.
             * Durable exchanges remain active when a server restarts.
             * Non-durable exchanges (transient exchanges) are purged if/when a server restarts.
             */
            ($options['durable'] ?? true),

            /**
             * bit exclusive
             *
             * Exclusive queues may only be accessed by the current connection, and are deleted when that connection closes. Passive declaration of an exclusive queue by other connections are not allowed.
             *
             * The server MUST support both exclusive (private) and non-exclusive (shared) queues.
             * The client MAY NOT attempt to use a queue that was declared as exclusive by another still-open connection.
             */
            ($options['exclusive'] ?? false),

            /**
             * bit auto-delete
             *
             *    ВАЖНО! Очередь удаляется не когда она пустая и все такое, а тупо когда от неё отключается последний воркер!!!
             *    Т.е в очереди могут быть записи, воркер почему-то отвалился, очередь убивается.
             *    Кейс использования навскидку не понятен
             *
             * If set, the exchange is deleted when all queues have finished using it.
             *
             * The server SHOULD allow for a reasonable delay between the point when it determines that an exchange is not being used (or no longer used),
             * and the point when it deletes the exchange. At the least it must allow a client to create an exchange and then bind a queue to it, with a small but non-zero delay between these two actions.
             * The server MUST ignore the auto-delete field if the exchange already exists.
             */
            ($options['auto_delete'] ?? false),

            /**
             * no wait
             */
            false,
            $amqptable ?? []
        );

        return (is_array($answer) ? $answer[0] : $answer);
    }

    /**
     * Проверяет соединение: подключается, если его еще нет, и переподключается при пропущенном heartbeat
     * @throws RabbitConnectException не удалось подключиться
     */
    public function ping()
    {
        if ($this->connection === null) {
            $this->_connect();
            return;
        }

        try {
            $this->connection->checkHeartBeat();
        } catch (AMQPHeartbeatMissedException $e) {
            // соединение мертвое: закрываем (close ждет ответа не дольше connection_timeout),
            // канал принадлежит ему же - тоже сбрасываем
            try {
                $this->connection->close();
            } catch (Throwable) {
                // сокет уже закрыт
            }
            $this->connection = null;
            $this->channel = null;
            $this->_connect();
        }
    }

    /**
     * @throws RabbitConnectException не удалось подключиться
     */
    private function _connect(): void
    {
        for ($try = 1; $try <= self::CONNECT_TRY_COUNT; $try++) {
            try {
                $this->connection = new AMQPStreamConnection(
                    $this->config->host,
                    $this->config->port,
                    $this->config->user,
                    $this->config->password,
                    $this->config->vhost ?? '/',
                    false,
                    'AMQPLAIN',
                    null,
                    'en_US',
                    3.0,
                    self::HEARTBEAT * 3,
                    null,
                    false,
                    self::HEARTBEAT
                );

                // no connection
                if (empty($this->connection)) {
                    throw new Exception('try #' . $try . ' failed', 255);
                }

                // connection established
                break;
            } catch (Exception $connection_exception) {
                // retry after 0.5s
                usleep(500000);
            }
        }

        if (empty($this->connection)) {
            throw new RabbitConnectException($this->config->host, $this->config->port, $connection_exception);
        }
    }

    /**
     * @throws RabbitConnectException
     */
    private function _getChannel()
    {
        // подключаемся или переподключаемся при пропущенном heartbeat (канал при этом сбрасывается)
        $this->ping();

        // канал закрывается брокером при канальной ошибке (404, 406 и т.п.) - открываем новый
        if (empty($this->channel) || !$this->channel->is_open()) {
            $this->channel = $this->connection->channel();
            if (empty($this->channel)) {
                throw new RabbitConnectException($this->config->host, $this->config->port);
            }
            if ($this->config->publisherConfirms) {
                $this->channel->confirm_select();
                $this->channel->set_ack_handler(function (AMQPMessage $msg) {
                    $this->publishAcked[spl_object_id($msg)] = true;
                });
                $this->channel->set_nack_handler(function (AMQPMessage $msg) {
                    $this->publishNacked[spl_object_id($msg)] = true;
                });
                $this->channel->set_return_listener(function (int $replyCode, string $replyText) {
                    $this->publishReturned = "{$replyCode} {$replyText}";
                });
            }
        }

        return $this->channel;
    }

    /**
     * @throws Exception
     */
    private function _closeConnection()
    {
        if (!empty($this->channel)) {
            $this->channel->close();
            $this->channel = null;
        }

        if (!empty($this->connection)) {
            $this->connection->close();
        }
    }
}
