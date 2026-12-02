<?php

namespace EntelisTeam\Lbaf\Rabbit;

use Closure;
use PhpAmqpLib\Message\AMQPMessage;
use Throwable;

/**
 * @todo [low] подумать, может быть это не отдельный класс, а еще один тип контроллера?
 * @todo [low] Сделать его абстрактным, вместо callback функции использовать функцию класса-наследника, а все что в _process делать через __call обертку
 */
class Daemon
{

    /** @var list<Closure> */
    private array $beforeMessage = [];

    private ?string $exchange = null;
    private ?array $topics = null;

    function __construct(
        private Rabbit        $rabbit,
        private DaemonOptions $options
    )
    {
    }

    /**
     * Функция, вызываемая перед обработкой каждого сообщения, например восстановление соединения:
     * $daemon->beforeMessage(fn() => $db->ping());
     * Исключение из нее не перехватывается - демон умрет и будет перезапущен извне
     */
    public function beforeMessage(Closure $fn): void
    {
        $this->beforeMessage[] = $fn;
    }

    /**
     * @param string $exchange
     * @param array $topics
     * @param string $queueName
     * @param callable $userFunc
     * @return void
     * @throws Throwable
     * @todo определиться с порядком required/optional
     */
    public function processExchange(string $exchange, Closure $userFunc, array $topics = ['#'], string $queueName = ''): void
    {
        $this->exchange = $exchange;
        $this->topics = $topics;
        $this->_process($queueName, $userFunc);
    }

    /**
     * @throws Throwable
     */
    private function _process(string $queueName, Closure $callback): void
    {
        $rabbit = $this->rabbit;
        $exception_mode = $this->options->exceptionMode;
        $fail_mode = $this->options->failMode;

        // Обертка над переданным нам $callback
        // $queue - фактическое имя очереди: при пустом $queueName брокер создает временную со своим именем
        $callbackWrapper = function (AMQPMessage $msg, string $queue) use (&$callback, $rabbit, $exception_mode, $fail_mode) {
            // Например, восстанавливаем соединение с базой
            // если что-то пойдет не так, демон умрет и будет перезапущен извне
            foreach ($this->beforeMessage as $fn) {
                $fn();
            }

            try {
                //@todo может быть обертку над этим
                $json = json_decode($msg->body);

                //@todo сейчас код не полноценен в плане exchange
                //$routing_key = $msg->delivery_info['routing_key'];
                //$result = $callback($json, $routing_key);

                //@todo добавить Timer::go как в ControllerProxy
                //@todo добавить логирование успешной обработки события (не уверен что стоит, может очень замедлять все)

                $result = $callback($json);
            } catch (Throwable $throwable) {
                //@todo не уверен что это надо. может быть завязаться как-то на CliController->error ?
                error_log('Exception occurred when processed message: ' . $msg->getBody());
                error_log('    exception details: ' . $throwable->getMessage());


                $this->options->logger?->error($throwable->getMessage(), ['exception' => $throwable]);

                // Обработка возникших исключений
                $rabbit->finalizeMessage($msg, $exception_mode, $queue);
                return;
            }

            // Вне try: исключение из finalizeMessage (MODE_DIE) не должно обрабатываться как ошибка обработчика
            if (!$result) {
                $rabbit->finalizeMessage($msg, $fail_mode, $queue);
            } else {
                $rabbit->confirm($msg);
            }
        };

        // SIGTERM (docker stop, systemd, supervisor) и SIGINT (Ctrl+C) завершают демона штатно:
        // текущее сообщение дорабатывается, после чего processQueue/processExchange возвращает управление.
        // Без ext-pcntl штатной остановки нет - процесс убивался бы посреди обработки сообщения, поэтому не стартуем.
        // Код выхода ненулевой: die('...') вышел бы с 0, и супервизор счел бы это нормальным завершением
        if (!extension_loaded('pcntl')) {
            echo 'Daemon requires ext-pcntl for graceful shutdown on SIGTERM/SIGINT' . PHP_EOL;
            die(1);
        }
        pcntl_async_signals(true);
        foreach ([SIGTERM, SIGINT] as $signal) {
            pcntl_signal($signal, fn() => $this->rabbit->stopWorker());
        }

        // Запускаем воркера, используя обертку
        $this->rabbit->startWorker(
            $queueName,
            $callbackWrapper,
            new RabbitWorkerOptions(
                qos: $this->options->qos,
                exchange: $this->exchange,
                topics: $this->topics,
            )
        );
    }

    /**
     * Обрабатывает сообщения из очереди с помощью переданной функции
     * Если очередь не существует, она будет создана
     * @param string $queueName Название очереди
     * @param Closure $callback Функция func($json):bool
     * @throws Throwable
     * @todo внедрить обработку exception уровня бизнес-логики
     */
    public function processQueue(string $queueName, Closure $callback): void
    {
        $this->exchange = null;
        $this->topics = null;

        $this->_process($queueName, $callback);
    }

    public function ping(){
        $this->rabbit->ping();
    }
}
