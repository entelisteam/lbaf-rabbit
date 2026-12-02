# entelisteam/lbaf-rabbit

RabbitMQ для LBAF: клиент для публикации сообщений и демон-обработчик очередей. Построен на [php-amqplib](https://github.com/php-amqplib/php-amqplib).

## Установка

```bash
composer require entelisteam/lbaf-rabbit
```

Требования: PHP 8.2+, `ext-sockets` (нужен php-amqplib) и `ext-pcntl` (штатная остановка демона по сигналам).

## Подключение

```php
use EntelisTeam\Lbaf\Rabbit\Rabbit;
use EntelisTeam\Lbaf\Rabbit\RabbitConfig;

$rabbit = new Rabbit(new RabbitConfig(
    host: 'rabbitmq',
    port: '5672',
    user: 'guest',
    password: 'guest',
    vhost: '/',               // по умолчанию '/'
    publisherConfirms: true,  // по умолчанию true, см. «Публикация»
));
```

Соединение открывается при первой операции. Обрыв соединения и пропущенный heartbeat обрабатываются автоматически: библиотека переподключается сама.

## Очереди и обменники

```php
// Очередь: создается, если ее нет, и возвращает свое имя. По умолчанию durable - переживает перезапуск брокера
$rabbit->createQueue('orders');

// Временная очередь: имя генерирует брокер, очередь удаляется через 15 минут после отключения последнего читателя
$queue = $rabbit->createTmpQueue();

// Обменник, по умолчанию topic и durable
$rabbit->createExchange('events');
$rabbit->createExchange('direct-events', ['type' => 'direct']);

// Проверить, что очередь существует: имя или false
if ($rabbit->checkQueue('orders') === false) { /* ... */ }
```

Повторное объявление с теми же параметрами безопасно. Если очередь или обменник уже существуют с другими параметрами (например, очередь не durable, а обменник другого типа), брокер откажет, и будет выброшено `RabbitDeclareException`.

## Публикация

```php
// В очередь
$rabbit->pushToQueue('orders', json_encode(['id' => 42]));

// В обменник с ключом маршрутизации
$rabbit->pushToExchange('events', 'order.created', json_encode(['id' => 42]));
```

Сообщения публикуются как persistent. Ошибка публикации — всегда исключение `RabbitPublishException`.

После таймаута ожидания подтверждения повтор может дать дубль: брокер мог принять сообщение, но ответ не дошел. Обработчики должны быть к этому готовы.

### Пакетная публикация

Каждая одиночная публикация ждет подтверждения брокера, поэтому `pushToQueue` в цикле медленный. Для массовой отправки используйте пакеты: все сообщения публикуются сразу, а подтверждения ждутся один раз на пакет.

```php
$rabbit->pushManyToQueue('orders', $messages);                       // list<string>
$rabbit->pushManyToExchange('events', 'order.created', $messages);   // один ключ на весь пакет
```

Ориентир на локальном брокере: около 2 000 сообщений/с поштучно против около 70 000 пакетом.

**Пакет не атомарен.** Брокер подтверждает каждое сообщение отдельно, поэтому может уйти только часть пакета: очередь с лимитом (`x-max-length` и `x-overflow: reject-publish`) отклонила лишние, оборвалось соединение, у брокера сработал лимит памяти или диска. Повторяются только неподтвержденные сообщения. Если они так и не ушли, `RabbitPublishException::$failedMessages` содержит только их: остальные приняты брокером, и повторно отправлять их не нужно, иначе будут дубли.

```php
use EntelisTeam\Lbaf\Rabbit\Exception\RabbitPublishException;

try {
    $rabbit->pushManyToQueue('orders', $messages);
} catch (RabbitPublishException $e) {
    // $e->total - размер пакета, $e->failedMessages - что не ушло
    $outbox->saveForRetry($e->failedMessages);
}
```

### Без подтверждений

`publisherConfirms: false` отключает ожидание ответа брокера. Это быстрее, но без гарантий: отказ брокера и отправка в несуществующую очередь не будут замечены, а в `$failedMessages` попадут только сообщения, которые не удалось записать в сокет. Настройка действует на весь объект `Rabbit`, поэтому для быстрой отправки без гарантий заведите отдельный экземпляр.

## Демон

Демон читает очередь и вызывает обработчик для каждого сообщения. Тело сообщения передается в обработчик уже раскодированным через `json_decode` (объект `stdClass`).

```php
use EntelisTeam\Lbaf\Rabbit\Daemon;
use EntelisTeam\Lbaf\Rabbit\DaemonOptions;
use EntelisTeam\Lbaf\Rabbit\RabbitMessageActionEnum;

$daemon = new Daemon($rabbit, new DaemonOptions(
    qos: 10,                                                // сколько сообщений брать за раз
    failMode: RabbitMessageActionEnum::MODE_REQUEUE,        // обработчик вернул false
    exceptionMode: RabbitMessageActionEnum::MODE_REJECT,    // обработчик бросил исключение
    logger: $logger,                                        // PSR-3, необязательно
));

// Перед каждым сообщением, например восстановить соединение с базой
$daemon->beforeMessage(fn() => $db->ping());

$daemon->processQueue('orders', function (object $order) use ($db): bool {
    // ...
    return true; // true - подтвердить, false - failMode
});
```

`processQueue` создает очередь, если ее нет, и работает, пока его не остановят.

### Обменник

```php
// Именованная очередь, привязанная к обменнику по ключам
$daemon->processExchange('events', fn(object $event) => $handler->handle($event), ['order.*', 'user.created'], 'billing');

// Без имени очереди - временная очередь
$daemon->processExchange('events', fn(object $event) => $handler->handle($event), ['order.*']);
```

Временная очередь существует, только пока демон работает. Сообщения, опубликованные между запусками (например, если обработчик запускается по крону), теряются. Если они нужны, используйте именованную очередь.

### Что делать с сообщением

`failMode` срабатывает, когда обработчик вернул `false`, `exceptionMode` — когда он бросил исключение (исключение пишется в лог).

| Режим | Что происходит |
|---|---|
| `MODE_CONFIRM` | сообщение подтверждается и удаляется из очереди |
| `MODE_REJECT` | сообщение возвращается в начало очереди и сразу приходит снова. Если проблема в самом сообщении, очередь встанет |
| `MODE_REQUEUE` | сообщение переносится в конец очереди: порядок нарушается, но очередь не стоит |
| `MODE_DIE` | сообщение возвращается в начало очереди, демон останавливается с `RabbitWorkerDieException` |

### Остановка и перезапуск

- По `SIGTERM` (`docker stop`, systemd, supervisor) и `SIGINT` (Ctrl+C) демон дорабатывает текущее сообщение и завершается. Сообщения, которые он успел взять (`qos`), но не подтвердил, брокер вернет в очередь.
- Ошибки подключения, объявления очереди, `MODE_DIE` и исключения из `beforeMessage` останавливают демон с исключением, и процесс завершается с ненулевым кодом. Без `ext-pcntl` демон не стартует и выходит с кодом 1.
- Перезапуск — забота внешнего супервизора. Для supervisor подойдет `autorestart=unexpected`: штатная остановка не вызовет перезапуск, падение вызовет.

## Исключения

Все исключения лежат в `EntelisTeam\Lbaf\Rabbit\Exception` и наследуются от `CustomException` из [lbaf-exception](https://github.com/entelisteam/lbaf-exception). Исходная ошибка AMQP доступна через `getPrevious()`.

| Исключение | Когда | Свойства |
|---|---|---|
| `RabbitConnectException` | не удалось подключиться | `host`, `port` |
| `RabbitDeclareException` | брокер отказал в объявлении очереди, обменника или привязки | `entity` (`queue`/`exchange`/`binding`), `name` |
| `RabbitPublishException` | сообщения не ушли | `exchange`, `routingKey`, `failedMessages`, `total` |
| `RabbitWorkerDieException` | обработка в режиме `MODE_DIE` | `queue` |

## Тесты

Интеграционным тестам нужен RabbitMQ в docker на порту 45672:

```bash
composer rabbit:up
composer test              # все тесты
composer test:unit         # без брокера
composer test:integration
composer rabbit:down
```
