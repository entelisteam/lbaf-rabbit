<?php

declare(strict_types=1);

// Публикует сообщение в обменник с задержкой - из отдельного процесса, пока тест ждет в воркере.
// php publish-later.php <delay_sec> <exchange> <routing_key> <body>
require __DIR__ . '/../../../vendor/autoload.php';

use PhpAmqpLib\Connection\AMQPStreamConnection;
use PhpAmqpLib\Message\AMQPMessage;

[, $delay, $exchange, $routingKey, $body] = $argv;
usleep((int)((float)$delay * 1_000_000));

$connection = new AMQPStreamConnection(
    getenv('LBAF_TEST_RABBIT_HOST'),
    (int)getenv('LBAF_TEST_RABBIT_PORT'),
    getenv('LBAF_TEST_RABBIT_USER'),
    getenv('LBAF_TEST_RABBIT_PASSWORD'),
);
$channel = $connection->channel();
$channel->basic_publish(new AMQPMessage($body), $exchange, $routingKey);
$channel->close();
$connection->close();
