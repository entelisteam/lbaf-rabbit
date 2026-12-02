<?php

namespace EntelisTeam\Lbaf\Rabbit;

class RabbitConfig
{
    /**
     * @param bool $publisherConfirms ждать подтверждения брокера на каждую публикацию (publisher confirms).
     *                                false - быстрее, но без гарантии доставки: отказ брокера и отправка
     *                                в несуществующую очередь не будут замечены
     */
    public function __construct(
        public string $host,
        public string $port,
        public string $user,
        public string $password,
        public string $vhost = '/',
        public bool $publisherConfirms = true,
    )
    {
    }

}
