<?php

require __DIR__ . '/../vendor/autoload.php';

use Faktory\Client;

Faktory\connection(function (Client $client) {
    while (true) {
        $client->queue('add', [1, 2], 'default');
        sleep(1);

        $client->queue('subtract', [10, 5], 'default');
        sleep(1);

        $client->queue('multiply', [8, 8], 'default');
        sleep(1);
    }
});
