<?php

declare(strict_types=1);

namespace Faktory;

function get_client(?string $faktory = null, array $options = []): Client
{
    return new Client($faktory, null, $options);
}

/**
 * Connects a client, passes it to $callback, and always disconnects afterwards.
 *
 * @return mixed whatever $callback returns
 */
function connection(callable $callback, ?string $faktory = null, array $options = []): mixed
{
    $client = get_client($faktory, $options);
    $client->connect();
    try {
        return $callback($client);
    } finally {
        $client->disconnect();
    }
}
