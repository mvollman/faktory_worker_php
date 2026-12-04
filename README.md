# PHP worker for Faktory

A complete worker and client implementation for the [Faktory job server](https://github.com/contribsys/faktory), ported from [faktory_worker_python](https://github.com/mvollmanfaktory_worker_python). Use it to consume jobs from Faktory or push jobs to it.

Requires PHP 8.1+ with `ext-json` and `ext-sockets`. `ext-pcntl` (and `ext-posix`) are needed for concurrent, forked job execution and signal handling; `ext-openssl` for TLS.

#### Supported Faktory Versions

Faktory 0.6 and up (protocol version 2).

## Features

- Worker running jobs from Faktory, with concurrency via forked processes
- Pushing work to Faktory (retries, custom metadata, scheduled jobs)
- Reporting exceptions back to Faktory (`FAIL` with error type and message)
- Worker heartbeat; supports quiet and terminate from the Faktory web UI
- Password authentication and TLS
- Graceful shutdown (first SIGINT/SIGTERM waits up to `disconnect_wait` seconds, a second one forces it)

## Installation

```
composer require faktory/faktory-worker
```

## Pushing Work to Faktory

```php
use Faktory\Client;

Faktory\connection(function (Client $client) {
    $client->queue('test', [1, 2]);
    $client->queue('test', [4, 5], queue: 'other');
});
```

Or manage the connection yourself:

```php
$client = new Faktory\Client('tcp://localhost:7419');
$client->connect();
$client->queue('test', [1, 2], priority: 9, at: new DateTimeImmutable('+1 hour'));
$client->disconnect();
```

`queue()` accepts `task, args, queue, priority, jid, custom, reserveFor, at, retry, backtrace`. `test` doesn't need to be implemented by the PHP worker; it can be any of the available worker implementations.

## Worker Example

```php
use Faktory\Worker;

function your_function($x, $y) { /* ... */ }

$w = new Worker(['queues' => ['default'], 'concurrency' => 1]);
$w->register('test', 'your_function');   // any callable; pass `true` as 3rd argument to receive the jid first

$w->run();  // blocks until SIGINT/SIGTERM or worker shutdown from the Faktory web UI
```

Worker options: `faktory`, `queues`, `concurrency`, `disconnect_wait`, `labels`, `worker_id`, `log` (PSR-3 logger), `use_fork`, `status_port`, `status_host`, `timeout`. See the `Worker` constructor docblock.

## Concurrency

With `ext-pcntl`, each job runs in a forked child process, up to `concurrency` at a time. Because the child is a copy of the worker, registered callables can be closures. Set `'use_fork' => false` to run jobs inline in the worker process, one at a time (used automatically when pcntl is unavailable). Avoid sharing open resources such as database connections created before `run()`, since forked children inherit them.

## Connection to Faktory

`tcp://:password@localhost:7419`, or with TLS `tcp+tls://:password@localhost:7419`.

If `FAKTORY_URL` is set it is used; otherwise pass the URL to the `Worker` or `Client` constructor: `new Worker(['faktory' => 'tcp://localhost:7419'])`.

## Logging

Pass any PSR-3 logger as the `log` option (to `Worker`, `Connection`, or `Client` via `$options`). By default nothing is logged.

## Exceptions

All library exceptions extend `Faktory\Exception\FaktoryException`: `FaktoryHandshakeException`, `FaktoryAuthenticationException`, `FaktoryConnectionResetException`.

## Tests

```
composer install
vendor/bin/phpunit
```

Examples are in [examples/](examples/).
