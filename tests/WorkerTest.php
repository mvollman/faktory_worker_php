<?php

declare(strict_types=1);

namespace Faktory\Tests;

use Faktory\Connection;
use Faktory\Worker;
use PHPUnit\Framework\TestCase;

final class WorkerTest extends TestCase
{
    private function worker(array $options = []): array
    {
        $conn = $this->createMock(Connection::class);
        $conn->method('getMessage')->willReturn('OK');
        $conn->labels = ['php'];
        $worker = new Worker($options + ['connection' => $conn, 'use_fork' => false]);
        return [$worker, $conn];
    }

    public function testRegisterAndDeregister(): void
    {
        [$worker] = $this->worker();
        $worker->register('t', fn () => null);
        $this->assertSame('t', $worker->getRegisteredTask('t')->name);

        $worker->deregister('t');
        $this->expectException(\InvalidArgumentException::class);
        $worker->getRegisteredTask('t');
    }

    public function testQueuesAndLabelsDefaults(): void
    {
        [$worker] = $this->worker();
        $this->assertSame(['default'], $worker->getQueues());
        $this->assertSame(['php'], $worker->labels);
        $this->assertSame(32, strlen($worker->workerId));
    }

    public function testShouldFetchRespectsQuietAndDisconnect(): void
    {
        [$worker] = $this->worker();
        $this->assertTrue($worker->shouldFetchJob());
        $worker->isQuiet = true;
        $this->assertFalse($worker->shouldFetchJob());
    }

    public function testHeartbeatQuietAndTerminate(): void
    {
        [$worker, $conn] = $this->worker();
        $conn = $this->createMock(Connection::class);
        $conn->method('getMessage')->willReturn('{"state": "quiet"}', '{"state": "terminate"}');
        $worker = new Worker(['connection' => $conn, 'use_fork' => false]);

        $worker->heartbeat();
        $this->assertTrue($worker->isQuiet);
        $this->assertFalse($worker->isDisconnecting);

        $worker->heartbeat();
        $this->assertTrue($worker->isDisconnecting);
    }

    public function testJobsAreAckedAndFailed(): void
    {
        $sent = [];
        $conn = $this->createMock(Connection::class);
        $conn->method('getMessage')->willReturn('OK');
        $conn->method('reply')->willReturnCallback(function ($cmd, $data = null) use (&$sent) {
            $sent[] = [$cmd, $data];
        });
        $worker = new Worker(['connection' => $conn, 'use_fork' => false]);
        $worker->register('ok', fn () => 1);
        $worker->register('bound', function (string $jid, int $x) use (&$seen) {
            $seen = [$jid, $x];
        }, true);
        $worker->register('boom', function () {
            throw new \DomainException('bad');
        });

        $process = new \ReflectionMethod($worker, 'process');
        $process->invoke($worker, 'j1', 'ok', []);
        $process->invoke($worker, 'j2', 'bound', [7]);
        $process->invoke($worker, 'j3', 'boom', []);
        $process->invoke($worker, 'j4', 'missing', []);
        $worker->sendStatusToFaktory();

        $this->assertSame(['j2', 7], $seen);
        $this->assertSame([
            ['ACK', ['jid' => 'j1']],
            ['ACK', ['jid' => 'j2']],
            ['FAIL', ['jid' => 'j3', 'errtype' => \DomainException::class, 'message' => 'bad']],
        ], array_slice($sent, 1)); // j4 fails immediately, before the others are reported
        $this->assertSame('FAIL', $sent[0][0]);
        $this->assertSame('j4', $sent[0][1]['jid']);
    }

    /** @requires extension pcntl */
    public function testForkedWorkerEndToEnd(): void
    {
        $server = new FakeFaktory([
            ['jid' => 'a', 'jobtype' => 'ok', 'args' => []],
            ['jid' => 'b', 'jobtype' => 'boom', 'args' => ['x']],
        ]);
        try {
            $worker = new Worker(['faktory' => $server->url(), 'concurrency' => 2, 'disconnect_wait' => 5]);
            $worker->register('ok', fn () => null);
            $worker->register('boom', function ($m) {
                throw new \RuntimeException("failed {$m}");
            });

            // stop the worker once both jobs have been reported
            pcntl_async_signals(true);
            pcntl_signal(SIGALRM, fn () => $worker->handleSignal(SIGTERM));
            pcntl_alarm(3);
            $worker->run();
            pcntl_alarm(0);
            pcntl_signal(SIGALRM, SIG_DFL);

            usleep(100_000);
            $commands = implode("\n", $server->commands());
            $this->assertStringContainsString('ACK {"jid":"a"}', $commands);
            $this->assertStringContainsString('FAIL {"jid":"b","errtype":"RuntimeException","message":"failed x"}', $commands);
        } finally {
            $server->stop();
        }
    }
}
