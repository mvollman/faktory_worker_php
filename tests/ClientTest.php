<?php

declare(strict_types=1);

namespace Faktory\Tests;

use Faktory\Client;
use Faktory\Connection;
use Faktory\Exception\FaktoryAuthenticationException;
use Faktory\Exception\FaktoryException;
use PHPUnit\Framework\TestCase;

use function Faktory\connection;

final class ClientTest extends TestCase
{
    private function client(array &$sent, string $reply = 'OK'): Client
    {
        $conn = $this->createMock(Connection::class);
        $conn->method('connect')->willReturn(true);
        $conn->method('getMessage')->willReturn($reply);
        $conn->method('reply')->willReturnCallback(function (string $cmd, $data = null) use (&$sent) {
            $sent[] = [$cmd, $data];
        });
        return new Client(null, $conn);
    }

    public function testCreatesConnectionFromUrl(): void
    {
        $client = new Client('tcp://a-server:7419');
        $this->assertSame('a-server', $client->faktory->host);
        $this->assertSame(7419, $client->faktory->port);
    }

    public function testQueueBuildsPushRequest(): void
    {
        $sent = [];
        $client = $this->client($sent);

        $this->assertTrue($client->queue('add', (fn () => yield from [1, 2])(), 'other', 3, 'abc', ['k' => 'v'], 60, '2030-01-01T00:00:00Z', 2, 10));

        [$cmd, $req] = $sent[0];
        $this->assertSame('PUSH', $cmd);
        $this->assertSame([
            'jid' => 'abc', 'queue' => 'other', 'jobtype' => 'add', 'priority' => 3, 'custom' => ['k' => 'v'],
            'args' => [1, 2], 'reserve_for' => 60, 'at' => '2030-01-01T00:00:00Z', 'retry' => 2, 'backtrace' => 10,
        ], $req);
    }

    public function testQueueDefaultsAndRandomJid(): void
    {
        $sent = [];
        $client = $this->client($sent);
        $client->queue('t');

        $req = $sent[0][1];
        $this->assertSame([], $req['args']);
        $this->assertSame('default', $req['queue']);
        $this->assertMatchesRegularExpression('/^[0-9a-f]{32}$/', $req['jid']);
        $this->assertArrayNotHasKey('custom', $req);
    }

    public function testQueueReturnsFalseOnNonOk(): void
    {
        $sent = [];
        $this->assertFalse($this->client($sent, 'ERR nope')->queue('t'));
    }

    public function testQueueValidatesInput(): void
    {
        $sent = [];
        $client = $this->client($sent);
        $this->expectException(\InvalidArgumentException::class);
        $client->queue('');
    }

    public function testEndToEndAgainstServer(): void
    {
        $server = new FakeFaktory(password: 's3cret');
        try {
            $result = connection(fn (Client $c) => $c->queue('add', [1, 2]), $server->url());
            $this->assertTrue($result);
            usleep(100_000);
            $commands = $server->commands();
            $this->assertStringStartsWith('HELLO ', $commands[0]);
            $this->assertStringStartsWith('PUSH ', $commands[1]);
        } finally {
            $server->stop();
        }
    }

    public function testWrongPassword(): void
    {
        $server = new FakeFaktory(password: 's3cret');
        try {
            $client = new Client(str_replace('s3cret', 'wrong', $server->url()));
            $this->expectException(FaktoryAuthenticationException::class);
            $client->connect();
        } finally {
            $server->stop();
        }
    }

    public function testConnectionRefusedIsFaktoryException(): void
    {
        $this->expectException(FaktoryException::class);
        (new Client('tcp://127.0.0.1:1'))->connect();
    }
}
