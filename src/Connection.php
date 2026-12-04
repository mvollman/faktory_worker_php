<?php

declare(strict_types=1);

namespace Faktory;

use Faktory\Exception\FaktoryAuthenticationException;
use Faktory\Exception\FaktoryConnectionResetException;
use Faktory\Exception\FaktoryHandshakeException;
use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

class Connection
{
    public int $bufferSize = 4096;
    public int|float $timeout = 30;
    public bool $useTls = false;
    public bool $debug = false;

    public bool $isConnected = false;
    public bool $isConnecting = false;

    /** @var string[] */
    public array $labels = [];
    public ?string $workerId = null;

    public readonly string $host;
    public readonly int $port;
    public readonly ?string $password;

    /** @var resource|null */
    protected $socket = null;
    protected string $buffer = '';
    protected LoggerInterface $log;

    /**
     * @param string|null $faktory URL such as tcp://:password@localhost:7419 (tcp+tls:// for TLS).
     *                             Falls back to $FAKTORY_URL, then tcp://localhost:7419.
     * @param array{timeout?: int|float, buffer_size?: int, worker_id?: string|null, labels?: string[], log?: LoggerInterface} $options
     */
    public function __construct(?string $faktory = null, array $options = [])
    {
        if (!$faktory) {
            $env = getenv('FAKTORY_URL');
            $faktory = $env !== false && $env !== '' ? $env : 'tcp://localhost:7419';
        }

        $url = parse_url($faktory);
        if ($url === false || !isset($url['host'])) {
            throw new \InvalidArgumentException("Invalid Faktory URL '{$faktory}'");
        }

        $this->host = $url['host'];
        $this->port = $url['port'] ?? 7419;
        $this->password = isset($url['pass']) ? rawurldecode($url['pass']) : null;

        if (str_contains($url['scheme'] ?? '', 'tls')) {
            $this->useTls = true;
        }

        $this->timeout = $options['timeout'] ?? 30;
        $this->bufferSize = $options['buffer_size'] ?? 4096;
        $this->labels = $options['labels'] ?? [];
        $this->workerId = $options['worker_id'] ?? null;
        $this->log = $options['log'] ?? new NullLogger();
    }

    public function setLogger(LoggerInterface $log): void
    {
        $this->log = $log;
    }

    public function connect(?string $workerId = null): bool
    {
        $this->log->info("Connecting to {$this->host}:{$this->port}");
        $this->isConnecting = true;
        $this->buffer = '';

        $scheme = $this->useTls ? 'tls' : 'tcp';
        if ($this->useTls) {
            $this->log->debug('Using TLS');
        }

        $socket = @stream_socket_client(
            "{$scheme}://{$this->host}:{$this->port}",
            $errno,
            $errstr,
            (float) $this->timeout
        );
        if ($socket === false) {
            $this->isConnecting = false;
            throw new FaktoryConnectionResetException("Could not connect to Faktory: {$errstr} ({$errno})");
        }
        $this->socket = $socket;

        $ahoy = $this->getMessage();
        if (!str_starts_with($ahoy, 'HI ')) {
            $this->abortHandshake();
            throw new FaktoryHandshakeException(
                "Could not connect to Faktory; expected HI from server, but got '{$ahoy}'"
            );
        }

        $response = [
            'hostname' => gethostname(),
            'pid' => getmypid(),
            'labels' => $this->labels,
        ];

        if ($workerId) {
            $response['wid'] = $this->workerId;
        }

        try {
            $handshake = json_decode(substr($ahoy, 3), true, 512, JSON_THROW_ON_ERROR);
            if (!is_array($handshake) || !isset($handshake['v']) || !is_numeric($handshake['v'])) {
                throw new \UnexpectedValueException('bad handshake');
            }
            $version = (int) $handshake['v'];
        } catch (\JsonException | \UnexpectedValueException) {
            $this->abortHandshake();
            throw new FaktoryHandshakeException('Could not connect to Faktory; expected handshake format');
        }

        if (!$this->isSupportedServerVersion($version)) {
            $this->abortHandshake();
            throw new FaktoryHandshakeException(
                "Could not connect to Faktory; unsupported server version {$version}"
            );
        }

        $nonce = $handshake['s'] ?? null;
        if ($nonce && $this->password) {
            $response['pwdhash'] = $this->passwordHash($this->password, $nonce, (int) ($handshake['i'] ?? 1));
        }

        $this->reply('HELLO', $response);

        $ok = $this->getMessage();
        if ($ok !== 'OK') {
            $this->abortHandshake();
            if (str_starts_with($ok, 'ERR') && str_contains(strtolower($ok), 'invalid password')) {
                throw new FaktoryAuthenticationException('Could not connect to Faktory; wrong password');
            }
            throw new FaktoryHandshakeException(
                "Could not connect to Faktory; expected OK from server, but got '{$ok}'"
            );
        }

        $this->log->debug('Connected to Faktory');

        $this->isConnected = true;
        $this->isConnecting = false;
        return true;
    }

    public function isSupportedServerVersion(int $v): bool
    {
        return $v === 2;
    }

    /** Hash as specified by the Faktory protocol: sha256(password . salt), repeated `iterations` times. */
    protected function passwordHash(string $password, string $salt, int $iterations): string
    {
        $hash = hash('sha256', $password . $salt, true);
        for ($i = 1; $i < $iterations; $i++) {
            $hash = hash('sha256', $hash, true);
        }
        return bin2hex($hash);
    }

    /**
     * Reads one response from the server: the text of a `+` or `-` line, or the payload of a `$` bulk string
     * (an empty string for nil).
     */
    public function getMessage(): string
    {
        while (true) {
            $line = $this->readLine();
            if ($line === '') {
                continue;
            }

            $type = $line[0];
            if ($type === '+' || $type === '-') {
                $resp = trim(substr($line, 1), "\r\n ");
                $this->debugLog("> {$resp}");
                return $resp;
            }

            if ($type === '$') {
                $length = (int) substr($line, 1);
                if ($length <= 0) {
                    $this->debugLog('> nil');
                    return '';
                }
                $resp = trim($this->readBytes($length + 2), "\r\n ");
                $this->debugLog("> {$resp}");
                return $resp;
            }
        }
    }

    protected function readLine(): string
    {
        while (($pos = strpos($this->buffer, "\r\n")) === false) {
            $this->fill();
        }
        $line = substr($this->buffer, 0, $pos);
        $this->buffer = substr($this->buffer, $pos + 2);
        return $line;
    }

    protected function readBytes(int $count): string
    {
        while (strlen($this->buffer) < $count) {
            $this->fill();
        }
        $data = substr($this->buffer, 0, $count);
        $this->buffer = substr($this->buffer, $count);
        return $data;
    }

    /** Blocks until more data is available; disconnects and throws on timeout or closed connection. */
    protected function fill(): void
    {
        if (!is_resource($this->socket)) {
            throw new FaktoryConnectionResetException('Not connected to Faktory');
        }

        $deadline = microtime(true) + (float) $this->timeout;

        // TLS streams may hold decrypted bytes that select() cannot see
        $pending = $this->useTls ? (stream_get_meta_data($this->socket)['unread_bytes'] ?? 0) : 0;

        while ($pending === 0) {
            $remaining = max(0.0, $deadline - microtime(true));
            $sec = (int) floor($remaining);
            $read = [$this->socket];
            $write = $except = null;
            $ready = @stream_select($read, $write, $except, $sec, (int) (($remaining - $sec) * 1_000_000));
            if ($ready > 0) {
                break;
            }
            // false means a signal interrupted the wait; retry until the deadline
            if ($ready === 0 || microtime(true) >= $deadline) {
                $this->disconnect();
                throw new FaktoryConnectionResetException('Timed out waiting for Faktory');
            }
        }

        $data = fread($this->socket, $this->bufferSize);
        if ($data === false || $data === '') {
            $this->disconnect();
            throw new FaktoryConnectionResetException('Connection to Faktory was closed');
        }
        $this->buffer .= $data;
    }

    /** @param string[] $queues */
    public function fetch(array $queues): ?array
    {
        $this->reply('FETCH ' . implode(' ', $queues));
        $job = $this->getMessage();
        if ($job === '') {
            return null;
        }

        return json_decode($job, true, 512, JSON_THROW_ON_ERROR);
    }

    /** @param array|string|int|float|null $data arrays are sent as JSON */
    public function reply(string $cmd, mixed $data = null): void
    {
        if ($this->debug) {
            $shown = is_array($data) ? json_encode($data) : (string) ($data ?? '');
            $this->log->debug("< {$cmd} {$shown}");
        }

        $s = $cmd;
        if ($data !== null) {
            $s .= ' ' . (is_array($data) ? json_encode($data, JSON_THROW_ON_ERROR | JSON_UNESCAPED_SLASHES) : $data);
        }

        $buffer = $s . "\r\n";
        if (!is_resource($this->socket)) {
            throw new FaktoryConnectionResetException('Not connected to Faktory');
        }
        while ($buffer !== '') {
            $sent = @fwrite($this->socket, $buffer);
            if ($sent === false || $sent === 0) {
                throw new FaktoryConnectionResetException('Connection to Faktory was closed');
            }
            $buffer = (string) substr($buffer, $sent);
        }
    }

    public function disconnect(): void
    {
        $this->log->info('Disconnected');
        if (is_resource($this->socket)) {
            fclose($this->socket);
        }
        $this->socket = null;
        $this->buffer = '';
        $this->isConnected = false;
        $this->isConnecting = false;
    }

    protected function abortHandshake(): void
    {
        if (is_resource($this->socket)) {
            fclose($this->socket);
        }
        $this->socket = null;
        $this->isConnecting = false;
    }

    protected function debugLog(string $message): void
    {
        if ($this->debug) {
            $this->log->debug($message);
        }
    }
}
