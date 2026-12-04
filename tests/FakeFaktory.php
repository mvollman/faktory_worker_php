<?php

declare(strict_types=1);

namespace Faktory\Tests;

/**
 * Minimal Faktory server run in a forked process. Records every command it receives (one per line) in $logFile.
 * FETCH replies with the queued jobs in order, then nil. BEAT/PUSH/ACK/FAIL/END reply +OK.
 */
final class FakeFaktory
{
    public int $port;
    public string $logFile;
    private int $pid;

    /** @param array[] $jobs */
    public function __construct(private array $jobs = [], private ?string $password = null)
    {
        $this->logFile = tempnam(sys_get_temp_dir(), 'fakefaktory');
        $server = stream_socket_server('tcp://127.0.0.1:0', $errno, $errstr);
        $this->port = (int) substr(strrchr(stream_socket_get_name($server, false), ':'), 1);

        $pid = pcntl_fork();
        if ($pid === 0) {
            $this->serve($server);
            exit(0);
        }
        fclose($server);
        $this->pid = $pid;
    }

    public function url(): string
    {
        return "tcp://" . ($this->password ? ":{$this->password}@" : '') . "127.0.0.1:{$this->port}";
    }

    /** @return string[] */
    public function commands(): array
    {
        return array_values(array_filter(explode("\n", (string) file_get_contents($this->logFile))));
    }

    public function stop(): void
    {
        posix_kill($this->pid, SIGKILL);
        pcntl_waitpid($this->pid, $status);
        @unlink($this->logFile);
    }

    private function serve($server): void
    {
        while ($conn = @stream_socket_accept($server, 30)) {
            $hello = ['v' => 2];
            if ($this->password) {
                $hello['s'] = 'abc';
                $hello['i'] = 3;
            }
            fwrite($conn, '+HI ' . json_encode($hello) . "\r\n");
            while (($line = fgets($conn)) !== false) {
                $line = rtrim($line, "\r\n");
                file_put_contents($this->logFile, $line . "\n", FILE_APPEND);
                $cmd = strtok($line, ' ');
                if ($cmd === 'HELLO' && $this->password) {
                    $hash = hash('sha256', $this->password . 'abc', true);
                    $hash = hash('sha256', hash('sha256', $hash, true), true);
                    $sent = json_decode(substr($line, 6), true);
                    if (($sent['pwdhash'] ?? '') !== bin2hex($hash)) {
                        fwrite($conn, "-ERR Invalid password\r\n");
                        continue;
                    }
                }
                if ($cmd === 'FETCH') {
                    $job = array_shift($this->jobs);
                    if ($job === null) {
                        sleep(1);
                        fwrite($conn, "\$-1\r\n");
                    } else {
                        $json = json_encode($job);
                        fwrite($conn, '$' . strlen($json) . "\r\n{$json}\r\n");
                    }
                    continue;
                }
                fwrite($conn, "+OK\r\n");
                if ($cmd === 'END') {
                    break;
                }
            }
            fclose($conn);
        }
    }
}
