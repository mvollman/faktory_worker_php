<?php

declare(strict_types=1);

namespace Faktory;

/**
 * A job that has been handed to the worker and whose result has not yet been reported to Faktory.
 * Either backed by a forked child process, or already finished (when run inline).
 */
final class PendingJob
{
    private bool $done = false;
    /** @var array{errtype: string, message: string}|null */
    private ?array $error = null;

    /** @param resource|null $pipe */
    private function __construct(
        public readonly string $jid,
        private ?int $pid = null,
        private $pipe = null
    ) {
    }

    public static function forked(string $jid, int $pid, $pipe): self
    {
        return new self($jid, $pid, $pipe);
    }

    /** @param array{errtype: string, message: string}|null $error */
    public static function finished(string $jid, ?array $error = null): self
    {
        $job = new self($jid);
        $job->done = true;
        $job->error = $error;
        return $job;
    }

    public function isDone(): bool
    {
        if ($this->done) {
            return true;
        }

        $res = pcntl_waitpid($this->pid, $status, WNOHANG);
        if ($res === 0) {
            return false;
        }

        $this->done = true;
        $this->collect($res === -1 ? null : $status);
        return true;
    }

    /** @return array{errtype: string, message: string}|null null when the job succeeded */
    public function error(): ?array
    {
        return $this->error;
    }

    public function cancel(): void
    {
        if ($this->done) {
            return;
        }

        if (function_exists('posix_kill')) {
            posix_kill($this->pid, SIGKILL);
        }
        pcntl_waitpid($this->pid, $status);
        $this->done = true;
        $this->collect(null);
        $this->error = ['errtype' => 'Cancelled', 'message' => 'Job was cancelled'];
    }

    private function collect(?int $status): void
    {
        $payload = '';
        if (is_resource($this->pipe)) {
            $payload = (string) stream_get_contents($this->pipe);
            fclose($this->pipe);
        }
        $this->pipe = null;

        if ($payload !== '') {
            $decoded = json_decode($payload, true);
            if (is_array($decoded) && isset($decoded['errtype'], $decoded['message'])) {
                $this->error = $decoded;
                return;
            }
        }

        if ($status === null) {
            $this->error = ['errtype' => 'ProcessError', 'message' => 'Could not determine job exit status'];
        } elseif (pcntl_wifsignaled($status)) {
            $this->error = [
                'errtype' => 'ProcessKilled',
                'message' => 'Job process was killed by signal ' . pcntl_wtermsig($status),
            ];
        } elseif (pcntl_wexitstatus($status) !== 0) {
            $this->error = [
                'errtype' => 'ProcessError',
                'message' => 'Job process exited with status ' . pcntl_wexitstatus($status),
            ];
        }
    }
}
