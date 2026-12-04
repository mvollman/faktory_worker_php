<?php

declare(strict_types=1);

namespace Faktory;

class Client
{
    public bool $isConnected = false;
    public readonly Connection $faktory;

    /**
     * @param string|null     $faktory    Faktory URL (see Connection)
     * @param Connection|null $connection existing connection to use instead of creating one
     * @param array           $options    passed to Connection when it is created
     */
    public function __construct(?string $faktory = null, ?Connection $connection = null, array $options = [])
    {
        $this->faktory = $connection ?? new Connection($faktory, $options);
    }

    public function connect(): bool
    {
        $this->isConnected = $this->faktory->connect();
        return $this->isConnected;
    }

    public function disconnect(): void
    {
        $this->faktory->disconnect();
        $this->isConnected = false;
    }

    /**
     * Push a job to Faktory. Connects for the duration of the call if not already connected.
     *
     * @param iterable|null                $args       job arguments
     * @param int|null                     $reserveFor seconds the job may run before Faktory reschedules it
     * @param \DateTimeInterface|string|null $at       when to run the job (RFC 3339 string or DateTime)
     * @return bool true if Faktory acknowledged the job
     */
    public function queue(
        string $task,
        ?iterable $args = null,
        string $queue = 'default',
        int $priority = 5,
        ?string $jid = null,
        mixed $custom = null,
        ?int $reserveFor = null,
        \DateTimeInterface|string|null $at = null,
        int $retry = 5,
        int $backtrace = 0
    ): bool {
        if ($task === '') {
            throw new \InvalidArgumentException('Empty task name');
        }

        if ($queue === '') {
            throw new \InvalidArgumentException('Empty queue name');
        }

        $wasConnected = $this->isConnected;
        if (!$wasConnected) {
            $this->connect();
        }

        try {
            $request = [
                'jid' => $jid ?: $this->randomJobId(),
                'queue' => $queue,
                'jobtype' => $task,
                'priority' => $priority,
            ];

            if ($custom !== null) {
                $request['custom'] = $custom;
            }

            $request['args'] = $args === null ? [] : array_values(
                $args instanceof \Traversable ? iterator_to_array($args, false) : $args
            );

            if ($reserveFor !== null) {
                $request['reserve_for'] = $reserveFor;
            }

            if ($at !== null) {
                $request['at'] = $at instanceof \DateTimeInterface ? $at->format(\DATE_RFC3339_EXTENDED) : $at;
            }

            $request['retry'] = $retry;
            $request['backtrace'] = $backtrace;

            $this->faktory->reply('PUSH', $request);
            $ok = $this->faktory->getMessage();
        } finally {
            if (!$wasConnected) {
                $this->disconnect();
            }
        }

        return $ok === 'OK';
    }

    public function randomJobId(): string
    {
        return bin2hex(random_bytes(16));
    }
}
