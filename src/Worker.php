<?php

declare(strict_types=1);

namespace Faktory;

use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

class Worker
{
    public int $sendHeartbeatEvery = 15; // seconds
    public bool $isQuiet = false;
    public bool $isDisconnecting = false;

    public readonly Connection $faktory;
    public readonly string $workerId;
    /** @var string[] */
    public readonly array $labels;

    protected int $concurrency;
    protected int $disconnectWait;
    protected LoggerInterface $log;
    /** @var string[] */
    protected array $queues;
    protected bool $useFork;
    protected ?int $statusPort;
    protected string $statusHost;
    /** @var resource|null */
    protected $statusServer = null;
    protected ?float $lastHeartbeat = null;
    /** @var array<string, Task> */
    protected array $tasks = [];
    /** @var PendingJob[] */
    protected array $pending = [];
    protected ?float $disconnectAfter = null;
    protected bool $stopRequested = false;

    /**
     * Creates a Faktory worker.
     *
     * Connects to the `faktory` URL (tcp://:password@localhost:7419), else $FAKTORY_URL, else localhost without
     * a password. Use tcp+tls:// for an encrypted connection.
     *
     * Options:
     *  - faktory (string)        server URL
     *  - connection (Connection) existing connection to use (mainly for testing)
     *  - queues (string[])       queues to process, default ['default']
     *  - concurrency (int)       maximum number of jobs running at once, default 1
     *  - disconnect_wait (int)   seconds to wait for running jobs on shutdown before failing them, default 15
     *  - labels (string[])       labels shown in the Faktory web UI, default ['php']
     *  - worker_id (string)      unique worker id, default get_worker_id()
     *  - log (LoggerInterface)   PSR-3 logger
     *  - use_fork (bool)         run each job in a forked child process (needs ext-pcntl). When false jobs run
     *                            inline, one at a time. Default: true when pcntl is available.
     *  - status_port (int)       listen on this local TCP port and reply to each connection with the number of
     *                            running jobs
     *  - status_host (string)    interface for the status socket, default 127.0.0.1
     *  - timeout, buffer_size    passed to the Connection
     */
    public function __construct(array $options = [])
    {
        $this->concurrency = max(1, (int) ($options['concurrency'] ?? 1));
        $this->disconnectWait = (int) ($options['disconnect_wait'] ?? 15);
        $this->log = $options['log'] ?? new NullLogger();
        $this->queues = $options['queues'] ?? ['default'];
        $this->useFork = (bool) ($options['use_fork'] ?? function_exists('pcntl_fork'));
        $this->statusPort = $options['status_port'] ?? null;
        $this->statusHost = $options['status_host'] ?? '127.0.0.1';

        if ($this->useFork && !function_exists('pcntl_fork')) {
            throw new \RuntimeException('use_fork requires the pcntl extension');
        }

        $this->labels = $options['labels'] ?? ['php'];
        $this->workerId = $options['worker_id'] ?? $this->getWorkerId();

        $this->faktory = $options['connection'] ?? new Connection($options['faktory'] ?? null, [
            'timeout' => $options['timeout'] ?? 30,
            'buffer_size' => $options['buffer_size'] ?? 4096,
            'worker_id' => $this->workerId,
            'labels' => $this->labels,
            'log' => $this->log,
        ]);
    }

    /**
     * Register a task that can be run with this worker. If $bind is true the first argument passed to the
     * callable is Faktory's `jid` for the job. Can be called after the worker has started.
     */
    public function register(string $name, callable $func, bool $bind = false): void
    {
        $this->tasks[$name] = new Task($name, \Closure::fromCallable($func), $bind);
        $this->log->info("Registered task: {$name}");
    }

    /** Remove a task. Currently running copies continue. */
    public function deregister(string $name): void
    {
        if (isset($this->tasks[$name])) {
            unset($this->tasks[$name]);
            $this->log->debug("Removed registered task: {$name}");
        }
    }

    /**
     * Start the worker. Blocks until the worker has shut down, either through SIGINT/SIGTERM or because Faktory
     * asked it to terminate.
     *
     * The first SIGINT/SIGTERM shuts down gracefully, waiting up to `disconnect_wait` seconds for running jobs to
     * finish. A second signal fails the running jobs and quits immediately.
     */
    public function run(): void
    {
        if (!$this->faktory->isConnected) {
            $this->faktory->connect($this->workerId);
        }

        $this->installSignalHandlers();

        $this->log->debug("Creating a worker pool with concurrency of {$this->concurrency}");

        // schedule a heartbeat for the future
        $this->lastHeartbeat = microtime(true);

        $this->startStatusServer();

        $this->log->info('Queues: ' . implode(', ', $this->getQueues()));
        $this->log->info('Labels: ' . implode(', ', $this->faktory->labels));

        try {
            while (true) {
                $this->tick();
                if (!$this->faktory->isConnected || $this->stopRequested) {
                    break;
                }
            }
        } finally {
            if ($this->faktory->isConnected) {
                $this->log->warning('Forcing worker processes to shutdown...');
                $this->disconnect(true);
            }
            $this->stopStatusServer();
        }
    }

    /** Number of jobs currently executing (submitted and not yet finished). */
    public function runningJobs(): int
    {
        return count(array_filter($this->pending, static fn (PendingJob $j) => !$j->isDone()));
    }

    /**
     * Disconnect from the Faktory server and shut this worker down.
     *
     * @param bool $force immediate shutdown, cancelling running jobs
     * @param int  $wait  graceful shutdown, allowing this many seconds for running jobs to finish
     */
    public function disconnect(bool $force = false, int $wait = 30): void
    {
        $this->log->debug('Disconnecting from Faktory, force=' . var_export($force, true) . " wait={$wait}");

        $this->isQuiet = true;
        $this->isDisconnecting = true;
        $this->disconnectAfter = microtime(true) + $wait;

        if ($force) {
            $this->failAllJobs();
            $this->faktory->disconnect();
        }
    }

    public function tick(): void
    {
        if ($this->pending) {
            $this->sendStatusToFaktory();
        }

        $this->serveStatusRequests();

        if ($this->shouldSendHeartbeat()) {
            $this->heartbeat();
        }

        if ($this->shouldFetchJob()) {
            // grab a job to do, and start it processing
            $job = $this->faktory->fetch($this->getQueues());
            if ($job) {
                $this->process($job['jid'] ?? '', $job['jobtype'] ?? '', $job['args'] ?? []);
            }
            return;
        }

        if ($this->isDisconnecting) {
            if ($this->canDisconnect()) {
                // no running jobs or pending ACK/FAILs left to send
                $this->faktory->disconnect();
                return;
            }

            if (microtime(true) > $this->disconnectAfter) {
                $this->disconnect(true);
                return;
            }
        }

        // fetch() blocks for up to 2s, but when not fetching we must delay or this process will spin
        usleep(250_000);
    }

    public function sendStatusToFaktory(): void
    {
        foreach ($this->pending as $i => $job) {
            if (!$job->isDone()) {
                continue;
            }

            unset($this->pending[$i]);
            $error = $job->error();
            if ($error === null) {
                $this->ack($job->jid);
            } else {
                $this->fail($job->jid, $error['errtype'], $error['message']);
                $this->log->error("Task failed: {$job->jid}: {$error['message']}");
            }
        }
    }

    protected function process(string $jid, string $jobType, array $args): void
    {
        try {
            $task = $this->getRegisteredTask($jobType);
            $args = array_values($args);
            if ($task->bind) {
                // pass the jid as argument 1 if the task has bind=true
                array_unshift($args, $jid);
            }

            $this->log->debug("Running task: {$task->name}(" . implode(', ', array_map(
                static fn ($x) => is_scalar($x) || $x === null ? (string) $x : json_encode($x),
                $args
            )) . ')');

            $this->pending[] = $this->useFork
                ? $this->spawn($jid, $task, $args)
                : PendingJob::finished($jid, $this->runInline($task, $args));
        } catch (\Throwable $e) {
            $this->fail($jid, $e::class, $e->getMessage());
        }
    }

    protected function spawn(string $jid, Task $task, array $args): PendingJob
    {
        $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
        if ($pair === false) {
            throw new \RuntimeException('Could not create a pipe for the job process');
        }
        [$parentEnd, $childEnd] = $pair;

        $pid = pcntl_fork();
        if ($pid === -1) {
            fclose($parentEnd);
            fclose($childEnd);
            throw new \RuntimeException('Could not fork a process for the job');
        }

        if ($pid === 0) {
            // the terminal sends SIGINT to the whole group; let the parent decide when jobs stop
            pcntl_signal(SIGINT, SIG_IGN);
            pcntl_signal(SIGTERM, SIG_DFL);
            fclose($parentEnd);

            $error = $this->runInline($task, $args);
            if ($error !== null) {
                fwrite($childEnd, json_encode($error, JSON_INVALID_UTF8_SUBSTITUTE) ?: '');
            }
            fclose($childEnd);
            exit($error === null ? 0 : 1);
        }

        fclose($childEnd);
        return PendingJob::forked($jid, $pid, $parentEnd);
    }

    /** @return array{errtype: string, message: string}|null */
    protected function runInline(Task $task, array $args): ?array
    {
        try {
            ($task->func)(...$args);
            return null;
        } catch (\Throwable $e) {
            return ['errtype' => $e::class, 'message' => mb_substr($e->getMessage(), 0, 2000)];
        }
    }

    protected function ack(string $jid): void
    {
        $this->faktory->reply('ACK', ['jid' => $jid]);
        $this->faktory->getMessage();
    }

    protected function fail(string $jid, ?string $errType = null, ?string $message = null): void
    {
        $response = ['jid' => $jid];
        if ($errType !== null) {
            $response['errtype'] = $errType;
            $response['message'] = $message ?? '';
        }

        $this->faktory->reply('FAIL', $response);
        $this->faktory->getMessage();
    }

    public function failAllJobs(): void
    {
        $pending = $this->pending;
        $this->pending = [];

        foreach ($pending as $job) {
            if ($job->isDone()) {
                $error = $job->error();
                $error === null ? $this->ack($job->jid) : $this->fail($job->jid, $error['errtype'], $error['message']);
                continue;
            }

            // force the job to fail
            $job->cancel();
            $this->fail($job->jid);
        }
    }

    public function handleSignal(int $signo): void
    {
        $name = $signo === SIGTERM ? 'SIGTERM' : 'SIGINT';

        if ($this->isDisconnecting) {
            $this->log->info("Received {$name} again, forcing shutdown");
            $this->stopRequested = true;
            return;
        }

        $this->log->info("Received {$name}, waiting up to {$this->disconnectWait} seconds for running jobs to finish");
        $this->disconnect(false, $this->disconnectWait);
    }

    protected function installSignalHandlers(): void
    {
        if (!function_exists('pcntl_signal')) {
            return;
        }

        pcntl_async_signals(true);
        pcntl_signal(SIGTERM, fn (int $s) => $this->handleSignal($s));
        pcntl_signal(SIGINT, fn (int $s) => $this->handleSignal($s));
    }

    public function shouldFetchJob(): bool
    {
        return !($this->isDisconnecting || $this->isQuiet) && count($this->pending) < $this->concurrency;
    }

    public function canDisconnect(): bool
    {
        return count($this->pending) === 0;
    }

    /**
     * Whether it is time to heartbeat. Heartbeats must be sent at least once per 60s; the default is every 15s.
     * Change `sendHeartbeatEvery` rather than overriding this.
     */
    public function shouldSendHeartbeat(): bool
    {
        return microtime(true) > ($this->lastHeartbeat + $this->sendHeartbeatEvery);
    }

    /** Tell Faktory this worker is alive, and act on quiet / terminate requests from the server. */
    public function heartbeat(): void
    {
        $this->log->debug("Sending heartbeat for worker {$this->workerId}");
        if ($this->isQuiet) {
            $this->faktory->reply('BEAT', ['wid' => $this->workerId, 'current_state' => 'quiet']);
        } else {
            $this->faktory->reply('BEAT', ['wid' => $this->workerId]);
        }

        $ok = $this->faktory->getMessage();
        if (str_contains($ok, 'state')) {
            if (str_contains($ok, 'quiet')) {
                if (!$this->isQuiet) {
                    $this->log->warning('Faktory has quieted this worker, will not run any more tasks');
                }
                $this->isQuiet = true;
            }
            if (str_contains($ok, 'terminate')) {
                if (!$this->isDisconnecting) {
                    $this->log->warning(
                        'Faktory has asked this worker to shutdown, will cancel any pending tasks still running in 25s'
                    );
                }
                $this->disconnect(false, 25);
            }
        }
        $this->lastHeartbeat = microtime(true);
    }

    protected function startStatusServer(): void
    {
        if ($this->statusPort === null || $this->statusServer !== null) {
            return;
        }

        $server = @stream_socket_server("tcp://{$this->statusHost}:{$this->statusPort}", $errno, $errstr);
        if ($server === false) {
            throw new \RuntimeException("Could not start status socket: {$errstr} ({$errno})");
        }
        stream_set_blocking($server, false);
        $this->statusServer = $server;
        $this->log->info('Status socket listening on ' . stream_socket_get_name($server, false));
    }

    protected function serveStatusRequests(): void
    {
        if ($this->statusServer === null) {
            return;
        }

        while (($client = @stream_socket_accept($this->statusServer, 0)) !== false) {
            @fwrite($client, $this->runningJobs() . "\n");
            fclose($client);
        }
    }

    protected function stopStatusServer(): void
    {
        if ($this->statusServer !== null) {
            fclose($this->statusServer);
            $this->statusServer = null;
        }
    }

    /** @return string[] queues this worker processes; override in a subclass to change them at runtime */
    public function getQueues(): array
    {
        return $this->queues;
    }

    /**
     * Unique id for this worker, called once during setup. Must not change during the worker's lifetime and should
     * be a random string of at least 8 characters.
     */
    public function getWorkerId(): string
    {
        return bin2hex(random_bytes(16));
    }

    public function getRegisteredTask(string $name): Task
    {
        return $this->tasks[$name] ?? throw new \InvalidArgumentException("'{$name}' is not a registered task");
    }
}
