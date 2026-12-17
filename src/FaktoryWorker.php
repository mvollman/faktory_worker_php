<?php

namespace FaktoryQueue;

use Psr\Log\LoggerInterface;
use Psr\Log\NullLogger;

class FaktoryWorker {
    private $client;
    private $queues;
    private $jobTypes = [];
    private $terminate = false;
    private $stop = false;
    private $quiet = false;
    private $statusAddress = null;
    private $statusPipe = null;
    private $id = null;
    private LoggerInterface $logger;
    private $childPids = [];

    public function __construct($client, $processId = null, ?LoggerInterface $logger = null, $queues = array('default'), $statusAddress = "tcp://127.0.0.1:7421") {
        $this->logger = $logger ?? new NullLogger();
        $this->client = $client;
        $this->queues = $queues;
        $this->id = $processId ?: substr(sha1(rand()), 0, 32);
        $this->client->setWorker($this);
        $this->statusAddress = $statusAddress;
    }

    public function setLogger(LoggerInterface $logger) {
        $this->logger = $logger;
    }

    public function getID() {
        return $this->id;
    }

    public function setQueues($queues) {
        $this->queues = $queues;
    }

    /**
     * Listen on a socket (e.g. "unix:///tmp/faktory-worker.sock" or "tcp://127.0.0.1:7421")
     * that replies with the number of in-progress jobs, then closes, on each connection.
     * Requires ext-pcntl; run() forks workers even when concurrency is 1.
     */
    public function setStatusSocket($address) {
        $this->statusAddress = $address;
    }

    public function register($jobType, $callable) {
        $this->jobTypes[$jobType] = $callable;
    }

    /**
     * @param bool $daemonize    Keep running until stopped.
     * @param int  $concurrency  Number of jobs processed in parallel. Values above 1
     *                           fork that many child processes (requires ext-pcntl),
     *                           each with its own Faktory connection and worker ID.
     */
    public function run($daemonize = false, $concurrency = 1) {
        $heartbeat = $this->startHeartbeat();
        pcntl_async_signals(true);
        $onStop = function () use ($heartbeat) {
            if (!$this->quiet) {
                $this->logger->info('[parent]: Recieved SIGINT requeste to quiet worker; no new jobs will be fetched', ['wid' => $this->id]);
            };
            $this->quiet = true;
            posix_kill($heartbeat, SIGINT);
            /* $this->logger->debug('[parent]: Child PIDs to interrupt', ['wid' => $this->id, 'childPids' => $this->childPids]); */
            foreach ($this->childPids as $childPid) {
                /* $this->logger->debug('[parent]: Sending interrupt', ['wid' => $this->id, 'childPid' => $childPid]); */
                posix_kill($childPid, SIGINT);
            };
        };
        $onTerminate = function () use ($heartbeat) {
            $this->terminate = true;
            $this->stop = true;
            if ($heartbeat) {
                posix_kill($heartbeat, SIGTERM);
            }
            foreach ($this->childPids as $childPid) {
                posix_kill($childPid, SIGTERM);
            };
        };
        pcntl_signal(SIGTERM, $onTerminate);
        pcntl_signal(SIGINT, $onStop);

        if ($concurrency <= 1 && !$this->statusAddress) {
            try {
                $this->work($daemonize);
            } finally {
                $this->stopHeartbeat($heartbeat);
                $this->client->close();
            }
            return;
        }
        if (!function_exists('pcntl_fork')) {
            throw new \RuntimeException('Concurrency requires the pcntl extension');
        }
        try {
            $this->runConcurrent($daemonize, (int) $concurrency);
        } finally {
            $this->stopHeartbeat($heartbeat);
            $this->client->close();
        }
    }

    private function runConcurrent($daemonize, $concurrency) {
        $children = [];
        $pipes = [];
        $counts = [];
        $server = null;
        if ($this->statusAddress) {
            $server = stream_socket_server($this->statusAddress, $errno, $errstr);
            if (!$server) {
                throw new \RuntimeException("Unable to listen on {$this->statusAddress}: $errstr ($errno)");
            }
            stream_set_blocking($server, false);
        }
        $baseId = $this->id;
        $stopping = false;

        $spawn = function ($slot) use (&$children, &$pipes, &$counts, $server, $baseId, $daemonize) {
            $pair = stream_socket_pair(STREAM_PF_UNIX, STREAM_SOCK_STREAM, STREAM_IPPROTO_IP);
            $pid = pcntl_fork();
            if ($pid === -1) {
                throw new \RuntimeException('Unable to fork worker process');
            }
            if ($pid === 0) {
                if ($server) {
                    fclose($server);
                }
                foreach ($pipes as $pipe) {
                    fclose($pipe);
                }
                fclose($pair[0]);
                $this->statusPipe = $pair[1];
                $this->childPids = [];
                $this->client->forgetConnection();
                try {
                    $this->work($daemonize);
                } catch (\Throwable $e) {
                    $this->logger->error('Worker process crashed: ' . $e->getMessage(), ['exception' => $e]);
                    exit(1);
                }
                exit(0);
            }
            fclose($pair[1]);
            stream_set_blocking($pair[0], false);
            $children[$pid] = $slot;
            $pipes[$slot] = $pair[0];
            $counts[$slot] = 0;
            $this->childPids[] = $pid;
        };

        // The parent must not keep a connection that children would share.
        $this->client->forgetConnection();
        for ($slot = 0; $slot < $concurrency; $slot++) {
            $spawn($slot);
        }

        while ($children) {
            // Poll instead of blocking so signal handlers run promptly
            if ($server) {
                /* $this->logger->debug('Serving status'); */
                $this->serveStatus($server, $pipes, $counts);
            }
            $pid = pcntl_wait($status, WNOHANG);
            if ($pid === 0) {
                /* $this->logger->debug('Checking should terminate'); */
                if ($this->terminate) {
                    /* $this->logger->debug('Terminating child processes'); */
                    foreach ($this->childPids as $childPid) {
                        posix_kill($childPid, SIGTERM);
                    }
                }
                usleep(200000);
                continue;
            }
            if ($pid === -1) {
                if (pcntl_get_last_error() === PCNTL_ECHILD) {
                    break;
                }
                continue;
            }
            $slot = $children[$pid] ?? null;
            unset($children[$pid]);
            $this->childPids = array_values(array_diff($this->childPids, [$pid]));
            if ($slot !== null) {
                fclose($pipes[$slot]);
                unset($pipes[$slot]);
                $counts[$slot] = 0;
            }
            // A clean exit means the worker was told to stop, so only crashes are respawned
            $cleanExit = pcntl_wifexited($status) && pcntl_wexitstatus($status) === 0;
            if ($daemonize && !$this->terminate && !$cleanExit && $slot !== null) {
                $this->logger->warning('Worker process crashed, restarting', ['pid' => $pid, 'slot' => $slot]);
                sleep(1);
                if (!$this->terminate) {
                    $spawn($slot);
                }
            }
        }
        if ($server) {
            fclose($server);
        }
        $this->client->close();
    }

    private function serveStatus($server, $pipes, &$counts) {
        foreach ($pipes as $slot => $pipe) {
            $data = fread($pipe, 1024);
            if ($data !== false && $data !== '') {
                $counts[$slot] = (int) substr(trim($data), -1);
            }
        }
        while ($conn = @stream_socket_accept($server, 0)) {
            fwrite($conn, array_sum($counts) . "\n");
            stream_socket_shutdown($conn, STREAM_SHUT_WR);
            fread($pipe, 1024);
            fclose($conn);
        }
    }

    private function reportBusy($busy) {
        if ($this->statusPipe) {
            @fwrite($this->statusPipe, $busy ? "1\n" : "0\n");
        }
    }

    // PHP has no threads, so the heartbeat runs in a forked process on its own
    // connection; sharing the job socket would interleave replies.
    private function startHeartbeat() {
        if (!function_exists('pcntl_fork')) {
            $this->logger->warning('pcntl is unavailable; heartbeat disabled');
            return null;
        }
        $parent = getmypid();
        $pid = pcntl_fork();
        if ($pid === -1) {
            $this->logger->warning('Unable to fork heartbeat process');
            return null;
        }
        if ($pid > 0) {
            return $pid;
        }

        pcntl_async_signals(true);
        $onStop = function () {
            if (!$this->quiet) {
                $this->logger->info('[heart]: Recieved SIGINT requeste to quiet worker; no new jobs will be fetched', ['wid' => $this->id]);
            };
            $this->quiet = true;
        };
        $onTerminate = function () { $this->terminate = true; $this->stop = true; };
        pcntl_signal(SIGTERM, $onTerminate);
        pcntl_signal(SIGINT, $onStop);
        $this->client->forgetConnection();
        /* $this->logger->debug('[heart]: Quiet status: ', ['wid' => $this->id, 'quiet' => $this->quiet]); */
        while (posix_getppid() === $parent && !$this->terminate) {
            try {
                if ($this->quiet) {
                    $state = $this->client->beat($this->id, 'quiet');
                } else {
                    $state = $this->client->beat($this->id);
                }
                if ($state === 'terminate') {
                    $this->logger->info('[heart]: Faktory requested shutdown', ['wid' => $this->id]);
                    pcntl_signal(SIGTERM, SIG_DFL);
                    posix_kill($parent, SIGTERM);
                } elseif ($state === 'quiet') {
                    $this->logger->info('[heart]: Faktory requested quiet', ['wid' => $this->id]);
                    posix_kill($parent, SIGINT);
                }
            } catch (\Throwable $e) {
                $this->logger->warning('Heartbeat failed: ' . $e->getMessage(), ['wid' => $this->id]);
                $this->client->forgetConnection();
            }
            for ($i = 0; $i < 15 && posix_getppid() === $parent && !$this->terminate; $i++) {
                sleep(1);
            }
        }
        if ($this->terminate) {
            try {
                $this->client->beat($this->id, 'terminate');
            } catch (\Throwable $e) {
            }
        }
        exit(0);
    }

    private function stopHeartbeat($pid) {
        if ($pid) {
            posix_kill($pid, SIGTERM);
            pcntl_waitpid($pid, $status);
        }
    }

    private function work($daemonize) {
        pcntl_async_signals(true);
        $onStop = function () {
            if (!$this->quiet) {
                $this->logger->info('[work]: Recieved SIGINT requeste to quiet worker; no new jobs will be fetched', ['wid' => $this->id]);
            };
            $this->quiet = true;
        };
        $onTerminate = function () {
            $this->logger->info('[work]: Recieved SIGTERM requeste to stop worker;', ['wid' => $this->id]);
            $this->terminate = true; 
            $this->stop = true;
        };
        pcntl_signal(SIGTERM, $onTerminate);
        pcntl_signal(SIGINT, $onStop);
        do {
            /* $this->logger->debug('[work]: Quiet status: ', ['wid' => $this->id, 'quiet' => $this->quiet]); */
            if ($this->quiet) {
                sleep(1);
                continue;
            }
            $job = $this->client->fetch($this->queues);

            if ($job !== null) {
                $context = ['jid' => $job['jid'], 'jobtype' => $job['jobtype'], 'wid' => $this->id];

                if (!isset($this->jobTypes[$job['jobtype']])) {
                    $this->logger->error('No handler registered for job type', $context);
                    $this->client->fail($job['jid']);
                    continue;
                }
                $callable = $this->jobTypes[$job['jobtype']];

                try {
                    $this->logger->info('Processing job', $context);
                    $this->reportBusy(true);
                    try {
                        call_user_func($callable, $job);
                    } finally {
                        $this->reportBusy(false);
                    }
                    $this->client->ack($job['jid']);
                    $this->logger->info('Job completed', $context);
                } catch (\Exception $e) {
                    $this->logger->error('Job failed: ' . $e->getMessage(), $context + ['exception' => $e]);
                    $this->client->fail($job['jid'], $e);
                }
            }

            usleep(100);
        } while ($daemonize && !$this->stop);
    }
}
