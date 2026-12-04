<?php

require __DIR__ . '/../vendor/autoload.php';

use Faktory\Worker;

function add_numbers($x, $y)
{
    echo "add: $x + $y = " . ($x + $y) . "\n";
}

function subtract_numbers($x, $y)
{
    echo "subtract: $x - $y = " . ($x - $y) . "\n";
}

function multiply_numbers($x, $y)
{
    echo "multiply: $x * $y = " . ($x * $y) . "\n";
}

$w = new Worker(['faktory' => 'tcp://localhost:7419', 'queues' => ['default'], 'concurrency' => 1]);
$w->register('add', 'add_numbers');
$w->register('subtract', 'subtract_numbers');
$w->register('multiply', 'multiply_numbers');
$w->run(); // runs until SIGINT/SIGTERM or worker shutdown from Faktory web UI

// check examples/producer.php for how to submit tasks to be run by faktory
