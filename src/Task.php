<?php

declare(strict_types=1);

namespace Faktory;

final class Task
{
    public function __construct(
        public readonly string $name,
        public readonly \Closure $func,
        public readonly bool $bind = false
    ) {
    }
}
