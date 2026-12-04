<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\Functional\SymfonyMessenger\Fixture;

/**
 * Handled by `FailingMessageHandler`, which fails the first `$failures` attempts for each `$id`.
 */
final class FailingMessage
{
    public function __construct(
        public readonly string $id,
        public readonly int $failures,
    ) {
    }
}
