<?php

namespace AlmtLabs\MessengerPulsarBundle\Tests\App\Message;

final class SendPasswordResetEmail
{
    public function __construct(
        public readonly string $email,
    ) {
    }
}
