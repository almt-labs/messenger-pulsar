<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Stamp;

use Pulsar\Message;
use Symfony\Component\Messenger\Stamp\NonSendableStampInterface;

final class PulsarReceivedStamp implements NonSendableStampInterface
{
    public function __construct(private readonly Message $message)
    {
    }

    public function getMessage(): Message
    {
        return $this->message;
    }
}
