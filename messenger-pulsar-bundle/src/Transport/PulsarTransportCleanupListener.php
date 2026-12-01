<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport;

use Symfony\Component\Console\ConsoleEvents;
use Symfony\Component\DependencyInjection\Attribute\AutowireIterator;
use Symfony\Component\EventDispatcher\Attribute\AsEventListener;

class PulsarTransportCleanupListener
{
    /**
     * @param iterable<object> $transports
     */
    public function __construct(
        #[AutowireIterator('messenger.receiver')]
        private readonly iterable $transports,
    ) {}

    #[AsEventListener(event: ConsoleEvents::TERMINATE)]
    public function onConsoleTerminate(): void
    {
        $this->closeAll();
    }

    private function closeAll(): void
    {
        foreach ($this->transports as $transport) {
            if ($transport instanceof PulsarTransport) {
                $transport->close();
            }
        }
    }
}
