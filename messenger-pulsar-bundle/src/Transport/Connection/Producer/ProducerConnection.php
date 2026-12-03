<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\MessageHelper;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;

/**
 * Receives a producer that is already connected. `PulsarSender` creates it on first use.
 */
class ProducerConnection
{
    public function __construct(
        private readonly LoggerInterface $logger,
        private readonly Producer $producer,
        private readonly ?string $producerName = null,
    ) {
    }

    public function close(): void
    {
        try {
            $this->producer->close();

            $this->logger->debug('Producer connection closed.', [
                'producer' => $this->producerName,
            ]);
        } catch (\Throwable) {
            // socket already closed by the broker; nothing to do
        }
    }

    /**
     * @param array<string, string> $properties
     *
     * @throws ConnectException
     * @throws IOException
     * @throws OptionsException
     * @throws RuntimeException
     */
    public function send(
        string $payload,
        array $properties = [],
        ?int $delaySeconds = null,
        ?int $sequenceId = null,
        ?string $key = null,
    ): string {
        $options = MessageHelper::createOptions($properties, $delaySeconds, $sequenceId, $key);

        $id = $this->producer->send($payload, $options);

        MessageHelper::verifyId($id);

        return $id;
    }
}
