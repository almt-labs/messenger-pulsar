<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection;

use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use Psr\Log\LoggerInterface;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Pulsar\ProducerOptions;
use Pulsar\Proto\CompressionType;

/**
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 * @phpstan-import-type PulsarProducerConfig from PulsarTransportFactory
 */
class ProducerConnection extends AbstractConnection
{
    private ?Producer $producer = null;

    /**
     * Creates a connection based on the DSN and options.
     *
     * @param PulsarConfig $config
     */
    public function __construct(
        private readonly LoggerInterface $logger,
        string $dsn,
        array $config = [],
    ) {
        parent::__construct($dsn, $config);
    }

    public function __destruct()
    {
        if (null !== $this->producer) {
            try {
                $this->producer->close();

                $this->logger->debug('Producer connection closed.', [
                    'dsn' => $this->dsn,
                    'producer' => $this->getProducerName(),
                ]);
            } catch (\Throwable) {
                // socket already closed by the broker; nothing to do
            } finally {
                $this->producer = null;
            }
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
        $options = $this->createMessageOptions($properties, $delaySeconds, $sequenceId, $key);

        $producer = $this->getProducer();

        try {
            $id = $producer->send($payload, $options);

            $this->verifyMessageId($id);

            return $id;
        } catch (\Exception $ex) {
            throw new RuntimeException('An error occurred while sending the message.', 0, $ex);
        }
    }

    /**
     * @throws OptionsException
     */
    public function getProducerTopic(): string
    {
        $rootTopic = $this->config['topic'] ?? null;
        $topic = $this->getProducerConfig()['topic'] ?? null;

        if (!empty($topic)) {
            if (!empty($rootTopic)) {
                throw new OptionsException('The root options cannot be set when producer options are set.');
            }

            return $topic;
        }

        if (empty($rootTopic)) {
            throw new OptionsException("When producer options aren't set, the root topic option is required.");
        }

        return $rootTopic;
    }

    /**
     * @return PulsarProducerConfig
     *
     * @throws OptionsException
     */
    private function getProducerConfig(): array
    {
        return $this->config['producer']
            ?? throw new OptionsException('No producer configured for Pulsar transport.');
    }

    /**
     * @throws OptionsException
     */
    private function getProducerName(): ?string
    {
        return $this->getProducerConfig()['name'] ?? null;
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    private function createProducer(): Producer
    {
        $producerConfig = $this->getProducerConfig();

        /** @var ProducerOptions $producerOptions */
        $producerOptions = $this->populateClientOptions(new ProducerOptions());

        if (null !== $name = $this->getProducerName()) {
            $producerOptions->setProducerName($name);
        }

        $producerOptions->setTopic($this->getProducerTopic());

        $compressionType = $producerConfig['compression_type'] ?? null;

        $producerOptions->setCompression(match ($compressionType) {
            null, 'NONE' => CompressionType::NONE_VALUE,
            'ZLIB' => CompressionType::ZLIB_VALUE,
            'ZSTD' => CompressionType::ZSTD_VALUE,
            default => throw new OptionsException(
                sprintf('Invalid compression_type "%s". Expected "NONE", "ZLIB" or "ZSTD".', $compressionType)
            ),
        });

        if (null !== $initialSubscriptionName = $producerConfig['initial_subscription_name'] ?? null) {
            $producerOptions->setInitialSubscriptionName($initialSubscriptionName);
        }

        return new Producer($this->dsn, $producerOptions);
    }

    /**
     * @throws ConnectException
     * @throws RuntimeException
     * @throws OptionsException
     * @throws IOException
     */
    private function getProducer(): Producer
    {
        if (null === $this->producer) {
            $this->producer = $this->createProducer();

            $this->producer->connect();

            $this->logger->debug('Producer connection established.', [
                'dsn' => $this->dsn,
                'producer' => $this->getProducerName(),
            ]);
        }

        return $this->producer;
    }
}
