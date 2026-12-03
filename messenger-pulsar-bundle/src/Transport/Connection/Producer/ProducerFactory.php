<?php

namespace AlmtLabs\MessengerPulsarBundle\Transport\Connection\Producer;

use AlmtLabs\MessengerPulsarBundle\Transport\Connection\ClientOptionsConfigurator;
use AlmtLabs\MessengerPulsarBundle\Transport\PulsarTransportFactory;
use Pulsar\Exception\ConnectException;
use Pulsar\Exception\IOException;
use Pulsar\Exception\OptionsException;
use Pulsar\Exception\RuntimeException;
use Pulsar\Producer;
use Pulsar\ProducerOptions;
use Pulsar\Proto\CompressionType;

/**
 * Turns the transport config into the options of the Pulsar producer, then creates the producer and connects it
 * to the broker. Not `final`, so tests can mock it and `RetryProducerFactory` can extend it.
 *
 * @phpstan-import-type PulsarConfig from PulsarTransportFactory
 * @phpstan-import-type PulsarProducerConfig from PulsarTransportFactory
 */
class ProducerFactory
{
    /**
     * @param PulsarConfig $config
     */
    public function __construct(
        #[\SensitiveParameter]
        protected readonly string $dsn,
        protected readonly array $config = [],
    ) {
    }

    /**
     * @throws ConnectException
     * @throws IOException
     * @throws RuntimeException
     * @throws OptionsException
     */
    public function create(): Producer
    {
        $producer = new Producer($this->dsn, $this->createOptions());

        $producer->connect();

        return $producer;
    }

    /**
     * @throws OptionsException
     */
    public function createOptions(): ProducerOptions
    {
        return $this->buildOptions($this->getTopic());
    }

    /**
     * @throws OptionsException
     */
    public function getTopic(): string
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
     * @throws OptionsException
     */
    public function getName(): ?string
    {
        return $this->getProducerConfig()['name'] ?? null;
    }

    /**
     * @return CompressionType::*_VALUE
     *
     * @throws OptionsException
     */
    public function getCompressionType(): int
    {
        $compressionType = $this->getProducerConfig()['compression_type'] ?? null;

        return match ($compressionType) {
            null, 'NONE' => CompressionType::NONE_VALUE,
            'ZLIB' => CompressionType::ZLIB_VALUE,
            'ZSTD' => CompressionType::ZSTD_VALUE,
            default => throw new OptionsException(
                sprintf('Invalid compression_type "%s". Expected "NONE", "ZLIB" or "ZSTD".', $compressionType)
            ),
        };
    }

    /**
     * Builds the options from the producer config, with the given topic in place of the configured one.
     *
     * @throws OptionsException
     */
    protected function buildOptions(string $topic): ProducerOptions
    {
        $producerOptions = ClientOptionsConfigurator::configure(new ProducerOptions(), $this->dsn, $this->config);

        if (null !== $name = $this->getName()) {
            $producerOptions->setProducerName($name);
        }

        $producerOptions->setTopic($topic);

        $producerOptions->setCompression($this->getCompressionType());

        if (null !== $initialSubscriptionName = $this->getInitialSubscriptionName()) {
            $producerOptions->setInitialSubscriptionName($initialSubscriptionName);
        }

        return $producerOptions;
    }

    /**
     * Read here and not in the constructor: `PulsarTransportFactory` builds this factory for every transport,
     * so a consumer-only transport must not fail before a `PulsarSender` method is called.
     *
     * @return PulsarProducerConfig
     *
     * @throws OptionsException
     */
    protected function getProducerConfig(): array
    {
        return $this->config['producer']
            ?? throw new OptionsException('No producer configured for Pulsar transport.');
    }

    /**
     * @throws OptionsException
     */
    private function getInitialSubscriptionName(): ?string
    {
        return $this->getProducerConfig()['initial_subscription_name'] ?? null;
    }
}
